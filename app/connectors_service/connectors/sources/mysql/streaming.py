#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""What a streaming sync of MySQL checks on the server before it reads the binary log."""

import re

from connectors.sources.mysql.binlog import (
    FILE,
    GTID,
    SERVER_UUID,
    BinlogResyncRequired,
    earliest_file_position,
    file_position,
    gtid_position,
    has_tagged_gtids,
    is_gtid_position,
)

BINLOG_STATE = "binlog"
MINIMUM_MAJOR_VERSION = 8
SERVER_VARIABLES = (
    "version",
    "log_bin",
    "binlog_format",
    "binlog_row_image",
    "binlog_row_metadata",
    "binlog_row_value_options",
    "binlog_transaction_compression",
    "gtid_mode",
    "server_uuid",
    "binlog_order_commits",
    "max_connections",
    "replica_parallel_workers",
)
# Sessions the server runs besides those of clients and replication workers.
OTHER_SESSIONS = 64
REPLICATION_SLAVE = "REPLICATION SLAVE"
REPLICATION_CLIENT = "REPLICATION CLIENT"
GLOBAL_GRANT = re.compile(r"^GRANT\s+(.+?)\s+ON\s+\*\.\*\s+TO\s", re.IGNORECASE)
ROLE_GRANT = re.compile(r"^GRANT\s+`", re.IGNORECASE)


class BinlogConfigurationError(Exception):
    """The server or the user is not set up for streaming syncs."""


def is_mariadb(variables):
    return "mariadb" in variables.get("version", "").lower()


def streaming_problems(variables):
    """Returns why the binary log of a server with these global variables can't be streamed, one text per reason."""
    version = variables.get("version", "")
    if is_mariadb(variables):
        return [
            f"the server runs MariaDB ({version}), whose binary log and GTIDs differ from those of MySQL"
        ]
    major = version.split(".")[0]
    if major.isdigit() and int(major) < MINIMUM_MAJOR_VERSION:
        return [f"the server runs MySQL {version}, MySQL 8.0 or later is needed"]

    problems = []
    if variables.get("log_bin", "").upper() != "ON":
        problems.append("the binary log is off, start the server with log_bin enabled")
    for name, needed in (("binlog_format", "ROW"), ("binlog_row_image", "FULL")):
        value = variables.get(name, "")
        if value.upper() != needed:
            problems.append(f"{name} is {value or 'not set'}, set it to {needed}")
    if "PARTIAL_JSON" in variables.get("binlog_row_value_options", "").upper():
        problems.append(
            "binlog_row_value_options is PARTIAL_JSON, set it to an empty value"
        )
    if variables.get("binlog_transaction_compression", "").upper() == "ON":
        problems.append("binlog_transaction_compression is ON, set it to OFF")
    return problems


def uncommitted_transactions(variables):
    """How many transactions can be in the binary log before other connections see them, `None` if there is no bound.

    Every session has at most one transaction between the binary log and its commit in the
    storage engine. With ordered commits these are the last transactions of the binary log.
    """
    if variables.get("binlog_order_commits", "").upper() != "ON":
        return None
    sessions = variables.get("max_connections", "")
    workers = variables.get("replica_parallel_workers", "") or "0"
    if not sessions.isdigit() or not workers.isdigit():
        return None
    return 2 * (int(sessions) + int(workers)) + OTHER_SESSIONS


def check_server(variables):
    problems = streaming_problems(variables)
    if problems:
        msg = f"Streaming syncs can't read the binary log of this server: {'; '.join(problems)}."
        raise BinlogConfigurationError(msg)


def missing_privileges(grants, needed):
    """The privileges of `needed` the grants lack, empty when a role can hold them."""
    granted = set()
    for grant in grants:
        match = GLOBAL_GRANT.match(grant)
        if match:
            granted.update(
                privilege.strip().upper() for privilege in match.group(1).split(",")
            )
        elif ROLE_GRANT.match(grant):
            # The privileges of a role are not listed.
            return []
    if "ALL PRIVILEGES" in granted:
        return []
    return [privilege for privilege in needed if privilege not in granted]


def check_privileges(grants, user, position):
    needed = [REPLICATION_SLAVE]
    if not is_gtid_position(position):
        needed.append(REPLICATION_CLIENT)
    missing = missing_privileges(grants, needed)
    if missing:
        privileges = ", ".join(missing)
        msg = (
            f"User '{user}' lacks the {privileges} privilege that streaming syncs need. "
            f"Run: GRANT {privileges} ON *.* TO '{user}'@'<host>'"
        )
        raise BinlogConfigurationError(msg)


async def current_position(client):
    """The position of the binary log right now, `None` with the reason when the server has none to give."""
    variables = await client.global_variables(
        ("version", "log_bin", "gtid_mode", "gtid_executed", "server_uuid")
    )
    if is_mariadb(variables):
        return None, "streaming syncs do not support MariaDB"
    if variables.get("log_bin", "").upper() != "ON":
        return None, "the binary log is off"

    gtid_executed = variables.get("gtid_executed", "").strip()
    # The client can't start from an empty set or follow tagged GTIDs, a file position works for both.
    if (
        variables.get("gtid_mode", "").upper() == "ON"
        and gtid_executed
        and not has_tagged_gtids(gtid_executed)
    ):
        return gtid_position(gtid_executed), None

    status = await client.binary_log_status()
    if status is None:
        return (
            None,
            f"user '{client.user}' may not read the binary log position, which needs the REPLICATION CLIENT privilege",
        )
    return file_position(variables.get("server_uuid"), *status, snapshot=True), None


async def start_position(client, positions, variables):
    """The earliest of the stored positions, checked against what the server still has.

    Raises `BinlogResyncRequired` when the server can't continue from it.
    """
    kinds = {is_gtid_position(position) for position in positions}
    if len(kinds) > 1:
        msg = "the tables have GTID and file positions"
        raise BinlogResyncRequired(msg)

    if kinds == {True}:
        start = positions[0][GTID]
        for position in positions[1:]:
            start = await client.gtid_intersection(start, position[GTID])
        purged_is_read, known_to_server = await client.gtid_subsets(start)
        if not purged_is_read:
            msg = (
                "the server purged binary logs with transactions that were not read yet"
            )
            raise BinlogResyncRequired(msg)
        if not known_to_server:
            msg = (
                "The stored position has transactions this server did not execute. If it is a replica that is behind, "
                "streaming continues once it caught up. If they were lost in a failover, run a full sync."
            )
            raise BinlogConfigurationError(msg)
        return {GTID: start}

    server_uuid = variables.get("server_uuid")
    if any(position.get(SERVER_UUID) != server_uuid for position in positions):
        msg = (
            "the stored position is a binary log file of another server. "
            "With gtid_mode=ON a position stays valid after a failover"
        )
        raise BinlogResyncRequired(msg)
    start = earliest_file_position(positions)
    files = await client.binary_logs()
    if files is not None and start[FILE] not in files:
        msg = f"the server purged the binary log file '{start[FILE]}'"
        raise BinlogResyncRequired(msg)
    return start
