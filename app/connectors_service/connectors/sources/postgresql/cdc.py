#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Change data capture with logical replication: the replication slot and publication
of a connector, and the stream of changes read from the slot."""

import asyncio
import hashlib
import json
import re
import time
from dataclasses import dataclass, field

from connectors_sdk.source import StreamingResyncRequired
from sqlalchemy.exc import DBAPIError, ProgrammingError

from connectors.sources.postgresql import pgoutput
from connectors.sources.postgresql.client import primary_key
from connectors.sources.postgresql.replication import (
    DEFAULT_NETWORK_TIMEOUT,
    Keepalive,
    ReplicationServerError,
    format_lsn,
    parse_lsn,
    quote_identifier,
)

MINIMUM_VERSION = 130000
STANDBY_DECODING_VERSION = 160000
DEFAULT_SLOT_CREATION_TIMEOUT = 300
SLOT_RELEASE_TIMEOUT = 10
SLOT_TERMINATE_AGAIN = 1
# How long a slot waits for open transactions before the log names them, and how often it names them again.
SLOT_WAIT_NOTICE_SECONDS = 10
SLOT_WAIT_REPEAT_SECONDS = 60
SLOT_WAIT_POLL_SECONDS = 2
# Changes whose rows are read with one query.
KEY_BATCH_SIZE = 1000
# How long the stream has to be quiet before the changes read so far are handed on.
FLUSH_DELAY = 0.2
# A position is handed on this often while changes keep arriving, and while nothing arrives.
BUSY_POSITION_SECONDS = 1
IDLE_POSITION_SECONDS = 2
STATUS_INTERVAL = 10
# A WAL sender that stays behind the WAL of its server for this long is waiting for something.
SENDER_STALL_SECONDS = 20
RETRY_INTERVAL = 2
MAX_RETRY_INTERVAL = 30
# How long a reader that takes a snapshot next to the stream waits for a message before it reads rows of the snapshot.
SNAPSHOT_POLL_SECONDS = 0.02
# How often a full sync looks at the replication slot it reads next to.
SLOT_CHECK_SECONDS = 60
# How long the WAL of the server is watched to tell how fast it grows.
WAL_RATE_SAMPLE_SECONDS = 3
# What a full sync is assumed to read before it has read anything: 100 million rows took 8 hours 16 minutes in the first long run.
ASSUMED_ROWS_PER_SECOND = 3000
# The row size assumed for a table that was never analyzed, whose rows are estimated from its bytes.
ASSUMED_ROW_BYTES = 150
# A slot with less time left than this is at risk however little is left to read.
SLOT_RISK_SECONDS = 300
SLOT_AT_RISK = "replication_slot_at_risk"
MEGABYTE = 1024 * 1024

# What a publication has to publish, in the order of the columns of `pg_publication`.
PUBLISHED_OPERATIONS = ("insert", "update", "delete", "truncate")
# pg_class.relpersistence of a table that is neither unlogged nor temporary.
PERMANENT = "p"

INSUFFICIENT_PRIVILEGE = "42501"
READ_ONLY_TRANSACTION = "25006"
UNDEFINED_OBJECT = "42704"
OBJECT_IN_USE = "55006"
TOO_MANY_CONNECTIONS = "53300"
CONFIGURATION_LIMIT_EXCEEDED = "53400"
# Connection failures and shutdowns of the server.
RETRYABLE_SQLSTATE_CLASSES = ("08", "57")
# A standby ends a statement that is in the way of replaying the log. The check of the slot before the next start tells whether the slot survived.
RECOVERY_CONFLICT = "40001"


class StreamingSetupError(Exception):
    """The server, the user or a table is not set up for streaming. The message says what to change."""


class SlotInUseError(StreamingSetupError):
    """A backend reads the replication slot, so it is not dropped."""


class StreamNotSelectedError(Exception):
    pass


def _digest(value):
    return hashlib.sha256(value.encode()).hexdigest()[:8]


def object_name(connector_id, cluster_uuid):
    """The name of the replication slot and of the publication of a connector of one Elasticsearch cluster.

    At most 61 bytes, so the name of the second slot fits in the 63 bytes of a PostgreSQL identifier.
    """
    readable = re.sub(r"[^a-z0-9_]", "_", connector_id.lower())[:32]
    return f"elastic_{readable}_{_digest(cluster_uuid)}_{_digest(connector_id)}"


def sqlstate(error):
    return getattr(getattr(error, "orig", None), "sqlstate", None)


def server_message(error):
    """What the server said, without the class name the driver puts in front."""
    return str(error.orig).split(">: ", 1)[-1]


@dataclass(frozen=True)
class TableIdentity:
    """How PostgreSQL identifies the rows of a table in its change stream."""

    table: str
    oid: int
    replica_identity: str
    key: tuple
    identity_columns: tuple
    persistence: str = PERMANENT
    generated_key: bool = False
    deferrable_key: bool = False

    def problem(self, schema):
        """Why the changes of the table can't be mapped to documents, `None` if they can."""
        name = f"{quote_identifier(schema)}.{quote_identifier(self.table)}"
        fix = f"Run: ALTER TABLE {name} REPLICA IDENTITY DEFAULT"
        if not self.key:
            return f"Table '{self.table}' can't be streamed: it has no primary key, which identifies its documents."
        if self.persistence != PERMANENT:
            return f"Table '{self.table}' can't be streamed: it is unlogged, so its changes are not in the log PostgreSQL replicates."
        if self.generated_key:
            return f"Table '{self.table}' can't be streamed: its primary key has a generated column, which PostgreSQL does not publish."
        if (
            self.replica_identity == pgoutput.REPLICA_IDENTITY_DEFAULT
            and self.deferrable_key
        ):
            return (
                f"Table '{self.table}' can't be streamed: its primary key is deferrable, which PostgreSQL does not use as replica identity, "
                f"so it would refuse updates and deletes of the table once it is published. Run: ALTER TABLE {name} REPLICA IDENTITY FULL"
            )
        if self.replica_identity == pgoutput.REPLICA_IDENTITY_NOTHING:
            return f"Table '{self.table}' can't be streamed: it has REPLICA IDENTITY NOTHING, so PostgreSQL does not log which row an update or delete changed. {fix}"
        if self.replica_identity == pgoutput.REPLICA_IDENTITY_INDEX and not set(
            self.key
        ) <= set(self.identity_columns):
            return (
                f"Table '{self.table}' can't be streamed: its REPLICA IDENTITY index on ({', '.join(self.identity_columns)}) "
                f"does not contain the primary key ({', '.join(self.key)}), so a delete does not say which document to remove. {fix}"
            )
        return None


PRIMARY_KEY_CHANGED = (
    "the primary key of the table changed, which changes the ids of its documents"
)


def describe_blockers(rows):
    """The transactions a new replication slot waits for, as text for a log message."""
    described = []
    for kind, name, user, application, state, age in rows:
        if kind == "prepared":
            text = f"prepared transaction '{name}' of user '{user}'"
        else:
            text = f"backend {name} of user '{user}'"
            if application:
                text += f" (application '{application}')"
            if state:
                text += f", {state}"
        if age is not None:
            text += f", open for {int(age)} seconds"
        described.append(text)
    return "; ".join(described)


def size_text(size):
    for unit, factor in (("GB", 1024 * MEGABYTE), ("MB", MEGABYTE), ("kB", 1024)):
        if size >= factor:
            return f"{size / factor:.1f} {unit}"
    return f"{int(size)} bytes"


def duration_text(seconds):
    seconds = int(seconds)
    if seconds < 120:
        return f"{seconds} seconds"
    if seconds < 7200:
        return f"{seconds // 60} minutes"
    return f"{seconds // 3600} hours {seconds % 3600 // 60} minutes"


def invalidation(slot):
    """Why PostgreSQL invalidated the slot, `None` if it did not."""
    reason = slot.get("invalidation_reason")
    if slot.get("wal_status") != "lost" and not reason and not slot.get("conflicting"):
        return None
    if reason:
        return reason
    # PostgreSQL 16 has no reason, only whether a standby invalidated the slot for a recovery conflict.
    if slot.get("conflicting"):
        return "the primary removed rows the slot on the standby needed, set hot_standby_feedback = on"
    return "its WAL was removed"


def table_state(oid, key):
    """What a full sync stores about a table, to tell later whether its changes still map to the same documents."""
    return {
        "oid": oid,
        "key": [column.name for column in key],
        "key_types": [column.type for column in key],
    }


def key_change(current, stored):
    """How the primary key differs from the one a full sync stored, `None` if it does not."""
    if current["key"] != stored.get("key"):
        return PRIMARY_KEY_CHANGED
    if current["key_types"] != stored.get("key_types"):
        return "the type of a primary key column changed, which can change the ids of its documents"
    return None


@dataclass
class StreamedTable:
    name: str
    stream: str
    oid: int
    key: list
    state: dict
    # Positions of the key columns in the tuples of the change stream, known after the first relation message.
    key_index: list | None = field(default=None, compare=False)


@dataclass(frozen=True)
class KeyBatch:
    """Primary keys, as text, of rows of `table` that were inserted, updated or deleted."""

    table: StreamedTable
    keys: list


@dataclass(frozen=True)
class Truncated:
    table: StreamedTable


@dataclass(frozen=True)
class Position:
    """Every change committed before `lsn` was handed on.

    `source_time` is the commit time of the last of them, or the clock of the server when it had nothing more to send.
    `caught_up` says that the last message of the server was a keepalive and `lsn` is at the end of the WAL it named.
    """

    lsn: int
    source_time: float | None = field(default=None, compare=False)
    caught_up: bool = field(default=False, compare=False)


@dataclass(frozen=True)
class Idle:
    """The server had nothing to deliver. Only yielded to a reader that asked for it with `idle_events`."""


class OpenTransactions:
    """The transactions that were open when tables joined the publication of a stream that runs.

    What such a transaction changed in a table before that is not published, and no read sees it before
    the transaction commits. So no row of the tables is read before every one of them ended.
    """

    def __init__(self, replication, tables, barrier, logger_):
        self._replication = replication
        self._tables = ", ".join(sorted(tables))
        self._barrier = barrier
        self._logger = logger_
        self._started = time.monotonic()
        self._polled = None
        self._noticed = None
        self.ended = False

    async def wait(self):
        """Returns whether they all ended. Says which are open after a while, and raises `StreamingSetupError` after the time a slot waits for them."""
        if self.ended:
            return True
        now = time.monotonic()
        if self._polled is not None and now - self._polled < SLOT_WAIT_POLL_SECONDS:
            return False
        self._polled = now
        replication = self._replication
        if await replication.transactions_ended(self._barrier):
            self.ended = True
            return True
        waited = now - self._started
        timeout = replication.slot_creation_timeout
        if waited >= timeout:
            blockers = await replication.transactions_below(self._barrier)
            msg = (
                f"The snapshot of {self._tables} could not start within {timeout} seconds. "
                f"It waits for every transaction that was writing when the tables were added to publication '{replication.name}'"
                f"{f', and these are still open: {blockers}' if blockers else ', look for a long-running or prepared transaction in pg_stat_activity and pg_prepared_xacts'}. "
                "End them, or raise the time a sync waits for them. The streaming job tries again and streams the other tables meanwhile."
            )
            raise StreamingSetupError(msg)
        due = (
            SLOT_WAIT_NOTICE_SECONDS
            if self._noticed is None
            else SLOT_WAIT_REPEAT_SECONDS
        )
        if waited - (self._noticed or 0) >= due:
            self._noticed = waited
            blockers = await replication.transactions_below(self._barrier)
            self._logger.warning(
                f"The snapshot of {self._tables} has been waiting {int(waited)} seconds for transactions that were writing when the tables were added to the publication"
                f"{f': {blockers}' if blockers else ''}. No row is read until they end, and the streaming job fails after {timeout} seconds."
            )
        return False


class LogicalReplication:
    """The replication slot and the publication of one connector."""

    def __init__(
        self,
        client,
        connector_id,
        cluster_uuid,
        logger_,
        slot_creation_timeout=DEFAULT_SLOT_CREATION_TIMEOUT,
    ):
        self._client = client
        self._logger = logger_
        self._slot_creation_timeout = self.slot_creation_timeout = (
            slot_creation_timeout or DEFAULT_SLOT_CREATION_TIMEOUT
        )
        self.unnamed = None
        if not connector_id:
            self.unnamed = "Streaming needs the id of the connector to name its replication slot and publication."
        elif not cluster_uuid:
            self.unnamed = (
                "Streaming needs the UUID of the Elasticsearch cluster to name its replication slot and publication, "
                "so that two deployments with the same connector id do not share them. Elasticsearch reported none: "
                "check that `GET /` returns `cluster_uuid` for the API key of the connector, which needs the `monitor` cluster privilege."
            )
        self.name = None if self.unnamed else object_name(connector_id, cluster_uuid)
        # A full sync creates the slot that is not in use, so the other one serves the stream until that sync completed.
        self.slots = (self.name, f"{self.name}_b") if self.name else ()

    async def _rows(self, query):
        return await self._client.rows(query)

    async def server_problem(self, warn=False):
        """Why the server or the user can't stream, `None` if they can.

        With `warn`, a setting that puts the server at risk is logged.
        """
        (
            (
                version,
                wal_level,
                in_recovery,
                may_replicate,
                rds_replication,
                keep_size,
            ),
        ) = await self._rows(self._client.queries.replication_settings())
        user = self._client.user
        if version < MINIMUM_VERSION:
            return f"Streaming needs PostgreSQL 13 or later, the server reports version number {version}."
        if wal_level != "logical":
            return (
                f"Streaming needs wal_level = logical, the server has wal_level = {wal_level}. "
                "Set wal_level = logical in postgresql.conf and restart the server. Managed services have their own setting: "
                "rds.logical_replication = 1 in the parameter group on Amazon RDS and Aurora, cloudsql.logical_decoding = on on Cloud SQL, "
                "the server parameter wal_level on Azure."
            )
        if in_recovery and version < STANDBY_DECODING_VERSION:
            return "The server is a standby, which can't decode changes before PostgreSQL 16. Connect to the primary."
        if not may_replicate and not rds_replication:
            return (
                f"User '{user}' may not use replication. Run as an administrator: ALTER ROLE {quote_identifier(user)} REPLICATION "
                f"(on Amazon RDS and Aurora: GRANT rds_replication TO {quote_identifier(user)})"
            )
        if warn and keep_size == "-1":
            self._logger.warning(
                "max_slot_wal_keep_size is not set on the PostgreSQL server: a replication slot that is not read "
                "keeps WAL until the disk is full. Set a limit to have PostgreSQL invalidate such a slot instead."
            )
        return None

    async def table_identities(self, only_oid=None):
        """The `TableIdentity` of every table of the schema by table name, or only of the table with the oid `only_oid`."""
        identities = {}
        for (
            table,
            oid,
            replica_identity,
            key,
            identity_columns,
            persistence,
            generated_key,
            deferrable_key,
        ) in await self._rows(
            self._client.queries.table_identities(
                schema=self._client.schema, oid=only_oid
            )
        ):
            identities[table] = TableIdentity(
                table,
                oid,
                replica_identity,
                tuple(key or ()),
                tuple(identity_columns or ()),
                persistence,
                generated_key,
                deferrable_key,
            )
        return identities

    def _tables_sql(self, tables):
        schema = quote_identifier(self._client.schema)
        return ", ".join(
            f"{schema}.{quote_identifier(table)}" for table in sorted(tables)
        )

    async def _change_publication(self, statement):
        try:
            await self._client.execute(statement)
        except DBAPIError as e:
            if sqlstate(e) == READ_ONLY_TRANSACTION:
                msg = f"The server is a standby and can't change a publication for streaming. Run this on the primary: {statement}"
                raise StreamingSetupError(msg) from e
            if sqlstate(e) != INSUFFICIENT_PRIVILEGE:
                raise
            msg = (
                f"User '{self._client.user}' may not prepare publication '{self.name}' for streaming: {server_message(e)}. "
                f"The user needs the CREATE privilege on database '{self._client.database}' and has to own the tables. "
                f"Alternatively, run this as their owner or as a superuser: {statement}"
            )
            raise StreamingSetupError(msg) from e

    async def published_tables(self):
        """The tables of the schema that the publication contains, `None` if it does not exist."""
        name = self.name
        rows = await self._rows(self._client.queries.publication(name=name))
        if not rows:
            return None
        return {
            table
            for schema, table in await self._rows(
                self._client.queries.publication_tables(name=name)
            )
            if schema == self._client.schema
        }

    def publish_everything(self):
        """The statement that makes the publication publish every kind of change."""
        return f"ALTER PUBLICATION {quote_identifier(self.name)} SET (publish = '{', '.join(PUBLISHED_OPERATIONS)}')"

    async def unpublished_operations(self):
        """The kinds of change the publication does not publish, which streaming would never see."""
        rows = await self._rows(
            self._client.queries.publication_operations(name=self.name)
        )
        if not rows:
            return []
        return [
            operation
            for operation, published in zip(PUBLISHED_OPERATIONS, rows[0], strict=True)
            if not published
        ]

    async def check_row_filters(self, tables):
        """Raises if the publication leaves out rows of `tables`, whose changes streaming would never see."""
        filtered = sorted(
            table
            for schema, table in await self._rows(
                self._client.queries.publication_row_filters(name=self.name)
            )
            if schema == self._client.schema and table in tables
        )
        if filtered:
            msg = (
                f"Publication '{self.name}' has a row filter on {', '.join(filtered)}: changes of the rows it excludes are not published, "
                "so their documents would never be updated or deleted. Remove the WHERE clause from the publication, sync rules filter documents."
            )
            raise StreamingSetupError(msg)

    async def published_as_root(self, oid, streamed):
        """The streamed tables whose changes arrive as changes of the partitioned table `oid`."""
        below = {
            partition
            for [partition] in await self._rows(
                self._client.queries.partitions(oid=oid)
            )
        }
        return sorted(table.name for table in streamed if table.oid in below)

    async def ensure_publication(self, tables):
        """Makes the publication of the connector publish every change of `tables`."""
        name = quote_identifier(self.name)
        tables_sql = self._tables_sql(tables)
        rows = await self._rows(self._client.queries.publication(name=self.name))
        if not rows:
            self._logger.info(
                f"Creating publication '{self.name}' for {len(tables)} tables"
            )
            await self._change_publication(
                f"CREATE PUBLICATION {name} FOR TABLE {tables_sql}"
            )
            return

        ((all_tables, publishes_everything),) = rows
        if not publishes_everything:
            await self._change_publication(self.publish_everything())
        if all_tables:
            return

        published = await self.published_tables()
        if published == set(tables):
            return
        statement = f"ALTER PUBLICATION {name} SET TABLE {tables_sql}"
        try:
            await self._change_publication(statement)
        except StreamingSetupError:
            if set(tables) - (published or set()):
                raise
            self._logger.debug(
                f"Publication '{self.name}' contains tables that are not streamed, their changes are skipped"
            )

    def other_slot(self, name):
        """The slot a full sync creates while `name` keeps serving the stream of the last one."""
        first, second = self.slots  # pyright: ignore
        return second if name == first else first

    async def slot(self, name):
        """The row of the slot in `pg_replication_slots`, `None` if it does not exist."""
        rows = await self._rows(self._client.queries.replication_slot(name=name))
        return json.loads(rows[0][0]) if rows else None

    async def _slot_problem(self, name, lsn):
        """Why the slot can't deliver every change committed after `lsn`, `None` if it can."""
        slot = await self.slot(name)
        if slot is None:
            return f"replication slot '{name}' does not exist"
        reason = invalidation(slot)
        if reason is not None:
            return (
                f"replication slot '{name}' was invalidated ({reason}), "
                "PostgreSQL no longer has the changes it kept for the slot"
            )
        confirmed = slot.get("confirmed_flush_lsn")
        if confirmed is not None and parse_lsn(confirmed) > lsn:
            return f"replication slot '{name}' is at {confirmed}, after the stored position {format_lsn(lsn)}"
        ((wal_end,),) = await self._rows(self._client.queries.wal_end())
        if wal_end is not None and parse_lsn(wal_end) < lsn:
            return (
                f"the stored position {format_lsn(lsn)} is after the end of the log of the server ({wal_end}): "
                "the server was replaced by one that lacks changes the connector already read, for example by a failover"
            )
        if slot.get("wal_status") == "unreserved":
            self._logger.warning(
                f"Replication slot '{name}' is more than max_slot_wal_keep_size behind and will be invalidated at the next checkpoint of the server"
            )
        return None

    async def wal_end(self):
        """How far the log of the server reaches, `None` if it does not tell."""
        ((wal_end,),) = await self._rows(self._client.queries.wal_end())
        return None if wal_end is None else parse_lsn(wal_end)

    async def slot_wal_limit(self):
        """max_slot_wal_keep_size in bytes, `None` when a slot keeps WAL without a limit."""
        ((megabytes,),) = await self._rows(self._client.queries.slot_wal_limit())
        return None if megabytes is None or megabytes < 0 else megabytes * MEGABYTE

    async def table_sizes(self, tables):
        """Estimated rows and bytes of `tables` together."""
        rows = size = 0
        for table, estimated, table_bytes in await self._rows(
            self._client.queries.table_sizes(schema=self._client.schema)
        ):
            if table not in tables:
                continue
            size += table_bytes
            rows += estimated if estimated >= 0 else table_bytes // ASSUMED_ROW_BYTES
        return rows, size

    async def open_transactions(self, tables):
        """The transactions that are open now, to wait for before rows of `tables` are read."""
        ((barrier,),) = await self._rows(self._client.queries.snapshot_xmax())
        return OpenTransactions(self, tables, int(barrier), self._logger)

    async def transactions_ended(self, barrier):
        """Whether every transaction with an id below `barrier` ended."""
        ((oldest,),) = await self._rows(self._client.queries.snapshot_xmin())
        return int(oldest) >= barrier

    async def transactions_below(self, xid):
        """The open transactions with an id below `xid`, as text. Empty when they can't be told."""
        try:
            return describe_blockers(
                await self._rows(self._client.queries.transactions_below(xid=xid))
            )
        except Exception as e:
            self._logger.debug(f"Could not look up the open transactions: {e}")
            return ""

    async def standby_slots(self):
        """The value of synchronized_standby_slots, empty before PostgreSQL 17."""
        ((standby_slots,),) = await self._rows(
            self._client.queries.synchronized_standby_slots()
        )
        return standby_slots or ""

    async def wal_sender_timeout(self):
        """Seconds after which the server ends a replication connection that does not report, 0 if it never does."""
        ((milliseconds,),) = await self._rows(self._client.queries.wal_sender_timeout())
        return int(milliseconds) // 1000

    async def check_slot(self, name, lsn, streams):
        """Raises `StreamingResyncRequired` if the slot can't deliver every change committed after `lsn`."""
        problem = await self._slot_problem(name, lsn)
        if problem is not None:
            raise StreamingResyncRequired(streams, problem)

    async def timeline_problem(self, connection, name, system, timeline, lsn):
        """Why the server does not have the history the position `lsn` of slot `name` was read from, `None` if it has.

        `system` and `timeline` are what the server reported when the position was stored. Returns the problem
        and the timeline the server is on now.
        """
        current_system, current = await self._identify(connection)
        if current_system != system:
            return (
                f"the server is database cluster {current_system}, the stored position {format_lsn(lsn)} "
                f"was read from cluster {system}: the connector was pointed at another server, or the server was restored from a dump"
            ), current
        if current == timeline:
            return None, current
        left_at = (await connection.timeline_history(current)).get(timeline)
        if left_at is None:
            return (
                f"the server is on timeline {current}, which does not continue timeline {timeline} "
                f"of the stored position {format_lsn(lsn)}"
            ), current
        if lsn > left_at:
            return (
                f"the server left timeline {timeline} at {format_lsn(left_at)}, before the stored position {format_lsn(lsn)}: "
                "it was promoted without changes the connector already read, for example by a failover to a standby that lagged"
            ), current
        unprotected = await self._promotion_gap(name)
        if unprotected is not None:
            return (
                f"the server left timeline {timeline} at {format_lsn(left_at)} and is on timeline {current}: it was promoted, "
                f"and the index can hold changes the connector read after the stored position {format_lsn(lsn)} that this server never had. {unprotected}"
            ), current
        self._logger.info(
            f"The server moved from timeline {timeline} to timeline {current} at {format_lsn(left_at)}, "
            f"after the stored position {format_lsn(lsn)}. Replication slot '{name}' was synchronized from the old primary, "
            "which did not send changes before its standby had them: the position is still valid"
        )
        return None, current

    async def _promotion_gap(self, name):
        """Why a promoted server can lack changes the connector already read from the old primary, `None` if it can't.

        A stored position only covers what was saved. Only a failover slot on a primary that waits for
        its standby keeps the connector from reading a change before the standby has it.
        """
        slot = await self.slot(name) or {}
        if not slot.get("failover"):
            return (
                f"Replication slot '{name}' is no failover slot, which PostgreSQL has from version 17, "
                "so nothing kept the old primary from sending changes its standby did not have yet"
            )
        if not slot.get("synced"):
            return f"Replication slot '{name}' was not synchronized from the old primary to this server"
        ((standby_slots,),) = await self._rows(
            self._client.queries.synchronized_standby_slots()
        )
        if not standby_slots:
            return (
                "synchronized_standby_slots is empty on this server, so a primary configured like it "
                "sends changes to the connector before its standby has them"
            )
        return None

    async def _identify(self, connection):
        try:
            return await connection.identify_system()
        except ReplicationServerError as e:
            if (e.sqlstate or "").startswith(RETRYABLE_SQLSTATE_CLASSES):
                raise
            msg = (
                f"The server does not tell which cluster and timeline it is ({e}), so a failover to a server that lacks changes "
                "the connector already read could not be detected. Streaming needs IDENTIFY_SYSTEM on a replication connection."
            )
            raise StreamingSetupError(msg) from e

    async def slot_serves(self, name, lsn, system, timeline):
        """Whether an interrupted full sync can continue with the slot it created."""
        if name not in self.slots or await self._slot_problem(name, lsn) is not None:
            return False
        connection = await self._client.replication_connection()
        try:
            problem, _ = await self.timeline_problem(
                connection, name, system, timeline, lsn
            )
        finally:
            connection.close()
        return problem is None

    async def _slot_blockers(self, pid):
        """The transactions the backend `pid` waits for, as text. Empty when they can't be told."""
        if pid is None:
            return ""
        try:
            return describe_blockers(
                await self._rows(self._client.queries.blocking_transactions(pid=pid))
            )
        except Exception as e:
            self._logger.debug(f"Could not look up what the slot waits for: {e}")
            return ""

    async def _end_slot_creation(self, pid):
        """Ends the backend that waits to create a slot. Closing its connection does not: it would create the slot once the wait is over, with nobody to read it."""
        if pid is None:
            return
        try:
            await self._rows(self._client.queries.terminate_backend(pid=int(pid)))
        except Exception as e:
            self._logger.warning(
                f"Could not end backend {pid}, which still waits to create a replication slot: {e}"
            )

    async def _wait_for_slot(self, connection, name, creation, streaming=False):
        """Waits until PostgreSQL created the slot, and says what it waits for meanwhile."""
        timeout = self._slot_creation_timeout
        sync = "streaming job" if streaming else "full sync"
        started = time.monotonic()
        noticed = None
        while True:
            done, _ = await asyncio.wait({creation}, timeout=SLOT_WAIT_POLL_SECONDS)
            if done:
                return creation.result()
            waited = time.monotonic() - started
            if waited >= timeout:
                blockers = await self._slot_blockers(connection.backend_pid)
                await self._end_slot_creation(connection.backend_pid)
                msg = (
                    f"PostgreSQL did not create replication slot '{name}' within {timeout} seconds. "
                    "A new slot waits for every transaction that was writing when it was requested"
                    f"{f', and these are still open: {blockers}' if blockers else ', look for a long-running or prepared transaction in pg_stat_activity and pg_prepared_xacts'}. "
                    + (
                        "End them, or raise the time a sync waits for them. The streaming job tries again."
                        if streaming
                        else "End them and run the full sync again, or raise the time a full sync waits for them. "
                        "Streaming continues from the last completed full sync meanwhile."
                    )
                )
                raise StreamingSetupError(msg)
            due = (
                SLOT_WAIT_NOTICE_SECONDS
                if noticed is None
                else SLOT_WAIT_REPEAT_SECONDS
            )
            if waited - (noticed or 0) >= due:
                noticed = waited
                blockers = await self._slot_blockers(connection.backend_pid)
                self._logger.warning(
                    f"Replication slot '{name}' has been waiting {int(waited)} seconds for transactions that were writing when it was requested"
                    f"{f': {blockers}' if blockers else ''}. The {sync} reads nothing until they end and fails after {timeout} seconds."
                )

    async def create_slot(self, name, streaming=False):
        """Creates the slot and returns an open replication connection, the consistent point of the slot,
        the name of a snapshot of the database at that point, and the cluster and timeline the point is on.

        The snapshot can be imported until the connection is closed. `streaming` says that a streaming job
        asks, which words what is logged while the slot waits.
        """
        await self.drop_slot(name)
        self._logger.info(f"Creating replication slot '{name}'")
        try:
            connection = await self._client.replication_connection()
        except ReplicationServerError as e:
            if e.sqlstate == TOO_MANY_CONNECTIONS:
                msg = f"PostgreSQL refused a replication connection: {e}. Increase max_wal_senders."
                raise StreamingSetupError(msg) from e
            raise
        creation = None
        try:
            # After the slot is created the connection must not run another command, which would end the snapshot.
            system, timeline = await self._identify(connection)
            # The connection is idle in a transaction for as long as the full sync reads.
            await connection.query("SET idle_in_transaction_session_timeout = 0")
            creation = asyncio.ensure_future(
                connection.query(
                    f"CREATE_REPLICATION_SLOT {quote_identifier(name)} LOGICAL pgoutput"
                )
            )
            rows = await self._wait_for_slot(connection, name, creation, streaming)
        except ReplicationServerError as e:
            connection.close()
            if e.sqlstate == CONFIGURATION_LIMIT_EXCEEDED:
                msg = f"PostgreSQL can't create replication slot '{name}': {e}. Increase max_replication_slots or drop a slot that is no longer used."
                raise StreamingSetupError(msg) from e
            raise
        except BaseException:
            if creation is not None:
                creation.cancel()
            connection.close()
            raise
        return (
            connection,
            parse_lsn(rows[0]["consistent_point"]),
            rows[0]["snapshot_name"],
            system,
            timeline,
        )

    async def end_reader(self, name, only_pid=None):
        """Ends the backend that reads the slot, or only the backend `only_pid` if that is the one.

        Only a job of this connector reads the slot, and one that still does was replaced: its worker
        hangs or lost its connection without the server noticing.
        """
        slot = await self.slot(name)
        pid = slot.get("active_pid") if slot else None
        if not pid or (only_pid is not None and int(pid) != only_pid):
            return
        self._logger.warning(
            f"Replication slot '{name}' is still read by backend {pid}, terminating it"
        )
        deadline = time.monotonic() + SLOT_RELEASE_TIMEOUT
        asked = None
        while time.monotonic() < deadline:
            # A backend whose client does not read blocks while it sends its last message. Asked again, it ends without it.
            if asked is None or time.monotonic() - asked >= SLOT_TERMINATE_AGAIN:
                await self._terminate_reader(name, pid)
                asked = time.monotonic()
            slot = await self.slot(name)
            if slot is None or slot.get("active_pid") != pid:
                break
            await asyncio.sleep(0.2)

    async def _terminate_reader(self, name, pid):
        try:
            await self._rows(self._client.queries.terminate_backend(pid=int(pid)))
        except ProgrammingError as e:
            if sqlstate(e) != INSUFFICIENT_PRIVILEGE:
                raise
            msg = (
                f"Replication slot '{name}' is read by backend {pid} of another user, which user '{self._client.user}' may not end. "
                f"End it as an administrator: SELECT pg_terminate_backend({pid})"
            )
            raise StreamingSetupError(msg) from e

    async def drop_slot(self, name):
        """Drops the slot if it exists. Raises `SlotInUseError` while a backend reads it."""
        slot = await self.slot(name)
        if slot is None:
            return False
        # Whoever reads the slot may be a job that still streams from it, so its backend is not ended here.
        if slot.get("active_pid"):
            raise SlotInUseError(self._in_use(name, slot["active_pid"]))

        try:
            await self._rows(self._client.queries.drop_replication_slot(name=name))
        except ProgrammingError as e:
            if sqlstate(e) == OBJECT_IN_USE:
                raise SlotInUseError(self._in_use(name, "that connected since")) from e
            if sqlstate(e) != UNDEFINED_OBJECT:
                raise
            return False
        self._logger.info(f"Dropped replication slot '{name}'")
        return True

    def _in_use(self, name, pid):
        return (
            f"Replication slot '{name}' is read by backend {pid} and is not dropped while it is: a job of the connector may still stream from it. "
            "It is dropped once nothing reads it. If the backend is a leftover, end it as an administrator with pg_terminate_backend."
        )

    async def release(self):
        """Drops the slots and the publication, if they exist. Raises `SlotInUseError` and keeps the publication while a slot is read."""
        if self.name is None:
            return
        in_use = None
        for name in self.slots:
            try:
                await self.drop_slot(name)
            except SlotInUseError as e:
                in_use = e
        if in_use is not None:
            raise in_use
        if await self._rows(self._client.queries.publication(name=self.name)):
            try:
                await self._client.execute(
                    f"DROP PUBLICATION IF EXISTS {quote_identifier(self.name)}"
                )
                self._logger.info(f"Dropped publication '{self.name}'")
            except DBAPIError as e:
                if sqlstate(e) not in (INSUFFICIENT_PRIVILEGE, READ_ONLY_TRANSACTION):
                    raise
                self._logger.warning(
                    f"Publication '{self.name}' is no longer used and user '{self._client.user}' can't drop it here. "
                    f"Run as its owner, on the primary: DROP PUBLICATION {quote_identifier(self.name)}"
                )


class SlotWatch:
    """Watches the replication slot of a full sync while the sync reads.

    Nothing reads the slot until the full sync completed, so it keeps every byte of WAL the server
    writes meanwhile. A slot PostgreSQL invalidates for that can't hand over to streaming.
    """

    def __init__(self, replication, slot, logger_):
        self._replication = replication
        self._slot = slot
        self._logger = logger_
        self._started = self._checked = time.monotonic()
        # Where the WAL of the server ended and when, to tell how fast it grows.
        self._wal = None
        self._state = None
        self._estimated_rows = None
        self.rows = 0

    def due(self):
        return time.monotonic() - self._checked >= SLOT_CHECK_SECONDS

    def issues(self):
        return [] if self._state is None else [SLOT_AT_RISK]

    async def _wal_rate(self):
        """Bytes of WAL the server wrote per second since the last call, `None` at the first one."""
        end = await self._replication.wal_end()
        now = time.monotonic()
        previous, self._wal = self._wal, (end, now)
        if end is None or previous is None or previous[0] is None:
            return None
        return max(end - previous[0], 0) / max(now - previous[1], 0.001)

    async def estimate(self, tables):
        """Says at the start whether the slot can outlast the read. The full sync runs whatever the answer."""
        try:
            await self._estimate(tables)
        except Exception as e:
            self._logger.debug(
                f"Could not estimate whether replication slot '{self._slot}' outlasts the full sync: {e}"
            )

    async def _estimate(self, tables):
        replication = self._replication
        rows, size = await replication.table_sizes(set(tables))
        limit = await replication.slot_wal_limit()
        await self._wal_rate()
        await asyncio.sleep(WAL_RATE_SAMPLE_SECONDS)
        rate = await self._wal_rate()
        if rate is None:
            return
        self._estimated_rows = rows
        read_seconds = rows / ASSUMED_ROWS_PER_SECOND
        read = (
            f"{len(tables)} tables with about {rows} rows ({size_text(size)}), about {duration_text(read_seconds)} "
            f"at the assumed {ASSUMED_ROWS_PER_SECOND} rows a second"
        )
        if limit is None:
            self._logger.info(
                f"max_slot_wal_keep_size is not limited, so replication slot '{self._slot}' can't be lost while the full sync reads {read}. "
                f"The slot keeps all WAL the server writes until streaming starts: about {size_text(rate * read_seconds)} "
                f"at the current {size_text(rate)} a second, which the disk of the server has to hold."
            )
            return
        if rate * read_seconds <= limit:
            self._logger.info(
                f"The full sync reads {read}. The server writes {size_text(rate)} of WAL a second and keeps "
                f"max_slot_wal_keep_size = {size_text(limit)} for replication slot '{self._slot}'"
                f"{f', enough for about {duration_text(limit / rate)}' if rate else ''}."
            )
            return
        self._logger.warning(
            f"The handover of this full sync to streaming is at risk. It reads {read}. "
            f"The server writes {size_text(rate)} of WAL a second and keeps max_slot_wal_keep_size = {size_text(limit)} "
            f"for replication slot '{self._slot}', which is used up after about {duration_text(limit / rate)}. "
            "PostgreSQL then invalidates the slot and the full sync stops. "
            "Raise max_slot_wal_keep_size for the time of this full sync, or reduce the other write load on the server."
        )

    async def check(self):
        """Raises `StreamingSetupError` once the slot is lost, and warns when it is about to be."""
        self._checked = time.monotonic()
        replication = self._replication
        slot = await replication.slot(self._slot)
        elapsed = time.monotonic() - self._started
        read = f"{self.rows} rows in {duration_text(elapsed)}"
        if slot is None:
            msg = (
                f"Replication slot '{self._slot}' was dropped while the full sync read the tables it starts from, "
                f"so streaming can't continue from this full sync. It stops after {read}. Run the full sync again."
            )
            raise StreamingSetupError(msg)
        limit = await replication.slot_wal_limit()
        keeps = "not limited" if limit is None else size_text(limit)
        reason = invalidation(slot)
        if reason is not None:
            fix = (
                "Fix that and run the full sync again."
                if slot.get("conflicting")
                else (
                    f"The server wrote more WAL since the full sync started than max_slot_wal_keep_size, which is {keeps}, lets a slot keep. "
                    "Raise max_slot_wal_keep_size for the time of the first full sync "
                    "(ALTER SYSTEM SET max_slot_wal_keep_size = '<size>'; SELECT pg_reload_conf();) "
                    "or reduce the other write load on the server, then run the full sync again."
                )
            )
            msg = (
                f"Replication slot '{self._slot}' was invalidated ({reason}) while the full sync read the tables it starts from: "
                f"PostgreSQL no longer has the changes made since, so streaming can't continue from this full sync. "
                f"It stops after {read}. {fix}"
            )
            raise StreamingSetupError(msg)

        rate = await self._wal_rate()
        safe = slot.get("safe_wal_size")
        state = warning = None
        if slot.get("wal_status") == "unreserved":
            state = "unreserved"
            warning = (
                f"Replication slot '{self._slot}' of this full sync is more than max_slot_wal_keep_size ({keeps}) behind: "
                "PostgreSQL invalidates it at its next checkpoint and the full sync then stops. Raise max_slot_wal_keep_size now to keep it."
            )
        elif safe is not None and rate:
            left = max(int(safe), 0) / rate
            remaining = None
            if self._estimated_rows and self.rows and elapsed > 0:
                remaining = max(self._estimated_rows - self.rows, 0) / (
                    self.rows / elapsed
                )
            if left < max(remaining or 0, SLOT_RISK_SECONDS):
                state = "at risk"
                warning = (
                    f"Replication slot '{self._slot}' of this full sync has {size_text(max(int(safe), 0))} of WAL left before PostgreSQL invalidates it. "
                    f"The server writes {size_text(rate)} a second, so that is about {duration_text(left)}. The full sync read {read}"
                    f"{'' if remaining is None else f' and needs about {duration_text(remaining)} more'}. "
                    f"Raise max_slot_wal_keep_size, which is {keeps}, or reduce the other write load on the server: the full sync stops when the slot is lost."
                )
        if state != self._state:
            if warning is not None:
                self._logger.warning(warning)
            else:
                self._logger.info(
                    f"Replication slot '{self._slot}' of this full sync is no longer at risk"
                )
            self._state = state


class ChangeStream:
    """Reads the changes of the streamed tables from the replication slot of a connector.

    Changes are reduced to the primary keys of the rows they touched. Whoever iterates
    over `events` reads those rows and reports through `acknowledge` how far their
    documents are stored, which is as far as the slot is allowed to advance.
    """

    def __init__(
        self,
        replication,
        client,
        tables,
        slot,
        start_lsn,
        retry_count,
        logger_,
        batch_size=KEY_BATCH_SIZE,
        network_timeout=DEFAULT_NETWORK_TIMEOUT,
    ):
        self._replication = replication
        self._slot = self.slot = slot
        self._client = client
        self._tables = {table.oid: table for table in tables}
        self._names = {table.name: table for table in tables}
        self.streams = [table.stream for table in tables]
        self._batch_size = batch_size
        self._retry_count = retry_count
        self._logger = logger_
        self._position = start_lsn
        self._received = start_lsn
        self._flushed = start_lsn
        self._connection = None
        self._status_task = None
        self._network_timeout = network_timeout
        self._silence_limit = network_timeout
        self._opened = False
        self._backend_pid = None
        # Whoever reads rows between the changes sets it, and gets an `Idle` whenever the server has nothing to deliver.
        self.idle_events = False
        # Where the WAL sender was when the server had more WAL: (lsn, monotonic time, clock of the server, warned).
        self._behind = None
        state = tables[0].state
        self._system = state.get("system")
        # The timeline the positions are on. It changes when the server was promoted after them.
        self.timeline = state.get("timeline")

    def acknowledge(self, lsn):
        """Everything before `lsn` is stored and will not be asked for again."""
        if lsn > self._flushed:
            self._flushed = lsn
            self._send_status()

    def _send_status(self, reply=False):
        connection = self._connection
        if connection is None:
            return
        try:
            connection.send_status(
                max(self._received, self._flushed), self._flushed, reply
            )
        except Exception as e:
            self._logger.debug(f"Could not send a standby status update: {e}")

    async def _report_status(self):
        # The server ends a connection that does not report for wal_sender_timeout, also while Elasticsearch is slow and nothing is read.
        while True:
            await asyncio.sleep(STATUS_INTERVAL)
            # The keepalive the server answers with has its clock, which tells how far behind the stream is.
            self._send_status(reply=True)

    async def _open(self):
        await self._replication.check_slot(self._slot, self._position, self.streams)
        # A job that starts owns the stream, so whoever still reads the slot is a worker that was replaced.
        # Later only the connection this job lost can be in the way: a replaced worker that wakes up must not end its successor.
        if not self._opened:
            await self._replication.end_reader(self._slot)
        elif self._backend_pid is not None:
            await self._replication.end_reader(self._slot, self._backend_pid)
        self._opened = True
        if self._network_timeout:
            # The server answers a status update at least this often, also while it decodes a large transaction.
            self._silence_limit = max(
                self._network_timeout, await self._replication.wal_sender_timeout()
            )
        connection = await self._client.replication_connection()
        try:
            problem, self.timeline = await self._replication.timeline_problem(
                connection, self._slot, self._system, self.timeline, self._position
            )
            if problem is not None:
                raise StreamingResyncRequired(self.streams, problem)
            await connection.start_replication(
                self._slot, self._position, self._replication.name
            )
        except BaseException:
            connection.close()
            raise
        for table in self._tables.values():
            table.key_index = None
        self._connection = connection
        self._backend_pid = connection.backend_pid
        self._status_task = asyncio.create_task(self._report_status())

    def close(self):
        if self._status_task is not None:
            self._status_task.cancel()
            self._status_task = None
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def _retryable(self, error):
        if isinstance(error, ReplicationServerError):
            state = error.sqlstate or ""
            return state.startswith(RETRYABLE_SQLSTATE_CLASSES) or state in (
                OBJECT_IN_USE,
                RECOVERY_CONFLICT,
            )
        if isinstance(error, DBAPIError):
            return not isinstance(error, ProgrammingError)
        return isinstance(error, (OSError, EOFError))

    async def events(self):
        """Yields `KeyBatch`, `Truncated` and `Position` events until it is closed.

        After a `Position` the stream continues from there when the connection is lost.
        """
        failures = 0
        try:
            while True:
                try:
                    await self._open()
                    async for event in self._read():
                        if isinstance(event, Position):
                            failures = 0
                        yield event
                except Exception as e:
                    self.close()
                    if (
                        isinstance(e, ReplicationServerError)
                        and e.sqlstate == UNDEFINED_OBJECT
                    ):
                        # The slot was checked, so what the server misses is the publication.
                        raise StreamingResyncRequired(
                            self.streams, f"PostgreSQL can't publish the changes: {e}"
                        ) from e
                    failures += 1
                    if not self._retryable(e) or failures > self._retry_count:
                        raise
                    delay = min(
                        RETRY_INTERVAL * 2 ** (failures - 1), MAX_RETRY_INTERVAL
                    )
                    self._logger.warning(
                        f"Lost the replication connection ({e}), continuing from {format_lsn(self._position)} in {delay} seconds"
                    )
                    await asyncio.sleep(delay)
        finally:
            self.close()

    async def _sender_waits(self, keepalive):
        """Whether the WAL sender stays where it is although the server has WAL after it.

        A sender that waits, for example for the standbys of synchronized_standby_slots, answers with
        keepalives like one that sent everything.
        """
        try:
            wal_end = await self._replication.wal_end()
        except (DBAPIError, OSError) as e:
            self._logger.debug(f"Could not read the end of the WAL: {e}")
            return False
        if wal_end is None or wal_end <= keepalive.wal_end:
            self._behind = None
            return False
        if self._behind is None or self._behind[0] != keepalive.wal_end:
            self._behind = (
                keepalive.wal_end,
                time.monotonic(),
                keepalive.server_time,
                False,
            )
            return False
        lsn, since, _, warned = self._behind
        waited = time.monotonic() - since
        if waited < SENDER_STALL_SECONDS:
            return False
        if not warned:
            self._behind = (*self._behind[:3], True)
            standby_slots = await self._replication.standby_slots()
            reason = (
                f" synchronized_standby_slots is '{standby_slots}': a failover slot gets no change before these slots have it. "
                "Check that each of them exists on this server and that its standby is connected."
                if standby_slots
                else ""
            )
            self._logger.warning(
                f"PostgreSQL has sent nothing after {format_lsn(lsn)} for {int(waited)} seconds although its WAL reaches {format_lsn(wal_end)}: "
                f"the stream is behind and waits for the server.{reason}"
            )
        return True

    def _drain(self, pending):
        batches = [
            KeyBatch(self._tables[oid], list(keys)) for oid, keys in pending.items()
        ]
        pending.clear()
        return batches

    async def _read(self):
        connection = self._connection
        pending = {}
        changes = 0
        in_transaction = False
        received = self._position
        source_time = None
        caught_up = False
        last_position = time.monotonic()
        silent = 0.0
        # How long the reader was away after the last `Idle`, when the connection was not listened to.
        away = 0.0

        while True:
            waiting = changes or received > self._position
            wait = FLUSH_DELAY if waiting else IDLE_POSITION_SECONDS
            if self.idle_events:
                wait = min(wait, SNAPSHOT_POLL_SECONDS)
            message = await connection.receive(wait)  # pyright: ignore

            if message is None:
                silent += wait + away
                away = 0.0
                if self._silence_limit and silent >= self._silence_limit:
                    # The server answers the status updates, so a connection without any message was dropped without a word.
                    msg = f"PostgreSQL sent nothing for {int(silent)} seconds"
                    raise ConnectionError(msg)
                for batch in self._drain(pending):
                    yield batch
                changes = 0
                if not in_transaction and (
                    received > self._position
                    or time.monotonic() - last_position >= IDLE_POSITION_SECONDS
                ):
                    self._position = received
                    last_position = time.monotonic()
                    yield Position(received, source_time, caught_up)
                if self.idle_events:
                    left = time.monotonic()
                    yield Idle()
                    away = time.monotonic() - left
                continue

            silent = 0.0
            away = 0.0
            self._received = max(self._received, message.wal_end)
            if isinstance(message, Keepalive):
                # Nothing that commits before the end of the WAL the server has read is still to come.
                if not in_transaction:
                    received = max(received, message.wal_end)
                    if await self._sender_waits(message):
                        # The lag counts from when the sender was first seen behind.
                        seen = self._behind[2]  # pyright: ignore[reportOptionalSubscript]
                        if seen is not None and (
                            source_time is None or source_time > seen
                        ):
                            source_time = seen
                        caught_up = False
                    else:
                        source_time = message.server_time
                        caught_up = True
                if message.reply_requested:
                    self._send_status()
                continue

            caught_up = False
            change = pgoutput.decode(message.data)
            if isinstance(change, (pgoutput.Insert, pgoutput.Update, pgoutput.Delete)):
                table = self._tables.get(change.relation)
                if table is None:
                    continue
                keys = pending.setdefault(table.oid, {})
                for key in self._keys(table, change):
                    keys[key] = None
                changes += 1
                if changes >= self._batch_size:
                    for batch in self._drain(pending):
                        yield batch
                    changes = 0
            elif isinstance(change, pgoutput.Begin):
                in_transaction = True
            elif isinstance(change, pgoutput.Commit):
                in_transaction = False
                received = max(received, change.end_lsn)
                source_time = change.timestamp
                if time.monotonic() - last_position >= BUSY_POSITION_SECONDS:
                    for batch in self._drain(pending):
                        yield batch
                    changes = 0
                    self._position = received
                    last_position = time.monotonic()
                    yield Position(received, source_time)
            elif isinstance(change, pgoutput.Relation):
                await self._relation(change)
            elif isinstance(change, pgoutput.Truncate):
                truncated = [
                    self._tables[oid] for oid in change.relations if oid in self._tables
                ]
                if truncated:
                    for batch in self._drain(pending):
                        yield batch
                    changes = 0
                    for table in truncated:
                        yield Truncated(table)

    def _keys(self, table, change):
        def key(values, fallback=None):
            result = []
            for index in table.key_index:
                value = values[index]
                if value is pgoutput.UNCHANGED and fallback is not None:
                    value = fallback[index]
                if value is None or value is pgoutput.UNCHANGED:
                    return None
                result.append(value.decode())
            return tuple(result)

        if isinstance(change, pgoutput.Insert):
            keys = [key(change.new)]
        elif isinstance(change, pgoutput.Delete):
            keys = [key(change.old)]
        else:
            keys = [key(change.new, change.old)]
            if change.old is not None:
                keys.append(key(change.old))
        if None in keys:
            msg = f"A change of table '{table.name}' does not contain the primary key of its row. Check the REPLICA IDENTITY of the table."
            raise StreamingSetupError(msg)
        return keys

    async def _relation(self, relation):
        """PostgreSQL describes a table before its first change and after every change of its definition."""
        schema = self._client.schema
        table = self._tables.get(relation.oid)
        if table is None:
            replaced = self._names.get(relation.name)
            if replaced is not None and relation.schema == schema:
                raise StreamingResyncRequired(
                    replaced.stream, "the table was dropped and created again"
                )
            partitions = await self._replication.published_as_root(
                relation.oid, self._tables.values()
            )
            if partitions:
                name = self._replication.name
                msg = (
                    f"Publication '{name}' publishes the changes of {', '.join(partitions)} as changes of the partitioned table "
                    f"'{relation.schema}.{relation.name}', which is not a stream. Run: ALTER PUBLICATION {quote_identifier(name)} SET (publish_via_partition_root = false)"
                )
                raise StreamingSetupError(msg)
            return
        if (relation.schema, relation.name) != (schema, table.name):
            raise StreamingResyncRequired(
                table.stream,
                f"the table was renamed to '{relation.schema}.{relation.name}'",
            )

        self._client.forget_columns(table.name)
        identity = (await self._replication.table_identities(table.oid)).get(table.name)
        if identity is None or identity.oid != table.oid:
            raise StreamingResyncRequired(
                table.stream, "the table was dropped or renamed"
            )
        key = primary_key(await self._client.table_columns(table.name))
        changed = key_change(
            table_state(table.oid, key), table_state(table.oid, table.key)
        )
        key_names = [column.name for column in table.key]
        if changed is None and not set(key_names) <= set(relation.columns):
            changed = PRIMARY_KEY_CHANGED
        if changed is not None:
            raise StreamingResyncRequired(table.stream, changed)
        problem = identity.problem(schema)
        if problem is not None:
            raise StreamingSetupError(problem)
        table.key_index = [relation.columns.index(name) for name in key_names]
