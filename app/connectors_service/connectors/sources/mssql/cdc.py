#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Positions and capture instances of SQL Server change data capture.

See docs/cdc/mssql.md for the design.
"""

from dataclasses import dataclass

LSN_BYTES = 10
CDC_STATE_KEY = "cdc"

OPERATION_DELETE = 1
OPERATION_INSERT = 2
OPERATION_UPDATE_OLD = 3
OPERATION_UPDATE_NEW = 4


class CdcSetupError(Exception):
    """The database, a table or the user is not set up for change data capture."""


class InvalidCdcPositionError(Exception):
    pass


def lsn_text(lsn):
    return f"0x{lsn.hex().upper()}"


def parse_lsn(text):
    try:
        if not text.startswith("0x"):
            raise ValueError
        lsn = bytes.fromhex(text[2:])
    except (AttributeError, ValueError) as e:
        msg = f"'{text}' is not a log sequence number."
        raise InvalidCdcPositionError(msg) from e
    if len(lsn) != LSN_BYTES:
        msg = f"'{text}' is not a log sequence number."
        raise InvalidCdcPositionError(msg)
    return lsn


def increment_lsn(lsn):
    return (int.from_bytes(lsn, "big") + 1).to_bytes(LSN_BYTES, "big")


def decrement_lsn(lsn):
    return max(int.from_bytes(lsn, "big") - 1, 0).to_bytes(LSN_BYTES, "big")


@dataclass(frozen=True)
class ChangeRow:
    """The key of a row in a change table after its commit LSN, which is the order the changes of a transaction were made in."""

    command_id: int
    seqval: bytes
    operation: int


@dataclass(frozen=True)
class Position:
    """Every change up to and including `lsn` was read, or with `row` the changes of transaction `lsn` up to that row."""

    lsn: bytes
    row: ChangeRow | None = None

    @property
    def next_lsn(self):
        """The lowest commit LSN that still has unread changes."""
        return self.lsn if self.row is not None else increment_lsn(self.lsn)

    def to_state(self):
        state = {"lsn": lsn_text(self.lsn)}
        if self.row is not None:
            state |= {
                "command_id": self.row.command_id,
                "seqval": lsn_text(self.row.seqval),
                "operation": self.row.operation,
            }
        return state

    @classmethod
    def from_state(cls, state):
        if not isinstance(state, dict) or "lsn" not in state:
            msg = f"{state} is not a change data capture position."
            raise InvalidCdcPositionError(msg)
        lsn = parse_lsn(state["lsn"])
        if "command_id" not in state:
            return cls(lsn)
        try:
            row = ChangeRow(
                int(state["command_id"]),
                parse_lsn(state["seqval"]),
                int(state["operation"]),
            )
        except (KeyError, TypeError, ValueError) as e:
            msg = f"{state} is not a change data capture position."
            raise InvalidCdcPositionError(msg) from e
        return cls(lsn, row)


@dataclass(frozen=True)
class CaptureInstance:
    name: str
    # Changes below this LSN are not in the change table: it is the LSN the instance was created at, moved up by every cleanup.
    start_lsn: bytes
    # Changes when the columns of the source table change.
    table_modified: object = None


def table_instances(instances_by_table, table):
    """The capture instances of a table, whose configured name can differ in case from its name in the catalog."""
    if table in instances_by_table:
        return instances_by_table[table]
    matches = [
        instances
        for name, instances in instances_by_table.items()
        if name.lower() == table.lower()
    ]
    return matches[0] if len(matches) == 1 else []


def instance_to_read(instances, position):
    """Picks the capture instance that has the changes after `position`.

    A table has a second, newer instance after a schema change. The older one is
    read until the position reaches the start of the newer one.

    Args:
        instances: The capture instances of the table in the order they were created.

    Returns:
        tuple: The instance, and the highest LSN to read from it or `None` when there is no limit.
        `(None, None)` when the changes after `position` are in no instance anymore.
    """
    for index in reversed(range(len(instances))):
        if instances[index].start_lsn <= position.next_lsn:
            newer = instances[index + 1 :]
            limit = decrement_lsn(newer[0].start_lsn) if newer else None
            return instances[index], limit
    return None, None
