#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Decodes the messages of the `pgoutput` logical decoding plugin, protocol version 1."""

import struct
from dataclasses import dataclass, field

REPLICA_IDENTITY_DEFAULT = "d"
REPLICA_IDENTITY_NOTHING = "n"
REPLICA_IDENTITY_FULL = "f"
REPLICA_IDENTITY_INDEX = "i"

# Seconds between the Unix epoch and 2000-01-01, the epoch of PostgreSQL timestamps.
POSTGRES_EPOCH = 946684800


class Unchanged:
    """The value of a TOAST column that an update did not change and PostgreSQL did not send."""

    def __repr__(self):
        return "UNCHANGED"


UNCHANGED = Unchanged()


@dataclass(frozen=True)
class Begin:
    final_lsn: int
    xid: int


@dataclass(frozen=True)
class Commit:
    commit_lsn: int
    end_lsn: int
    # Commit time in seconds since the Unix epoch.
    timestamp: float | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Relation:
    oid: int
    schema: str
    name: str
    replica_identity: str
    columns: tuple


@dataclass(frozen=True)
class Insert:
    relation: int
    new: tuple


@dataclass(frozen=True)
class Update:
    relation: int
    old: tuple | None
    new: tuple


@dataclass(frozen=True)
class Delete:
    relation: int
    old: tuple


@dataclass(frozen=True)
class Truncate:
    relations: tuple


class PgOutputError(Exception):
    pass


def _cstring(data, offset):
    end = data.index(b"\x00", offset)
    return data[offset:end].decode(), end + 1


def _tuple(data, offset):
    """Column values as text, `None` for NULL and `UNCHANGED` for a TOAST value that was not sent."""
    (count,) = struct.unpack_from("!H", data, offset)
    offset += 2
    values = []
    for _ in range(count):
        kind = data[offset : offset + 1]
        offset += 1
        if kind == b"n":
            values.append(None)
        elif kind == b"u":
            values.append(UNCHANGED)
        elif kind == b"t":
            (length,) = struct.unpack_from("!I", data, offset)
            offset += 4
            values.append(data[offset : offset + length])
            offset += length
        else:
            msg = f"Unsupported column value format {kind!r} in a pgoutput tuple."
            raise PgOutputError(msg)
    return tuple(values), offset


def decode(data):
    """Returns the message in `data`, or `None` for a message type that carries no change."""
    kind = data[:1]
    if kind == b"I":
        (relation,) = struct.unpack_from("!I", data, 1)
        new, _ = _tuple(data, 6)
        return Insert(relation, new)
    if kind == b"U":
        (relation,) = struct.unpack_from("!I", data, 1)
        offset = 5
        old = None
        if data[offset : offset + 1] in (b"K", b"O"):
            old, offset = _tuple(data, offset + 1)
        new, _ = _tuple(data, offset + 1)
        return Update(relation, old, new)
    if kind == b"D":
        (relation,) = struct.unpack_from("!I", data, 1)
        old, _ = _tuple(data, 6)
        return Delete(relation, old)
    if kind == b"B":
        final_lsn, _, xid = struct.unpack_from("!QqI", data, 1)
        return Begin(final_lsn, xid)
    if kind == b"C":
        commit_lsn, end_lsn, timestamp = struct.unpack_from("!QQq", data, 2)
        return Commit(commit_lsn, end_lsn, timestamp / 1_000_000 + POSTGRES_EPOCH)
    if kind == b"R":
        (oid,) = struct.unpack_from("!I", data, 1)
        schema, offset = _cstring(data, 5)
        name, offset = _cstring(data, offset)
        replica_identity, count = struct.unpack_from("!cH", data, offset)
        offset += 3
        columns = []
        for _ in range(count):
            # Flags, name, type oid and type modifier of the column.
            column, offset = _cstring(data, offset + 1)
            offset += 8
            columns.append(column)
        return Relation(
            oid,
            schema or "pg_catalog",
            name,
            replica_identity.decode(),
            tuple(columns),
        )
    if kind == b"T":
        (count,) = struct.unpack_from("!I", data, 1)
        return Truncate(struct.unpack_from(f"!{count}I", data, 6))
    return None
