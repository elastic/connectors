#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Reads the row-based binary log of a MySQL server as row changes.

`BinlogReader` runs the blocking replication client in a thread and hands its output to
the event loop through a bounded buffer. `BinlogTranslator` turns binlog events into
`RowChanges` and `Commit`s. The values of a row are the values a `SELECT` through
aiomysql returns for it, so a streaming sync builds the documents of a full sync.
"""

import asyncio
import base64
import calendar
import concurrent.futures
import json
import logging
import math
import random
import re
import socket
import struct
import threading
import time
from bisect import bisect_right
from collections import deque
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from decimal import Decimal
from functools import partial

import pymysql
from pymysqlreplication import BinLogStreamReader
from pymysqlreplication.constants import FIELD_TYPE, NONE_SOURCE
from pymysqlreplication.event import (
    GtidEvent,
    HeartbeatLogEvent,
    NotImplementedEvent,
    QueryEvent,
    RotateEvent,
    XAPrepareEvent,
    XidEvent,
)
from pymysqlreplication.gtid import Gtid, GtidSet
from pymysqlreplication.row_event import (
    DeleteRowsEvent,
    PartialUpdateRowsEvent,
    TableMapEvent,
    UpdateRowsEvent,
    WriteRowsEvent,
)
from pymysqlreplication.util.bytes import decode_decimal

from connectors.sources.mysql.queries import MySQLQueries

GTID = "gtid"
FILE = "file"
POSITION = "pos"
SERVER_UUID = "server_uuid"
# Set on the file position a full sync stores: transactions just before it may not be in that sync.
SNAPSHOT = "snapshot"

INSERT = "insert"
UPDATE = "update"
DELETE = "delete"

MAX_BUFFERED_ROWS = 10_000
MAX_BUFFERED_BYTES = 32 * 1024 * 1024
# What the reader holds of transactions that did not commit yet, in changed rows and in bytes of their binlog events.
MAX_TRANSACTION_ROWS = 100_000
MAX_TRANSACTION_BYTES = 256 * 1024 * 1024
HEARTBEAT_SECONDS = 2
REPLICA_WARNING_SECONDS = 60
ER_PARSE_ERROR = 1064
ER_SPECIFIC_ACCESS_DENIED = 1227
READ_TIMEOUT_SECONDS = 60
CONNECT_TIMEOUT_SECONDS = 30
MAX_RECONNECTS = 5
RECONNECT_BACKOFF_SECONDS = 2
STOP_TIMEOUT_SECONDS = 10
REPORTED_HOSTNAME = "elastic-connectors"
# Server ids below this are left to the servers of the replication topology.
RANDOM_SERVER_ID_RANGE = (2_000_000_000, 4_294_967_294)

ER_MASTER_FATAL_ERROR_READING_BINLOG = 1236
ACCESS_DENIED_ERROR_CODES = (1045, 1227)
RETRYABLE_ERROR_CODES = frozenset(
    {1040, 1053, 1158, 1159, 1160, 1161, 1317, 1927, 2002, 2003, 2006, 2013}
)
PURGED_MESSAGES = (
    "purged",
    "could not find first log file name",
    "could not find next log",
    "position > file size",
)
DUPLICATE_SERVER_ID_MESSAGE = "same server_uuid/server_id"

ANONYMOUS_GTID_LOG_EVENT = 0x22
TRANSACTION_PAYLOAD_EVENT = 0x28
GTID_TAGGED_LOG_EVENT = 0x2A
FIRST_EVENT_POSITION = 4

logging.getLogger("pymysqlreplication").setLevel(logging.ERROR)

JSON_SMALL_OBJECT = 0x0
JSON_LARGE_OBJECT = 0x1
JSON_SMALL_ARRAY = 0x2
JSON_LARGE_ARRAY = 0x3
JSON_LITERAL = 0x4
JSON_INTEGERS = {0x5: "<h", 0x6: "<H", 0x7: "<i", 0x8: "<I", 0x9: "<q", 0xA: "<Q"}
JSON_DOUBLE = 0xB
JSON_STRING = 0xC
JSON_OPAQUE = 0xF
JSON_LITERALS = {0: "null", 1: "true", 2: "false"}
JSON_INLINED_TYPES = (JSON_LITERAL, 0x5, 0x6)
JSON_INLINED_LARGE_TYPES = (0x7, 0x8)
JSON_TEMPORAL_TYPES = (
    FIELD_TYPE.TIME,
    FIELD_TYPE.DATE,
    FIELD_TYPE.DATETIME,
    FIELD_TYPE.TIMESTAMP,
)
# MySQL prints the double of a JSON value without an exponent when its decimal point is within these positions of its first digit.
JSON_DOUBLE_MIN_FIXED_POINT = -14
JSON_DOUBLE_MAX_FIXED_POINT = 15
FLOAT_DIGITS = 6

MIN_TIMESTAMP = 1
MAX_TIMESTAMP = 2_147_483_647

BINARY_CHARSET = "binary"
BINLOG_TYPES = {
    "tinyint": (FIELD_TYPE.TINY,),
    "smallint": (FIELD_TYPE.SHORT,),
    "mediumint": (FIELD_TYPE.INT24,),
    "int": (FIELD_TYPE.LONG,),
    "bigint": (FIELD_TYPE.LONGLONG,),
    "float": (FIELD_TYPE.FLOAT,),
    "double": (FIELD_TYPE.DOUBLE,),
    "decimal": (FIELD_TYPE.NEWDECIMAL, FIELD_TYPE.DECIMAL),
    "year": (FIELD_TYPE.YEAR,),
    "date": (FIELD_TYPE.DATE, FIELD_TYPE.NEWDATE),
    "time": (FIELD_TYPE.TIME2, FIELD_TYPE.TIME),
    "datetime": (FIELD_TYPE.DATETIME2, FIELD_TYPE.DATETIME),
    "timestamp": (FIELD_TYPE.TIMESTAMP2, FIELD_TYPE.TIMESTAMP),
    "char": (FIELD_TYPE.STRING,),
    "binary": (FIELD_TYPE.STRING,),
    "varchar": (FIELD_TYPE.VARCHAR, FIELD_TYPE.VAR_STRING),
    "varbinary": (FIELD_TYPE.VARCHAR, FIELD_TYPE.VAR_STRING),
    "tinytext": (FIELD_TYPE.BLOB,),
    "text": (FIELD_TYPE.BLOB,),
    "mediumtext": (FIELD_TYPE.BLOB,),
    "longtext": (FIELD_TYPE.BLOB,),
    "tinyblob": (FIELD_TYPE.BLOB,),
    "blob": (FIELD_TYPE.BLOB,),
    "mediumblob": (FIELD_TYPE.BLOB,),
    "longblob": (FIELD_TYPE.BLOB,),
    "enum": (FIELD_TYPE.ENUM,),
    "set": (FIELD_TYPE.SET,),
    "bit": (FIELD_TYPE.BIT,),
    "json": (FIELD_TYPE.JSON,),
}
BINARY_DATA_TYPES = (
    "binary",
    "varbinary",
    "tinyblob",
    "blob",
    "mediumblob",
    "longblob",
)

DROPPED = "dropped"
DATABASE_DROPPED = "database dropped"
TRUNCATED = "truncated"
RENAMED = "renamed"
ALTERED = "altered"
STATEMENT = "statement"
DDL_KINDS = (
    (re.compile(r"DROP\s+(?:TEMPORARY\s+)?TABLE\b", re.IGNORECASE), DROPPED),
    (re.compile(r"DROP\s+(?:DATABASE|SCHEMA)\b", re.IGNORECASE), DATABASE_DROPPED),
    (re.compile(r"TRUNCATE\b", re.IGNORECASE), TRUNCATED),
    (re.compile(r"RENAME\s+TABLES?\b", re.IGNORECASE), RENAMED),
    (
        re.compile(
            r"(?:INSERT|UPDATE|DELETE|REPLACE|LOAD\s+DATA|LOAD\s+XML)\b", re.IGNORECASE
        ),
        STATEMENT,
    ),
)
ALTER_TABLE = re.compile(r"ALTER\s+TABLE\b", re.IGNORECASE)
ALTER_TABLE_RENAME = re.compile(r"\bRENAME\s+(?:TO\b|AS\b|`)", re.IGNORECASE)
TRANSACTION_CONTROL = re.compile(
    r"(?:BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE\s+SAVEPOINT|XA\s+\w+)\b",
    re.IGNORECASE,
)
XA_STATEMENT = re.compile(
    r"XA\s+(START|BEGIN|END|PREPARE|COMMIT|ROLLBACK)\s+(.*)", re.IGNORECASE | re.DOTALL
)
SAVEPOINT_STATEMENT = re.compile(r"SAVEPOINT\s+(.+)", re.IGNORECASE | re.DOTALL)
ROLLBACK_TO_SAVEPOINT = re.compile(
    r"ROLLBACK\s+(?:WORK\s+)?TO\s+(?:SAVEPOINT\s+)?(.+)", re.IGNORECASE | re.DOTALL
)
LEADING_COMMENTS = re.compile(r"\s*(?:/\*.*?\*/\s*)*", re.DOTALL)
STRING_LITERALS = re.compile(r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.|\"\")*\"")
IDENTIFIERS = re.compile(
    r"(?:(`(?:[^`]|``)+`|[\w$]+)\s*\.\s*)?(`(?:[^`]|``)+`|[\w$]+)", re.UNICODE
)
QUOTED_VALUES = re.compile(r"'((?:[^']|'')*)'")
TAGGED_GTID = re.compile(r":[A-Za-z_]")


def _savepoint_name(statement):
    # Names of savepoints do not depend on case.
    return statement.group(1).strip().strip("`;").strip().lower()


class BinlogError(Exception):
    """The binary log can't be read, for a reason a full sync does not fix."""


class BinlogResyncRequired(Exception):
    """Changes were lost for `table`, or for every table when it is `None`."""

    def __init__(self, reason, table=None):
        super().__init__(reason)
        self.reason = reason
        self.table = table


@dataclass(frozen=True)
class RowChange:
    operation: str
    before: dict | None
    after: dict | None


@dataclass(frozen=True)
class RowChanges:
    table: str
    primary_key: list
    rows: list
    timestamp: int
    # The size of the binlog event the rows came in.
    size: int = field(default=0, compare=False)


@dataclass(frozen=True)
class Commit:
    """Everything before it belongs to transactions that ended at or before `position`."""

    position: dict
    # When the server wrote the event that ended the transaction, in seconds since the epoch.
    timestamp: int | None = field(default=None, compare=False)


@dataclass
class Transaction:
    """The changes of a transaction that has not committed, in the order they were read."""

    xid: str | None = None
    # The file position a restart reads the transaction again from.
    start: dict | None = None
    gtid: str | None = None
    changes: list = field(default_factory=list)
    # The number of changes that were read before each savepoint, in the order they were set.
    savepoints: dict = field(default_factory=dict)
    rows: int = 0
    size: int = 0

    def add(self, changes):
        self.changes.append(changes)
        self.rows += len(changes.rows)
        self.size += changes.size

    def keep(self, changes):
        self.changes = changes
        self.rows = sum(len(change.rows) for change in changes)
        self.size = sum(change.size for change in changes)


@dataclass(frozen=True)
class SnapshotWindow:
    """The transactions before the file position of a full sync that the sync may not have seen.

    A transaction is in the binary log before other connections see it. `start` is far
    enough before `end`, the position of the full sync, to include every transaction that
    was in that state. The changes of a table up to its position in `barriers` are left to
    the full sync: the position is the end of a DDL statement, which waits for the
    transactions of its table, or of a change that can't be read. Changes before one that
    is not read would bring back old rows.
    """

    file: str
    start: int
    end: int
    barriers: dict


@dataclass(frozen=True)
class SchemaColumn:
    name: str
    data_type: str
    column_type: str
    charset: str | None
    primary: bool
    invisible: bool = False


@dataclass(frozen=True)
class TableSchema:
    # `None` for a column that is left out of the documents.
    names: list
    converters: list
    primary_key: list
    # The columns that complete a table map without column names.
    columns: list | None = None


def gtid_position(gtid_set):
    return {GTID: str(GtidSet(gtid_set.replace("\n", "")))}


def file_position(server_uuid, file, position, snapshot=False):
    state = {FILE: file, POSITION: int(position), SERVER_UUID: server_uuid}
    if snapshot:
        state[SNAPSHOT] = True
    return state


def is_gtid_position(position):
    return GTID in position


def has_tagged_gtids(gtid_set):
    return TAGGED_GTID.search(gtid_set or "") is not None


def binlog_file_number(file):
    return int(file.rpartition(".")[2])


def earliest_file_position(positions):
    return min(
        positions,
        key=lambda position: (
            binlog_file_number(position[FILE]),
            position[POSITION],
            not position.get(SNAPSHOT),
        ),
    )


def _json_double(value):
    if value == 0:
        return "-0.0" if math.copysign(1, value) < 0 else "0.0"

    _, digits, exponent = Decimal(repr(abs(value))).normalize().as_tuple()
    digits = "".join(str(digit) for digit in digits)
    count = len(digits)
    point = count + int(exponent)
    prefix = "-" if value < 0 else ""
    if JSON_DOUBLE_MIN_FIXED_POINT <= point and (
        point <= JSON_DOUBLE_MAX_FIXED_POINT or point < count
    ):
        if point <= 0:
            return f"{prefix}0.{'0' * -point}{digits}"
        if point < count:
            return f"{prefix}{digits[:point]}.{digits[point:]}"
        return f"{prefix}{digits}{'0' * (point - count)}.0"

    fraction = f".{digits[1:]}" if count > 1 else ""
    return f"{prefix}{digits[0]}{fraction}e{point - 1}"


def _json_string(value):
    return json.dumps(value.decode("utf-8", errors="replace"), ensure_ascii=False)


def _json_length(data, offset):
    """Reads the variable length before a string or opaque value, returns it with the offset of the value."""
    length = 0
    for index in range(5):
        byte = data[offset + index]
        length |= (byte & 0x7F) << (7 * index)
        if not byte & 0x80:
            return length, offset + index + 1
    msg = "Invalid length in a binary JSON value"
    raise ValueError(msg)


def _json_temporal(field_type, data):
    value = struct.unpack_from("<q", data)[0]
    sign = "-" if value < 0 else ""
    value = abs(value)
    whole, microseconds = value >> 24, value & 0xFFFFFF
    if field_type == FIELD_TYPE.TIME:
        return (
            f"{sign}{(whole >> 12) & 0x3FF:02d}:{(whole >> 6) & 0x3F:02d}:{whole & 0x3F:02d}"
            f".{microseconds:06d}"
        )
    days = whole >> 17
    months = days >> 5
    day = f"{months // 13:04d}-{months % 13:02d}-{days & 0x1F:02d}"
    if field_type == FIELD_TYPE.DATE:
        return day
    clock = whole & 0x1FFFF
    return (
        f"{day} {clock >> 12:02d}:{(clock >> 6) & 0x3F:02d}:{clock & 0x3F:02d}"
        f".{microseconds:06d}"
    )


def _json_opaque(data, offset):
    field_type = data[offset]
    length, start = _json_length(data, offset + 1)
    value = data[start : start + length]
    if field_type in (FIELD_TYPE.NEWDECIMAL, FIELD_TYPE.DECIMAL):
        return format(decode_decimal(value), "f")
    if field_type in JSON_TEMPORAL_TYPES:
        return f'"{_json_temporal(field_type, value)}"'
    return f'"base64:type{field_type}:{base64.b64encode(value).decode()}"'


def _json_container(json_type, data, start):
    large = json_type in (JSON_LARGE_OBJECT, JSON_LARGE_ARRAY)
    is_object = json_type in (JSON_SMALL_OBJECT, JSON_LARGE_OBJECT)
    size, number = (4, "<I") if large else (2, "<H")
    count = struct.unpack_from(number, data, start)[0]
    key_entries = start + 2 * size
    value_entries = key_entries + (count * (size + 2) if is_object else 0)
    members = []
    for index in range(count):
        entry = value_entries + index * (1 + size)
        member_type = data[entry]
        if member_type in JSON_INLINED_TYPES or (
            large and member_type in JSON_INLINED_LARGE_TYPES
        ):
            member = _json_value(member_type, data, entry + 1)
        else:
            offset = struct.unpack_from(number, data, entry + 1)[0]
            member = _json_value(member_type, data, start + offset)
        if is_object:
            key_entry = key_entries + index * (size + 2)
            key_start = start + struct.unpack_from(number, data, key_entry)[0]
            key_length = struct.unpack_from("<H", data, key_entry + size)[0]
            key = _json_string(data[key_start : key_start + key_length])
            member = f"{key}: {member}"
        members.append(member)
    if is_object:
        return "{" + ", ".join(members) + "}"
    return "[" + ", ".join(members) + "]"


def _json_value(json_type, data, offset) -> str:
    if json_type <= JSON_LARGE_ARRAY:
        return _json_container(json_type, data, offset)
    if json_type == JSON_LITERAL:
        return JSON_LITERALS[data[offset]]
    if json_type in JSON_INTEGERS:
        return str(struct.unpack_from(JSON_INTEGERS[json_type], data, offset)[0])
    if json_type == JSON_DOUBLE:
        return _json_double(struct.unpack_from("<d", data, offset)[0])
    if json_type == JSON_STRING:
        length, start = _json_length(data, offset)
        return _json_string(data[start : start + length])
    if json_type == JSON_OPAQUE:
        return _json_opaque(data, offset)
    msg = f"Unknown type {json_type} in a binary JSON value"
    raise ValueError(msg)


def json_text(data) -> str:
    """The text a SELECT returns for the binary JSON value of a row image."""
    if not data:
        return "null"
    return _json_value(data[0], data, 1)


def _zero(text, fsp):
    return f"{text}.{'0' * fsp}" if fsp else text


def _float(value, source):
    if value is None:
        return None
    return float(f"{value:.{FLOAT_DIGITS}g}")


def _year(value, source):
    return 0 if value == 1900 else value


def _bit(value, source):
    if value is None:
        return None
    return int(value, 2).to_bytes((len(value) + 7) // 8, "big")


def _set(value, source, values):
    if value is None:
        return "" if source == NONE_SOURCE.EMPTY_SET else None
    return ",".join(member for member in values if member in value)


def _json(value, source):
    if value is None:
        return None
    return json_text(_bytes(value, source))


def read_json_as_bytes(columns):
    """Makes the client hand over JSON values as they are in the row image, they are stored like a BLOB."""
    for column in columns:
        if column.type == FIELD_TYPE.JSON:
            column.type = FIELD_TYPE.BLOB
            column.character_set_name = BINARY_CHARSET


def _bytes(value, source):
    return b"" if value == "" else value


def _padded(value, source, length):
    if value is None:
        return None
    return _bytes(value, source).ljust(length, b"\x00")


def _date(value, source):
    if value is None and source == NONE_SOURCE.OUT_OF_DATE_RANGE:
        return "0000-00-00"
    return value


def _datetime(value, source, fsp):
    if value is None and source in (
        NONE_SOURCE.OUT_OF_DATETIME_RANGE,
        NONE_SOURCE.OUT_OF_DATETIME2_RANGE,
    ):
        return _zero("0000-00-00 00:00:00", fsp)
    return value


def _timestamp(value, source, fsp, time_zone):
    if value is None:
        return None
    seconds = calendar.timegm(value.timetuple())
    if seconds == 0:
        return _zero("0000-00-00 00:00:00", fsp)
    return value + timedelta(seconds=time_zone.offset(seconds))


def _time(value, source):
    if value is None or value >= timedelta(0):
        return value
    magnitude = -value
    if not magnitude.microseconds:
        return value
    # The client adds the fraction of a negative time to the seconds below it, which the server stores one higher.
    return -timedelta(
        days=magnitude.days,
        seconds=magnitude.seconds,
        microseconds=1_000_000 - magnitude.microseconds,
    )


def _is_binary(column):
    return BINARY_CHARSET in (
        getattr(column, "character_set_name", None),
        getattr(column, "collation_name", None),
    )


def converter(column, time_zone):
    """Returns what turns a decoded value of the column into the value a SELECT returns, if they differ."""
    column_type = column.type
    if column_type == FIELD_TYPE.FLOAT:
        return _float
    if column_type in (FIELD_TYPE.TIMESTAMP, FIELD_TYPE.TIMESTAMP2):
        return partial(_timestamp, fsp=getattr(column, "fsp", 0), time_zone=time_zone)
    if column_type in (FIELD_TYPE.DATETIME, FIELD_TYPE.DATETIME2):
        return partial(_datetime, fsp=getattr(column, "fsp", 0))
    if column_type in (FIELD_TYPE.DATE, FIELD_TYPE.NEWDATE):
        return _date
    if column_type == FIELD_TYPE.YEAR:
        return _year
    if column_type == FIELD_TYPE.TIME2:
        return _time
    if column_type == FIELD_TYPE.BIT:
        return _bit
    if column_type == FIELD_TYPE.SET:
        return partial(_set, values=column.set_values or [])
    if column_type == FIELD_TYPE.JSON:
        return _json
    if _is_binary(column):
        if column_type == FIELD_TYPE.STRING:
            return partial(_padded, length=column.max_length)
        if column_type in (
            FIELD_TYPE.VARCHAR,
            FIELD_TYPE.VAR_STRING,
            FIELD_TYPE.BLOB,
        ):
            return _bytes
    return None


def quoted_values(column_type):
    """The values of an `enum('a','b')` or `set('a','b')` column type."""
    return [value.replace("''", "'") for value in QUOTED_VALUES.findall(column_type)]


def complete_columns(table, columns, schema):
    """Gives the columns of a table map without names the names and types of the table as it is now.

    Raises `BinlogResyncRequired` when the table changed in a way that hides which column is which.
    """
    for column, known in zip(columns, schema, strict=False):
        expected = BINLOG_TYPES.get(known.data_type.lower())
        if expected is not None and column.type not in expected:
            msg = (
                f"the columns of table '{table}' changed after the change that is being read. "
                "Set binlog_row_metadata=FULL on the server so that every change carries its column names"
            )
            raise BinlogResyncRequired(msg, table)

        column.name = known.name
        column.unsigned = "unsigned" in known.column_type.lower()
        column.character_set_name = known.charset
        if known.data_type.lower() in BINARY_DATA_TYPES:
            column.character_set_name = BINARY_CHARSET
        if column.type == FIELD_TYPE.ENUM:
            column.enum_values = ["", *quoted_values(known.column_type)]
        elif column.type == FIELD_TYPE.SET:
            column.set_values = quoted_values(known.column_type)

    # These columns were dropped since, their values are read as bytes and left out.
    for column in columns[len(schema) :]:
        column.name = None
        column.character_set_name = BINARY_CHARSET


def _unquote(identifier):
    if identifier is None:
        return None
    if identifier.startswith("`"):
        return identifier[1:-1].replace("``", "`")
    return identifier


def statement_tables(query, default_schema):
    """The kind of a statement that changes rows without row events, and the `(schema, table)` names in it."""
    query = query[LEADING_COMMENTS.match(query).end() :]
    kind = next(
        (kind for pattern, kind in DDL_KINDS if pattern.match(query)),
        None,
    )
    if kind is None:
        if not ALTER_TABLE.match(query):
            return None, set()
        kind = RENAMED if ALTER_TABLE_RENAME.search(query) else ALTERED

    names = set()
    for schema, name in IDENTIFIERS.findall(STRING_LITERALS.sub("''", query)):
        names.add((_unquote(schema) or default_schema, _unquote(name)))
    return kind, names


class SessionTimeZone:
    """The offset of the session time zone of the server at a point in time.

    The server is asked, so that `SYSTEM` and named time zones follow the rules the server
    applies to the TIMESTAMP columns of a SELECT.
    """

    def __init__(self, local_time):
        """`local_time` returns the local times of a list of Unix times as naive datetimes."""
        self._local_time = local_time
        self._years = {}

    def offset(self, seconds):
        year = time.gmtime(seconds).tm_year
        transitions = self._years.get(year)
        if transitions is None:
            transitions = self._years[year] = self._transitions(year)
        starts = [start for start, _ in transitions]
        return transitions[max(bisect_right(starts, seconds) - 1, 0)][1]

    def _offsets(self, instants):
        return [
            int((local - datetime.utcfromtimestamp(instant)).total_seconds())
            for instant, local in zip(instants, self._local_time(instants), strict=True)
        ]

    def _transitions(self, year):
        instants = [
            min(
                max(calendar.timegm((year, month, 1, 0, 0, 0)), MIN_TIMESTAMP),
                MAX_TIMESTAMP,
            )
            for month in range(1, 13)
        ]
        instants.append(min(calendar.timegm((year + 1, 1, 1, 0, 0, 0)), MAX_TIMESTAMP))
        offsets = self._offsets(instants)
        transitions = [(instants[0], offsets[0])]
        for index in range(1, len(instants)):
            if offsets[index] == offsets[index - 1]:
                continue
            low, high = instants[index - 1], instants[index]
            while high - low > 1:
                middle = (low + high) // 2
                if self._offsets([middle])[0] == offsets[index - 1]:
                    low = middle
                else:
                    high = middle
            transitions.append((high, offsets[index]))
        return transitions


class ServerSchema:
    """What the reader thread asks the server besides its binary log."""

    def __init__(self, connection_settings, database):
        self._settings = connection_settings
        self._database = database
        self._connection = None
        self._replica_status_statement = "SHOW REPLICA STATUS"
        # Whether the user lacks the REPLICATION CLIENT privilege that the replica status needs.
        self.replica_status_denied = False

    def _query(self, query, parameters=None):
        if self._connection is None:
            self._connection = pymysql.connect(**self._settings, autocommit=True)
        else:
            self._connection.ping(reconnect=True)
        with self._connection.cursor() as cursor:
            cursor.execute(query, parameters)
            return cursor.fetchall()

    def columns(self, table):
        rows = self._query(
            "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME, COLUMN_KEY, EXTRA "
            "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
            "ORDER BY ORDINAL_POSITION",
            (self._database, table),
        )
        return [
            SchemaColumn(
                name=name,
                data_type=data_type,
                column_type=column_type,
                charset=charset,
                primary=key == "PRI",
                invisible="INVISIBLE" in (extra or "").upper(),
            )
            for name, data_type, column_type, charset, key, extra in rows
        ]

    def existing_tables(self):
        rows = self._query(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = %s",
            (self._database,),
        )
        return {row[0] for row in rows}

    def transactional_tables(self):
        """The tables whose changes a rollback undoes."""
        rows = self._query(
            "SELECT t.TABLE_NAME FROM INFORMATION_SCHEMA.TABLES t "
            "JOIN INFORMATION_SCHEMA.ENGINES e ON e.ENGINE = t.ENGINE "
            "WHERE t.TABLE_SCHEMA = %s AND e.TRANSACTIONS = 'YES'",
            (self._database,),
        )
        return {row[0] for row in rows}

    def sees_every_table(self):
        """Whether a table that INFORMATION_SCHEMA does not list is certain to be gone."""
        return bool(
            self._query(MySQLQueries().can_select_every_table(), (self._database,))
        )

    def seconds_behind_source(self):
        """How many seconds the server is behind the source it replicates from.

        0 for a server that replicates from none, that applied everything it received, or that the user may not ask.
        `None` for a replica that does not receive or apply.
        """
        if self.replica_status_denied:
            return 0
        behind = 0
        for row in self._replica_status():
            channel = {name.lower(): value for name, value in row.items()}
            running = [
                channel.get(f"replica_{thread}_running")
                or channel.get(f"slave_{thread}_running")
                for thread in ("io", "sql")
            ]
            seconds = channel.get(
                "seconds_behind_source", channel.get("seconds_behind_master")
            )
            if running != ["Yes", "Yes"] or seconds is None:
                return None
            behind = max(behind, seconds)
        return behind

    def _replica_status(self):
        if self._connection is None:
            self._connection = pymysql.connect(**self._settings, autocommit=True)
        else:
            self._connection.ping(reconnect=True)
        with self._connection.cursor(pymysql.cursors.DictCursor) as cursor:
            try:
                cursor.execute(self._replica_status_statement)
            except pymysql.MySQLError as error:
                code = error.args[0] if error.args else None
                if code == ER_SPECIFIC_ACCESS_DENIED and not self.replica_status_denied:
                    self.replica_status_denied = True
                    return []
                if code != ER_PARSE_ERROR or self._replica_status_statement.startswith(
                    "SHOW SLAVE"
                ):
                    raise
                # Servers before 8.0.22 only know the old name of the statement.
                self._replica_status_statement = "SHOW SLAVE STATUS"
                cursor.execute(self._replica_status_statement)
            return cursor.fetchall()

    def local_time(self, instants):
        placeholders = ", ".join(["FROM_UNIXTIME(%s)"] * len(instants))
        return list(self._query(f"SELECT {placeholders}", instants)[0])

    def close(self):
        if self._connection is not None:
            try:
                self._connection.close()
            except Exception:  # noqa: S110
                pass
            self._connection = None


class BinlogTranslator:
    """Turns the events of the binary log into the changes of the streamed tables and the positions between transactions.

    The changes of a transaction are held until it commits and dropped when it is rolled back.
    A prepared XA transaction is held until its `XA COMMIT` or `XA ROLLBACK`, and the position
    stays before it so that a restart reads it again.
    """

    def __init__(
        self,
        database,
        tables,
        position,
        schema,
        logger_,
        max_rows=MAX_TRANSACTION_ROWS,
        max_bytes=MAX_TRANSACTION_BYTES,
    ):
        self._database = database
        self._tables = set(tables)
        self._schema = schema
        self._logger = logger_
        self._time_zone = SessionTimeZone(schema.local_time)
        self._gtids = GtidSet(position[GTID]) if is_gtid_position(position) else None
        self._server_uuid = position.get(SERVER_UUID)
        self.position = position
        self._pending_gtid = None
        self._in_transaction = False
        self._transaction = Transaction()
        self._prepared = {}
        self._max_rows = max_rows
        self._max_bytes = max_bytes
        # The file position the events were read to, which the position is behind while an XA transaction is prepared.
        self._read_to = position
        self._schemas = {}
        self._primary_keys = {}
        # Whether the next connection is one the reader makes, the client also connects again by itself.
        self._connecting = True
        self._window = None
        self._log_file = None
        self._log_pos = None

    def reset(self):
        """Forgets the transaction that was being read, the next connection sends it again."""
        self._pending_gtid = None
        self._in_transaction = False
        self._transaction = Transaction()
        # The next connection reads from the position.
        self._read_to = self.position
        self._schemas = {}
        self._connecting = True

    def enter_window(self, window):
        self._window = window

    @property
    def resume_position(self):
        """Where a new connection continues: the stored position, or the start of the transactions before it that are read again."""
        if self._window is None:
            return self.position
        return file_position(self._server_uuid, self._window.file, self._window.start)

    def _before_snapshot(self):
        window = self._window
        return (
            window is not None
            and self._log_file == window.file
            and self._log_pos is not None
            and self._log_pos <= window.end
        )

    def _left_to_full_sync(self, table):
        """Whether the event that is being read is a change of the table that the full sync covers."""
        return self._before_snapshot() and self._log_pos <= self._window.barriers.get(
            table, 0
        )

    def handle(self, event, log_file=None, log_pos=None):
        """Returns the `RowChanges` and `Commit`s of an event that ends at `log_pos` of `log_file`."""
        items = self._handle(event, log_file, log_pos)
        timestamp = getattr(event, "timestamp", None)
        if not timestamp:
            return items
        return [
            replace(item, timestamp=timestamp) if isinstance(item, Commit) else item
            for item in items
        ]

    def _handle(self, event, log_file, log_pos):
        self._log_file, self._log_pos = log_file, log_pos
        if isinstance(event, RotateEvent):
            # The rotation the server announces when a connection starts has no time, the table maps read so far still hold.
            if event.timestamp:
                self._schemas = {}
            elif not self._connecting:
                self._logger.warning(
                    "The binary log connection was lost and made again, changes after the last transaction are read again"
                )
            self._connecting = False
            if self._gtids is None and not self._in_transaction:
                return [self._moved(event.next_binlog, event.position)]
            return []
        if isinstance(event, GtidEvent):
            self._pending_gtid = event.gtid
            return []
        if isinstance(event, TableMapEvent):
            self._table_map(event)
            return []
        if isinstance(event, PartialUpdateRowsEvent):
            if event.table_id in self._schemas:
                msg = "a JSON column was changed with a partial update. Set binlog_row_value_options to an empty value on the server"
                raise BinlogResyncRequired(msg, self._schemas[event.table_id][0])
            return []
        if isinstance(event, WriteRowsEvent | UpdateRowsEvent | DeleteRowsEvent):
            return self._rows(event)
        if isinstance(event, XAPrepareEvent) and not event.one_phase:
            return [self._prepare(log_file, log_pos)]
        if isinstance(event, XidEvent | XAPrepareEvent):
            return [*self._transaction.changes, self._commit(log_file, log_pos)]
        if isinstance(event, QueryEvent):
            return self._query(event, log_file, log_pos)
        if isinstance(event, NotImplementedEvent):
            self._not_implemented(event)
        return []

    def _moved(self, log_file, log_pos):
        window = self._window
        # The stored position stays that of the full sync until it is passed, so a restart reads these transactions again.
        if window is None or log_file != window.file or log_pos >= window.end:
            self._window = None
            self._read_to = file_position(self._server_uuid, log_file, log_pos)
        self.position = earliest_file_position(
            [self._read_to]
            + [transaction.start for transaction in self._prepared.values()]
        )
        return Commit(self.position)

    def _begin(self, xid=None):
        self._in_transaction = True
        self._transaction = Transaction(xid=xid, start=self._read_to)

    def _prepare(self, log_file, log_pos):
        """Keeps a prepared XA transaction that changed a streamed table until it is committed or rolled back."""
        transaction = self._transaction
        if transaction.changes:
            # A GTID that is not in the position is sent again after a restart.
            transaction.gtid, self._pending_gtid = self._pending_gtid, None
            self._prepared[transaction.xid] = transaction
        return self._commit(log_file, log_pos)

    def _resolve(self, xid, committed, log_file, log_pos):
        """The changes of a prepared XA transaction that is committed or rolled back, and the position after it."""
        transaction = self._prepared.pop(xid, None)
        if transaction is None:
            # It changed no streamed table, or it was prepared before the stream started.
            return [self._commit(log_file, log_pos)]
        changes = (
            transaction.changes if committed else self._not_undone(transaction.changes)
        )
        return [*changes, self._commit(log_file, log_pos, transaction.gtid)]

    def _not_undone(self, changes):
        """The changes a rollback leaves in place, which are those of tables without transactions."""
        if not changes:
            return []
        transactional = self._schema.transactional_tables()
        return [change for change in changes if change.table not in transactional]

    def _roll_back_to(self, savepoint):
        transaction = self._transaction
        kept = transaction.savepoints.get(savepoint)
        if kept is None:
            msg = f"a transaction was rolled back to the savepoint {savepoint}, which was set before the stream read it"
            raise BinlogResyncRequired(msg)
        transaction.keep(
            transaction.changes[:kept] + self._not_undone(transaction.changes[kept:])
        )
        # The savepoints that were set after it are gone.
        names = list(transaction.savepoints)
        for name in names[names.index(savepoint) + 1 :]:
            del transaction.savepoints[name]

    def _hold(self, changes):
        self._transaction.add(changes)
        held = [self._transaction, *self._prepared.values()]
        if (
            sum(transaction.rows for transaction in held) > self._max_rows
            or sum(transaction.size for transaction in held) > self._max_bytes
        ):
            limits = f"{self._max_rows} rows or {self._max_bytes // (1024 * 1024)} MB of binlog events, prepared XA transactions included"
            if self._before_snapshot():
                # A full sync would store a position after this transaction again, and the stream would read it again from there.
                msg = (
                    f"A transaction from before the last full sync changed more rows of the streamed tables than the stream holds in memory until it commits ({limits}). "
                    "The stream reads the last transactions before the position of a full sync again, so another full sync does not get past it. "
                    "Raise 'Rows of a transaction held by streaming syncs' above the rows of that transaction, streaming then continues from its position. "
                    "Or run FLUSH BINARY LOGS on the server and then a full sync."
                )
                raise BinlogError(msg)
            msg = (
                f"a transaction changed more rows of the streamed tables than the stream holds in memory until it commits ({limits}). "
                "Change fewer rows per transaction or raise 'Rows of a transaction held by streaming syncs'"
            )
            raise BinlogResyncRequired(msg)

    def _commit(self, log_file, log_pos, *gtids):
        """Ends the transaction that was read. `gtids` are those of a prepared transaction that ended with it."""
        self._in_transaction = False
        self._transaction = Transaction()
        if self._gtids is None:
            return self._moved(log_file, log_pos)

        for text in (self._pending_gtid, *gtids):
            if text is None:
                continue
            gtid = Gtid(text)
            if gtid not in self._gtids:
                self._gtids.merge_gtid(gtid)
                self.position = {GTID: str(self._gtids)}
        self._pending_gtid = None
        return Commit(self.position)

    def _not_implemented(self, event):
        if event.event_type == TRANSACTION_PAYLOAD_EVENT:
            if all(self._left_to_full_sync(table) for table in self._tables):
                return
            msg = "a transaction was logged compressed. Set binlog_transaction_compression=OFF on the server"
            raise BinlogResyncRequired(msg)
        if event.event_type == GTID_TAGGED_LOG_EVENT and self._gtids is not None:
            msg = (
                "a transaction has a tagged GTID, which the binlog client can't follow"
            )
            raise BinlogResyncRequired(msg)

    def _query(self, event, log_file, log_pos):
        query = event.query.strip()
        if TRANSACTION_CONTROL.match(query):
            return self._transaction_control(query, log_file, log_pos)

        schema = event.schema
        if isinstance(schema, bytes):
            schema = schema.decode("utf-8", errors="replace")
        kind, names = statement_tables(query, schema)
        if self._before_snapshot() and kind != STATEMENT:
            # The full sync read the result of this statement.
            self._schemas = {}
            return [] if self._in_transaction else [self._commit(log_file, log_pos)]
        if kind == DATABASE_DROPPED:
            if self._database in {name for _, name in names}:
                msg = f"database '{self._database}' was dropped"
                raise BinlogResyncRequired(msg)
            kind = None
        changed = sorted(
            table
            for table in self._tables
            if (self._database, table) in names and not self._left_to_full_sync(table)
        )
        if changed and kind == STATEMENT:
            msg = (
                f"table '{changed[0]}' was changed by a statement that was not logged in row format. "
                "Set binlog_format=ROW for every session that writes to it"
            )
            raise BinlogResyncRequired(msg, changed[0])
        if changed and kind == ALTERED:
            self._logger.warning(
                f"Table '{changed[0]}' was altered. The documents of its rows have the new columns once the rows change or a full sync ran."
            )
        elif changed and kind is not None:
            msg = f"table '{changed[0]}' was {kind}"
            raise BinlogResyncRequired(msg, changed[0])

        if kind != STATEMENT:
            # A statement that is not row data can have changed any table.
            self._schemas = {}
            if schema == self._database or kind is not None:
                missing = sorted(self._tables - self._schema.existing_tables())
                if missing:
                    raise self._table_gone(missing[0])

        if self._in_transaction:
            return []
        return [self._commit(log_file, log_pos)]

    def _transaction_control(self, query, log_file, log_pos):
        xa = XA_STATEMENT.match(query)
        if xa is not None:
            verb, xid = xa.group(1).upper(), "".join(xa.group(2).split())
            if verb in ("START", "BEGIN"):
                self._begin(xid)
            elif verb in ("COMMIT", "ROLLBACK"):
                return self._resolve(xid, verb == "COMMIT", log_file, log_pos)
            return []

        keyword = query.split(None, 1)[0].upper()
        if keyword == "BEGIN":
            self._begin()
        elif keyword == "COMMIT":
            return [*self._transaction.changes, self._commit(log_file, log_pos)]
        elif keyword == "SAVEPOINT":
            name = _savepoint_name(SAVEPOINT_STATEMENT.match(query))
            # A name that is set again is the newest savepoint.
            self._transaction.savepoints.pop(name, None)
            self._transaction.savepoints[name] = len(self._transaction.changes)
        elif keyword == "ROLLBACK":
            savepoint = ROLLBACK_TO_SAVEPOINT.match(query)
            if savepoint is None:
                kept = self._not_undone(self._transaction.changes)
                return [*kept, self._commit(log_file, log_pos)]
            self._roll_back_to(_savepoint_name(savepoint))
        return []

    def _table_gone(self, table):
        if self._schema.sees_every_table():
            return BinlogResyncRequired(
                f"table '{table}' does not exist anymore", table
            )
        # INFORMATION_SCHEMA leaves out the tables this user has no privilege on.
        return BinlogError(
            f"The user can't see table '{table}' anymore, which is streamed. It was dropped or the user lost its privileges on it. "
            "Grant the user SELECT on the table, streaming then continues from its position. "
            "If the table was dropped, grant the user SELECT on the whole database so the stream can tell."
        )

    def _table_map(self, event):
        table = event.table
        if (
            event.schema != self._database
            or table not in self._tables
            or self._left_to_full_sync(table)
        ):
            self._schemas.pop(event.table_id, None)
            return

        columns = event.columns
        # A restarted server numbers its tables again, so the number alone does not identify a table.
        signature = (table, tuple((column.name, column.type) for column in columns))
        cached = self._schemas.get(event.table_id)
        if cached is not None and cached[2] == signature:
            if cached[1].columns is not None:
                complete_columns(table, columns, cached[1].columns)
            read_json_as_bytes(columns)
            return

        known = None
        if all(column.name for column in columns):
            metadata = getattr(event, "optional_metadata", None)
            visibility = getattr(metadata, "visibility_list", None) or []
            prefix_key = getattr(metadata, "primary_keys_with_prefix", None) or {}
            names = [
                column.name if not visibility or visibility[index] else None
                for index, column in enumerate(columns)
            ]
            primary_key = [
                column.name
                for index, column in enumerate(columns)
                if column.is_primary or index in prefix_key
            ]
        else:
            known = self._schema.columns(table)
            if not known:
                raise self._table_gone(table)
            complete_columns(table, columns, known)
            names = [
                None if known_column.invisible else known_column.name
                for known_column in known[: len(columns)]
            ]
            names += [None] * (len(columns) - len(names))
            primary_key = [column.name for column in known if column.primary]

        previous = self._primary_keys.get(table)
        if not primary_key or (previous is not None and previous != primary_key):
            msg = f"the primary key of table '{table}' changed"
            raise BinlogResyncRequired(msg, table)
        self._primary_keys[table] = primary_key

        schema = TableSchema(
            names=names,
            converters=[converter(column, self._time_zone) for column in columns],
            primary_key=primary_key,
            columns=known,
        )
        read_json_as_bytes(columns)
        self._schemas[event.table_id] = (table, schema, signature)

    def _values(self, table, schema, values, sources):
        row = {}
        for (key, value), name, convert in zip(
            values.items(), schema.names, schema.converters, strict=True
        ):
            source = sources.get(key) if value is None else None
            if source == NONE_SOURCE.COLS_BITMAP:
                msg = (
                    f"a change of table '{table}' was logged without all of its columns. "
                    "Set binlog_row_image=FULL for every session that writes to it"
                )
                raise BinlogResyncRequired(msg, table)
            if name is None:
                continue
            row[name] = convert(value, source) if convert is not None else value
        return row

    def _rows(self, event):
        cached = self._schemas.get(event.table_id)
        if cached is None:
            return []

        table, schema, _ = cached
        values = partial(self._values, table, schema)
        rows = []
        for row in event.rows:
            if isinstance(event, WriteRowsEvent):
                change = RowChange(
                    INSERT, None, values(row["values"], row["none_sources"])
                )
            elif isinstance(event, DeleteRowsEvent):
                change = RowChange(
                    DELETE, values(row["values"], row["none_sources"]), None
                )
            else:
                change = RowChange(
                    UPDATE,
                    values(row["before_values"], row["before_none_sources"]),
                    values(row["after_values"], row["after_none_sources"]),
                )
            rows.append(change)
        if rows:
            self._hold(
                RowChanges(
                    table, schema.primary_key, rows, event.timestamp, event.event_size
                )
            )
        return []


class ChangeBuffer:
    """Hands items from the reader thread to the event loop and makes the thread wait while it is full."""

    def __init__(self, loop, max_rows=MAX_BUFFERED_ROWS, max_bytes=MAX_BUFFERED_BYTES):
        self._loop = loop
        self._max_rows = max_rows
        self._max_bytes = max_bytes
        self._items = deque()
        self._rows = 0
        self._bytes = 0
        self._changed = asyncio.Condition()

    def __len__(self):
        return len(self._items)

    def _has_space(self):
        return not self._items or (
            self._rows < self._max_rows and self._bytes < self._max_bytes
        )

    async def _put(self, item, rows, size):
        async with self._changed:
            await self._changed.wait_for(self._has_space)
            self._items.append((item, rows, size))
            self._rows += rows
            self._bytes += size
            self._changed.notify_all()

    def put(self, item, rows, size, stopped):
        """Called from the reader thread. Returns `False` when the reader was stopped before there was space."""
        try:
            future = asyncio.run_coroutine_threadsafe(
                self._put(item, rows, size), self._loop
            )
        except RuntimeError:
            return False
        while True:
            try:
                future.result(timeout=0.5)
                return True
            except concurrent.futures.TimeoutError:
                if stopped.is_set() or self._loop.is_closed():
                    future.cancel()
                    return False
            except concurrent.futures.CancelledError:
                return False

    async def get(self, seconds):
        """Returns the next item, or `None` when there is none after `seconds`."""
        async with self._changed:
            if not self._items:
                try:
                    async with asyncio.timeout(seconds):
                        await self._changed.wait_for(lambda: self._items)
                except TimeoutError:
                    return None
            item, rows, size = self._items.popleft()
            self._rows -= rows
            self._bytes -= size
            self._changed.notify_all()
            return item


class BinlogReader:
    """Streams the changes of `tables` after `position` from a thread.

    Use it as an async context manager and call `get`. A failure of the thread is raised
    by `get` after the items that were read before it.
    """

    def __init__(
        self,
        connection_settings,
        database,
        tables,
        position,
        logger_,
        server_id=None,
        uncommitted_transactions=None,
        max_rows=MAX_BUFFERED_ROWS,
        max_bytes=MAX_BUFFERED_BYTES,
        max_transaction_rows=None,
    ):
        """`uncommitted_transactions` is how many transactions can be in the binary log without being visible to other connections, `None` if that is unknown.

        `max_transaction_rows` is how many changed rows of transactions that did not commit yet are held.
        """
        self._settings = dict(connection_settings)
        self._uncommitted_transactions = uncommitted_transactions
        self._database = database
        self._tables = sorted(tables)
        self._position = position
        self._logger = logger_
        self._configured_server_id = server_id
        self._max_rows = max_rows
        self._max_bytes = max_bytes
        self._max_transaction_rows = max_transaction_rows or MAX_TRANSACTION_ROWS
        self._stopped = threading.Event()
        # Until when the stream has every change: when the server last said it has nothing to send, minus what a replica is behind.
        self.idle_at = None
        self._idle = False
        self._replica_status_unknown = False
        self._next_replica_warning = 0.0
        self._stream = None
        self._thread = None
        self._buffer = None
        self._loop = None
        self._done = None
        self.server_id = None

    async def __aenter__(self):
        self._loop = asyncio.get_running_loop()
        self._done = asyncio.Event()
        self._buffer = ChangeBuffer(self._loop, self._max_rows, self._max_bytes)
        self._thread = threading.Thread(
            target=self._run, name="mysql-binlog-reader", daemon=True
        )
        self._thread.start()
        return self

    async def __aexit__(self, exception_type, exception_value, exception_traceback):
        await self.close()

    async def close(self):
        self._stopped.set()
        self._interrupt()
        thread = self._thread
        if thread is None:
            return
        try:
            # The thread can be waiting for space in the buffer, which needs the loop.
            async with asyncio.timeout(STOP_TIMEOUT_SECONDS):
                await self._done.wait()
        except TimeoutError:
            self._logger.warning(
                f"The binlog reader thread did not stop within {STOP_TIMEOUT_SECONDS} seconds"
            )
        self._thread = None

    def _interrupt(self):
        """Ends a read of the thread that waits for the next event."""
        connection = getattr(self._stream, "_stream_connection", None)
        sock = getattr(connection, "_sock", None)
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def pending(self):
        return self._buffer is not None and len(self._buffer) > 0

    @property
    def caught_up(self):
        """Whether a heartbeat is the last thing the server sent and everything before it was handed over."""
        return self._idle and not self.pending()

    async def get(self, seconds):
        """Returns the next `RowChanges` or `Commit`, or `None` when nothing arrived in `seconds`."""
        item = await self._buffer.get(seconds)
        if isinstance(item, BaseException):
            raise item
        return item

    def _new_server_id(self):
        if self._configured_server_id:
            return int(self._configured_server_id)
        return random.SystemRandom().randint(*RANDOM_SERVER_ID_RANGE)

    def _stream_settings(self):
        self.server_id = self._new_server_id()
        return {
            "connection_settings": self._settings
            | {
                "connect_timeout": CONNECT_TIMEOUT_SECONDS,
                "read_timeout": READ_TIMEOUT_SECONDS,
            },
            "server_id": self.server_id,
            "enable_logging": False,
            "pymysql_wrapper": self._connect,
        }

    def _snapshot_window(self, position):
        """Reads the file of the position of a full sync up to that position, for where its last transactions and DDL statements are."""
        end = position[POSITION]
        starts = None
        if self._uncommitted_transactions is not None:
            starts = deque(maxlen=self._uncommitted_transactions + 1)
        statements = deque()
        self._stream = BinLogStreamReader(
            **self._stream_settings(),
            blocking=False,
            log_file=position[FILE],
            log_pos=FIRST_EVENT_POSITION,
            resume_stream=True,
            end_log_pos=end,
            only_events=[GtidEvent, NotImplementedEvent, QueryEvent],
            filter_non_implemented_events=False,
        )
        for event in self._stream:
            if self._stopped.is_set():
                raise ConnectionAbortedError
            if (
                isinstance(event, NotImplementedEvent)
                and event.event_type == TRANSACTION_PAYLOAD_EVENT
            ):
                statements.append((self._stream.log_pos, None, None))
            elif isinstance(event, QueryEvent):
                query = event.query.strip()
                if not TRANSACTION_CONTROL.match(query):
                    schema = event.schema
                    if isinstance(schema, bytes):
                        schema = schema.decode("utf-8", errors="replace")
                    statements.append((self._stream.log_pos, schema, query))
            elif starts is not None and (
                isinstance(event, GtidEvent)
                or event.event_type in (ANONYMOUS_GTID_LOG_EVENT, GTID_TAGGED_LOG_EVENT)
            ):
                starts.append(event.packet.log_pos - event.packet.event_size)
                while (
                    statements
                    and len(starts) == starts.maxlen
                    and statements[0][0] <= starts[0]
                ):
                    statements.popleft()

        # Every transaction of an earlier file is visible, the server waits for them before it starts a file.
        start = FIRST_EVENT_POSITION
        if starts is not None and len(starts) == starts.maxlen:
            start = starts[0]
        barriers = {}
        for statement_end, schema, query in statements:
            if statement_end <= start:
                continue
            kind, names = statement_tables(query, schema) if query else (None, set())
            if query is None:
                tables = self._tables
            elif kind is None:
                continue
            elif kind == DATABASE_DROPPED:
                tables = self._tables if (schema, self._database) in names else []
            else:
                tables = [
                    table for table in self._tables if (self._database, table) in names
                ]
            for table in tables:
                barriers[table] = statement_end
        return SnapshotWindow(position[FILE], start, end, barriers)

    def _open(self, position):
        start = (
            {"auto_position": position[GTID]}
            if is_gtid_position(position)
            else {
                "log_file": position[FILE],
                "log_pos": position[POSITION],
                "resume_stream": True,
            }
        )
        settings = self._stream_settings()
        self._logger.info(
            f"Reading the binary log as replica with server id {self.server_id} from {position}"
        )
        return BinLogStreamReader(
            **settings,
            blocking=True,
            only_events=[
                GtidEvent,
                HeartbeatLogEvent,
                NotImplementedEvent,
                QueryEvent,
                RotateEvent,
                XAPrepareEvent,
                XidEvent,
                TableMapEvent,
                WriteRowsEvent,
                UpdateRowsEvent,
                DeleteRowsEvent,
                PartialUpdateRowsEvent,
            ],
            filter_non_implemented_events=False,
            only_schemas=[self._database],
            only_tables=self._tables,
            slave_heartbeat=HEARTBEAT_SECONDS,
            report_slave=REPORTED_HOSTNAME,
            **start,
        )

    def _connect(self, **settings):
        # The client connects again by itself when a read fails, which is how a stop ends its read.
        if self._stopped.is_set():
            raise ConnectionAbortedError
        return pymysql.connect(**settings)

    def _failure(self, error):
        """The exception that ends the stream for an error the server reported."""
        code = error.args[0] if error.args else None
        message = str(error.args[1]) if len(error.args) > 1 else str(error)
        if code == ER_MASTER_FATAL_ERROR_READING_BINLOG:
            if any(text in message.lower() for text in PURGED_MESSAGES):
                return BinlogResyncRequired(
                    f"the server no longer has the binary log of the stored position ({message})"
                )
            if DUPLICATE_SERVER_ID_MESSAGE in message:
                return BinlogError(
                    f"Another replica connected with server id {self.server_id}. "
                    "Give every connector and replica its own server id."
                )
        if code in ACCESS_DENIED_ERROR_CODES:
            return BinlogError(
                f"The server refused to send the binary log, the user needs the REPLICATION SLAVE privilege: ({code}) {message}"
            )
        return BinlogError(f"Reading the binary log failed: ({code}) {message}")

    def _run(self):
        schema = ServerSchema(self._settings, self._database)
        translator = BinlogTranslator(
            self._database,
            self._tables,
            self._position,
            schema,
            self._logger,
            max_rows=self._max_transaction_rows,
        )
        failures = 0
        window = None
        try:
            while not self._stopped.is_set():
                translator.reset()
                try:
                    if self._position.get(SNAPSHOT) and window is None:
                        window = self._snapshot_window(self._position)
                        self._close_stream()
                        translator.enter_window(window)
                        self._logger.info(
                            f"Reading the transactions before the position of the full sync again, from {window.start} of {window.file}"
                        )
                    self._stream = self._open(translator.resume_position)
                    for event in self._stream:
                        if self._stopped.is_set():
                            return
                        self._idle = isinstance(event, HeartbeatLogEvent)
                        if self._idle:
                            failures = 0
                            self._heartbeat(schema)
                        for item in translator.handle(
                            event, self._stream.log_file, self._stream.log_pos
                        ):
                            rows = size = 0
                            if isinstance(item, RowChanges):
                                rows, size = len(item.rows), item.size
                            if not self._buffer.put(item, rows, size, self._stopped):
                                return
                            if isinstance(item, Commit):
                                failures = 0
                                # The client reconnects from here when it loses its connection.
                                if is_gtid_position(item.position):
                                    self._stream.auto_position = item.position[GTID]
                except (pymysql.MySQLError, OSError, EOFError) as error:
                    self._idle = False
                    if self._stopped.is_set():
                        return
                    code = error.args[0] if error.args else None
                    retryable = (
                        not isinstance(error, pymysql.MySQLError)
                        or code in RETRYABLE_ERROR_CODES
                        or (
                            code == ER_MASTER_FATAL_ERROR_READING_BINLOG
                            and DUPLICATE_SERVER_ID_MESSAGE in str(error)
                            and not self._configured_server_id
                        )
                    )
                    failures += 1
                    if not retryable or failures > MAX_RECONNECTS:
                        raise self._failure(error) from error
                    self._logger.warning(
                        f"Lost the binary log connection, connecting again (attempt {failures} of {MAX_RECONNECTS}): {error}"
                    )
                    self._stopped.wait(RECONNECT_BACKOFF_SECONDS * failures)
                finally:
                    self._close_stream()
        except BaseException as error:
            if not self._stopped.is_set():
                if not isinstance(error, BinlogError | BinlogResyncRequired):
                    wrapped = BinlogError(f"Reading the binary log failed: {error!r}")
                    wrapped.__cause__ = error
                    error = wrapped
                self._buffer.put(error, 0, 0, self._stopped)
        finally:
            schema.close()
            try:
                self._loop.call_soon_threadsafe(self._done.set)
            except RuntimeError:
                pass

    def _heartbeat(self, schema):
        """A heartbeat says that the binary log of the server has nothing more. That is everything only if the server is not a replica that is behind its source."""
        try:
            behind = schema.seconds_behind_source()
        except (pymysql.MySQLError, OSError) as error:
            self._logger.debug(f"Could not read the replica status: {error}")
            behind = None
        if schema.replica_status_denied and not self._replica_status_unknown:
            self._replica_status_unknown = True
            self._logger.info(
                "The user lacks the REPLICATION CLIENT privilege for SHOW REPLICA STATUS, "
                "so a server that is a replica and behind its source is not reported as lag"
            )
        if behind == 0:
            self.idle_at = time.time()
            return
        self._idle = False
        if behind is not None:
            self.idle_at = max(self.idle_at or 0, time.time() - behind)
        if time.monotonic() >= self._next_replica_warning:
            self._next_replica_warning = time.monotonic() + REPLICA_WARNING_SECONDS
            state = (
                "does not receive or apply the changes of its source"
                if behind is None
                else f"is {behind} seconds behind its source"
            )
            self._logger.warning(
                f"The server is a replica that {state}, so the stream is behind too"
            )

    def _close_stream(self):
        stream, self._stream = self._stream, None
        if stream is not None:
            try:
                stream.close()
            except Exception:  # noqa: S110
                pass
