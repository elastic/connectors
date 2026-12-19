#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import threading
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, Mock, patch
from zoneinfo import ZoneInfo

import pymysql
import pytest
from pymysqlreplication.column import Column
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
from pymysqlreplication.packet import BinLogPacketWrapper
from pymysqlreplication.row_event import (
    DeleteRowsEvent,
    PartialUpdateRowsEvent,
    RowsEvent,
    TableMapEvent,
    UpdateRowsEvent,
    WriteRowsEvent,
)

from connectors.sources.mysql import binlog
from connectors.sources.mysql.binlog import (
    ALTERED,
    DATABASE_DROPPED,
    DELETE,
    DROPPED,
    GTID_TAGGED_LOG_EVENT,
    INSERT,
    RENAMED,
    STATEMENT,
    TRANSACTION_PAYLOAD_EVENT,
    TRUNCATED,
    UPDATE,
    BinlogError,
    BinlogReader,
    BinlogResyncRequired,
    BinlogTranslator,
    ChangeBuffer,
    Commit,
    RowChanges,
    SchemaColumn,
    ServerSchema,
    SessionTimeZone,
    SnapshotWindow,
    complete_columns,
    converter,
    earliest_file_position,
    file_position,
    gtid_position,
    has_tagged_gtids,
    json_text,
    quoted_values,
    statement_tables,
)
from connectors.sources.mysql.queries import MySQLQueries

SERVER = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
OTHER_SERVER = "7c5f228e-f8cd-11f1-96b4-5e8e52681f2d"
DATABASE = "shop"

# Binary JSON of row images and the text a SELECT returned for them, read from MySQL 8.3.
JSON_VALUES = [
    ("", "null"),
    ("0400", "null"),
    ("0401", "true"),
    ("0402", "false"),
    ("050000", "0"),
    ("050080", "-32768"),
    ("07ffff0000", "65535"),
    ("07ffffff7f", "2147483647"),
    ("09ffffffff00000000", "4294967295"),
    ("090000000000000080", "-9223372036854775808"),
    ("0affffffffffffffff", "18446744073709551615"),
    ("0b000000000000f03f", "1.0"),
    ("0b9a9999999999b93f", "0.1"),
    ("0b2d431cebe236fabe", "-0.000025"),
    ("0b48afbc9af2d77a3e", "0.0000001"),
    ("0b0000901ec4bcd642", "100000000000000.0"),
    ("0b00003426f56b0c43", "1e15"),
    ("0b0080e03779c34143", "1e16"),
    ("0b7dc39425ad49b254", "1e100"),
    ("0b6a03333b3922aa37", "1.4999999999999999e-40"),
    ("0bdabc047e3ac51a44", "1.2345678901234568e20"),
    ("0b96cd4259fdb3b43e", "0.000001234"),
    ("0b0000000000000080", "-0.0"),
    ("0bffffffffffffef7f", "1.7976931348623157e308"),
    ("0b0100000000000000", "5e-324"),
    ("0c00", '""'),
    ("0c06c3a9f09f9880", '"é😀"'),
    (
        "0c0d615c622f63090a22712220011f",
        '"a\\\\b/c\\t\\n\\"q\\" \\u0001\\u001f"',
    ),
    ("0200000400", "[]"),
    ("0000000400", "{}"),
    (
        "0202002a00050100020a0002002000050200020a0002001600050300000a0001000c000b00010004000061",
        '[1, [2, [3, {"a": null}]]]',
    ),
    (
        "0004002c00200001002100010022000200240008000502000501000504000503006162c3a96c6f6e675f6b6579",
        '{"a": 2, "b": 1, "é": 4, "long_key": 3}',
    ),
    ("0ff6070b027ffffffecd", "-1.50"),
    (
        "0ff61224098000000c149aa4350dfb38d2075bcd15",
        "12345678901234567890.123456789",
    ),
    ("0f0c0820a107053144a519", '"2020-01-02 03:04:05.500000"'),
    ("0f0a080000000000baa519", '"2020-02-29"'),
    ("0f0b08702ffcff3ffbffff", '"-76:00:00.250000"'),
    ("0f0b08000000fb6e270000", '"630:59:59.000000"'),
    ("0f0c08000000fb7e7fab19", '"2021-12-31 23:59:59.000000"'),
    ("0f0f0200ff", '"base64:type15:AP8="'),
    ("0201000a000f07000f0105", '["base64:type15:BQ=="]'),
]


@pytest.mark.parametrize("binary, text", JSON_VALUES)
def test_json_text_is_the_text_mysql_returns(binary, text):
    assert json_text(bytes.fromhex(binary)) == text


def test_json_text_reads_large_objects_and_arrays():
    # A large array: 4 byte count and size, entries of 1 type byte and 4 bytes.
    count = (3).to_bytes(4, "little")
    entries = (
        b"\x07\x01\x00\x00\x00" + b"\x04\x01\x00\x00\x00" + b"\x0c\x17\x00\x00\x00"
    )
    array = count + (27).to_bytes(4, "little") + entries + b"\x02hi"
    assert json_text(b"\x03" + array) == '[1, true, "hi"]'


@pytest.mark.parametrize("json_type", [0x0D, 0x0E, 0x10])
def test_json_text_rejects_unknown_types(json_type):
    with pytest.raises(ValueError):
        json_text(bytes([json_type, 0]))


def test_json_text_rejects_a_length_that_does_not_end():
    with pytest.raises(ValueError):
        json_text(b"\x0c\xff\xff\xff\xff\xff\xff")


def column(column_type, **attributes):
    defaults = {
        "name": "c",
        "unsigned": False,
        "is_primary": False,
        "character_set_name": None,
        "collation_name": None,
        "enum_values": None,
        "set_values": None,
        "visibility": False,
    }
    return Column(type=column_type, **(defaults | attributes))


class FixedTimeZone:
    def __init__(self, seconds):
        self.seconds = seconds

    def offset(self, _):
        return self.seconds


def convert(column_, value, source=None, time_zone=None):
    convert_ = converter(column_, time_zone or FixedTimeZone(0))
    return value if convert_ is None else convert_(value, source)


def test_values_become_what_a_select_returns():
    assert convert(column(FIELD_TYPE.FLOAT), 1.100000023841858) == 1.1
    assert convert(column(FIELD_TYPE.FLOAT), 123456.7890625) == 123457.0
    assert convert(column(FIELD_TYPE.FLOAT), None) is None
    assert convert(column(FIELD_TYPE.YEAR), 1900) == 0
    assert convert(column(FIELD_TYPE.YEAR), 2026) == 2026
    assert convert(column(FIELD_TYPE.BIT), "101010111100") == b"\x0a\xbc"
    assert convert(column(FIELD_TYPE.BIT), "0" * 64) == b"\x00" * 8
    assert convert(column(FIELD_TYPE.BIT), None) is None
    assert convert(column(FIELD_TYPE.JSON), b"\x04\x00") == "null"
    assert convert(column(FIELD_TYPE.JSON), "") == "null"
    assert convert(column(FIELD_TYPE.JSON), None, NONE_SOURCE.NULL) is None
    assert converter(column(FIELD_TYPE.LONG), FixedTimeZone(0)) is None
    assert converter(column(FIELD_TYPE.VARCHAR), FixedTimeZone(0)) is None


def test_set_values_keep_the_order_of_the_definition():
    set_column = column(FIELD_TYPE.SET, set_values=["a", "b", "c"])

    assert convert(set_column, {"c", "a"}) == "a,c"
    assert convert(set_column, None, NONE_SOURCE.EMPTY_SET) == ""
    assert convert(set_column, None, NONE_SOURCE.NULL) is None


def test_binary_values_are_bytes_of_the_column_length():
    fixed = column(FIELD_TYPE.STRING, character_set_name="binary", max_length=4)
    variable = column(FIELD_TYPE.VARCHAR, collation_name="binary", max_length=4)
    blob = column(FIELD_TYPE.BLOB, character_set_name="binary")

    assert convert(fixed, b"\x01") == b"\x01\x00\x00\x00"
    assert convert(fixed, "") == b"\x00" * 4
    assert convert(fixed, None) is None
    assert convert(variable, "") == b""
    assert convert(variable, b"\x01") == b"\x01"
    assert convert(blob, "") == b""


def test_dates_the_client_can_not_represent_are_zero_dates():
    date_column = column(FIELD_TYPE.DATE)
    datetime_column = column(FIELD_TYPE.DATETIME2, fsp=3)

    assert convert(date_column, None, NONE_SOURCE.OUT_OF_DATE_RANGE) == "0000-00-00"
    assert convert(date_column, None, NONE_SOURCE.NULL) is None
    assert (
        convert(datetime_column, None, NONE_SOURCE.OUT_OF_DATETIME2_RANGE)
        == "0000-00-00 00:00:00.000"
    )
    assert convert(datetime_column, None, NONE_SOURCE.NULL) is None
    assert convert(datetime_column, datetime(2026, 1, 2)) == datetime(2026, 1, 2)


class TimePacket:
    read_int_be_by_size = BinLogPacketWrapper.read_int_be_by_size
    read_int24_be = BinLogPacketWrapper.read_int24_be

    def __init__(self, data):
        self.data = data

    def read(self, size):
        data, self.data = self.data[:size], self.data[size:]
        return data


def decoded_time(text, fsp):
    """What the client decodes from the bytes MySQL writes to a row image for a TIME(fsp) value."""
    negative = text.startswith("-")
    clock, _, fraction = text.lstrip("-").partition(".")
    hours, minutes, seconds = (int(part) for part in clock.split(":"))
    microseconds = int(fraction.ljust(6, "0")[:fsp].ljust(6, "0"))
    packed = ((hours << 12 | minutes << 6 | seconds) << 24) + microseconds
    packed = -packed if negative else packed
    size = (fsp + 1) // 2
    unit = 10 ** (6 - 2 * size)
    fraction_part = (
        -((-packed % (1 << 24)) // unit) if negative else microseconds // unit
    )
    event = RowsEvent.__new__(RowsEvent)
    event.packet = TimePacket(
        (0x800000 + (packed >> 24)).to_bytes(3, "big")
        + fraction_part.to_bytes(size, "big", signed=True)
    )
    return event._RowsEvent__read_time2(column(FIELD_TYPE.TIME2, fsp=fsp))


@pytest.mark.parametrize(
    "text, fsp",
    [
        ("-12:34:56.789", 3),
        ("-12:34:56.8", 1),
        ("-12:34:56.79", 2),
        ("-12:34:56.7891", 4),
        ("-12:34:56.78912", 5),
        ("-12:34:56.789123", 6),
        ("-00:00:00.000001", 6),
        ("-838:59:58.999999", 6),
        ("-00:59:59.9", 1),
        ("-01:00:00.000", 3),
        ("-838:59:59", 0),
        ("12:34:56.789123", 6),
        ("00:00:00.999999", 6),
        ("00:00:00.5", 1),
    ],
)
def test_times_with_a_fraction_are_what_a_select_returns(text, fsp):
    time_column = column(FIELD_TYPE.TIME2, fsp=fsp)
    clock, _, fraction = text.lstrip("-").partition(".")
    hours, minutes, seconds = (int(part) for part in clock.split(":"))
    expected = timedelta(
        hours=hours,
        minutes=minutes,
        seconds=seconds,
        microseconds=int(fraction.ljust(6, "0")),
    )
    expected = -expected if text.startswith("-") else expected

    assert convert(time_column, decoded_time(text, fsp)) == expected
    assert convert(time_column, None) is None


def test_timestamps_are_in_the_time_zone_of_the_session():
    timestamp = column(FIELD_TYPE.TIMESTAMP2, fsp=0)
    zone = FixedTimeZone(7200)

    assert convert(
        timestamp, datetime(2026, 6, 2, 1, 4, 5), time_zone=zone
    ) == datetime(2026, 6, 2, 3, 4, 5)
    assert convert(timestamp, None, time_zone=zone) is None
    assert convert(timestamp, datetime(1970, 1, 1), time_zone=zone) == (
        "0000-00-00 00:00:00"
    )


@pytest.mark.parametrize("zone", ["Europe/Amsterdam", "America/St_Johns", "UTC"])
def test_session_time_zone_follows_the_transitions_of_the_server(zone):
    info = ZoneInfo(zone)
    calls = []

    def local_time(instants):
        calls.append(instants)
        return [
            datetime.fromtimestamp(instant, tz=info).replace(tzinfo=None)
            for instant in instants
        ]

    session = SessionTimeZone(local_time)
    start = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp())
    for instant in range(start, start + 365 * 86400, 6 * 3600 + 1):
        expected = datetime.fromtimestamp(instant, tz=info).utcoffset()
        assert session.offset(instant) == expected.total_seconds()
    # The server is only asked when a year is seen for the first time.
    asked = len(calls)
    session.offset(start + 1000)
    assert len(calls) == asked


def test_session_time_zone_finds_a_transition_to_the_second():
    info = ZoneInfo("Europe/Amsterdam")
    session = SessionTimeZone(
        lambda instants: [
            datetime.fromtimestamp(i, tz=info).replace(tzinfo=None) for i in instants
        ]
    )
    transition = int(datetime(2026, 3, 29, 1, tzinfo=timezone.utc).timestamp())

    assert session.offset(transition - 1) == 3600
    assert session.offset(transition) == 7200


def test_positions():
    assert gtid_position(f"{SERVER}:1-5,\n{OTHER_SERVER}:1-3") == {
        "gtid": f"{SERVER}:1-5,{OTHER_SERVER}:1-3"
    }
    assert file_position(SERVER, "binlog.000002", "154") == {
        "file": "binlog.000002",
        "pos": 154,
        "server_uuid": SERVER,
    }
    assert has_tagged_gtids(f"{SERVER}:1-5,{SERVER}:tag_a:1-2")
    assert not has_tagged_gtids(f"{SERVER}:1-5:7-9")
    assert not has_tagged_gtids("")
    assert earliest_file_position(
        [
            file_position(SERVER, "binlog.1000000", 4),
            file_position(SERVER, "binlog.999999", 900),
            file_position(SERVER, "binlog.999999", 154),
        ]
    ) == file_position(SERVER, "binlog.999999", 154)
    assert file_position(SERVER, "binlog.000001", 4, snapshot=True) == {
        "file": "binlog.000001",
        "pos": 4,
        "server_uuid": SERVER,
        "snapshot": True,
    }


def test_quoted_values():
    assert quoted_values("enum('a','it''s','x,y')") == ["a", "it's", "x,y"]
    assert quoted_values("set('a','b')") == ["a", "b"]


@pytest.mark.parametrize(
    "query, kind, names",
    [
        (
            "DROP TABLE `orders`,`other` /* generated by server */",
            DROPPED,
            {"orders", "other"},
        ),
        ("drop table if exists shop.orders", DROPPED, {"orders"}),
        ("TRUNCATE TABLE orders", TRUNCATED, {"orders"}),
        ("/* tool */ truncate `orders`", TRUNCATED, {"orders"}),
        ("RENAME TABLE orders TO orders_old", RENAMED, {"orders", "orders_old"}),
        ("ALTER TABLE orders RENAME TO archive", RENAMED, {"orders", "archive"}),
        ("ALTER TABLE orders RENAME COLUMN a TO b", ALTERED, {"orders"}),
        ("ALTER TABLE orders ADD COLUMN note text", ALTERED, {"orders"}),
        ("DROP DATABASE shop", DATABASE_DROPPED, {"shop"}),
        ("UPDATE orders SET note = 'TRUNCATE other'", STATEMENT, {"orders", "note"}),
        ("CREATE TABLE x (id int)", None, set()),
    ],
)
def test_statement_tables(query, kind, names):
    found_kind, found = statement_tables(query, DATABASE)

    assert found_kind == kind
    assert names <= {name for _, name in found}
    assert "other" not in {name for _, name in found} or "other" in names


def test_statement_tables_qualify_names_with_the_default_schema():
    _, names = statement_tables("TRUNCATE TABLE orders", "elsewhere")
    assert ("elsewhere", "orders") in names

    _, names = statement_tables("TRUNCATE TABLE `shop`.`orders`", "elsewhere")
    assert ("shop", "orders") in names


def schema_column(name, data_type, column_type=None, **attributes):
    return SchemaColumn(
        name=name,
        data_type=data_type,
        column_type=column_type or data_type,
        charset=attributes.pop("charset", None),
        primary=attributes.pop("primary", False),
        **attributes,
    )


def unnamed(column_type, **attributes):
    return column(column_type, name=None, **attributes)


def test_complete_columns_names_and_types_the_columns_of_a_table_map():
    columns = [
        unnamed(FIELD_TYPE.LONG),
        unnamed(FIELD_TYPE.VARCHAR),
        unnamed(FIELD_TYPE.ENUM),
        unnamed(FIELD_TYPE.SET),
        unnamed(FIELD_TYPE.BLOB),
    ]
    complete_columns(
        "t",
        columns,
        [
            schema_column("id", "int", "int unsigned", primary=True),
            schema_column("name", "varchar", "varchar(20)", charset="latin1"),
            schema_column("size", "enum", "enum('s','m')", charset="utf8mb4"),
            schema_column("flags", "set", "set('a','b')", charset="utf8mb4"),
            schema_column("data", "blob"),
        ],
    )

    assert [c.name for c in columns] == ["id", "name", "size", "flags", "data"]
    assert columns[0].unsigned is True
    assert columns[1].character_set_name == "latin1"
    assert columns[2].enum_values == ["", "s", "m"]
    assert columns[3].set_values == ["a", "b"]
    assert columns[4].character_set_name == "binary"


def test_complete_columns_accepts_columns_added_or_dropped_at_the_end():
    added_since = [unnamed(FIELD_TYPE.LONG)]
    complete_columns(
        "t", added_since, [schema_column("id", "int"), schema_column("new", "int")]
    )
    assert added_since[0].name == "id"

    dropped_since = [unnamed(FIELD_TYPE.LONG), unnamed(FIELD_TYPE.VARCHAR)]
    complete_columns("t", dropped_since, [schema_column("id", "int")])
    assert [c.name for c in dropped_since] == ["id", None]
    assert dropped_since[1].character_set_name == "binary"


def test_complete_columns_needs_a_resync_when_the_types_moved():
    with pytest.raises(BinlogResyncRequired, match="binlog_row_metadata=FULL") as e:
        complete_columns(
            "t",
            [unnamed(FIELD_TYPE.LONG), unnamed(FIELD_TYPE.VARCHAR)],
            [schema_column("id", "int"), schema_column("created", "datetime")],
        )
    assert e.value.table == "t"


def test_server_schema_reads_columns_tables_and_local_times():
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.fetchall.side_effect = [
        [
            ("id", "bigint", "bigint unsigned", None, "PRI", "auto_increment"),
            ("name", "varchar", "varchar(20)", "utf8mb4", "", ""),
            ("secret", "int", "int", None, "", "INVISIBLE"),
        ],
        [("orders",), ("events",)],
        [(1,)],
        [],
        [(datetime(2026, 1, 1, 1), datetime(2026, 7, 1, 2))],
    ]
    connection = MagicMock()
    connection.cursor.return_value = cursor
    settings = {"host": "h", "port": 1, "user": "u", "password": "p"}

    with patch.object(binlog.pymysql, "connect", return_value=connection) as connect:
        schema = ServerSchema(settings, DATABASE)
        columns = schema.columns("orders")
        tables = schema.existing_tables()
        sees_every_table = [schema.sees_every_table(), schema.sees_every_table()]
        times = schema.local_time([1, 2])
        schema.close()
        schema.close()

    connect.assert_called_once_with(**settings, autocommit=True)
    # The connection is checked before it is used again.
    assert connection.ping.call_count == 4
    connection.close.assert_called_once()
    assert columns == [
        schema_column("id", "bigint", "bigint unsigned", primary=True),
        schema_column("name", "varchar", "varchar(20)", charset="utf8mb4"),
        schema_column("secret", "int", invisible=True),
    ]
    assert tables == {"orders", "events"}
    assert sees_every_table == [True, False]
    assert times == [datetime(2026, 1, 1, 1), datetime(2026, 7, 1, 2)]
    assert cursor.execute.call_args_list[0].args[1] == (DATABASE, "orders")
    assert cursor.execute.call_args_list[2].args == (
        MySQLQueries().can_select_every_table(),
        (DATABASE,),
    )
    assert cursor.execute.call_args_list[4].args == (
        "SELECT FROM_UNIXTIME(%s), FROM_UNIXTIME(%s)",
        [1, 2],
    )


def test_server_schema_reads_the_tables_a_rollback_undoes():
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.fetchall.return_value = [("orders",)]
    connection = MagicMock()
    connection.cursor.return_value = cursor
    settings = {"host": "h", "port": 1, "user": "u", "password": "p"}

    with patch.object(binlog.pymysql, "connect", return_value=connection):
        tables = ServerSchema(settings, DATABASE).transactional_tables()

    assert tables == {"orders"}
    query, parameters = cursor.execute.call_args.args
    assert "e.TRANSACTIONS = 'YES'" in query
    assert parameters == (DATABASE,)


def event(klass, **attributes):
    instance = object.__new__(klass)
    instance.timestamp = 1_700_000_000
    instance.event_size = 100
    for name, value in attributes.items():
        setattr(instance, name, value)
    return instance


def table_map(table="orders", table_id=1, columns=None, schema=DATABASE, **attributes):
    if columns is None:
        columns = [
            column(FIELD_TYPE.LONG, name="id", is_primary=True),
            column(FIELD_TYPE.VARCHAR, name="note", character_set_name="utf8mb4"),
        ]
    return event(
        TableMapEvent,
        table_id=table_id,
        schema=schema,
        table=table,
        columns=columns,
        optional_metadata=Mock(visibility_list=[], primary_keys_with_prefix={}),
        **attributes,
    )


def rows_event(klass, rows, table_id=1):
    instance = event(klass, table_id=table_id)
    instance._RowsEvent__rows = rows
    return instance


def write(values, table_id=1):
    return rows_event(
        WriteRowsEvent, [{"values": values, "none_sources": {}}], table_id
    )


def gtid(number, server=SERVER):
    return event(GtidEvent, sid=bytes.fromhex(server.replace("-", "")), gno=number)


def query(text, schema=DATABASE):
    return event(QueryEvent, query=text, schema=schema.encode())


class FakeSchema:
    def __init__(
        self,
        columns=None,
        tables=("orders", "events"),
        sees_every_table=True,
        transactional=None,
    ):
        self.table_columns = columns or {}
        self.tables = set(tables)
        self.every_table_visible = sees_every_table
        self.transactional = set(tables) if transactional is None else transactional
        self.behind = 0
        self.replica_status_denied = False

    def seconds_behind_source(self):
        if isinstance(self.behind, Exception):
            raise self.behind
        return self.behind

    def transactional_tables(self):
        return self.transactional

    def columns(self, table):
        return self.table_columns.get(table, [])

    def existing_tables(self):
        return self.tables

    def sees_every_table(self):
        return self.every_table_visible

    def local_time(self, instants):
        return [datetime.utcfromtimestamp(instant) for instant in instants]

    def close(self):
        pass


def translator(position=None, schema=None, tables=("orders", "events"), **limits):
    return BinlogTranslator(
        DATABASE,
        tables,
        position or {"gtid": f"{SERVER}:1-5"},
        schema or FakeSchema(),
        Mock(),
        **limits,
    )


def read(t, *events):
    items = []
    for binlog_event in events:
        items += t.handle(binlog_event)
    return items


def changed(t, binlog_event, *position):
    """The changes of a row event, which the translator holds until the transaction commits."""
    held = len(t._transaction.changes)
    assert t.handle(binlog_event, *position) == []
    return t._transaction.changes[held:]


def notes(items):
    """The `note` of every row that was inserted, in order."""
    return [
        row.after["note"]
        for item in items
        if isinstance(item, RowChanges)
        for row in item.rows
    ]


def test_translator_turns_a_transaction_into_changes_and_a_commit():
    t = translator()
    items = []
    for binlog_event in (
        gtid(6),
        query("BEGIN"),
        table_map(),
        write({"id": 1, "note": "a"}),
        rows_event(
            UpdateRowsEvent,
            [
                {
                    "before_values": {"id": 1, "note": "a"},
                    "before_none_sources": {},
                    "after_values": {"id": 2, "note": None},
                    "after_none_sources": {"note": NONE_SOURCE.NULL},
                }
            ],
        ),
        rows_event(
            DeleteRowsEvent, [{"values": {"id": 2, "note": None}, "none_sources": {}}]
        ),
        event(XidEvent),
    ):
        items += t.handle(binlog_event)

    changes = [row for item in items[:-1] for row in item.rows]
    assert [item.table for item in items[:-1]] == ["orders"] * 3
    assert items[0].primary_key == ["id"]
    assert items[0].timestamp == 1_700_000_000
    assert [(c.operation, c.before, c.after) for c in changes] == [
        (INSERT, None, {"id": 1, "note": "a"}),
        (UPDATE, {"id": 1, "note": "a"}, {"id": 2, "note": None}),
        (DELETE, {"id": 2, "note": None}, None),
    ]
    assert items[-1] == Commit({"gtid": f"{SERVER}:1-6"})
    assert t.position == {"gtid": f"{SERVER}:1-6"}


def test_translator_moves_the_position_past_transactions_of_other_tables():
    t = translator()
    items = []
    for binlog_event in (
        gtid(6),
        query("BEGIN"),
        table_map("unrelated", table_id=9),
        write({"id": 1}, table_id=9),
        table_map("orders", schema="other_database", table_id=10),
        write({"id": 1}, table_id=10),
        event(XidEvent),
        gtid(1, OTHER_SERVER),
        query("BEGIN"),
        query("COMMIT"),
        event(HeartbeatLogEvent),
    ):
        items += t.handle(binlog_event)

    assert items == [
        Commit({"gtid": f"{SERVER}:1-6"}),
        Commit({"gtid": f"{SERVER}:1-6,{OTHER_SERVER}:1"}),
    ]


def test_translator_does_not_add_a_gtid_twice():
    t = translator()
    for _ in range(2):
        t.handle(gtid(6))
        assert t.handle(event(XidEvent)) == [Commit({"gtid": f"{SERVER}:1-6"})]


def test_translator_tracks_file_positions():
    start = file_position(SERVER, "binlog.000002", 154)
    t = translator(start)

    rotated = t.handle(event(RotateEvent, next_binlog="binlog.000002", position=154))
    assert rotated == [Commit(start)]

    t.handle(query("BEGIN"))
    t.handle(table_map())
    assert t.handle(write({"id": 1, "note": "a"})) == []
    # A rotation never happens inside a transaction, so this one is not a position.
    assert t.handle(event(RotateEvent, next_binlog="x", position=4)) == []
    t.handle(table_map())
    changes, commit = t.handle(event(XidEvent), "binlog.000002", 500)
    assert changes.table == "orders"
    assert commit == Commit(file_position(SERVER, "binlog.000002", 500))
    assert t.handle(event(RotateEvent, next_binlog="binlog.000003", position=4)) == [
        Commit(file_position(SERVER, "binlog.000003", 4))
    ]


def window_translator(barriers=None, schema=None):
    """A translator that reads the transactions between 100 and 500 of the file of a full sync again."""
    t = translator(
        file_position(SERVER, "binlog.000002", 500, snapshot=True), schema=schema
    )
    t.enter_window(SnapshotWindow("binlog.000002", 100, 500, barriers or {}))
    return t


def test_translator_keeps_the_position_of_the_full_sync_until_it_passed_it():
    stored = file_position(SERVER, "binlog.000002", 500, snapshot=True)
    t = window_translator()
    assert t.resume_position == file_position(SERVER, "binlog.000002", 100)

    announced = event(
        RotateEvent, next_binlog="binlog.000002", position=100, timestamp=0
    )
    assert t.handle(announced, "binlog.000002", 100) == [Commit(stored)]
    t.handle(query("BEGIN"), "binlog.000002", 150)
    t.handle(table_map(), "binlog.000002", 200)
    assert t.handle(write({"id": 1, "note": "a"}), "binlog.000002", 250) == []
    changes, commit = t.handle(event(XidEvent), "binlog.000002", 300)
    assert changes.rows[0].after == {"id": 1, "note": "a"}
    assert commit == Commit(stored)
    assert t.resume_position == file_position(SERVER, "binlog.000002", 100)

    passed = file_position(SERVER, "binlog.000002", 500)
    assert t.handle(event(XidEvent), "binlog.000002", 500) == [Commit(passed)]
    assert t.resume_position == passed
    assert t.handle(event(XidEvent), "binlog.000002", 600) == [
        Commit(file_position(SERVER, "binlog.000002", 600))
    ]


def test_translator_skips_changes_a_ddl_statement_proves_to_be_in_the_full_sync():
    t = window_translator({"orders": 300})
    t.handle(table_map("orders", table_id=1), "binlog.000002", 200)
    assert changed(t, write({"id": 1, "note": "a"}), "binlog.000002", 250) == []
    t.handle(table_map("events", table_id=2), "binlog.000002", 260)
    assert len(changed(t, write({"id": 1, "note": "a"}, 2), "binlog.000002", 270)) == 1

    t.handle(table_map("orders", table_id=3), "binlog.000002", 350)
    assert len(changed(t, write({"id": 2, "note": "b"}, 3), "binlog.000002", 400)) == 1


@pytest.mark.parametrize(
    "statement",
    [
        "TRUNCATE TABLE orders",
        "DROP TABLE `orders`",
        "RENAME TABLE orders TO old_orders",
        "DROP DATABASE shop",
        "ALTER TABLE orders ADD COLUMN x int",
    ],
)
def test_translator_does_not_fail_for_ddl_from_before_the_full_sync(statement):
    schema = FakeSchema(tables=())
    t = window_translator(schema=schema)

    assert len(t.handle(query(statement), "binlog.000002", 300)) == 1
    t._logger.warning.assert_not_called()
    # The same statement after the position of the full sync is a change the stream can't follow.
    with pytest.raises(BinlogResyncRequired):
        t.handle(query("TRUNCATE TABLE orders"), "binlog.000002", 600)


def test_translator_leaves_tables_with_unreadable_changes_to_the_full_sync():
    t = window_translator({"orders": 350, "events": 350})
    t.handle(table_map(), "binlog.000002", 200)
    assert changed(t, write({"id": 1, "note": "a"}), "binlog.000002", 250) == []
    t.handle(query("BEGIN"), "binlog.000002", 260)
    assert t.handle(query("UPDATE orders SET note = 'x'"), "binlog.000002", 300) == []
    t.handle(event(XidEvent), "binlog.000002", 310)
    compressed = event(NotImplementedEvent, event_type=TRANSACTION_PAYLOAD_EVENT)
    assert t.handle(compressed, "binlog.000002", 350) == []

    # Changes that the scan did not see as unreadable still fail, also before the position of the full sync.
    t.handle(table_map(), "binlog.000002", 400)
    minimal_image = rows_event(
        WriteRowsEvent,
        [{"values": {"id": 1, "note": None}, "none_sources": {"note": "cols bitmap"}}],
    )
    with pytest.raises(BinlogResyncRequired, match="binlog_row_image=FULL"):
        t.handle(minimal_image, "binlog.000002", 450)
    with pytest.raises(BinlogResyncRequired, match="row format"):
        t.handle(query("UPDATE orders SET note = 'x'"), "binlog.000002", 460)
    with pytest.raises(BinlogResyncRequired, match="compressed"):
        t.handle(compressed, "binlog.000002", 470)


def test_translator_fails_for_columns_that_changed_after_the_full_sync():
    schema = FakeSchema({"orders": [schema_column("id", "datetime", primary=True)]})
    t = window_translator(schema=schema)

    with pytest.raises(BinlogResyncRequired, match="binlog_row_metadata=FULL"):
        t.handle(table_map(columns=[unnamed(FIELD_TYPE.LONG)]), "binlog.000002", 200)


def test_translator_ignores_tagged_gtids_and_unknown_events_with_file_positions():
    t = translator(file_position(SERVER, "binlog.000002", 154))

    assert t.handle(event(NotImplementedEvent, event_type=GTID_TAGGED_LOG_EVENT)) == []
    assert t.handle(event(NotImplementedEvent, event_type=0x22)) == []


@pytest.mark.parametrize(
    "event_type, reason",
    [
        (TRANSACTION_PAYLOAD_EVENT, "binlog_transaction_compression=OFF"),
        (GTID_TAGGED_LOG_EVENT, "tagged GTID"),
    ],
)
def test_translator_needs_a_resync_for_events_it_can_not_read(event_type, reason):
    with pytest.raises(BinlogResyncRequired, match=reason) as e:
        translator().handle(event(NotImplementedEvent, event_type=event_type))
    assert e.value.table is None


def test_translator_needs_a_resync_for_a_partial_json_update():
    t = translator()
    t.handle(table_map())

    with pytest.raises(BinlogResyncRequired, match="binlog_row_value_options") as e:
        t.handle(event(PartialUpdateRowsEvent, table_id=1))
    assert e.value.table == "orders"
    assert t.handle(event(PartialUpdateRowsEvent, table_id=77)) == []


def test_translator_needs_a_resync_for_a_row_without_all_columns():
    t = translator()
    t.handle(table_map())
    minimal_image = rows_event(
        UpdateRowsEvent,
        [
            {
                "before_values": {"id": 1, "note": None},
                "before_none_sources": {"note": NONE_SOURCE.COLS_BITMAP},
                "after_values": {"id": None, "note": "b"},
                "after_none_sources": {"id": NONE_SOURCE.COLS_BITMAP},
            }
        ],
    )

    with pytest.raises(BinlogResyncRequired, match="binlog_row_image=FULL") as e:
        t.handle(minimal_image)
    assert e.value.table == "orders"


@pytest.mark.parametrize(
    "statement, reason",
    [
        ("TRUNCATE TABLE orders", "truncated"),
        ("DROP TABLE `orders` /* generated by server */", "dropped"),
        ("RENAME TABLE orders TO old_orders", "renamed"),
        ("ALTER TABLE orders RENAME TO old_orders", "renamed"),
        ("UPDATE orders SET note = 'x'", "not logged in row format"),
    ],
)
def test_translator_needs_a_resync_when_rows_change_without_row_events(
    statement, reason
):
    with pytest.raises(BinlogResyncRequired, match=reason) as e:
        translator().handle(query(statement))
    assert e.value.table == "orders"


def test_translator_needs_a_resync_of_every_table_when_the_database_is_dropped():
    with pytest.raises(BinlogResyncRequired, match="database 'shop' was dropped") as e:
        translator().handle(query("DROP DATABASE shop", schema=""))
    assert e.value.table is None

    assert len(translator().handle(query("DROP DATABASE other", schema=""))) == 1


def test_translator_needs_a_resync_when_a_table_is_gone_after_ddl():
    t = translator(schema=FakeSchema(tables=("orders",)))

    with pytest.raises(BinlogResyncRequired, match="does not exist anymore") as e:
        t.handle(query("ALTER TABLE unrelated ADD COLUMN x int"))
    assert e.value.table == "events"


def test_translator_fails_without_a_resync_when_a_table_may_be_hidden_from_the_user():
    """A user without SELECT on the whole database does not see a table it lost its privilege on."""
    t = translator(schema=FakeSchema(tables=("orders",), sees_every_table=False))

    with pytest.raises(BinlogError, match="can't see table 'events' anymore"):
        t.handle(query("REVOKE SELECT ON shop.events FROM 'admin'@'%'"))

    with pytest.raises(BinlogResyncRequired, match="table 'events' was dropped"):
        t.handle(query("DROP TABLE events"))


def test_translator_commits_after_ddl_and_reads_the_columns_again():
    t = translator()
    t.handle(table_map())
    t.handle(gtid(6))

    assert t.handle(query("ALTER TABLE orders ADD COLUMN total int")) == [
        Commit({"gtid": f"{SERVER}:1-6"})
    ]
    assert "Table 'orders' was altered" in t._logger.warning.call_args.args[0]
    # Statements of other databases do not check the tables.
    t.handle(gtid(7))
    assert t.handle(query("TRUNCATE TABLE orders", schema="other")) == [
        Commit({"gtid": f"{SERVER}:1-7"})
    ]

    wider = table_map(
        columns=[
            column(FIELD_TYPE.LONG, name="id", is_primary=True),
            column(FIELD_TYPE.VARCHAR, name="note"),
            column(FIELD_TYPE.LONG, name="total"),
        ],
        table_id=2,
    )
    t.handle(wider)
    (changes,) = changed(t, write({"id": 1, "note": "a", "total": 3}, table_id=2))
    assert changes.rows[0].after == {"id": 1, "note": "a", "total": 3}


def test_translator_does_not_commit_statements_inside_a_transaction():
    t = translator()
    t.handle(query("BEGIN"))

    assert t.handle(query("SAVEPOINT a")) == []
    assert t.handle(query("CREATE TEMPORARY TABLE tmp (id int)")) == []
    assert len(t.handle(query("COMMIT"))) == 1
    assert len(t.handle(query("XA COMMIT 'x'"))) == 1


def xa_transaction(number, one_phase, table="orders", xid="X'78',X'',1", note="a"):
    """The events of an XA transaction, without a GTID when `number` is `None`."""
    return [
        *([] if number is None else [gtid(number)]),
        query(f"XA START {xid}"),
        table_map(table=table),
        write({"id": 1, "note": note}),
        query(f"XA END {xid}"),
        event(XAPrepareEvent, one_phase=one_phase),
    ]


def test_translator_hands_over_the_rows_of_a_transaction_when_it_commits():
    t = translator()
    t.handle(gtid(6))
    t.handle(query("BEGIN"))
    t.handle(table_map())

    assert t.handle(write({"id": 1, "note": "a"})) == []
    assert t.handle(write({"id": 2, "note": "b"})) == []
    items = t.handle(query("COMMIT"))

    assert notes(items) == ["a", "b"]
    assert [item.size for item in items[:-1]] == [100, 100]
    assert items[-1] == Commit({"gtid": f"{SERVER}:1-6"})


def test_translator_drops_the_rows_of_a_transaction_that_is_rolled_back():
    t = translator()
    items = read(
        t,
        gtid(6),
        query("BEGIN"),
        table_map(),
        write({"id": 1, "note": "a"}),
        query("ROLLBACK"),
        gtid(7),
        query("BEGIN"),
        table_map(),
        write({"id": 2, "note": "b"}),
        event(XidEvent),
    )

    assert notes(items) == ["b"]
    assert [item for item in items if isinstance(item, Commit)] == [
        Commit({"gtid": f"{SERVER}:1-6"}),
        Commit({"gtid": f"{SERVER}:1-7"}),
    ]


@pytest.mark.parametrize(
    "rollback",
    ["ROLLBACK TO `a`", "ROLLBACK TO SAVEPOINT a", "rollback work to savepoint `A`"],
)
def test_translator_drops_the_rows_after_a_savepoint_that_is_rolled_back_to(rollback):
    start = file_position(SERVER, "binlog.000002", 154)
    t = translator(start)
    t.handle(query("BEGIN"))
    t.handle(table_map())
    t.handle(write({"id": 1, "note": "before"}))
    t.handle(query("SAVEPOINT `a`"))
    t.handle(write({"id": 2, "note": "undone"}))
    t.handle(query("SAVEPOINT `b`"))
    t.handle(write({"id": 3, "note": "undone too"}))

    # The transaction goes on, so this is not a position.
    assert t.handle(query(rollback), "binlog.000002", 400) == []
    assert t.position == start
    t.handle(write({"id": 4, "note": "after"}))
    items = t.handle(event(XidEvent), "binlog.000002", 500)

    assert notes(items) == ["before", "after"]
    assert items[-1] == Commit(file_position(SERVER, "binlog.000002", 500))


def test_translator_keeps_a_savepoint_it_rolled_back_to():
    t = translator()
    t.handle(query("BEGIN"))
    t.handle(table_map())
    t.handle(query("SAVEPOINT `a`"))
    t.handle(write({"id": 1, "note": "undone"}))
    t.handle(query("ROLLBACK TO `a`"))
    t.handle(write({"id": 2, "note": "undone again"}))
    t.handle(query("ROLLBACK TO `a`"))
    t.handle(write({"id": 3, "note": "kept"}))

    assert notes(t.handle(event(XidEvent))) == ["kept"]


def test_translator_keeps_the_savepoints_before_the_one_it_rolled_back_to():
    t = translator()
    t.handle(query("BEGIN"))
    t.handle(table_map())
    t.handle(query("SAVEPOINT `first`"))
    t.handle(query("SAVEPOINT `second`"))
    t.handle(query("SAVEPOINT `third`"))
    t.handle(write({"id": 1, "note": "undone"}))
    t.handle(query("ROLLBACK TO `second`"))
    t.handle(write({"id": 2, "note": "undone too"}))
    t.handle(query("ROLLBACK TO `first`"))
    t.handle(write({"id": 3, "note": "kept"}))

    # The third one went with the rollback to the second.
    with pytest.raises(BinlogResyncRequired, match="savepoint"):
        t.handle(query("ROLLBACK TO `third`"))


def test_translator_needs_a_resync_after_a_rollback_to_a_savepoint_it_did_not_read():
    t = translator()
    t.handle(query("BEGIN"))
    t.handle(table_map())
    t.handle(write({"id": 1, "note": "a"}))

    with pytest.raises(BinlogResyncRequired, match="savepoint"):
        t.handle(query("ROLLBACK TO `a`"))


def test_translator_keeps_the_rows_of_tables_a_rollback_does_not_undo():
    schema = FakeSchema(transactional={"orders"})
    t = translator(schema=schema)
    items = read(
        t,
        query("BEGIN"),
        table_map(),
        table_map("events", table_id=2),
        write({"id": 1, "note": "innodb"}),
        write({"id": 1, "note": "myisam"}, table_id=2),
        query("SAVEPOINT `a`"),
        write({"id": 2, "note": "innodb after"}),
        write({"id": 2, "note": "myisam after"}, table_id=2),
        query("ROLLBACK TO `a`"),
        event(XidEvent),
        query("BEGIN"),
        write({"id": 3, "note": "innodb rolled back"}),
        write({"id": 3, "note": "myisam rolled back"}, table_id=2),
        query("ROLLBACK"),
    )

    assert notes(items) == [
        "innodb",
        "myisam",
        "myisam after",
        "myisam rolled back",
    ]


def test_translator_holds_a_prepared_xa_transaction_until_it_is_committed():
    t = translator()
    prepared = read(t, *xa_transaction(6, one_phase=False))

    # A restart has to read the prepared transaction again, so its GTID stays out of the position.
    assert prepared == [Commit({"gtid": f"{SERVER}:1-5"})]

    other = read(
        t,
        gtid(7),
        query("BEGIN"),
        table_map(),
        write({"id": 2, "note": "other"}),
        event(XidEvent),
    )
    assert notes(other) == ["other"]
    assert other[-1] == Commit({"gtid": f"{SERVER}:1-5:7"})

    committed = read(t, gtid(8), query("XA COMMIT X'78',X'',1"))
    assert notes(committed) == ["a"]
    assert committed[-1] == Commit({"gtid": f"{SERVER}:1-8"})


def test_translator_drops_a_prepared_xa_transaction_that_is_rolled_back():
    t = translator()
    read(t, *xa_transaction(6, one_phase=False))

    assert read(t, gtid(7), query("XA ROLLBACK X'78',X'',1")) == [
        Commit({"gtid": f"{SERVER}:1-7"})
    ]
    # The identifier is free again and belongs to another transaction.
    read(t, *xa_transaction(8, one_phase=False))
    assert notes(read(t, gtid(9), query("XA COMMIT X'78',X'',1"))) == ["a"]


def test_translator_tells_prepared_xa_transactions_apart():
    t = translator()
    read(
        t,
        *xa_transaction(6, one_phase=False, xid="X'31',X'',1", note="one"),
        *xa_transaction(7, one_phase=False, xid="X'32',X'',1", note="two"),
    )

    assert notes(read(t, gtid(8), query("XA COMMIT X'32',X'',1"))) == ["two"]
    assert t.position == {"gtid": f"{SERVER}:1-5:7-8"}
    assert notes(read(t, gtid(9), query("XA COMMIT X'31',X'',1"))) == ["one"]
    assert t.position == {"gtid": f"{SERVER}:1-9"}


def test_translator_keeps_a_file_position_before_a_prepared_xa_transaction():
    start = file_position(SERVER, "binlog.000002", 154)
    t = translator(start)
    *transaction, prepare = xa_transaction(None, one_phase=False)
    read(t, *transaction)

    assert t.handle(prepare, "binlog.000002", 300) == [Commit(start)]
    t.handle(query("BEGIN"))
    assert t.handle(event(XidEvent), "binlog.000002", 400) == [Commit(start)]
    # Also not in the next file.
    assert t.handle(event(RotateEvent, next_binlog="binlog.000003", position=4)) == [
        Commit(start)
    ]

    items = t.handle(query("XA COMMIT X'78',X'',1"), "binlog.000003", 200)
    assert notes(items) == ["a"]
    assert items[-1] == Commit(file_position(SERVER, "binlog.000003", 200))


def test_translator_keeps_a_file_position_at_the_earliest_prepared_xa_transaction():
    start = file_position(SERVER, "binlog.000002", 154)
    t = translator(start)
    *first, first_prepare = xa_transaction(None, one_phase=False, xid="X'31',X'',1")
    *second, second_prepare = xa_transaction(None, one_phase=False, xid="X'32',X'',1")
    read(t, *first)
    t.handle(first_prepare, "binlog.000002", 300)
    read(t, *second)
    t.handle(second_prepare, "binlog.000002", 450)

    assert t.handle(query("XA ROLLBACK X'31',X'',1"), "binlog.000002", 500) == [
        Commit(file_position(SERVER, "binlog.000002", 300))
    ]
    assert t.handle(query("XA COMMIT X'32',X'',1"), "binlog.000002", 550)[-1] == (
        Commit(file_position(SERVER, "binlog.000002", 550))
    )


@pytest.mark.parametrize(
    "position",
    [{"gtid": f"{SERVER}:1-5:7"}, file_position(SERVER, "binlog.000002", 154)],
    ids=["gtid", "file"],
)
def test_translator_reads_a_prepared_xa_transaction_again_after_a_restart(position):
    # The position a stream saved while the transaction was prepared.
    t = translator(position)
    *transaction, prepare = xa_transaction(6, one_phase=False)
    read(t, *transaction)
    t.handle(prepare, "binlog.000002", 300)

    items = t.handle(query("XA COMMIT X'78',X'',1"), "binlog.000002", 600)

    assert notes(items) == ["a"]


def test_translator_keeps_prepared_xa_transactions_when_it_connects_again():
    start = file_position(SERVER, "binlog.000002", 154)
    t = translator(start)
    *transaction, prepare = xa_transaction(None, one_phase=False)
    read(t, *transaction)
    t.handle(prepare, "binlog.000002", 300)
    t.handle(query("BEGIN"))
    t.handle(event(XidEvent), "binlog.000002", 400)

    t.reset()
    # The new connection reads from the position, which is before the prepared transaction.
    assert t.resume_position == start
    read(t, *transaction)
    assert t.handle(prepare, "binlog.000002", 300) == [Commit(start)]
    t.handle(query("BEGIN"))
    assert t.handle(event(XidEvent), "binlog.000002", 400) == [Commit(start)]

    assert notes(t.handle(query("XA COMMIT X'78',X'',1"), "binlog.000002", 500)) == [
        "a"
    ]


def test_translator_keeps_the_position_of_the_full_sync_for_an_xa_transaction_prepared_before_it():
    stored = file_position(SERVER, "binlog.000002", 500, snapshot=True)
    t = window_translator()
    *transaction, prepare = xa_transaction(None, one_phase=False)
    for binlog_event in transaction:
        t.handle(binlog_event, "binlog.000002", 150)
    t.handle(prepare, "binlog.000002", 200)

    # A restart reads the range before the full sync again, which has the prepared transaction.
    t.handle(query("BEGIN"), "binlog.000002", 550)
    assert t.handle(event(XidEvent), "binlog.000002", 600) == [Commit(stored)]

    items = t.handle(query("XA COMMIT X'78',X'',1"), "binlog.000002", 700)
    assert notes(items) == ["a"]
    assert items[-1] == Commit(file_position(SERVER, "binlog.000002", 700))


@pytest.mark.parametrize("limit", [{"max_rows": 2}, {"max_bytes": 250}])
def test_translator_needs_a_resync_for_a_transaction_it_can_not_hold(limit):
    t = translator(**limit)
    t.handle(query("BEGIN"))
    t.handle(table_map())
    t.handle(write({"id": 1, "note": "a"}))
    t.handle(write({"id": 2, "note": "b"}))

    with pytest.raises(BinlogResyncRequired, match="holds in memory") as e:
        t.handle(write({"id": 3, "note": "c"}))
    assert e.value.table is None


def test_translator_keeps_the_position_for_a_transaction_it_can_not_hold_before_the_full_sync():
    t = window_translator()
    t._max_rows = 2
    t.handle(query("BEGIN"), "binlog.000002", 150)
    t.handle(table_map(), "binlog.000002", 200)
    t.handle(write({"id": 1, "note": "a"}), "binlog.000002", 250)
    t.handle(write({"id": 2, "note": "b"}), "binlog.000002", 300)

    # The next full sync would take a position after this transaction too, and the stream would read it again.
    with pytest.raises(BinlogError, match="FLUSH BINARY LOGS") as e:
        t.handle(write({"id": 3, "note": "c"}), "binlog.000002", 350)
    assert "Rows of a transaction held by streaming syncs" in str(e.value)
    assert "2 rows" in str(e.value)

    # After the position of the full sync a transaction that can't be held is what a full sync reads.
    t = window_translator()
    t._max_rows = 2
    t.handle(event(XidEvent), "binlog.000002", 500)
    t.handle(query("BEGIN"), "binlog.000002", 550)
    t.handle(table_map(), "binlog.000002", 600)
    t.handle(write({"id": 1, "note": "a"}), "binlog.000002", 650)
    t.handle(write({"id": 2, "note": "b"}), "binlog.000002", 700)
    with pytest.raises(BinlogResyncRequired, match="holds in memory"):
        t.handle(write({"id": 3, "note": "c"}), "binlog.000002", 750)


def test_translator_counts_prepared_xa_transactions_as_held_rows():
    t = translator(max_rows=2)
    read(
        t,
        *xa_transaction(6, one_phase=False, xid="X'31',X'',1"),
        *xa_transaction(7, one_phase=False, xid="X'32',X'',1"),
        gtid(8),
        query("XA ROLLBACK X'31',X'',1"),
        query("BEGIN"),
        table_map(),
        write({"id": 1, "note": "a"}),
    )

    with pytest.raises(BinlogResyncRequired, match="holds in memory"):
        t.handle(write({"id": 2, "note": "b"}))


def test_translator_commits_an_xa_transaction_that_is_committed_in_one_phase():
    t = translator()
    items = []
    for binlog_event in xa_transaction(6, one_phase=True):
        items += t.handle(binlog_event)

    assert items[0].rows[0].after == {"id": 1, "note": "a"}
    assert items[1:] == [Commit({"gtid": f"{SERVER}:1-6"})]


def test_translator_moves_past_a_prepared_xa_transaction_of_other_tables():
    t = translator()
    items = []
    for binlog_event in [
        *xa_transaction(6, one_phase=False, table="unrelated"),
        gtid(7),
        query("XA ROLLBACK X'78',X'',1"),
        # The changes of an earlier transaction do not count for the next one.
        gtid(8),
        query("BEGIN"),
        table_map(),
        write({"id": 2, "note": "b"}),
        event(XidEvent),
        *xa_transaction(9, one_phase=False, table="unrelated"),
    ]:
        items += t.handle(binlog_event)

    assert [type(item) for item in items] == [
        Commit,
        Commit,
        RowChanges,
        Commit,
        Commit,
    ]
    assert t.position == {"gtid": f"{SERVER}:1-9"}


def test_translator_needs_a_resync_when_the_primary_key_changes():
    t = translator()
    t.handle(table_map())
    changed_key = table_map(
        columns=[
            column(FIELD_TYPE.LONG, name="id"),
            column(FIELD_TYPE.VARCHAR, name="note", is_primary=True),
        ],
        table_id=2,
    )

    with pytest.raises(BinlogResyncRequired, match="primary key") as e:
        t.handle(changed_key)
    assert e.value.table == "orders"

    without_key = table_map(
        "events", columns=[column(FIELD_TYPE.LONG, name="id")], table_id=3
    )
    with pytest.raises(BinlogResyncRequired, match="primary key"):
        t.handle(without_key)


def test_translator_leaves_invisible_columns_out_and_reads_prefix_keys():
    t = translator()
    t.handle(
        event(
            TableMapEvent,
            table_id=1,
            schema=DATABASE,
            table="orders",
            columns=[
                column(FIELD_TYPE.VARCHAR, name="id"),
                column(FIELD_TYPE.LONG, name="hidden"),
            ],
            optional_metadata=Mock(
                visibility_list=[True, False], primary_keys_with_prefix={0: 10}
            ),
        )
    )
    (changes,) = changed(t, write({"id": "a", "hidden": 5}))

    assert changes.primary_key == ["id"]
    assert changes.rows[0].after == {"id": "a"}


def test_translator_names_columns_from_the_table_when_the_binlog_has_no_names():
    schema = FakeSchema(
        {
            "orders": [
                schema_column("id", "bigint", "bigint unsigned", primary=True),
                schema_column("flags", "set", "set('a','b')"),
                schema_column("secret", "int", invisible=True),
                schema_column("doc", "json"),
            ]
        }
    )
    t = translator(schema=schema)

    def bare_table_map():
        return table_map(
            columns=[
                unnamed(FIELD_TYPE.LONGLONG),
                unnamed(FIELD_TYPE.SET),
                unnamed(FIELD_TYPE.LONG),
                unnamed(FIELD_TYPE.JSON),
            ]
        )

    first = bare_table_map()
    t.handle(first)
    assert [c.name for c in first.columns] == ["id", "flags", "secret", "doc"]
    assert first.columns[0].unsigned is True
    assert first.columns[3].type == FIELD_TYPE.BLOB

    # Every table map has new columns, which are completed from the schema that was read once.
    schema.table_columns = {}
    second = bare_table_map()
    t.handle(second)
    assert [c.name for c in second.columns] == ["id", "flags", "secret", "doc"]
    assert second.columns[3].character_set_name == "binary"

    (changes,) = changed(
        t, write({"id": 1, "flags": {"b", "a"}, "secret": 1, "doc": b"\x04\x01"})
    )
    assert changes.primary_key == ["id"]
    assert changes.rows[0].after == {"id": 1, "flags": "a,b", "doc": "true"}


def test_translator_needs_a_resync_when_an_unnamed_table_is_gone():
    t = translator(schema=FakeSchema())

    with pytest.raises(BinlogResyncRequired, match="does not exist anymore"):
        t.handle(table_map(columns=[unnamed(FIELD_TYPE.LONG)]))


def test_translator_fails_without_a_resync_when_an_unnamed_table_may_be_hidden_from_the_user():
    t = translator(schema=FakeSchema(sees_every_table=False))

    with pytest.raises(BinlogError, match="can't see table 'orders' anymore"):
        t.handle(table_map(columns=[unnamed(FIELD_TYPE.LONG)]))


def test_translator_keeps_table_maps_when_the_client_connects_again():
    t = translator(file_position(SERVER, "binlog.000002", 154))
    t.handle(query("BEGIN"))
    t.handle(table_map())

    # The client continues inside the transaction, the server starts with a rotation without a time.
    announced = event(
        RotateEvent, next_binlog="binlog.000002", position=300, timestamp=0
    )
    t.handle(announced)
    t._logger.warning.assert_not_called()
    t.handle(announced)
    assert "lost and made again" in t._logger.warning.call_args.args[0]
    (changes,) = changed(t, write({"id": 1, "note": "a"}))
    assert changes.table == "orders"

    t.handle(event(XidEvent), "binlog.000002", 500)
    t.handle(event(RotateEvent, next_binlog="binlog.000003", position=4))
    assert changed(t, write({"id": 2, "note": "b"})) == []


def test_translator_does_not_trust_a_table_number_that_was_given_out_again():
    t = translator()
    t.handle(table_map("orders", table_id=5))
    t.handle(
        table_map(
            "events",
            table_id=5,
            columns=[
                column(FIELD_TYPE.LONG, name="seq", is_primary=True),
                column(FIELD_TYPE.VARCHAR, name="kind"),
            ],
        )
    )
    (changes,) = changed(t, write({"seq": 1, "kind": "a"}, table_id=5))
    assert changes.table == "events"
    assert changes.primary_key == ["seq"]

    t.handle(table_map("unrelated", table_id=5))
    assert changed(t, write({"id": 1}, table_id=5)) == []


def test_translator_reset_forgets_the_open_transaction():
    t = translator()
    t.handle(gtid(9))
    t.handle(query("BEGIN"))
    t.handle(table_map())
    t.reset()

    assert changed(t, write({"id": 1, "note": "a"})) == []
    assert t.handle(event(XidEvent)) == [Commit({"gtid": f"{SERVER}:1-5"})]


async def test_change_buffer_makes_the_writer_wait_while_it_is_full():
    buffer = ChangeBuffer(asyncio.get_running_loop(), max_rows=2, max_bytes=1000)
    stopped = threading.Event()
    written = []

    def writer():
        for item in range(5):
            if not buffer.put(item, 1, 10, stopped):
                return
            written.append(item)

    thread = threading.Thread(target=writer)
    thread.start()
    while len(written) < 2:
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.1)
    assert written == [0, 1]
    assert len(buffer) == 2

    assert [await buffer.get(1) for _ in range(5)] == [0, 1, 2, 3, 4]
    assert await buffer.get(0.01) is None
    await asyncio.to_thread(thread.join)


async def test_change_buffer_takes_one_item_that_is_larger_than_its_limit():
    buffer = ChangeBuffer(asyncio.get_running_loop(), max_rows=2, max_bytes=10)
    stopped = threading.Event()

    assert await asyncio.to_thread(buffer.put, "big", 5, 1000, stopped)
    assert await buffer.get(1) == "big"


async def test_change_buffer_releases_a_writer_that_is_stopped():
    buffer = ChangeBuffer(asyncio.get_running_loop(), max_rows=1, max_bytes=10)
    stopped = threading.Event()
    assert await asyncio.to_thread(buffer.put, "a", 1, 1, stopped)

    waiting = asyncio.create_task(asyncio.to_thread(buffer.put, "b", 1, 1, stopped))
    await asyncio.sleep(0.05)
    stopped.set()

    assert await waiting is False
    assert len(buffer) == 1


class FakeStream:
    """Stands in for the replication client: yields the events of a script, a callable is called and an exception raised."""

    opened = []

    def __init__(self, script, **settings):
        self.settings = settings
        self.auto_position = settings.get("auto_position")
        self.log_file = settings.get("log_file")
        self.log_pos = settings.get("log_pos")
        self._script = iter(script)
        self.closed = False
        self.released = threading.Event()
        self._stream_connection = Mock()
        self._stream_connection._sock.shutdown.side_effect = lambda *_: (
            self.released.set()
        )

    def __iter__(self):
        return self

    def __next__(self):
        step = next(self._script, None)
        if step is None and self.settings.get("blocking") is False:
            raise StopIteration
        if step is None:
            # Waits for the next event like a blocking read.
            self.released.wait(30)
            raise pymysql.OperationalError(2013, "Lost connection")
        if isinstance(step, BaseException):
            raise step
        if callable(step):
            step()
            return next(self)
        if hasattr(step, "packet"):
            self.log_pos = step.packet.log_pos
        return step

    def close(self):
        self.closed = True


def fake_streams(*scripts):
    scripts = list(scripts)
    opened = []

    def open_stream(**settings):
        stream = FakeStream(scripts.pop(0) if scripts else [], **settings)
        opened.append(stream)
        return stream

    return opened, patch.object(binlog, "BinLogStreamReader", side_effect=open_stream)


def reader(position=None, **settings):
    return BinlogReader(
        connection_settings={"host": "h", "port": 1, "user": "u", "password": "p"},
        database=DATABASE,
        tables=["orders"],
        position=position or {"gtid": f"{SERVER}:1-5"},
        logger_=Mock(),
        **settings,
    )


@pytest.fixture(autouse=True)
def no_server():
    with (
        patch.object(binlog, "ServerSchema", return_value=FakeSchema()),
        patch.object(binlog, "RECONNECT_BACKOFF_SECONDS", 0),
    ):
        yield


TRANSACTION = [
    gtid(6),
    query("BEGIN"),
    table_map(),
    write({"id": 1, "note": "a"}),
    event(XidEvent),
]


async def test_reader_hands_over_changes_and_stops_its_thread():
    opened, streams = fake_streams(TRANSACTION)
    with streams:
        async with reader() as r:
            changes = await r.get(5)
            commit = await r.get(5)
            assert await r.get(0.01) is None
            assert not r.pending()
            thread = r._thread

    assert isinstance(changes, RowChanges)
    assert changes.rows[0].after == {"id": 1, "note": "a"}
    assert commit == Commit({"gtid": f"{SERVER}:1-6"})
    assert not thread.is_alive()
    assert opened[0].closed
    settings = opened[0].settings
    assert settings["auto_position"] == f"{SERVER}:1-5"
    assert settings["blocking"] is True
    assert settings["only_schemas"] == [DATABASE]
    assert settings["only_tables"] == ["orders"]
    assert settings["server_id"] == r.server_id
    assert 2_000_000_000 <= r.server_id <= 4_294_967_294
    # The client connects again from the last commit if it loses its connection itself.
    assert opened[0].auto_position == f"{SERVER}:1-6"


async def test_reader_uses_the_configured_server_id_and_a_file_position():
    opened, streams = fake_streams([])
    with streams:
        async with reader(
            file_position(SERVER, "binlog.000002", 154), server_id="4711"
        ):
            await asyncio.sleep(0.05)

    settings = opened[0].settings
    assert settings["server_id"] == 4711
    assert settings["log_file"] == "binlog.000002"
    assert settings["log_pos"] == 154
    assert settings["resume_stream"] is True
    assert "auto_position" not in settings


def at(position, binlog_event, size=10):
    """An event that ends at a position of the binary log file."""
    binlog_event.packet = Mock(log_pos=position, event_size=size)
    return binlog_event


def anonymous_gtid():
    return event(NotImplementedEvent, event_type=binlog.ANONYMOUS_GTID_LOG_EVENT)


def scanned_transaction(start, statement=None):
    """The events of a transaction that the scan before the position of a full sync asks for."""
    events = [at(start + 10, anonymous_gtid())]
    if statement is None:
        events.append(at(start + 20, query("BEGIN")))
    else:
        events.append(at(start + 30, query(statement)))
    return events


async def test_reader_reads_the_last_transactions_before_a_full_sync_again():
    stored = file_position(SERVER, "binlog.000002", 1000, snapshot=True)
    scan = [
        *scanned_transaction(4, "TRUNCATE TABLE orders"),
        *scanned_transaction(100),
        *scanned_transaction(200, "ALTER TABLE orders ADD COLUMN x int"),
        *scanned_transaction(300, "DROP TABLE unrelated"),
        *scanned_transaction(400),
    ]
    replayed = [
        at(420, query("BEGIN")),
        at(440, table_map()),
        at(450, write({"id": 1, "note": "a"})),
        at(1000, event(XidEvent)),
    ]
    opened, streams = fake_streams(scan, replayed)
    with streams:
        async with reader(stored, uncommitted_transactions=3) as r:
            changes = await r.get(5)
            commit = await r.get(5)

    assert changes.rows[0].after == {"id": 1, "note": "a"}
    assert commit == Commit(file_position(SERVER, "binlog.000002", 1000))
    scan_settings, settings = (stream.settings for stream in opened)
    assert scan_settings["log_file"] == "binlog.000002"
    assert scan_settings["log_pos"] == 4
    assert scan_settings["end_log_pos"] == 1000
    assert scan_settings["blocking"] is False
    assert opened[0].closed
    # The last 4 transactions start at 100, the truncate before them is not looked at.
    assert settings["log_pos"] == 100
    assert settings["log_file"] == "binlog.000002"
    assert (
        r._logger.info.call_args_list[0].args[0].endswith("from 100 of binlog.000002")
    )


async def test_reader_skips_changes_before_a_ddl_statement_of_the_scan():
    stored = file_position(SERVER, "binlog.000002", 1000, snapshot=True)
    scan = [
        *scanned_transaction(4),
        *scanned_transaction(100, "ALTER TABLE orders ADD COLUMN x int"),
    ]
    replayed = [
        at(40, table_map()),
        at(50, write({"id": 1, "note": "before the statement"})),
        at(190, table_map()),
        at(200, write({"id": 2, "note": "after the statement"})),
        at(1000, event(XidEvent)),
    ]
    opened, streams = fake_streams(scan, replayed)
    with streams:
        async with reader(stored, uncommitted_transactions=10) as r:
            changes = await r.get(5)

    assert changes.rows[0].after == {"id": 2, "note": "after the statement"}
    # With fewer transactions than can be uncommitted the whole file is read again.
    assert opened[1].settings["log_pos"] == 4


async def test_reader_leaves_tables_with_unreadable_changes_to_the_full_sync():
    stored = file_position(SERVER, "binlog.000002", 1000, snapshot=True)
    compressed = event(NotImplementedEvent, event_type=TRANSACTION_PAYLOAD_EVENT)
    scan = [
        *scanned_transaction(4, "UPDATE orders SET note = 'statement format'"),
        at(100, anonymous_gtid()),
        at(150, compressed),
    ]
    replayed = [
        at(20, table_map()),
        at(30, write({"id": 1, "note": "would bring back an old row"})),
        at(34, query("UPDATE orders SET note = 'statement format'")),
        at(150, compressed),
        at(190, table_map()),
        at(200, write({"id": 2, "note": "after them"})),
        at(1000, event(XidEvent)),
    ]
    _, streams = fake_streams(scan, replayed)
    with streams:
        async with reader(stored, uncommitted_transactions=10) as r:
            items = [await r.get(5) for _ in range(3)]

    assert items[0] == Commit(stored)
    assert items[1].rows[0].after == {"id": 2, "note": "after them"}
    assert items[2] == Commit(file_position(SERVER, "binlog.000002", 1000))


async def test_reader_reads_the_whole_file_again_without_a_bound_on_transactions():
    stored = file_position(SERVER, "binlog.000002", 1000, snapshot=True)
    scan = [
        *scanned_transaction(4),
        *scanned_transaction(100),
        *scanned_transaction(200),
    ]
    opened, streams = fake_streams(scan, [])
    with streams:
        async with reader(stored) as r:
            assert await r.get(0.05) is None

    assert opened[1].settings["log_pos"] == 4


async def test_reader_reads_the_transactions_before_a_full_sync_again_after_a_reconnect():
    stored = file_position(SERVER, "binlog.000002", 1000, snapshot=True)
    lost = pymysql.OperationalError(2003, "Can't connect")
    scan = [*scanned_transaction(4), *scanned_transaction(100)]
    opened, streams = fake_streams(
        scan, [at(450, event(XidEvent)), lost], [at(1000, event(XidEvent))]
    )
    with streams:
        async with reader(stored, uncommitted_transactions=0) as r:
            assert await r.get(5) == Commit(stored)
            assert await r.get(5) == Commit(
                file_position(SERVER, "binlog.000002", 1000)
            )

    assert [stream.settings["log_pos"] for stream in opened] == [4, 100, 100]


async def test_reader_holds_a_transaction_until_its_commit_arrives():
    arrived = threading.Event()

    def wait_for_the_test():
        arrived.wait(5)

    *transaction, commit = TRANSACTION
    opened, streams = fake_streams([*transaction, wait_for_the_test, commit])
    with streams:
        async with reader() as r:
            assert await r.get(0.2) is None
            arrived.set()
            items = [await r.get(5), await r.get(5)]

    assert [type(item) for item in items] == [RowChanges, Commit]


async def test_reader_gives_the_translator_its_limit_of_held_rows():
    many = [
        gtid(6),
        query("BEGIN"),
        table_map(),
        *(write({"id": i, "note": "a"}) for i in range(3)),
    ]
    _, streams = fake_streams(many)
    with streams:
        async with reader(max_transaction_rows=2) as r:
            with pytest.raises(BinlogResyncRequired, match="holds in memory"):
                await r.get(5)


async def test_reader_is_caught_up_while_a_heartbeat_is_the_last_thing_it_read():
    _, streams = fake_streams([*TRANSACTION, event(HeartbeatLogEvent)])
    with streams:
        async with reader() as r:
            assert not r.caught_up
            await r.get(5)
            # The commit waits in the buffer.
            while r.idle_at is None:
                await asyncio.sleep(0.01)
            assert not r.caught_up
            await r.get(5)
            assert r.caught_up

    _, streams = fake_streams(TRANSACTION)
    with streams:
        async with reader() as r:
            await r.get(5)
            await r.get(5)
            assert await r.get(0.05) is None
            assert not r.caught_up


async def test_reader_is_not_caught_up_while_its_server_is_a_replica_that_is_behind():
    schema = FakeSchema()
    schema.behind = 30
    caught_up_now = threading.Event()

    def replica_applies_everything():
        caught_up_now.wait(5)
        schema.behind = 0

    _, streams = fake_streams(
        [
            *TRANSACTION,
            event(HeartbeatLogEvent),
            replica_applies_everything,
            event(HeartbeatLogEvent),
        ]
    )
    with streams, patch.object(binlog, "ServerSchema", return_value=schema):
        async with reader() as r:
            await r.get(5)
            await r.get(5)
            while r.idle_at is None:
                await asyncio.sleep(0.01)
            # The heartbeat of a replica only says that its own binary log has nothing more.
            assert not r.caught_up
            assert time.time() - 31 < r.idle_at <= time.time() - 30

            caught_up_now.set()
            while not r.caught_up:
                await asyncio.sleep(0.01)
            assert r.idle_at > time.time() - 5


@pytest.mark.parametrize("behind", [None, pymysql.OperationalError(2013, "Lost")])
async def test_reader_is_not_caught_up_while_its_server_does_not_say_how_far_it_applied(
    behind,
):
    schema = FakeSchema()
    schema.behind = behind
    read = threading.Event()
    _, streams = fake_streams([*TRANSACTION, event(HeartbeatLogEvent), read.set])
    with streams, patch.object(binlog, "ServerSchema", return_value=schema):
        async with reader() as r:
            await r.get(5)
            await r.get(5)
            await asyncio.to_thread(read.wait, 5)
            assert not r.caught_up
            assert r.idle_at is None


@pytest.mark.parametrize(
    "rows, expected",
    [
        ([], 0),
        (
            [
                {
                    "Replica_IO_Running": "Yes",
                    "Replica_SQL_Running": "Yes",
                    "Seconds_Behind_Source": 0,
                }
            ],
            0,
        ),
        (
            [
                {
                    "Replica_IO_Running": "Yes",
                    "Replica_SQL_Running": "Yes",
                    "Seconds_Behind_Source": 42,
                }
            ],
            42,
        ),
        (
            [
                {
                    "Replica_IO_Running": "Yes",
                    "Replica_SQL_Running": "No",
                    "Seconds_Behind_Source": None,
                }
            ],
            None,
        ),
        (
            [
                {
                    "Replica_IO_Running": "Connecting",
                    "Replica_SQL_Running": "Yes",
                    "Seconds_Behind_Source": None,
                }
            ],
            None,
        ),
        (
            [
                {
                    "Slave_IO_Running": "Yes",
                    "Slave_SQL_Running": "Yes",
                    "Seconds_Behind_Master": 7,
                }
            ],
            7,
        ),
        (
            [
                {
                    "Replica_IO_Running": "Yes",
                    "Replica_SQL_Running": "Yes",
                    "Seconds_Behind_Source": 0,
                },
                {
                    "Replica_IO_Running": "Yes",
                    "Replica_SQL_Running": "Yes",
                    "Seconds_Behind_Source": 9,
                },
            ],
            9,
        ),
        (
            [
                {
                    "Replica_IO_Running": "Yes",
                    "Replica_SQL_Running": "Yes",
                    "Seconds_Behind_Source": 3,
                },
                {
                    "Replica_IO_Running": "No",
                    "Replica_SQL_Running": "Yes",
                    "Seconds_Behind_Source": None,
                },
            ],
            None,
        ),
    ],
)
def test_server_schema_reads_how_far_a_replica_is_behind_its_source(rows, expected):
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.fetchall.return_value = rows
    connection = MagicMock()
    connection.cursor.return_value = cursor

    with patch.object(binlog.pymysql, "connect", return_value=connection):
        assert ServerSchema({"host": "h"}, DATABASE).seconds_behind_source() == expected

    connection.cursor.assert_called_once_with(pymysql.cursors.DictCursor)
    cursor.execute.assert_called_once_with("SHOW REPLICA STATUS")


def test_server_schema_asks_a_server_from_before_8_0_22_for_its_replica_status():
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.execute.side_effect = [pymysql.ProgrammingError(1064, "syntax"), None, None]
    cursor.fetchall.return_value = []
    connection = MagicMock()
    connection.cursor.return_value = cursor

    with patch.object(binlog.pymysql, "connect", return_value=connection):
        schema = ServerSchema({"host": "h"}, DATABASE)
        assert schema.seconds_behind_source() == 0
        assert schema.seconds_behind_source() == 0

    assert [call.args[0] for call in cursor.execute.call_args_list] == [
        "SHOW REPLICA STATUS",
        "SHOW SLAVE STATUS",
        "SHOW SLAVE STATUS",
    ]


def test_server_schema_takes_a_server_for_no_replica_when_it_may_not_ask():
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.execute.side_effect = pymysql.OperationalError(1227, "Access denied")
    connection = MagicMock()
    connection.cursor.return_value = cursor

    with patch.object(binlog.pymysql, "connect", return_value=connection):
        schema = ServerSchema({"host": "h"}, DATABASE)
        assert schema.seconds_behind_source() == 0
        assert schema.seconds_behind_source() == 0

    assert schema.replica_status_denied
    cursor.execute.assert_called_once()


def test_commits_have_the_time_of_their_event():
    t = translator()
    other = [gtid(6), query("BEGIN", schema="other"), event(XidEvent)]
    other[-1].timestamp = 1_700_000_123

    [commit] = read(t, *other)

    assert commit == Commit({"gtid": f"{SERVER}:1-6"})
    assert commit.timestamp == 1_700_000_123
    # A position that is not at a commit of the server has no time.
    assert Commit({"gtid": f"{SERVER}:1-6"}).timestamp is None


async def test_reader_connects_again_from_the_last_commit():
    lost = pymysql.OperationalError(2003, "Can't connect")
    opened, streams = fake_streams(
        [*TRANSACTION, gtid(7), query("BEGIN"), lost],
        [lost],
        [
            gtid(7),
            query("BEGIN"),
            table_map(),
            write({"id": 2, "note": "b"}),
            event(XidEvent),
        ],
    )
    with streams:
        async with reader() as r:
            items = [await r.get(5) for _ in range(4)]

    assert [type(item) for item in items] == [RowChanges, Commit, RowChanges, Commit]
    assert items[-1] == Commit({"gtid": f"{SERVER}:1-7"})
    assert [stream.settings["auto_position"] for stream in opened] == [
        f"{SERVER}:1-5",
        f"{SERVER}:1-6",
        f"{SERVER}:1-6",
    ]
    assert len({stream.settings["server_id"] for stream in opened}) == 3


async def test_reader_gives_up_after_repeated_connection_failures():
    lost = pymysql.OperationalError(2003, "Can't connect")
    opened, streams = fake_streams(*[[lost]] * 10)
    with streams:
        async with reader() as r:
            with pytest.raises(BinlogError, match="Can't connect"):
                await r.get(5)

    assert len(opened) == binlog.MAX_RECONNECTS + 1


@pytest.mark.parametrize(
    "error, expected, text",
    [
        (
            pymysql.OperationalError(
                1236,
                "Cannot replicate because the source purged required binary logs.",
            ),
            BinlogResyncRequired,
            "no longer has the binary log",
        ),
        (
            pymysql.OperationalError(
                1236, "Could not find first log file name in binary log index file"
            ),
            BinlogResyncRequired,
            "no longer has the binary log",
        ),
        (
            pymysql.OperationalError(
                1236, "log event entry exceeded max_allowed_packet"
            ),
            BinlogError,
            "max_allowed_packet",
        ),
        (
            pymysql.OperationalError(
                1227, "Access denied; you need the REPLICATION SLAVE privilege"
            ),
            BinlogError,
            "needs the REPLICATION SLAVE privilege",
        ),
        (
            pymysql.OperationalError(1045, "Access denied for user 'u'@'%'"),
            BinlogError,
            "needs the REPLICATION SLAVE privilege",
        ),
        (pymysql.ProgrammingError(1064, "syntax"), BinlogError, "syntax"),
        (UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad"), BinlogError, "bad"),
    ],
)
async def test_reader_raises_what_ended_the_stream(error, expected, text):
    opened, streams = fake_streams([*TRANSACTION, error])
    with streams:
        async with reader() as r:
            assert isinstance(await r.get(5), RowChanges)
            assert isinstance(await r.get(5), Commit)
            with pytest.raises(expected, match=text):
                await r.get(5)

    assert len(opened) == 1


async def test_reader_raises_a_resync_of_the_translator_with_its_table():
    opened, streams = fake_streams([query("TRUNCATE TABLE orders")])
    with streams:
        async with reader() as r:
            with pytest.raises(BinlogResyncRequired) as e:
                await r.get(5)

    assert e.value.table == "orders"


async def test_reader_takes_another_server_id_when_its_random_one_is_taken():
    taken = pymysql.OperationalError(
        1236,
        "A replica with the same server_uuid/server_id as this replica has connected to the source",
    )
    opened, streams = fake_streams([taken], TRANSACTION)
    with streams:
        async with reader() as r:
            assert isinstance(await r.get(5), RowChanges)
    assert len(opened) == 2

    opened, streams = fake_streams([taken], TRANSACTION)
    with streams:
        async with reader(server_id=4711) as r:
            with pytest.raises(BinlogError, match="server id 4711"):
                await r.get(5)
    assert len(opened) == 1


async def test_reader_stops_while_its_thread_waits_for_space():
    many = [
        gtid(6),
        query("BEGIN"),
        table_map(),
        *(write({"id": i, "note": "a"}) for i in range(50)),
        event(XidEvent),
    ]
    _, streams = fake_streams(many)
    with streams:
        async with reader(max_rows=3) as r:
            assert isinstance(await r.get(5), RowChanges)
            await asyncio.sleep(0.1)
            assert len(r._buffer) == 3
            thread = r._thread

    assert not thread.is_alive()


async def test_reader_does_not_connect_again_once_it_is_stopped():
    r = reader()
    r._stopped.set()

    with pytest.raises(ConnectionAbortedError):
        r._connect(host="h")
