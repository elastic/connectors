#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Generic Database source class methods"""

import random
import threading
from contextlib import contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from functools import partial
from unittest.mock import patch
from uuid import UUID

import pytest

from connectors.sources.mssql import MSSQLQueries
from connectors.sources.shared.database.generic_database import (
    configured_tables,
    fetch,
    hash_id,
    is_wildcard,
    map_column_names,
)

SCHEMA = "dbo"
TABLE = "emp_table"
USER = "admin"
CUSTOMER_TABLE = "customer"


class ConnectionSync:
    """This Class create dummy connection with database and return dummy cursor"""

    def __init__(self, query_object):
        """Setup dummy connection"""
        self.query_object = query_object

    def __enter__(self):
        """Make a dummy database connection and return it"""
        return self

    def __exit__(self, exception_type, exception_value, exception_traceback):
        """Make sure the dummy database connection gets closed"""
        pass

    def execute(self, statement):
        """This method returns dummy cursor"""
        return CursorSync(query_object=self.query_object, statement=statement)

    def close(self):
        pass


class CursorSync:
    """This class contains methods which returns dummy response"""

    def __enter__(self):
        """Make a dummy database connection and return it"""
        return self

    def __init__(self, query_object, *args, **kwargs):
        """Setup dummy cursor"""
        self.first_call = True
        self.query = kwargs["statement"]
        self.query_object = query_object

    def keys(self):
        """Return Columns of table

        Returns:
            list: List of columns
        """
        return ["ids", "names"]

    def fetchmany(self, size):
        """This method returns response of fetchmany

        Args:
            size (int): Number of rows

        Returns:
            list: List of rows
        """
        if self.first_call:
            self.first_call = False

            self.query = str(self.query)
            if self.query == self.query_object.all_schemas():
                return [(SCHEMA,)]
            elif self.query == self.query_object.all_tables(schema=SCHEMA, user=USER):
                return [(TABLE,)]
            elif self.query == self.query_object.table_primary_key(
                schema=SCHEMA, table=TABLE, user=USER
            ):
                return [("ids",)]
            elif self.query == self.query_object.table_primary_key(
                schema=SCHEMA, table=CUSTOMER_TABLE, user=USER
            ):
                return [("ids",)]
            elif self.query == self.query_object.table_last_update_time(
                schema=SCHEMA, table=TABLE
            ):
                return [("2023-02-21T08:37:15+00:00",)]
            elif self.query == self.query_object.table_last_update_time(
                schema=SCHEMA, table=CUSTOMER_TABLE
            ):
                return [("2023-02-21T08:37:15+00:00",)]
            elif self.query.lower() == "select * from customer":
                return [(1, "customer_1"), (2, "customer_2")]
            else:
                return [
                    (
                        1,
                        "abcd",
                    ),
                    (
                        2,
                        "xyz",
                    ),
                ]
        return []


@contextmanager
def mock_sync_db_engine(create_engine_target, query_object):
    """Mock SQLAlchemy engine creation for sync database connector tests."""
    with patch(create_engine_target) as mock_create_engine:
        mock_engine = mock_create_engine.return_value
        mock_engine.connect.return_value = ConnectionSync(query_object)
        yield mock_engine


@pytest.mark.parametrize(
    "tables, expected_tables",
    [
        ("", []),
        ("table", ["table"]),
        ("table_1, table_2", ["table_1", "table_2"]),
        (["table_1", "table_2"], ["table_1", "table_2"]),
        (["table_1", "table_2", ""], ["table_1", "table_2"]),
    ],
)
def test_configured_tables(tables, expected_tables):
    actual_tables = configured_tables(tables)

    assert actual_tables == expected_tables


@pytest.mark.parametrize("tables", ["*", ["*"]])
def test_is_wildcard(tables):
    assert is_wildcard(tables)


COLUMN_NAMES = ["Column_1", "Column_2"]


@pytest.mark.parametrize(
    "schema, tables, prefix",
    [
        (None, None, ""),
        ("Schema", None, "schema_"),
        ("Schema", [], "schema_"),
        (None, ["Table"], "table_"),
        (" ", ["Table"], "table_"),
        ("Schema", ["Table"], "schema_table_"),
        ("Schema", ["Table1", "Table2"], "schema_table1_table2_"),
    ],
)
def test_map_column_names(schema, tables, prefix):
    mapped_column_names = map_column_names(COLUMN_NAMES, schema, tables)

    for column_name, mapped_column_name in zip(
        COLUMN_NAMES, mapped_column_names, strict=True
    ):
        assert f"{prefix}{column_name}".lower() == mapped_column_name


async def get_cursor(query_object, query):
    return CursorSync(query_object=query_object, statement=query)


@pytest.mark.asyncio
async def test_fetch():
    query_object = MSSQLQueries()

    rows = []
    async for row in fetch(
        cursor_func=partial(get_cursor, query_object, None),
        fetch_columns=True,
        fetch_size=10,
        retry_count=3,
    ):
        rows.append(row)

    assert len(rows) == 3
    assert rows[0][0] == "ids"
    assert rows[0][1] == "names"
    assert rows[1][0] == 1
    assert rows[1][1] == "abcd"
    assert rows[2][0] == 2
    assert rows[2][1] == "xyz"


def id_before_escaping(tables, row, primary_key_columns):
    """The document id as it was built before key values were escaped."""
    if not isinstance(tables, list):
        tables = [tables]

    return (
        f"{'_'.join(sorted(tables))}_"
        f"{'_'.join([str(pk_value) for pk in primary_key_columns if (pk_value := row.get(pk)) is not None])}"
    )


def id_for(tables, key):
    columns = [f"key_{position}" for position in range(len(key))]
    return hash_id(tables, dict(zip(columns, key, strict=True)), columns)


@pytest.mark.parametrize(
    "tables, key, expected_id",
    [
        ("emp_table", (1,), "emp_table_1"),
        (["emp_table"], (0,), "emp_table_0"),
        ("emp_table", (-42,), "emp_table_-42"),
        ("emp_table", (2**63 - 1,), "emp_table_9223372036854775807"),
        ("emp_table", ("1",), "emp_table_1"),
        ("emp_table", ("ABC-123",), "emp_table_ABC-123"),
        (
            "emp_table",
            ("jane.doe+test@example.com",),
            "emp_table_jane.doe+test@example.com",
        ),
        ("emp_table", ("a b/c:d#e&f=g",), "emp_table_a b/c:d#e&f=g"),
        ("emp_table", ("",), "emp_table_"),
        (
            "emp_table",
            (UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),),
            "emp_table_a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        ),
        ("emp_table", (Decimal("10.50"),), "emp_table_10.50"),
        ("emp_table", (1.5,), "emp_table_1.5"),
        ("emp_table", (True,), "emp_table_True"),
        ("emp_table", (date(2024, 2, 29),), "emp_table_2024-02-29"),
        (
            "emp_table",
            (datetime(2024, 2, 29, 12, 30, 15, 250000, tzinfo=timezone.utc),),
            "emp_table_2024-02-29 12:30:15.250000+00:00",
        ),
        ("emp_table", (b"\x00\xff",), "emp_table_b'\\x00\\xff'"),
        ("emp_table", (7, "plain"), "emp_table_7_plain"),
        ("emp_table", ("eu", 2024, 12), "emp_table_eu_2024_12"),
        ("emp_table", ("", 5), "emp_table__5"),
        (["orders", "customers"], (1, 42), "customers_orders_1_42"),
    ],
)
def test_hash_id_keeps_the_id_of_keys_without_underscore_percent_or_null(
    tables, key, expected_id
):
    columns = [f"key_{position}" for position in range(len(key))]
    row = dict(zip(columns, key, strict=True))

    assert hash_id(tables, row, columns) == expected_id
    assert id_before_escaping(tables, row, columns) == expected_id


@pytest.mark.parametrize(
    "key, expected_id",
    [
        ((1, "2_3"), "emp_table_1_2%5F3"),
        (("1_2", 3), "emp_table_1%5F2_3"),
        (("a_b",), "emp_table_a%5Fb"),
        (("_",), "emp_table_%5F"),
        (("100%",), "emp_table_100%25"),
        (("%5F",), "emp_table_%255F"),
        (("%null",), "emp_table_%25null"),
        ((None,), "emp_table_%null"),
        ((None, 1), "emp_table_%null_1"),
        ((1, None), "emp_table_1_%null"),
        (("None", 1), "emp_table_None_1"),
        (("", None), "emp_table__%null"),
    ],
)
def test_hash_id_escapes_what_makes_a_key_ambiguous(key, expected_id):
    assert id_for("emp_table", key) == expected_id


@pytest.mark.parametrize(
    "key, other_key",
    [
        ((1, "2_3"), ("1_2", 3)),
        ((None, 1), (1, None)),
        ((None, None), (None, "")),
        (("a", None, "b"), ("a", "b", None)),
        (("a_", "b"), ("a", "_b")),
    ],
)
def test_hash_id_gives_keys_that_used_to_share_an_id_their_own(key, other_key):
    columns = [f"key_{position}" for position in range(len(key))]
    row = dict(zip(columns, key, strict=True))
    other_row = dict(zip(columns, other_key, strict=True))

    assert id_before_escaping("t", row, columns) == id_before_escaping(
        "t", other_row, columns
    )
    assert hash_id("t", row, columns) != hash_id("t", other_row, columns)


STRING_VALUES = ["", "_", "__", "%", "%5F", "%25", "%null", "null", "None", "5F"]
STRING_CHARACTERS = "_%125Fanul-"


def random_value(rng, column_type, nullable=True):
    if nullable and rng.random() < 0.15:
        return None
    if column_type is int:
        return rng.randint(-2, 25)
    if rng.random() < 0.3:
        return rng.choice(STRING_VALUES)
    return "".join(rng.choices(STRING_CHARACTERS, k=rng.randint(0, 4)))


@pytest.mark.parametrize("seed", range(20))
def test_hash_id_is_unique_per_table_and_key(seed):
    """Tables with the same number of key columns never share an id. A column holds one
    type, so 1 and "1" never meet in the same column of the same table."""
    rng = random.Random(seed)
    column_types = [rng.choice([int, str]) for _ in range(rng.randint(1, 3))]
    tables = ["t", "t_1", "t_1_2", "t%", "1", "_", "t__", "a_b"]

    keys_by_id = {}
    for _ in range(4000):
        table = rng.choice(tables)
        key = tuple(random_value(rng, column_type) for column_type in column_types)
        previous = keys_by_id.setdefault(id_for(table, key), (table, key))
        assert previous == (table, key)


@pytest.mark.parametrize("seed", range(20))
def test_hash_id_is_unchanged_for_random_keys_without_underscore_percent_or_null(seed):
    rng = random.Random(seed)
    characters = "abcXYZ0189-.:/ @+=#~\\'\"éß漢"

    for _ in range(500):
        key = tuple(
            rng.randint(-(10**12), 10**12)
            if rng.random() < 0.5
            else "".join(rng.choices(characters, k=rng.randint(0, 12)))
            for _ in range(rng.randint(1, 4))
        )
        columns = [f"key_{position}" for position in range(len(key))]
        row = dict(zip(columns, key, strict=True))

        assert hash_id("emp_table", row, columns) == id_before_escaping(
            "emp_table", row, columns
        )


class ThreadRecordingCursor:
    def __init__(self):
        self.threads = []

    def fetchmany(self, size):
        self.threads.append(threading.current_thread())
        return [(1,)]


@pytest.mark.asyncio
@pytest.mark.parametrize("blocking", [True, False])
async def test_fetch_reads_a_blocking_cursor_in_a_thread(blocking):
    cursor = ThreadRecordingCursor()

    async def cursor_func():
        return cursor

    rows = [row async for row in fetch(cursor_func, fetch_size=2, blocking=blocking)]

    assert rows == [(1,)]
    assert (cursor.threads[0] is not threading.current_thread()) == blocking
