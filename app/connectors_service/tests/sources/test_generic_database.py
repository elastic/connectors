#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Generic Database source class methods"""

import hashlib
import random
import threading
from contextlib import contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from functools import partial
from unittest.mock import Mock, patch
from uuid import UUID

import pytest
from connectors_sdk.source import DataSourceConfiguration

from connectors.sources.mssql import MSSQLQueries
from connectors.sources.shared.database.generic_database import (
    DECONFLICTED_IDS,
    ID_ANY,
    ID_INTEGER,
    ID_NUMBER,
    ID_TEMPORAL,
    ID_UUID,
    DocumentIdCollisionError,
    IdShape,
    SqlDocumentIds,
    ambiguous_ids_warning,
    ambiguous_key,
    ambiguous_pairs,
    check_document_ids,
    configured_tables,
    deconflicted_id,
    document_id_configuration,
    fetch,
    hash_id,
    id_text,
    is_wildcard,
    map_column_names,
    related_id_prefixes,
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
def test_hash_id_joins_table_names_and_key_values(tables, key, expected_id):
    assert id_for(tables, key) == expected_id


@pytest.mark.parametrize(
    "key, other_key, expected_id",
    [
        ((1, "2_3"), ("1_2", 3), "t_1_2_3"),
        ((None, 1), (1, None), "t_1"),
        ((None, None), (None, ""), "t_"),
        (("a", None, "b"), ("a", "b", None), "t_a_b"),
        (("a_", "b"), ("a", "_b"), "t_a__b"),
        (("100%",), ("100%",), "t_100%"),
        (("%5F",), ("%5F",), "t_%5F"),
    ],
)
def test_hash_id_writes_values_as_they_are_and_leaves_null_out(
    key, other_key, expected_id
):
    """The released ids, in which these keys share an id."""
    assert id_for("t", key) == id_for("t", other_key) == expected_id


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


def test_rows_of_two_tables_can_get_the_same_id():
    assert (
        hash_id("orders", {"year": 2024, "number": 5}, ["year", "number"])
        == hash_id("orders_2024", {"id": 5}, ["id"])
        == "orders_2024_5"
    )


def shape(prefix, *key):
    return IdShape(f"table '{prefix}'", prefix, key)


def collides(*shapes):
    try:
        check_document_ids(list(shapes))
    except DocumentIdCollisionError:
        return True
    return False


def test_table_named_after_a_key_value_of_another_collides():
    user = shape("db_public_user", ID_ANY, ID_INTEGER)
    user_role = shape("db_public_user_role", ID_INTEGER)

    with pytest.raises(DocumentIdCollisionError) as error:
        check_document_ids([user, user_role])

    message = str(error.value)
    assert "table 'db_public_user' and table 'db_public_user_role'" in message
    assert "'db_public_user_role_1'" in message
    assert "Rename one table" in message


@pytest.mark.parametrize(
    "first, second, expected",
    [
        pytest.param(
            shape("db_s_order", ID_INTEGER, ID_INTEGER),
            shape("db_s_order_item", ID_INTEGER),
            False,
            id="name-part-is-no-number",
        ),
        pytest.param(
            shape("db_s_order", ID_INTEGER, ID_INTEGER),
            shape("db_s_order_2024", ID_INTEGER),
            True,
            id="numeric-name-part",
        ),
        pytest.param(
            shape("db_s_order", ID_NUMBER, ID_INTEGER),
            shape("db_s_order_1.5", ID_INTEGER),
            True,
            id="decimal-name-part",
        ),
        pytest.param(
            shape("db_s_log", ID_TEMPORAL, ID_INTEGER),
            shape("db_s_log_2024-01-01", ID_INTEGER),
            True,
            id="date-name-part",
        ),
        pytest.param(
            shape("db_s_user", id_text(3), ID_INTEGER),
            shape("db_s_user_role", ID_INTEGER),
            False,
            id="name-part-longer-than-the-column",
        ),
        pytest.param(
            shape("db_s_user", id_text(4), ID_INTEGER),
            shape("db_s_user_role", ID_INTEGER),
            True,
            id="name-part-fits-the-column",
        ),
        pytest.param(
            shape("db_s_user", ID_ANY, ID_UUID),
            shape("db_s_user_role", ID_INTEGER),
            False,
            id="uuid-and-integer-share-no-text",
        ),
        pytest.param(
            shape("db_s_user", ID_ANY, ID_NUMBER),
            shape("db_s_user_role", ID_INTEGER),
            True,
            id="number-and-integer-share-text",
        ),
        pytest.param(
            shape("db_a_b", ID_ANY, ID_INTEGER),
            shape("db_a_b_c", ID_INTEGER),
            True,
            id="schema-a-table-b-and-schema-a-b-table-c",
        ),
        pytest.param(
            shape("db_a", ID_ANY, ID_ANY, ID_INTEGER),
            shape("db_a_b_c", ID_INTEGER),
            True,
            id="two-name-parts-are-two-key-values",
        ),
        pytest.param(
            shape("db_s_user", ID_ANY, ID_INTEGER),
            shape("db_s_user_50%", ID_INTEGER),
            True,
            id="percent-is-a-value",
        ),
        pytest.param(
            shape("db_s_user", ID_ANY, ID_INTEGER),
            shape("db_s_user_a%5Fb", ID_INTEGER),
            True,
            id="encoded-underscore",
        ),
        pytest.param(
            shape("db_s_user", ID_ANY),
            shape("db_s_user_role", ID_INTEGER),
            False,
            id="fewer-parts",
        ),
        pytest.param(
            shape("db_s_user", ID_ANY, ID_INTEGER, ID_INTEGER),
            shape("db_s_user_role", ID_INTEGER),
            False,
            id="more-parts",
        ),
        pytest.param(
            shape("db_s_user", ID_INTEGER),
            shape("db_s_role", ID_INTEGER),
            False,
            id="unrelated-names",
        ),
    ],
)
def test_ids_collide_when_every_part_can_be_equal(first, second, expected):
    assert collides(first, second) is expected
    assert collides(second, first) is expected


def test_a_part_of_a_name_is_a_value_of_a_character_column_that_is_long_enough():
    assert id_text(3).can_be("a%b")
    assert not id_text(2).can_be("a%b")
    assert not ID_ANY.can_be("a_b")
    assert not ID_INTEGER.can_be("a")


def test_collision_message_names_five_pairs_and_counts_the_rest():
    shapes = [shape("t", *[ID_ANY] * 2)] + [
        shape(f"t_{index}", ID_ANY) for index in range(7)
    ]

    with pytest.raises(DocumentIdCollisionError) as error:
        check_document_ids(shapes)

    assert str(error.value).count("both can produce") == 5
    assert "and 2 more pairs" in str(error.value)


def test_no_collision_among_ordinary_tables():
    check_document_ids(
        [
            shape("db_s_customer", ID_INTEGER),
            shape("db_s_customer_address", ID_INTEGER),
            shape("db_s_order", ID_INTEGER),
            shape("db_s_order_item", ID_INTEGER, ID_INTEGER),
        ]
    )


def test_related_prefixes_are_those_one_continues():
    prefixes = {
        "user": "db_s_user",
        "user_role": "db_s_user_role",
        "users": "db_s_users",
        "order": "db_s_order",
        "other": "db_t_user_role",
    }

    assert related_id_prefixes(prefixes) == {"user", "user_role"}
    assert related_id_prefixes({"a": "db_a", "b": "db_b"}) == set()


@pytest.mark.parametrize(
    "names, tables, key, expected_id",
    [
        (["db", "public"], ["user"], ["role", 5], "db_public_user_role_5"),
        (["db", "public"], ["user_role"], [5], "db_public_user%5Frole_5"),
        (["db"], ["orders"], [2024, 5], "db_orders_2024_5"),
        (["db"], ["orders_2024"], [5], "db_orders%5F2024_5"),
        (["a", "b_c"], ["t"], [1], "a_b%5Fc_t_1"),
        (["a_b", "c"], ["t"], [1], "a%5Fb_c_t_1"),
        (["db", "s"], ["b", "a"], [1], "db_s_a,b_1"),
        (["db", "s"], ["a,b"], [1], "db_s_a%2Cb_1"),
        (["db", "s"], ["a_b"], [1], "db_s_a%5Fb_1"),
        (["db", "s"], ["t"], ["1_2", 3], "db_s_t_1%5F2_3"),
        (["db", "s"], ["t"], [1, "2_3"], "db_s_t_1_2%5F3"),
        (["db", "s"], ["t"], [None, 1], "db_s_t_%null_1"),
        (["db", "s"], ["t"], ["%null", 1], "db_s_t_%25null_1"),
        (["db", "s"], ["t"], ["", 1], "db_s_t__1"),
        (["db", "s"], ["50%"], ["a,b"], "db_s_50%25_a%2Cb"),
        (
            ["db", "s"],
            ["t"],
            [UUID("123e4567-e89b-12d3-a456-426614174000"), date(2024, 1, 31)],
            "db_s_t_123e4567-e89b-12d3-a456-426614174000_2024-01-31",
        ),
    ],
)
def test_deconflicted_id(names, tables, key, expected_id):
    assert deconflicted_id(names, tables, key) == expected_id


def decoded(doc_id, names):
    """The names, tables and key values a deconflicted id was built from."""

    def decode(part):
        if part == "%null":
            return None
        return part.replace("%2C", ",").replace("%5F", "_").replace("%25", "%")

    parts = doc_id.split("_")
    return (
        [decode(part) for part in parts[:names]],
        [decode(table) for table in parts[names].split(",")],
        [decode(part) for part in parts[names + 1 :]],
    )


@pytest.mark.parametrize("seed", range(20))
def test_deconflicted_id_is_built_from_one_set_of_names_and_values(seed):
    rng = random.Random(seed)
    alphabet = ["a", "b", "1", "_", "%", ",", "5F", "2C", "25", "null", ""]

    def text():
        return "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 4)))

    for _ in range(200):
        names = [text() or "db", text() or "s"]
        tables = sorted({text() or "t" for _ in range(rng.randint(1, 3))})
        key = [rng.choice([None, text()]) for _ in range(rng.randint(1, 3))]

        assert decoded(deconflicted_id(names, tables, key), len(names)) == (
            names,
            tables,
            key,
        )


@pytest.mark.parametrize(
    "key, size, hashed",
    [
        ("k" * 504, 511, False),
        ("k" * 505, 512, False),
        ("k" * 506, 513, True),
        ("é" * 252, 511, False),
        ("é" * 252 + "k", 512, False),
        ("é" * 253, 513, True),
        ("€" * 168, 511, False),
        ("€" * 168 + "k", 512, False),
        ("€" * 168 + "é", 513, True),
        ("_" * 168, 511, False),
        ("_" * 168 + "kk", 513, True),
    ],
)
def test_deconflicted_id_over_the_size_limit_is_its_hash(key, size, hashed):
    literal = "db_s_t_" + key.replace("_", "%5F")
    assert len(literal.encode()) == size

    doc_id = deconflicted_id(["db", "s"], ["t"], [key])

    if hashed:
        assert doc_id == f"hash:{hashlib.sha256(literal.encode()).hexdigest()}"
        assert len(doc_id) == 69
    else:
        assert doc_id == literal


def test_hashed_deconflicted_id_includes_the_suffix_and_equals_no_literal_id():
    long_key = "k" * 600
    with_suffix = deconflicted_id(["db"], ["t"], [long_key], "_")
    without = deconflicted_id(["db"], ["t"], [long_key])
    digest = with_suffix.removeprefix("hash:")

    assert with_suffix != without
    assert "_" not in with_suffix
    # A row whose names and key spell a hashed id still gets an id with separators.
    assert deconflicted_id([], [f"hash:{digest}"], [""]) == f"hash:{digest}_"
    assert deconflicted_id([], ["hash"], [digest]) == f"hash_{digest}"


@pytest.mark.parametrize(
    "key, expected",
    [
        ((ID_INTEGER,), False),
        ((ID_ANY,), False),
        ((ID_INTEGER, ID_INTEGER), False),
        ((ID_ANY, ID_INTEGER), False),
        ((ID_INTEGER, ID_ANY), False),
        ((ID_INTEGER, ID_ANY, ID_UUID, ID_TEMPORAL, ID_NUMBER), False),
        ((ID_ANY, ID_ANY), True),
        ((id_text(10), ID_INTEGER, ID_ANY), True),
    ],
)
def test_key_is_ambiguous_with_two_columns_that_can_hold_an_underscore(key, expected):
    """With one such column the values before and after it are counted off, with two `a_b`, `c` reads as `a`, `b_c`."""
    assert ambiguous_key(shape("db_s_t", *key)) is expected


@pytest.mark.parametrize(
    "first, second, expected",
    [
        pytest.param(
            shape("db_s_user", ID_ANY),
            shape("db_s_user_role", ID_INTEGER),
            True,
            id="value-role_5-of-user",
        ),
        pytest.param(
            shape("db_s_a", ID_ANY),
            shape("db_s_a_b_c", ID_INTEGER, ID_INTEGER),
            True,
            id="value-over-three-parts",
        ),
        pytest.param(
            shape("db_s_a", ID_INTEGER, ID_ANY),
            shape("db_s_a_1_b", ID_ANY),
            True,
            id="value-after-a-number",
        ),
        pytest.param(
            shape("db_s_user", ID_INTEGER),
            shape("db_s_user_role", ID_INTEGER),
            False,
            id="numbers-have-no-underscore",
        ),
        pytest.param(
            shape("db_s_user", ID_ANY, ID_INTEGER),
            shape("db_s_user_role", ID_UUID),
            False,
            id="last-values-never-equal",
        ),
        pytest.param(
            shape("db_s_a", ID_ANY),
            shape("db_s_b", ID_ANY),
            False,
            id="other-names",
        ),
        pytest.param(
            shape("db_s_user", ID_ANY, ID_INTEGER),
            shape("db_s_user_role", ID_INTEGER),
            False,
            id="refused-for-values-without-underscore",
        ),
    ],
)
def test_pair_is_ambiguous_when_a_value_with_an_underscore_makes_the_ids_equal(
    first, second, expected
):
    assert bool(ambiguous_pairs([first, second])) is expected
    assert bool(ambiguous_pairs([second, first])) is expected


def test_ambiguous_pair_is_synced_and_named():
    shapes = [shape("db_s_user", ID_ANY), shape("db_s_user_role", ID_INTEGER)]

    check_document_ids(shapes)

    assert ambiguous_pairs(shapes) == [("table 'db_s_user'", "table 'db_s_user_role'")]
    warning = ambiguous_ids_warning(["table 'user' and table 'user_role'"])
    assert "Rows of table 'user' and table 'user_role' get the same document id" in (
        warning
    )
    assert "Turn on 'Deconflicted document ids'" in warning


def test_tables_of_two_schemas_whose_names_join_to_the_same_text_collide():
    assert collides(shape("db_a_b_c", ID_INTEGER), shape("db_a_b_c", ID_INTEGER))


class IdSource(SqlDocumentIds):
    name = "Ids"
    service_type = "ids"

    @classmethod
    def get_default_configuration(cls):
        return {}

    def __init__(self, deconflicted_ids=False, stored=True):
        configuration = (
            document_id_configuration(order=1) if stored else {"host": {"value": "h"}}
        )
        if stored:
            configuration[DECONFLICTED_IDS]["value"] = deconflicted_ids
        super().__init__(configuration=DataSourceConfiguration(configuration))
        self._logger = Mock()

    def warnings(self):
        return [call.args[0] for call in self._logger.warning.call_args_list]


def keys_of(keys, asked=None):
    async def key_values(table):
        if asked is not None:
            asked.append(table)
        return keys[table]

    return key_values


ORDERS = {"orders": "orders", "orders_2024": "orders_2024", "users": "users"}


@pytest.mark.asyncio
async def test_source_refuses_tables_whose_rows_get_the_same_id_and_reads_the_keys_of_related_tables_only():
    asked = []
    keys = {"orders": [ID_INTEGER, ID_INTEGER], "orders_2024": [ID_INTEGER]}

    with pytest.raises(DocumentIdCollisionError) as error:
        await IdSource()._check_table_ids(ORDERS, keys_of(keys, asked))

    assert asked == ["orders", "orders_2024"]
    assert "table 'orders' and table 'orders_2024'" in str(error.value)
    assert "'orders_2024_1'" in str(error.value)
    assert "separate connectors into separate indices" in str(error.value)
    assert "turn on 'Deconflicted document ids'" in str(error.value)


@pytest.mark.asyncio
async def test_source_ignores_tables_without_a_key():
    source = IdSource()

    await source._check_table_ids(
        ORDERS, keys_of({"orders": [], "orders_2024": [ID_INTEGER]})
    )

    assert source.warnings() == []


@pytest.mark.asyncio
async def test_source_syncs_tables_whose_rows_share_an_id_for_some_values_with_one_warning():
    source = IdSource()
    keys = {"orders": [ID_ANY], "orders_2024": [ID_INTEGER]}

    await source._check_table_ids(ORDERS, keys_of(keys))
    await source._check_table_ids(ORDERS, keys_of(keys))

    [warning] = source.warnings()
    assert "table 'orders' and table 'orders_2024'" in warning
    assert "Turn on 'Deconflicted document ids'" in warning


@pytest.mark.asyncio
async def test_source_warns_about_a_key_whose_values_can_read_as_each_other():
    source = IdSource()

    await source._warn_ambiguous_key("pair", keys_of({"pair": [ID_ANY, ID_ANY]}))
    await source._warn_ambiguous_key("plain", keys_of({"plain": [ID_ANY, ID_INTEGER]}))

    [warning] = source.warnings()
    assert "table 'pair'" in warning


def test_source_refuses_queries_whose_rows_get_the_same_id():
    source = IdSource()
    source._check_query_ids([(["a"], "a", 2), (["a"], "a", 2), (["a", "b"], "a_b", 2)])

    with pytest.raises(DocumentIdCollisionError) as error:
        source._check_query_ids([(["a"], "a", 2), (["a", "b"], "a_b", 1)])

    assert "the query on a and the query on a, b" in str(error.value)


@pytest.mark.asyncio
async def test_source_with_deconflicted_ids_checks_nothing():
    source = IdSource(deconflicted_ids=True)
    asked = []
    keys = {"orders": [ID_INTEGER, ID_INTEGER], "orders_2024": [ID_INTEGER]}

    await source._check_table_ids(ORDERS, keys_of(keys, asked))
    await source._warn_ambiguous_key("pair", keys_of({"pair": [ID_ANY, ID_ANY]}, asked))
    source._check_query_ids([(["a"], "a", 2), (["a", "b"], "a_b", 1)])

    assert asked == []
    assert source.warnings() == []


def test_configuration_stored_before_the_setting_existed_has_it_off():
    assert IdSource(stored=False)._deconflicted_ids is False
    assert IdSource(deconflicted_ids=False)._deconflicted_ids is False
    assert IdSource(deconflicted_ids=True)._deconflicted_ids is True
    assert SqlDocumentIds.existing_connector_values() == {DECONFLICTED_IDS: False}
    assert document_id_configuration(order=1)[DECONFLICTED_IDS]["value"] is True
