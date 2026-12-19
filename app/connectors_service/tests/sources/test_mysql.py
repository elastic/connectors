#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import datetime
import re
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, call, patch

import aiomysql
import pytest
from connectors_sdk.filtering.validation import Filter, SyncRuleValidationResult
from connectors_sdk.logger import logger
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    ConfigurableFieldValueError,
)
from freezegun import freeze_time

from connectors.sources.mysql import (
    MySQLAdvancedRulesValidator,
    MySQLClient,
    MySqlDataSource,
    generate_id,
    row2doc,
)
from connectors.sources.mysql.queries import MySQLQueries
from connectors.sources.shared.database.generic_database import (
    QueryIdColumnsError,
)
from connectors.sources.shared.database.sql_source import (
    DATETIME,
    NUMERIC,
    OTHER,
    Column,
    primary_key,
)
from connectors.utils import iso_utc
from tests.commons import AsyncIterator
from tests.sources.support import create_source as create_source_with_defaults


def create_source(klass, **extras):
    return create_source_with_defaults(klass, **({"deconflicted_ids": False} | extras))


def immutable_doc(**kwargs):
    return frozenset(kwargs.items())


ADVANCED_SNIPPET = "advanced_snippet"

DATABASE = "database"

TABLE_ONE = "table1"
TABLE_TWO = "table2"
TABLE_THREE = "table3"

ID_ONE = "id1"
ID_TWO = "id2"
ID_THREE = "id3"

DOC_ONE = immutable_doc(id=1, text="some text 1")
DOC_TWO = immutable_doc(id=2, text="some text 2")
DOC_THREE = immutable_doc(id=3, text="some text 3")
DOC_FOUR = immutable_doc(id=4, text="some text 4")
DOC_FIVE = immutable_doc(id=5, text="some text 5")
DOC_SIX = immutable_doc(id=6, text="some text 6")
DOC_SEVEN = immutable_doc(id=7, text="some text 7")
DOC_EIGHT = immutable_doc(id=8, text="some text 8")

TABLE_ONE_QUERY_ALL = "query all db one table one"
TABLE_ONE_QUERY_DOC_ONE = "query doc one"
TABLE_TWO_QUERY_ALL = "query all db one table two"

DB_TWO_TABLE_ONE_QUERY_ALL = "query all db two table one"
DB_TWO_TABLE_TWO_QUERY_ALL = "query all db two table two"

ALL_DOCS = "all_docs"
ONLY_DOC_ONE = "only_doc_one"

ACCESSIBLE = "accessible"
INACCESSIBLE = "inaccessible"

MYSQL = {
    frozenset([TABLE_ONE]): {
        TABLE_ONE_QUERY_ALL: [DOC_ONE, DOC_TWO],
        TABLE_ONE_QUERY_DOC_ONE: [DOC_ONE],
    },
    frozenset([TABLE_TWO]): {TABLE_TWO_QUERY_ALL: [DOC_THREE, DOC_FOUR]},
}

ALICE = {"id": 1, "name": "Alice", "age": 30}
BOB = {"id": 2, "name": "Bob", "age": 30}
TIME = "2023-01-18T17:18:56.814003+00:00"
TIMESTAMP = datetime.datetime(
    year=2023, month=1, day=2, hour=5, second=10, microsecond=3
)


def future_with_result(result):
    future = asyncio.Future()
    future.set_result(result)

    return future


def as_async_context_manager_mock(obj):
    context_manager = MagicMock()
    context_manager.__aenter__.return_value = obj
    context_manager.__aexit__.return_value = None

    return MagicMock(return_value=context_manager)


def mocked_mysql_client(
    pk_cols=None,
    table_cols=None,
    last_update_times=None,
    documents=None,
    custom_query=False,
):
    client = MagicMock()

    client.get_primary_key_column_names = AsyncMock(side_effect=pk_cols)
    client.get_primary_key_column_types = AsyncMock(return_value={})
    client.get_last_update_time = AsyncMock(side_effect=last_update_times)

    if custom_query:
        client.get_column_names_for_query = AsyncMock(return_value=table_cols)
        client.yield_rows_for_query = AsyncIterator(documents)
    else:
        client.get_column_names_for_table = AsyncMock(return_value=table_cols)
        client.yield_rows_for_table = AsyncIterator(documents)

    return client


@pytest.fixture
def patch_ping():
    with patch.object(MySqlDataSource, "ping", return_value=AsyncMock()) as ping:
        yield ping


@pytest.fixture
def patch_row2doc():
    with patch("connectors.sources.mysql.row2doc", return_value=MagicMock()) as row2doc:
        yield row2doc


@pytest.fixture
def patch_default_wait_multiplier():
    with patch("connectors.sources.mysql.RETRY_INTERVAL", 0):
        yield


@pytest.fixture
async def patch_connection_pool():
    connection_pool = Mock()
    connection_pool.close = Mock()
    connection_pool.wait_closed = AsyncMock()
    connection_pool.acquire = AsyncMock(return_value=Connection())

    with patch(
        "aiomysql.create_pool",
        return_value=future_with_result(connection_pool),
    ):
        yield connection_pool


class Result:
    """This class contains method which returns dummy response"""

    def result(self):
        """Result method which returns dummy result"""
        return [["table1"], ["table2"]]


class Cursor:
    """This class contains methods which returns dummy response"""

    async def __aenter__(self):
        """Make a dummy database connection and return it"""
        return self

    def __init__(self, *args, **kw):
        self.first_call = True
        self.description = [["Database"]]

    def fetchall(self):
        """This method returns object of Return class"""
        futures_object = asyncio.Future()
        futures_object.set_result([["table1"], ["table2"]])
        return futures_object

    async def fetchmany(self, size=1):
        """This method returns response of fetchmany"""
        if self.first_call:
            self.first_call = False
            return [["table1"], ["table2"]]
        if self.is_connection_lost:
            msg = "Incomplete Read Error"
            raise Exception(msg)
        return []

    async def scroll(self, *args, **kw):
        msg = "Incomplete Read Error"
        raise Exception(msg)

    def execute(self, query):
        """This method returns future object"""
        futures_object = asyncio.Future()
        futures_object.set_result(MagicMock())
        return futures_object

    async def __aexit__(self, exception_type, exception_value, exception_traceback):
        """Make sure the dummy database connection gets closed"""
        pass


class Connection:
    """This class contains methods which returns dummy connection response"""

    async def __aenter__(self):
        """Make a dummy database connection and return it"""
        return self

    async def ping(self):
        """This method returns object of Result class"""
        return True

    async def cursor(self):
        """This method returns object of Result class"""
        return Cursor

    async def __aexit__(self, exception_type, exception_value, exception_traceback):
        """Make sure the dummy database connection gets closed"""
        pass


class MockSsl:
    """This class contains methods which returns dummy ssl context"""

    def load_verify_locations(self, cadata):
        """This method verify locations"""
        pass


async def mock_mysql_response():
    """Creates mock response

    Returns:
        Mock Object: Mock response
    """
    mock_response = asyncio.Future()
    mock_response.set_result(MagicMock())

    return mock_response


async def mock_connection(mock_cursor):
    mock_conn = MagicMock(spec=aiomysql.Connection)
    mock_conn.cursor.return_value = mock_cursor
    mock_conn.__aenter__.return_value = mock_conn

    return mock_conn


def mock_cursor_fetchmany(rows_per_batch=None):
    if rows_per_batch is None:
        rows_per_batch = []

    mock_cursor = MagicMock(spec=aiomysql.Cursor)
    mock_cursor.fetchmany.side_effect = AsyncMock(side_effect=[*rows_per_batch, None])
    mock_cursor.__aenter__.return_value = mock_cursor

    return mock_cursor


def mock_cursor_fetchall():
    mock_cursor = MagicMock(spec=aiomysql.Cursor)
    mock_cursor.fetchall.side_effect = AsyncMock(
        return_value=[DOC_ONE, DOC_TWO, DOC_THREE]
    )
    mock_cursor.__aenter__.return_value = mock_cursor

    return mock_cursor


def mock_cursor_async_iter():
    """Mock cursor that supports async iteration for cursor-based pagination"""
    mock_cursor = MagicMock(spec=aiomysql.Cursor)

    mock_cursor.description = [
        ("id",),
        ("text",),
    ]

    # Convert frozenset docs to tuples that mimic MySQL row format
    # Each doc should be a tuple where the first element is the id (primary key)
    rows = [
        (1, "some text 1"),  # DOC_ONE equivalent as tuple
        (2, "some text 2"),  # DOC_TWO equivalent as tuple
    ]

    call_count = 0

    # Mock async iteration that returns rows on first call, then empty on subsequent calls
    async def async_iter():
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            for row in rows:
                yield row
        # On subsequent calls, don't yield anything (empty result set)

    # Set up the mock cursor to be its own async iterator
    mock_cursor.__aiter__ = lambda self: async_iter()
    mock_cursor.__aenter__.return_value = mock_cursor
    mock_cursor.execute = AsyncMock()
    mock_cursor.fetchall = AsyncMock(return_value=[("id",)])

    return mock_cursor


@pytest.mark.asyncio
async def test_client_when_aexit_called_then_cancel_sleeps(patch_connection_pool):
    client = await setup_mysql_client()

    async with client:
        client._sleeps.cancel = Mock()
        pass

    client._sleeps.cancel.assert_called_once()


@pytest.mark.asyncio
async def test_client_get_tables(patch_connection_pool):
    table_1 = "table_1"
    table_2 = "table_2"

    fetchall_tables_response = [
        (table_1,),
        (table_2,),
    ]

    mock_cursor = MagicMock(spec=aiomysql.Cursor)
    mock_cursor.fetchall = AsyncMock(return_value=fetchall_tables_response)
    mock_cursor.__aenter__.return_value = mock_cursor

    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()

    async with client:
        result = await client.get_all_table_names()
        expected_result = [table_1, table_2]

        assert result == expected_result


@pytest.mark.parametrize(
    "column_tuples, expected_column_names",
    [
        ([], []),
        ([("id",)], ["id"]),
        (
            [("group",), ("class",), ("name",)],
            [
                "group",
                "class",
                "name",
            ],
        ),
    ],
)
@pytest.mark.asyncio
async def test_client_get_column_names_for_table(
    patch_connection_pool, column_tuples, expected_column_names
):
    mock_cursor = MagicMock(spec=aiomysql.Cursor)
    mock_cursor.description = column_tuples
    mock_cursor.__aenter__.return_value = mock_cursor

    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()

    async with client:
        result = await client.get_column_names_for_table(TABLE_ONE)
        assert result == expected_column_names


@pytest.mark.asyncio
async def test_client_get_column_names_for_query(patch_connection_pool):
    columns = [("id",), ("class",)]

    mock_cursor = MagicMock(spec=aiomysql.Cursor)
    mock_cursor.description = columns
    mock_cursor.__aenter__.return_value = mock_cursor

    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()

    async with client:
        result = await client.get_column_names_for_query("SELECT * FROM *")
        expected_columns = [column[0] for column in columns]

        assert result == expected_columns


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        "SELECT id, class FROM students",
        "SELECT id, class FROM students;",
        "SELECT id, class FROM students; \n",
        "SELECT id, class FROM students ;;",
    ],
)
async def test_client_get_column_names_for_query_drops_trailing_semicolon(
    patch_connection_pool, query
):
    mock_cursor = MagicMock(spec=aiomysql.Cursor)
    mock_cursor.description = [("id",), ("class",)]
    mock_cursor.__aenter__.return_value = mock_cursor

    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()

    async with client:
        await client.get_column_names_for_query(query)

    mock_cursor.execute.assert_awaited_once_with(
        "SELECT q.* FROM (SELECT id, class FROM students\n) as q LIMIT 0"
    )


@pytest.mark.asyncio
async def test_client_get_column_names_for_query_keeps_closing_parenthesis_after_comment(
    patch_connection_pool,
):
    mock_cursor = MagicMock(spec=aiomysql.Cursor)
    mock_cursor.description = [("id",)]
    mock_cursor.__aenter__.return_value = mock_cursor

    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()

    async with client:
        await client.get_column_names_for_query("SELECT id FROM students -- all\n")

    mock_cursor.execute.assert_awaited_once_with(
        "SELECT q.* FROM (SELECT id FROM students -- all\n) as q LIMIT 0"
    )


@pytest.mark.asyncio
async def test_client_get_last_update_time(patch_connection_pool):
    last_update_time = iso_utc()

    mock_cursor = MagicMock(spec=aiomysql.Cursor)
    mock_cursor.fetchone = AsyncMock(return_value=(last_update_time, None))
    mock_cursor.__aenter__.return_value = mock_cursor

    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()

    async with client:
        assert await client.get_last_update_time("table") == last_update_time


@pytest.mark.asyncio
async def test_client_table_pages_reads_a_table_in_key_order():
    client = await setup_mysql_client()
    client.database = "db"
    client.fetch_size = 2
    client._sleeps = Mock(sleep=AsyncMock())
    client.connection = FakeTableServer([], [], []).connection
    key = [Column("tenant", None, OTHER, 1), Column("id", "SIGNED", NUMERIC, 2)]
    names = ["tenant", "id", "text", "_sync_position_0", "_sync_position_1"]
    client._page = AsyncMock(
        side_effect=[
            (names, [("a", 1, "one", "a", "1"), ("a", 2, "two", "a", "2")]),
            (names, [("b", 1, "three", "b", "1")]),
        ]
    )

    pages = [page async for page in client.table_pages("table", key)]

    assert pages == [
        (
            ["tenant", "id", "text"],
            [("a", 1, "one", ["a", "1"]), ("a", 2, "two", ["a", "2"])],
        ),
        (["tenant", "id", "text"], [("b", 1, "three", ["b", "1"])]),
    ]
    select = (
        "SELECT t.*, CAST(`tenant` AS CHAR) AS `_sync_position_0`, CAST(`id` AS CHAR) AS `_sync_position_1` "
        "FROM `db`.`table` t"
    )
    order = " ORDER BY `tenant`, `id` LIMIT 2"
    after = (
        " WHERE `tenant` >= %(key_0)s AND (`tenant` > %(key_0)s OR "
        "(`tenant` = %(key_0)s AND (`id` > CAST(%(key_1)s AS SIGNED))))"
    )
    assert [call.args for call in client._page.await_args_list] == [
        (select + order, None),
        (select + after + order, {"key_0": "a", "key_1": "2"}),
    ]


@pytest.mark.parametrize(
    "row, expected",
    [
        (("c", "bigint", "bigint unsigned", 20, 0, 1), ("UNSIGNED", NUMERIC, 1)),
        (("c", "int", "int", 10, 0, None), ("SIGNED", NUMERIC, None)),
        (
            ("c", "decimal", "decimal(12,4)", 12, 4, None),
            ("DECIMAL(12,4)", NUMERIC, None),
        ),
        (
            ("c", "timestamp", "timestamp(3)", None, None, None),
            ("DATETIME(6)", DATETIME, None),
        ),
        (("c", "date", "date", None, None, None), ("DATE", DATETIME, None)),
        (("c", "varbinary", "varbinary(16)", None, None, 1), ("BINARY", OTHER, 1)),
        (("c", "varchar", "varchar(20)", None, None, 1), (None, OTHER, 1)),
    ],
)
def test_queries_column_knows_how_to_read_a_position_back(row, expected):
    assert MySQLQueries().column(*row) == Column("c", *expected, source_type=row[2])


TIED_ROWS = [(1, "a"), (2, "a"), (3, "a"), (4, "a")]


def mock_query_stream(rows, tied_pages=None):
    """A server holding `rows`. A statement is streamed in `fetchmany` batches. `tied_pages`
    are the rows the server returns for each LIMIT/OFFSET statement, keyed by offset."""
    cursor = MagicMock(spec=aiomysql.SSCursor)
    pending = []

    async def execute(query):
        paged = re.search(r"LIMIT (\d+) OFFSET (\d+)", query)
        if query.startswith("SELECT COUNT(*) FROM ("):
            pending[:] = [(len(rows),)]
        elif paged:
            pending[:] = tied_pages[int(paged.group(2))]
        else:
            pending[:] = rows

    async def fetchmany(size):
        batch = pending[:size]
        del pending[:size]
        return batch

    async def fetchall():
        return await fetchmany(len(pending))

    cursor.execute = AsyncMock(side_effect=execute)
    cursor.fetchmany = AsyncMock(side_effect=fetchmany)
    cursor.fetchall = AsyncMock(side_effect=fetchall)
    cursor.__aenter__.return_value = cursor

    connection = MagicMock(spec=aiomysql.Connection)
    connection.cursor = MagicMock(
        side_effect=lambda *args: AwaitableContextManager(cursor)
    )
    return connection, cursor


class AwaitableContextManager:
    """aiomysql returns an object from `Connection.cursor` that is awaited or entered."""

    def __init__(self, cursor):
        self.cursor = cursor

    def __await__(self):
        return future_with_result(self.cursor).__await__()

    async def __aenter__(self):
        return self.cursor

    async def __aexit__(self, *args):
        return False


async def stream_rows(patch_connection_pool, connection, query, fetch_size=3):
    patch_connection_pool.acquire.return_value = connection
    client = await setup_mysql_client()
    client.fetch_size = fetch_size
    rows = []
    async with client:
        with patch("connectors.utils.time_to_sleep_between_retries", return_value=0):
            async for row in client.yield_rows_for_query(query):
                rows.append(row)
    return rows


@pytest.mark.asyncio
@pytest.mark.parametrize("row_count", [0, 1, 3, 6, 7])
async def test_client_yield_rows_for_query_reads_every_row(
    patch_connection_pool, row_count
):
    rows = [(f"group {i}", 1) for i in range(row_count)]
    connection, cursor = mock_query_stream(rows)

    yielded = await stream_rows(
        patch_connection_pool,
        connection,
        "SELECT name, COUNT(*) FROM db.table GROUP BY name",
    )

    assert yielded == rows
    cursor.close.assert_awaited_once()
    connection.close.assert_not_called()


@pytest.mark.asyncio
async def test_client_yield_rows_for_query_yields_rows_that_tie_in_the_order_once(
    patch_connection_pool,
):
    connection, _ = mock_query_stream(
        TIED_ROWS,
        tied_pages={0: [(1, "a"), (2, "a")], 2: [(2, "a"), (4, "a")]},
    )

    yielded = await stream_rows(
        patch_connection_pool,
        connection,
        "SELECT id, category FROM items ORDER BY category",
        fetch_size=2,
    )

    assert [row[0] for row in yielded] == [1, 2, 3, 4]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query, statement",
    [
        (
            "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id",
            "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id",
        ),
        (
            "SELECT * FROM a JOIN b ON b.a_id = a.id",
            "SELECT * FROM a JOIN b ON b.a_id = a.id",
        ),
        ("SELECT * FROM a ORDER BY name DESC", "SELECT * FROM a ORDER BY name DESC"),
        ("SELECT * FROM a LIMIT 7", "SELECT * FROM a LIMIT 7"),
        (
            "SELECT id FROM a UNION ALL SELECT id FROM b",
            "SELECT id FROM a UNION ALL SELECT id FROM b",
        ),
        ("SELECT * FROM a ; \n", "SELECT * FROM a"),
        ("SELECT * FROM a -- all of it", "SELECT * FROM a -- all of it"),
        (
            "WITH big AS (SELECT * FROM a WHERE id > 2) SELECT * FROM big;",
            "WITH big AS (SELECT * FROM a WHERE id > 2) SELECT * FROM big",
        ),
    ],
)
async def test_client_yield_rows_for_query_runs_the_query_once_as_written(
    patch_connection_pool, query, statement
):
    connection, cursor = mock_query_stream([(1,), (2,), (3,), (4,)])

    yielded = await stream_rows(patch_connection_pool, connection, query)

    assert yielded == [(1,), (2,), (3,), (4,)]
    assert cursor.execute.await_args_list == [
        call("SET SESSION net_write_timeout = 3600"),
        call(statement),
    ]
    connection.cursor.assert_called_once_with(aiomysql.cursors.SSCursor)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stream_error",
    [
        aiomysql.OperationalError(2013, "Lost connection to MySQL server during query"),
        aiomysql.OperationalError(
            3024,
            "Query execution was interrupted, maximum statement execution time exceeded",
        ),
        aiomysql.OperationalError(1317, "Query execution was interrupted"),
    ],
)
async def test_client_yield_rows_for_query_fails_when_the_stream_is_cut(
    patch_connection_pool, stream_error
):
    connection, cursor = mock_query_stream([])
    cursor.fetchmany = AsyncMock(side_effect=[[(1,), (2,), (3,)], stream_error])
    patch_connection_pool.acquire.return_value = connection
    client = await setup_mysql_client()
    client.fetch_size = 3

    yielded = []
    async with client:
        with (
            patch("connectors.utils.time_to_sleep_between_retries", return_value=0),
            pytest.raises(aiomysql.OperationalError) as error,
        ):
            async for row in client.yield_rows_for_query("SELECT id FROM t"):
                yielded.append(row)

    assert error.value is stream_error
    assert yielded == [(1,), (2,), (3,)]
    assert cursor.execute.await_args_list.count(call("SELECT id FROM t")) == 1
    connection.close.assert_called_once()
    cursor.close.assert_not_called()


@pytest.mark.asyncio
async def test_client_yield_rows_for_query_retries_a_statement_that_did_not_start(
    patch_connection_pool,
):
    rows = [(1,), (2,), (3,), (4,)]
    connection, cursor = mock_query_stream(rows)
    start = cursor.execute.side_effect
    failures = [aiomysql.OperationalError(1205, "Lock wait timeout exceeded")]

    async def execute(query):
        if failures and query == "SELECT id FROM t":
            raise failures.pop()
        await start(query)

    cursor.execute = AsyncMock(side_effect=execute)

    yielded = await stream_rows(patch_connection_pool, connection, "SELECT id FROM t")

    assert yielded == rows
    assert cursor.execute.await_args_list.count(call("SELECT id FROM t")) == 2


@pytest.mark.asyncio
async def test_client_yield_rows_for_query_reads_without_a_raised_write_timeout(
    patch_connection_pool,
):
    rows = [(1,), (2,)]
    connection, cursor = mock_query_stream(rows)
    start = cursor.execute.side_effect

    async def execute(query):
        if query.startswith("SET SESSION"):
            raise aiomysql.OperationalError(1193, "Unknown system variable")
        await start(query)

    cursor.execute = AsyncMock(side_effect=execute)

    assert (
        await stream_rows(patch_connection_pool, connection, "SELECT id FROM t") == rows
    )


@pytest.mark.asyncio
async def test_client_yield_rows_for_query_does_not_drain_a_stream_closed_early(
    patch_connection_pool,
):
    connection, cursor = mock_query_stream([(i,) for i in range(10)])
    patch_connection_pool.acquire.return_value = connection
    client = await setup_mysql_client()
    client.fetch_size = 3

    async with client:
        rows = client.yield_rows_for_query("SELECT id FROM t")
        assert await anext(rows) == (0,)
        await rows.aclose()

    assert cursor.fetchmany.await_count == 1
    connection.close.assert_called_once()
    cursor.close.assert_not_called()


@pytest.mark.asyncio
async def test_client_ping(patch_logger, patch_connection_pool):
    client = await setup_mysql_client()

    async with client:
        await client.ping()


@pytest.mark.asyncio
async def test_client_ping_negative(patch_logger):
    client = await setup_mysql_client()

    mock_response = asyncio.Future()
    mock_response.set_result(Mock())

    client.connection_pool = await mock_response

    with patch.object(aiomysql, "create_pool", return_value=mock_response):
        with pytest.raises(Exception):
            await client.ping()


async def custom_query_documents(last_update_time):
    async with create_source(MySqlDataSource) as source:
        await setup_mysql_source(source, DATABASE)
        source.mysql_client = as_async_context_manager_mock(
            mocked_mysql_client(
                pk_cols=[["cd", "ab"]],
                table_cols=["ab", "cd", "column"],
                last_update_times=[last_update_time],
                documents=[(1, 2, "value")],
                custom_query=True,
            )
        )

        return [
            document
            async for document in source.fetch_documents(
                tables=[TABLE_ONE], query="SELECT * FROM *"
            )
        ]


@freeze_time(TIME)
@pytest.mark.asyncio
async def test_fetch_documents_when_used_custom_query_then_sort_pk_cols(
    patch_connection_pool,
):
    (document,) = await custom_query_documents(TIME)

    assert document["_id"] == f"{TABLE_ONE}_1_2"
    assert document["_timestamp"] == TIME


@freeze_time(TIME)
@pytest.mark.asyncio
async def test_fetch_documents_when_custom_query_used_and_update_time_none(
    patch_connection_pool,
):
    (document,) = await custom_query_documents(None)

    assert document["_id"] == f"{TABLE_ONE}_1_2"
    assert document["_timestamp"] is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "primary_key, id_columns, query_columns, message",
    [
        ([], None, ["id", "name"], "have no primary key"),
        (["id"], None, ["name"], "does not return its id columns id"),
        (["id"], ["sku"], ["id", "name"], "does not return its id columns sku"),
    ],
)
async def test_fetch_documents_fails_when_a_custom_query_has_no_id_columns(
    primary_key, id_columns, query_columns, message
):
    async with create_source(MySqlDataSource) as source:
        await setup_mysql_source(source, DATABASE)
        client = mocked_mysql_client(
            pk_cols=[primary_key],
            table_cols=query_columns,
            last_update_times=[TIME],
            documents=[(1, "one")],
            custom_query=True,
        )
        source.mysql_client = as_async_context_manager_mock(client)

        with pytest.raises(QueryIdColumnsError, match=message):
            async for _ in source.fetch_documents(
                tables=[TABLE_ONE],
                query="SELECT * FROM table1",
                id_columns=id_columns,
            ):
                pass

        client.yield_rows_for_query.assert_not_called()


@pytest.mark.asyncio
async def test_get_docs_fails_when_an_advanced_rule_query_has_no_id_columns():
    filtering = Filter(
        {
            ADVANCED_SNIPPET: {
                "value": [
                    {"tables": [TABLE_ONE], "query": "SELECT id, name FROM table1"},
                    {"tables": [TABLE_TWO], "query": "SELECT name FROM table2"},
                ]
            }
        }
    )
    async with create_source(MySqlDataSource) as source:
        await setup_mysql_source(source, DATABASE)
        client = MagicMock()
        client.get_primary_key_column_names = AsyncMock(return_value=["id"])
        client.get_last_update_time = AsyncMock(return_value=None)
        client.get_column_names_for_query = AsyncMock(
            side_effect=[["id", "name"], ["name"]]
        )
        client.yield_rows_for_query = AsyncIterator([(1, "one"), (2, "two")])
        source.mysql_client = as_async_context_manager_mock(client)

        ids = []
        with pytest.raises(QueryIdColumnsError, match="SELECT name FROM table2"):
            async for item in source.get_docs(filtering=filtering):
                if not isinstance(item, Checkpoint):
                    ids.append(item[0]["_id"])

    assert ids == [f"{TABLE_ONE}_1", f"{TABLE_ONE}_2"]


@pytest.mark.asyncio
async def test_fetch_documents_fails_on_duplicate_column_names_before_reading_rows():
    duplicate_column = aiomysql.OperationalError(1060, "Duplicate column name 'id'")
    async with create_source(MySqlDataSource) as source:
        await setup_mysql_source(source, DATABASE)
        client = mocked_mysql_client(
            pk_cols=[["id"], ["id"]],
            last_update_times=[TIME, TIME],
            documents=[],
            custom_query=True,
        )
        client.get_column_names_for_query = AsyncMock(side_effect=duplicate_column)
        source.mysql_client = as_async_context_manager_mock(client)

        with pytest.raises(aiomysql.OperationalError, match="1060"):
            async for _ in source.fetch_documents(
                tables=[TABLE_ONE, TABLE_TWO],
                query="SELECT a.id, b.id FROM table1 a JOIN table2 b ON b.a_id = a.id",
                id_columns=["id"],
            ):
                pass

        client.yield_rows_for_query.assert_not_called()


async def setup_mysql_client():
    client = MySQLClient(
        host="host",
        port=123,
        user="user",
        password="password",
        ssl_enabled=False,
        ssl_certificate="",
        logger_=logger,
    )

    return client


async def setup_mysql_source(source, database="", client=None):
    if client is None:
        client = MagicMock()

    source.configuration.get_field("database").value = database

    source.database = database
    source.mysql_client = client

    return source


def setup_available_docs(advanced_snippet):
    available_docs = []

    for tables_query in advanced_snippet:
        tables = tables_query["tables"]
        query = tables_query["query"]

        available_docs += MYSQL[frozenset(tables)][query]

    return available_docs


@pytest.mark.parametrize(
    "filtering, expected_docs",
    [
        (
            # single table, multiple docs
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [{"tables": [TABLE_ONE], "query": TABLE_ONE_QUERY_ALL}]
                    }
                }
            ),
            {DOC_ONE, DOC_TWO},
        ),
        (
            # single table, single doc
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [
                            {"tables": [TABLE_ONE], "query": TABLE_ONE_QUERY_DOC_ONE}
                        ]
                    }
                }
            ),
            {DOC_ONE},
        ),
        (
            # multiple tables, multiple docs
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [
                            {"tables": [TABLE_ONE], "query": TABLE_ONE_QUERY_DOC_ONE},
                            {"tables": [TABLE_TWO], "query": TABLE_TWO_QUERY_ALL},
                        ]
                    }
                }
            ),
            {DOC_ONE, DOC_THREE, DOC_FOUR},
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules(filtering, expected_docs):
    async with create_source(MySqlDataSource) as source:
        await setup_mysql_source(source)
        docs_in_db = setup_available_docs(filtering.get_advanced_rules())
        source.fetch_documents = AsyncIterator([dict(doc) for doc in docs_in_db])

        yielded_docs = set()
        async for item in source.get_docs(filtering):
            if not isinstance(item, Checkpoint):
                assert item[0].pop(STREAM_FIELD).startswith("query:")
                yielded_docs.add(immutable_doc(**item[0]))

        assert yielded_docs == expected_docs


@pytest.mark.asyncio
async def test_validate_config_when_host_empty_then_raise_error():
    async with create_source(MySqlDataSource, host="") as source:
        with pytest.raises(ConfigurableFieldValueError):
            await source.validate_config()


@pytest.mark.parametrize("fetch_size", [0, -1])
@pytest.mark.parametrize("legacy_config", [False, True])
@pytest.mark.asyncio
async def test_validate_config_rejects_nonpositive_fetch_size(
    fetch_size, legacy_config
):
    async with create_source(
        MySqlDataSource,
        host="db",
        port=3306,
        user="reader",
        password="pw",
        database=DATABASE,
        fetch_size=fetch_size,
    ) as source:
        if legacy_config:
            source.configuration.get_field("fetch_size").validations = []
        with patch("aiomysql.create_pool") as pool:
            with pytest.raises(ConfigurableFieldValueError) as error:
                await source.validate_config()
            pool.assert_not_called()
        if legacy_config:
            assert str(error.value) == (
                f"'Rows fetched per request' (fetch_size) is {fetch_size} and must be greater than 0. "
                "Set it to a positive number, or clear it to use the default of 5000."
            )
        else:
            assert "should be greater than 0" in str(error.value)


@pytest.mark.asyncio
async def test_validate_config_uses_the_default_for_a_cleared_fetch_size():
    async with create_source(
        MySqlDataSource,
        host="db",
        port=3306,
        user="reader",
        password="pw",
        database=DATABASE,
        fetch_size=None,
    ) as source:
        assert source.mysql_client().fetch_size == 5000


@pytest.mark.parametrize(
    "tables_present_in_source, advanced_rules, id_in_source, expected_validation_result",
    [
        (
            # valid: empty array should be valid
            [],
            {},
            [],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: empty object should also be valid -> default value in Kibana
            [],
            {},
            [],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: one custom query
            [TABLE_ONE],
            [
                {
                    "tables": [TABLE_ONE],
                    "query": "SELECT * FROM *",
                    "id_columns": [ID_ONE],
                }
            ],
            [ID_ONE],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: two custom queries
            [TABLE_ONE, TABLE_TWO],
            [
                {
                    "tables": [TABLE_ONE],
                    "query": "SELECT * FROM *",
                    "id_columns": [ID_ONE],
                },
                {
                    "tables": [TABLE_ONE, TABLE_TWO],
                    "query": "SELECT * FROM *",
                    "id_columns": [ID_ONE, ID_TWO],
                },
            ],
            [ID_ONE, ID_TWO],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # invalid: additional property present
            [TABLE_ONE],
            [
                {
                    "tables": [TABLE_ONE],
                    "query": "SELECT * FROM *",
                    "id_columns": [ID_ONE],
                    "additional_property": True,
                }
            ],
            [ID_ONE],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables field missing
            [TABLE_ONE],
            [{"query": "SELECT * FROM *", "id_columns": [ID_ONE]}],
            [ID_ONE],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: query field missing
            [TABLE_ONE],
            [{"tables": [TABLE_ONE], "id_columns": [ID_ONE]}],
            [ID_ONE],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # valid: id_columns field missing
            [TABLE_ONE],
            [{"tables": [TABLE_ONE], "query": "SELECT * FROM *"}],
            [ID_ONE],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # invalid: query empty
            [TABLE_ONE],
            [{"tables": [TABLE_ONE], "query": "", "id_columns": [ID_ONE]}],
            [ID_ONE],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables empty
            [TABLE_ONE],
            [ID_ONE],
            [{"tables": [], "query": "SELECT * FROM *", "id_columns": [ID_ONE]}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: id_columns empty
            [TABLE_ONE],
            [ID_ONE],
            [{"tables": [TABLE_ONE], "query": "SELECT * FROM *", "id_columns": []}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: table missing in source
            [TABLE_ONE],
            [ID_ONE],
            [
                {
                    "tables": [TABLE_ONE, TABLE_TWO],
                    "query": "SELECT * FROM *",
                    "id_columns": [ID_ONE],
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: ID missing in source
            [TABLE_ONE],
            [ID_ONE],
            [
                {
                    "tables": [TABLE_ONE],
                    "query": "SELECT * FROM *",
                    "id_columns": [ID_ONE, ID_TWO],
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: array of arrays -> wrong type
            [TABLE_ONE],
            [[]],
            None,
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validation_when_id_in_source_available(
    tables_present_in_source,
    advanced_rules,
    id_in_source,
    expected_validation_result,
    patch_ping,
):
    async with create_source(MySqlDataSource) as source:
        client = await setup_mysql_source(source, DATABASE)
        client.get_all_table_names = AsyncMock(return_value=tables_present_in_source)

        source.mysql_client = as_async_context_manager_mock(client)

        validation_result = await MySQLAdvancedRulesValidator(source).validate(
            advanced_rules
        )

        assert validation_result == expected_validation_result


@pytest.mark.parametrize(
    "tables_present_in_source, advanced_rules, expected_validation_result",
    [
        (
            # valid: empty array should be valid
            [],
            [],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: empty object should also be valid -> default value in Kibana
            [],
            {},
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: one custom query
            [TABLE_ONE],
            [{"tables": [TABLE_ONE], "query": "SELECT * FROM *"}],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: two custom queries
            [TABLE_ONE, TABLE_TWO],
            [
                {"tables": [TABLE_ONE], "query": "SELECT * FROM *"},
                {"tables": [TABLE_ONE, TABLE_TWO], "query": "SELECT * FROM *"},
            ],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # invalid: additional property present
            [TABLE_ONE],
            [
                {
                    "tables": [TABLE_ONE],
                    "query": "SELECT * FROM *",
                    "additional_property": True,
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables field missing
            [TABLE_ONE],
            [{"query": "SELECT * FROM *"}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: query field missing
            [TABLE_ONE],
            [{"tables": [TABLE_ONE]}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: query empty
            [TABLE_ONE],
            [{"tables": [TABLE_ONE], "query": ""}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables empty
            [TABLE_ONE],
            [{"tables": [], "query": "SELECT * FROM *"}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: table missing in source
            [TABLE_ONE],
            [{"tables": [TABLE_ONE, TABLE_TWO], "query": "SELECT * FROM *"}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: array of arrays -> wrong type
            [TABLE_ONE],
            [[]],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validation(
    tables_present_in_source,
    advanced_rules,
    expected_validation_result,
    patch_ping,
):
    async with create_source(MySqlDataSource) as source:
        client = await setup_mysql_source(source, DATABASE)
        client.get_all_table_names = AsyncMock(return_value=tables_present_in_source)

        source.mysql_client = as_async_context_manager_mock(client)

        validation_result = await MySQLAdvancedRulesValidator(source).validate(
            advanced_rules
        )

        assert validation_result == expected_validation_result


@pytest.mark.parametrize("tables", ["*", ["*"]])
@pytest.mark.asyncio
async def test_get_tables_when_wildcard_configured_then_fetch_all_tables(tables):
    async with create_source(MySqlDataSource) as source:
        source.tables = tables

        client = MagicMock()
        client.get_all_table_names = AsyncMock(return_value="table")

        source.mysql_client = as_async_context_manager_mock(client)

        await source.get_tables_to_fetch()

        assert client.get_all_table_names.call_count == 1


@pytest.mark.asyncio
async def test_validate_database_accessible_when_accessible_then_no_error_raised():
    async with create_source(MySqlDataSource) as source:
        source.database = "test_database"

        cursor = AsyncMock()
        cursor.execute.return_value = None

        await source._validate_database_accessible(cursor)
        cursor.execute.assert_called_with(f"USE `{source.database}`;")


@pytest.mark.asyncio
async def test_validate_database_accessible_when_not_accessible_then_error_raised():
    async with create_source(MySqlDataSource) as source:
        cursor = AsyncMock()
        cursor.execute.side_effect = aiomysql.Error("Error")

        with pytest.raises(ConfigurableFieldValueError):
            await source._validate_database_accessible(cursor)


@pytest.mark.asyncio
async def test_validate_tables_accessible_when_accessible_then_no_error_raised():
    async with create_source(MySqlDataSource) as source:
        source.tables = ["table_1", "table_2", "table_3"]

        client = MagicMock()
        client.get_all_table_names = AsyncMock(
            return_value=["table_1", "table_2", "table_3"]
        )

        context_manager = MagicMock()
        context_manager.__aenter__.return_value = client
        context_manager.__aexit__.return_value = None

        source.mysql_client = MagicMock(return_value=context_manager)

        cursor = AsyncMock()
        cursor.execute.return_value = None

        await source._validate_tables_accessible(cursor)


@pytest.mark.parametrize("tables", ["*", ["*"]])
@pytest.mark.asyncio
async def test_validate_tables_accessible_when_accessible_and_wildcard_then_no_error_raised(
    tables,
):
    async with create_source(MySqlDataSource) as source:
        source.tables = tables
        source.get_tables_to_fetch = AsyncMock(
            return_value=["table_1", "table_2", "table_3"]
        )

        cursor = AsyncMock()
        cursor.execute.return_value = None

        await source._validate_tables_accessible(cursor)

        assert source.get_tables_to_fetch.call_count == 1


@pytest.mark.asyncio
async def test_validate_tables_accessible_when_not_accessible_then_error_raised():
    async with create_source(MySqlDataSource) as source:
        source.tables = ["table1"]
        source.get_tables_to_fetch = AsyncMock(return_value=["table1"])

        cursor = AsyncMock()
        cursor.execute.side_effect = aiomysql.Error("Error")

        with pytest.raises(ConfigurableFieldValueError):
            await source._validate_tables_accessible(cursor)


@pytest.mark.parametrize(
    "tables, row, primary_key_columns, expected_id",
    [
        (TABLE_ONE, {"key_1": 1, "key_2": 2}, ["key_1"], f"{TABLE_ONE}_1"),
        ([TABLE_ONE], {"key_1": 1, "key_2": 2}, ["key_1"], f"{TABLE_ONE}_1"),
        (
            [TABLE_ONE, TABLE_TWO],
            {"key_1": 1, "key_2": 2},
            ["key_1", "key_2"],
            f"{TABLE_ONE}_{TABLE_TWO}_1_2",
        ),
        (
            [TABLE_THREE, TABLE_ONE, TABLE_TWO],
            {"key_1": 1, "key_2": 2},
            ["key_1", "key_3"],
            f"{TABLE_ONE}_{TABLE_TWO}_{TABLE_THREE}_1",
        ),
        (
            [TABLE_ONE, TABLE_TWO, TABLE_THREE],
            {"key_1": 1, "key_2": 2},
            ["key_1", "key_3"],
            f"{TABLE_ONE}_{TABLE_TWO}_{TABLE_THREE}_1",
        ),
    ],
)
def test_generate_id(tables, row, primary_key_columns, expected_id):
    row_id = generate_id(tables, row, primary_key_columns)

    assert row_id == expected_id


@pytest.mark.parametrize(
    "row, column_names, primary_key_columns, tables, timestamp, expected_doc",
    [
        (
            (ALICE["id"], ALICE["name"], ALICE["age"]),
            list(ALICE.keys()),
            ["id"],
            TABLE_ONE,
            TIMESTAMP,
            {
                "_id": ANY,
                "_timestamp": TIMESTAMP,
                "id": ALICE["id"],
                "name": ALICE["name"],
                "age": ALICE["age"],
                "Table": TABLE_ONE,
            },
        ),
        (
            # multiple tables, missing timestamp should be replaced by iso_utc()
            (BOB["id"], BOB["name"], BOB["age"]),
            list(BOB.keys()),
            ["id"],
            [TABLE_ONE, TABLE_TWO],
            None,
            {
                "_id": ANY,
                "_timestamp": TIME,
                "id": BOB["id"],
                "name": BOB["name"],
                "age": BOB["age"],
                "Table": [TABLE_ONE, TABLE_TWO],
            },
        ),
    ],
)
@freeze_time(TIME)
def test_row2doc(
    row, column_names, primary_key_columns, tables, timestamp, expected_doc
):
    doc = row2doc(
        row=row,
        column_names=column_names,
        primary_key_columns=primary_key_columns,
        table=tables,
        timestamp=timestamp,
    )

    assert doc == expected_doc


@pytest.mark.asyncio
async def test_yield_docs_custom_query_with_no_primary_key(patch_connection_pool):
    async with create_source(MySqlDataSource) as source:
        mock_cursor = mock_cursor_fetchall()
        mock_cursor.fetchall = AsyncMock(return_value=[])
        patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

        client = await setup_mysql_client()

        async with client:
            with pytest.raises(QueryIdColumnsError, match="have no primary key"):
                async for _ in source._yield_docs_custom_query(
                    client, ["table"], "SELECT * FROM table", []
                ):
                    pass


@pytest.mark.asyncio
async def test_get_primary_key_column_names(patch_connection_pool):
    mock_cursor = mock_cursor_fetchall()
    mock_cursor.fetchall = AsyncMock(return_value=[("id1", None), ("id2", None)])
    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()

    async with client:
        primary_keys = await client.get_primary_key_column_names("table")
        assert primary_keys == ["id1", "id2"]


INFORMATION_SCHEMA_TYPES = {
    int: ("int", "int", 10, 0),
    str: ("varchar", "varchar(255)", None, None),
    bytes: ("varbinary", "varbinary(16)", None, None),
}


def position_text(value):
    return value.hex().upper() if isinstance(value, bytes) else str(value)


class FakeTableServer:
    """A server holding one table. It answers the column query and the page
    statements, comparing keys with `collate` as the column's collation would."""

    def __init__(self, columns, index_columns, rows, collate=lambda value: value):
        self.columns = columns
        self.index_columns = index_columns
        self.rows = list(rows)
        self.types = (
            [type(value) for value in rows[0]] if rows else [int] * len(columns)
        )
        self.collate = collate
        self.statements = []
        self.page_statements = []
        self.before_page = None
        self.fail_snapshot = False
        self.fail_rollback = False
        self._result = []

        self.cursor = MagicMock(spec=aiomysql.SSCursor)
        self.cursor.execute = AsyncMock(side_effect=self._execute)
        self.cursor.fetchall = AsyncMock(side_effect=self._fetchall)
        self.cursor.__aenter__.return_value = self.cursor

        self.connection = MagicMock(spec=aiomysql.Connection)
        self.connection.closed = False
        self.connection.cursor = MagicMock(
            side_effect=lambda *args: AwaitableContextManager(self.cursor)
        )
        self.connection.commit = AsyncMock(side_effect=self._commit)
        self.connection.rollback = AsyncMock(side_effect=self._rollback)

    def _values(self, row, key_columns):
        return [row[self.columns.index(column)] for column in key_columns]

    def _key(self, row, key_columns):
        return tuple(self.collate(value) for value in self._values(row, key_columns))

    def _value_at(self, column, position):
        values = [row[self.columns.index(column)] for row in self.rows]
        return next(
            self.collate(value) for value in values if position_text(value) == position
        )

    async def _commit(self):
        self.statements.append("COMMIT")

    async def _rollback(self):
        self.statements.append("ROLLBACK")
        if self.fail_rollback:
            raise aiomysql.OperationalError(2013, "Lost connection")

    async def _execute(self, query, params=None):
        query = " ".join(query.split())
        if "INFORMATION_SCHEMA.COLUMNS" in query:
            self.cursor.description = [("COLUMN_NAME",)]
            self._result = [
                (
                    column,
                    *INFORMATION_SCHEMA_TYPES[type_],
                    self.index_columns.index(column) + 1
                    if column in self.index_columns
                    else None,
                )
                for column, type_ in zip(self.columns, self.types, strict=True)
            ]
            return
        self.statements.append(query)
        if not query.startswith("SELECT"):
            if self.fail_snapshot:
                raise aiomysql.OperationalError(1064, "not supported")
            return

        self.page_statements.append((query, params))
        if self.before_page:
            self.before_page(len(self.page_statements))
        key_columns = re.findall(r"`(\w+)`", query.split("ORDER BY")[1])
        self.cursor.description = [
            *((column,) for column in self.columns),
            *((f"_sync_position_{index}",) for index in range(len(key_columns))),
        ]
        rows = sorted(self.rows, key=lambda row: self._key(row, key_columns))
        if params:
            last = tuple(
                self._value_at(column, params[f"key_{index}"])
                for index, column in enumerate(key_columns)
            )
            rows = [row for row in rows if self._key(row, key_columns) > last]
        limit = int(re.search(r"LIMIT (\d+)", query).group(1))
        self._result = [
            (*row, *(position_text(value) for value in self._values(row, key_columns)))
            for row in rows[:limit]
        ]

    async def _fetchall(self):
        return self._result


async def read_table(patch_connection_pool, server, fetch_size=2):
    patch_connection_pool.acquire.return_value = server.connection
    client = await setup_mysql_client()
    client.database = "db"
    client.fetch_size = fetch_size
    async with client:
        with patch("connectors.utils.time_to_sleep_between_retries", return_value=0):
            key = primary_key(await client.table_columns("table"))
            return [
                tuple(values)
                async for _, rows in client.table_pages("table", key)
                for *values, _ in rows
            ]


def select_page(*position_columns):
    positions = ", ".join(
        f"{expression} AS `_sync_position_{index}`"
        for index, expression in enumerate(position_columns)
    )
    return f"SELECT t.*, {positions} FROM `db`.`table` t"


def integer_key(*names):
    return [
        Column(name, "SIGNED", NUMERIC, position)
        for position, name in enumerate(names, start=1)
    ]


@pytest.mark.parametrize(
    "key, condition",
    [
        (integer_key("id"), "`id` > {0}"),
        (
            integer_key("a", "b"),
            "`a` >= {0} AND (`a` > {0} OR (`a` = {0} AND (`b` > {1})))",
        ),
        (
            integer_key("a", "b", "c"),
            "`a` >= {0} AND (`a` > {0} OR (`a` = {0} AND (`b` > {1} OR (`b` = {1} AND (`c` > {2})))))",
        ),
    ],
)
def test_keyset_condition(key, condition):
    values = [f"CAST(%(key_{index})s AS SIGNED)" for index in range(len(key))]

    assert MySQLQueries().after(key) == condition.format(*values)


@pytest.mark.asyncio
async def test_table_pages_by_single_primary_key(patch_connection_pool):
    rows = [(i, f"row {i}") for i in range(1, 6)]
    server = FakeTableServer(["id", "text"], ["id"], rows)

    assert await read_table(patch_connection_pool, server) == rows
    select = select_page("CAST(`id` AS CHAR)")
    paged = f"{select} WHERE `id` > CAST(%(key_0)s AS SIGNED) ORDER BY `id` LIMIT 2"
    assert server.page_statements == [
        (f"{select} ORDER BY `id` LIMIT 2", None),
        (paged, {"key_0": "2"}),
        (paged, {"key_0": "4"}),
    ]


@pytest.mark.asyncio
async def test_table_pages_by_composite_primary_key(patch_connection_pool):
    rows = [(1, "x", 0), (1, "y", 0), (2, "x", 0), (2, "y", 0), (3, "x", 0)]
    server = FakeTableServer(["a", "b", "v"], ["a", "b"], rows)

    assert await read_table(patch_connection_pool, server) == rows
    a = "CAST(%(key_0)s AS SIGNED)"
    paged = (
        f"{select_page('CAST(`a` AS CHAR)', 'CAST(`b` AS CHAR)')} "
        f"WHERE `a` >= {a} AND (`a` > {a} OR (`a` = {a} AND (`b` > %(key_1)s))) "
        "ORDER BY `a`, `b` LIMIT 2"
    )
    assert server.page_statements[1:] == [
        (paged, {"key_0": "1", "key_1": "y"}),
        (paged, {"key_0": "2", "key_1": "y"}),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "row_count, statements", [(0, 1), (1, 1), (2, 2), (3, 2), (4, 3), (5, 3)]
)
async def test_table_read_ends_on_a_short_page(
    patch_connection_pool, row_count, statements
):
    rows = [(i, "text") for i in range(row_count)]
    server = FakeTableServer(["id", "text"], ["id"], rows)

    assert await read_table(patch_connection_pool, server) == rows
    assert len(server.page_statements) == statements


@pytest.mark.asyncio
async def test_table_read_has_no_offset_and_no_count(patch_connection_pool):
    rows = [(i, i % 2, "text") for i in range(7)]
    server = FakeTableServer(["a", "b", "text"], ["a", "b"], rows)

    await read_table(patch_connection_pool, server)

    for statement in server.statements:
        assert "OFFSET" not in statement.upper()
        assert "COUNT(" not in statement.upper()


@pytest.mark.asyncio
async def test_table_read_returns_rows_added_ahead_of_the_reader(
    patch_connection_pool,
):
    rows = [(i, "text") for i in range(1, 5)]
    server = FakeTableServer(["id", "text"], ["id"], rows)

    def add_rows(page):
        if page == 2:
            server.rows.extend([(5, "new"), (6, "new"), (7, "new")])

    server.before_page = add_rows

    assert await read_table(patch_connection_pool, server) == [
        *rows,
        (5, "new"),
        (6, "new"),
        (7, "new"),
    ]


@pytest.mark.asyncio
async def test_table_read_orders_by_the_primary_key_index(patch_connection_pool):
    rows = [(1, 1, "v"), (2, 1, "v"), (1, 2, "v"), (2, 2, "v"), (1, 3, "v")]
    server = FakeTableServer(["a", "b", "v"], ["b", "a"], rows)

    assert await read_table(patch_connection_pool, server) == rows
    b = "CAST(%(key_0)s AS SIGNED)"
    paged = (
        f"{select_page('CAST(`b` AS CHAR)', 'CAST(`a` AS CHAR)')} "
        f"WHERE `b` >= {b} AND (`b` > {b} OR (`b` = {b} AND (`a` > CAST(%(key_1)s AS SIGNED)))) "
        "ORDER BY `b`, `a` LIMIT 2"
    )
    assert server.page_statements[1] == (paged, {"key_0": "1", "key_1": "2"})


@pytest.mark.asyncio
async def test_table_read_with_case_insensitive_key(patch_connection_pool):
    rows = [("a", 1), ("B", 2), ("c", 3), ("D", 4), ("e", 5)]
    server = FakeTableServer(["k", "v"], ["k"], rows, collate=str.casefold)

    assert await read_table(patch_connection_pool, server) == rows
    assert [params for _, params in server.page_statements] == [
        None,
        {"key_0": "B"},
        {"key_0": "D"},
    ]


@pytest.mark.asyncio
async def test_table_read_with_binary_key(patch_connection_pool):
    rows = [(b"\x00\x01", 1), (b"\x00\xff", 2), (b"\xfe", 3)]
    server = FakeTableServer(["k", "v"], ["k"], rows)

    assert await read_table(patch_connection_pool, server, fetch_size=1) == rows
    assert server.page_statements[1] == (
        f"{select_page('HEX(`k`)')} WHERE `k` > UNHEX(%(key_0)s) ORDER BY `k` LIMIT 1",
        {"key_0": "0001"},
    )


@pytest.mark.asyncio
async def test_table_is_read_in_one_snapshot(patch_connection_pool):
    rows = [(i, "text") for i in range(3)]
    server = FakeTableServer(["id", "text"], ["id"], rows)

    await read_table(patch_connection_pool, server)

    assert server.statements[:3] == [
        "COMMIT",
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
    ]
    assert len(server.statements) == 6
    assert all(statement.startswith("SELECT") for statement in server.statements[3:-1])
    assert server.statements[-1] == "ROLLBACK"


@pytest.mark.asyncio
async def test_table_snapshot_ends_when_the_read_is_abandoned(patch_connection_pool):
    rows = [(i, "text") for i in range(5)]
    server = FakeTableServer(["id", "text"], ["id"], rows)
    patch_connection_pool.acquire.return_value = server.connection
    client = await setup_mysql_client()
    client.database = "db"
    client.fetch_size = 2

    async with client:
        key = primary_key(await client.table_columns("table"))
        reader = client.table_pages("table", key)
        assert await anext(reader) == (
            ["id", "text"],
            [(0, "text", ["0"]), (1, "text", ["1"])],
        )
        await reader.aclose()

        assert server.statements[-1] == "ROLLBACK"


@pytest.mark.asyncio
async def test_table_snapshot_is_not_ended_on_a_closed_connection(
    patch_connection_pool,
):
    server = FakeTableServer(["id", "text"], ["id"], [(1, "text")])
    server.connection.closed = True

    await read_table(patch_connection_pool, server)

    assert "ROLLBACK" not in server.statements


@pytest.mark.asyncio
async def test_table_is_read_without_snapshot_when_it_cannot_be_opened(
    patch_connection_pool,
):
    rows = [(i, "text") for i in range(5)]
    server = FakeTableServer(["id", "text"], ["id"], rows)
    server.fail_snapshot = True

    with patch.object(logger, "warning") as warning:
        assert await read_table(patch_connection_pool, server) == rows

    assert "Could not open a consistent snapshot for table 'table'" in str(
        warning.call_args_list
    )


@pytest.mark.asyncio
async def test_table_read_succeeds_when_ending_the_snapshot_fails(
    patch_connection_pool,
):
    rows = [(i, "text") for i in range(3)]
    server = FakeTableServer(["id", "text"], ["id"], rows)
    server.fail_rollback = True

    with patch.object(logger, "warning") as warning:
        assert await read_table(patch_connection_pool, server) == rows

    assert "Could not end the transaction that read table 'table'" in str(
        warning.call_args_list
    )


@pytest.mark.asyncio
async def test_table_without_primary_key_is_skipped():
    async with create_source(MySqlDataSource) as source:
        client = MagicMock()
        client.table_columns = AsyncMock(
            return_value=[Column("id", "SIGNED", NUMERIC, None)]
        )

        with patch.object(source._logger, "warning") as warning:
            docs = [doc async for doc in source._snapshot_table(client, "t")]

        assert docs == []
        assert "no primary key" in warning.call_args.args[0]
        client.table_pages.assert_not_called()
