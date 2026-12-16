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
from connectors_sdk.source import ConfigurableFieldValueError
from freezegun import freeze_time
from pymysql.constants import SERVER_STATUS

from connectors.sources.mysql import (
    MySQLAdvancedRulesValidator,
    MySQLClient,
    MySqlDataSource,
    generate_id,
    row2doc,
)
from connectors.sources.mysql.client import QuerySnapshotLostError
from connectors.sources.shared.database.generic_database import (
    DocumentIdCollisionError,
    QueryIdColumnsError,
)
from connectors.utils import iso_utc
from tests.commons import AsyncIterator
from tests.sources.support import create_source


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
    client.get_last_update_time = AsyncMock(side_effect=last_update_times)

    if custom_query:
        client.begin_query_snapshot = AsyncMock()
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
        "SELECT q.* FROM (SELECT id, class FROM students\n) AS q LIMIT 0"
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
        "SELECT q.* FROM (SELECT id FROM students -- all\n) AS q LIMIT 0"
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
async def test_client_yield_rows_for_table(patch_connection_pool):
    expected_rows = [
        (1, "some text 1"),  # Expected row data as tuples
        (2, "some text 2"),
    ]
    mock_cursor = mock_cursor_async_iter()
    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()
    client.fetch_size = 3

    async with client:
        yielded_docs = []

        async for doc in client.yield_rows_for_table("table", primary_keys=["id"]):
            yielded_docs.append(doc)

        assert len(yielded_docs) == len(expected_rows)


@pytest.mark.asyncio
async def test_client_yield_rows_for_query(patch_connection_pool):
    rows = [DOC_ONE, DOC_TWO, DOC_THREE]
    mock_cursor = mock_cursor_paging(rows)
    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()
    client.fetch_size = 5

    async with client:
        yielded_docs = []

        async for doc in client.yield_rows_for_query(
            "SELECT * FROM db.table", primary_key_columns=["id"]
        ):
            yielded_docs.append(doc)

        assert len(yielded_docs) == len(rows)


def mock_cursor_paging(rows):
    """Return the count of the complete result and serve its LIMIT/OFFSET pages."""
    mock_cursor = MagicMock(spec=aiomysql.Cursor)
    mock_cursor.__aenter__.return_value = mock_cursor

    async def fetchall():
        query = mock_cursor.execute.call_args.args[0]
        if query.startswith("SELECT COUNT(*) FROM ("):
            return [(len(rows),)]
        limit, offset = re.search(r"LIMIT (\d+) OFFSET (\d+)", query).groups()
        return rows[int(offset) : int(offset) + int(limit)]

    mock_cursor.fetchall = fetchall

    return mock_cursor


@pytest.mark.asyncio
@pytest.mark.parametrize("row_count", [0, 1, 3, 6, 7])
async def test_client_yield_rows_for_query_reads_every_page_of_a_group_by_query(
    patch_connection_pool, row_count
):
    rows = [(f"group {i}", 1) for i in range(row_count)]
    mock_cursor = mock_cursor_paging(rows)
    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()
    client.fetch_size = 3
    query = "SELECT name, COUNT(*) FROM db.table GROUP BY name -- all groups"

    async with client:
        yielded_rows = [
            row
            async for row in client.yield_rows_for_query(
                query,
                primary_key_columns=["name"],
            )
        ]

    assert yielded_rows == rows
    assert mock_cursor.execute.await_args_list[0] == call(
        f"SELECT COUNT(*) FROM ({query}\n) AS q"
    )


@pytest.mark.asyncio
async def test_client_yield_rows_for_query_raises_when_a_page_fails(
    patch_connection_pool,
):
    mock_cursor = mock_cursor_paging([(f"group {i}", 1) for i in range(7)])
    read_page = mock_cursor.fetchall

    async def fetchall():
        if "OFFSET 3" in mock_cursor.execute.call_args.args[0]:
            raise IndexError
        return await read_page()

    mock_cursor.fetchall = fetchall
    patch_connection_pool.acquire.return_value = await mock_connection(mock_cursor)

    client = await setup_mysql_client()
    client.fetch_size = 3

    yielded_rows = []
    async with client:
        with (
            patch("connectors.utils.time_to_sleep_between_retries", return_value=0),
            pytest.raises(IndexError),
        ):
            async for row in client.yield_rows_for_query(
                "SELECT name, COUNT(*) FROM db.table GROUP BY name",
                primary_key_columns=["name"],
            ):
                yielded_rows.append(row)

    assert yielded_rows == [(f"group {i}", 1) for i in range(3)]


@pytest.mark.asyncio
async def test_query_page_retry_does_not_replay_rows(patch_connection_pool):
    rows = [(i,) for i in range(7)]
    cursor = mock_cursor_paging(rows)
    cursor.fetchall = AsyncMock(
        side_effect=[
            [(len(rows),)],
            rows[:3],
            IndexError("interrupted page"),
            rows[3:6],
            rows[6:],
        ]
    )
    patch_connection_pool.acquire.return_value = await mock_connection(cursor)
    client = await setup_mysql_client()
    client.fetch_size = 3
    async with client:
        with patch("connectors.utils.time_to_sleep_between_retries", return_value=0):
            yielded = [
                row
                async for row in client.yield_rows_for_query("SELECT id FROM t", ["id"])
            ]

    assert yielded == rows
    assert [
        query.args[0].split("OFFSET ")[1]
        for query in cursor.execute.await_args_list[1:]
    ] == ["0;", "3;", "3;", "6;"]


@pytest.mark.asyncio
async def test_query_scan_ends_at_its_initial_result_size(patch_connection_pool):
    rows = [(i,) for i in range(4)]
    initial_rows = rows.copy()
    cursor = mock_cursor_paging(rows)
    cursor.description = [("id",)]
    cursor.fetchone = AsyncMock(return_value=None)
    read = cursor.fetchall

    async def fetchall():
        query = cursor.execute.call_args.args[0]
        if query.startswith("SELECT COLUMN_NAME"):
            return [("id",)]
        result = await read()
        if "OFFSET 0;" in query:
            rows.extend([(4,), (5,), (6,)])
        return result

    cursor.fetchall = fetchall
    patch_connection_pool.acquire.return_value = await mock_connection(cursor)
    async with create_source(
        MySqlDataSource, database=DATABASE, port=3306, fetch_size=3
    ) as source:
        yielded = [
            doc["id"] async for doc in source.fetch_documents(["t"], "SELECT id FROM t")
        ]

    assert yielded == [row[0] for row in initial_rows]
    assert cursor.execute.await_args_list[:2] == [
        call("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"),
        call("START TRANSACTION WITH CONSISTENT SNAPSHOT"),
    ]
    assert cursor.execute.await_args_list[-1].args[0].endswith("LIMIT 1 OFFSET 3;")


@pytest.mark.asyncio
@pytest.mark.parametrize("disconnected", [False, True])
async def test_page_retry_requires_the_original_transaction(
    patch_connection_pool, disconnected
):
    cursor = mock_cursor_paging([])
    cursor.fetchall = AsyncMock(
        side_effect=[
            [(4,)],
            [(1,), (2,), (3,)],
            aiomysql.OperationalError("read interrupted"),
        ]
    )
    connection = await mock_connection(cursor)
    if disconnected:
        connection.ping.side_effect = aiomysql.InterfaceError("closed")
    connection.get_transaction_status.return_value = False
    patch_connection_pool.acquire.return_value = connection
    client = await setup_mysql_client()
    client.fetch_size = 3
    yielded = []
    async with client:
        with pytest.raises(QuerySnapshotLostError, match="snapshot was lost"):
            async for row in client.yield_rows_for_query("SELECT id FROM t", ["id"]):
                yielded.append(row)

    assert yielded == [(1,), (2,), (3,)]
    assert cursor.execute.await_count == 3
    connection.ping.assert_awaited_once_with(reconnect=False)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query, derived_table",
    [
        (
            "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id",
            "(SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id\n) AS q",
        ),
        (
            "SELECT * FROM a JOIN b ON b.a_id = a.id",
            "(SELECT * FROM a JOIN b ON b.a_id = a.id\n) AS q",
        ),
        (
            "SELECT * FROM a ORDER BY name DESC",
            "(SELECT * FROM a ORDER BY name DESC\n) AS q",
        ),
        ("SELECT * FROM a LIMIT 7", "(SELECT * FROM a LIMIT 7\n) AS q"),
        (
            "SELECT id FROM a UNION ALL SELECT id FROM b",
            "(SELECT id FROM a UNION ALL SELECT id FROM b\n) AS q",
        ),
        ("SELECT * FROM a ; \n", "(SELECT * FROM a\n) AS q"),
        ("SELECT * FROM a -- all of it", "(SELECT * FROM a -- all of it\n) AS q"),
        (
            "WITH big AS (SELECT * FROM a WHERE id > 2) SELECT * FROM big;",
            "(WITH big AS (SELECT * FROM a WHERE id > 2) SELECT * FROM big\n) AS q",
        ),
    ],
)
async def test_query_is_counted_through_the_derived_table_of_the_column_lookup(
    patch_connection_pool, query, derived_table
):
    cursor = mock_cursor_paging([(1,), (2,)])
    cursor.description = [("id",)]
    patch_connection_pool.acquire.return_value = await mock_connection(cursor)
    client = await setup_mysql_client()

    async with client:
        await client.get_column_names_for_query(query)
        rows = [row async for row in client.yield_rows_for_query(query, ["id"])]

    assert rows == [(1,), (2,)]
    assert cursor.execute.await_args_list[:2] == [
        call(f"SELECT q.* FROM {derived_table} LIMIT 0"),
        call(f"SELECT COUNT(*) FROM {derived_table}"),
    ]


@pytest.mark.asyncio
async def test_query_scan_fails_if_a_counted_page_is_short(patch_connection_pool):
    cursor = mock_cursor_paging([])
    cursor.fetchall = AsyncMock(side_effect=[[(4,)], [(1,), (2,), (3,)], []])
    patch_connection_pool.acquire.return_value = await mock_connection(cursor)
    client = await setup_mysql_client()
    client.fetch_size = 3
    async with client:
        with pytest.raises(RuntimeError, match="expected 1, received 0"):
            async for _ in client.yield_rows_for_query("SELECT id FROM t", ["id"]):
                pass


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


@freeze_time(TIME)
@pytest.mark.asyncio
async def test_fetch_documents(patch_connection_pool):
    primary_key_col = "pk"
    column = "column"
    document = ["table1"]

    async with create_source(MySqlDataSource) as source:
        await setup_mysql_source(source, DATABASE)
        source.mysql_client = as_async_context_manager_mock(
            mocked_mysql_client(
                pk_cols=[primary_key_col],
                table_cols=[column],
                last_update_times=[TIME],
                documents=[document],
            )
        )

        document_list = []
        async for document in source.fetch_documents(tables=[TABLE_ONE]):
            document_list.append(document)

        assert document in document_list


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
        client.begin_query_snapshot = AsyncMock()
        client.get_primary_key_column_names = AsyncMock(return_value=["id"])
        client.get_last_update_time = AsyncMock(return_value=None)
        client.get_column_names_for_query = AsyncMock(
            side_effect=[["id", "name"], ["name"]]
        )
        client.yield_rows_for_query = AsyncIterator([(1, "one"), (2, "two")])
        source.mysql_client = as_async_context_manager_mock(client)

        ids = []
        with pytest.raises(QueryIdColumnsError, match="SELECT name FROM table2"):
            async for doc, _ in source.get_docs(filtering=filtering):
                ids.append(doc["_id"])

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


@pytest.mark.asyncio
async def test_get_docs(patch_connection_pool):
    async with create_source(MySqlDataSource) as source:
        await setup_mysql_source(source, DATABASE)
        source.mysql_client = MagicMock()

        source.get_tables_to_fetch = AsyncMock(return_value=["table"])
        source.fetch_documents = AsyncIterator([{"a": 1, "b": 2}])

        async for doc, _ in source.get_docs():
            assert doc == {"a": 1, "b": 2}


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
        source.fetch_documents = AsyncIterator(docs_in_db)

        yielded_docs = set()
        async for doc, _ in source.get_docs(filtering):
            yielded_docs.add(doc)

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
            f"{TABLE_ONE}_{TABLE_TWO}_{TABLE_THREE}_1_%null",
        ),
        (
            [TABLE_ONE, TABLE_TWO, TABLE_THREE],
            {"key_1": 1, "key_2": 2},
            ["key_1", "key_3"],
            f"{TABLE_ONE}_{TABLE_TWO}_{TABLE_THREE}_1_%null",
        ),
        (
            TABLE_ONE,
            {"key_1": 1, "key_2": "2_3"},
            ["key_1", "key_2"],
            f"{TABLE_ONE}_1_2%5F3",
        ),
        (
            TABLE_ONE,
            {"key_1": "1_2", "key_2": 3},
            ["key_1", "key_2"],
            f"{TABLE_ONE}_1%5F2_3",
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
@pytest.mark.parametrize(
    "query, updated_query",
    [
        # Query without ORDER BY and semicolon
        (
            "SELECT id, name FROM table_name",
            "SELECT id, name FROM table_name\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # Query with semicolon but without ORDER BY
        (
            "SELECT id, name FROM table_name;",
            "SELECT id, name FROM table_name\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # Query with ORDER BY but without semicolon
        (
            "SELECT id, name FROM table_name ORDER BY marks",
            "SELECT id, name FROM table_name ORDER BY marks\nLIMIT 5000 OFFSET 0;",
        ),
        # Query with ORDER BY and semicolon
        (
            "SELECT id, name FROM table_name ORDER BY marks;",
            "SELECT id, name FROM table_name ORDER BY marks\nLIMIT 5000 OFFSET 0;",
        ),
        # Query with whitespace after the semicolon
        (
            "SELECT id, name FROM table_name;\n",
            "SELECT id, name FROM table_name\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # Query with whitespace before the semicolon and after ORDER BY
        (
            "SELECT id, name FROM table_name ORDER BY marks ; ",
            "SELECT id, name FROM table_name ORDER BY marks\nLIMIT 5000 OFFSET 0;",
        ),
        # Query with trailing whitespace only
        (
            "SELECT id, name FROM table_name  ",
            "SELECT id, name FROM table_name\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # Query ending with a line comment: the suffix must not end up in the comment
        (
            "SELECT id, name FROM table_name -- all rows\n",
            "SELECT id, name FROM table_name -- all rows\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # ORDER BY of a window function doesn't order the result
        (
            "SELECT id, ROW_NUMBER() OVER (ORDER BY marks) AS rank_no FROM table_name",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY marks) AS rank_no FROM table_name\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # ORDER BY of a subquery doesn't order the result
        (
            "SELECT id, name FROM table_name WHERE id IN (SELECT id FROM top_ids ORDER BY marks LIMIT 10)",
            "SELECT id, name FROM table_name WHERE id IN (SELECT id FROM top_ids ORDER BY marks LIMIT 10)\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # ORDER BY of a derived table doesn't order the result
        (
            "SELECT t.id, t.name FROM (SELECT id, name FROM table_name ORDER BY marks) AS t",
            "SELECT t.id, t.name FROM (SELECT id, name FROM table_name ORDER BY marks) AS t\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # ORDER BY in a string literal, a quoted identifier or a comment isn't SQL
        (
            "SELECT id, name FROM table_name WHERE note = 'order by date'",
            "SELECT id, name FROM table_name WHERE note = 'order by date'\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        (
            "SELECT id, `order by` FROM table_name",
            "SELECT id, `order by` FROM table_name\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        (
            "SELECT id, name FROM table_name /* order by marks */",
            "SELECT id, name FROM table_name /* order by marks */\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        (
            "SELECT id, name FROM table_name # order by marks\n",
            "SELECT id, name FROM table_name # order by marks\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # A quote or parenthesis inside a literal doesn't hide the query's ORDER BY
        (
            "SELECT id, name FROM table_name WHERE note = 'it''s (open' ORDER BY marks",
            "SELECT id, name FROM table_name WHERE note = 'it''s (open' ORDER BY marks\nLIMIT 5000 OFFSET 0;",
        ),
        # The query's own ORDER BY after a subquery and a window function is kept
        (
            "SELECT id, ROW_NUMBER() OVER (ORDER BY marks) AS rank_no FROM table_name WHERE id IN (SELECT id FROM top_ids) ORDER BY rank_no",
            "SELECT id, ROW_NUMBER() OVER (ORDER BY marks) AS rank_no FROM table_name WHERE id IN (SELECT id FROM top_ids) ORDER BY rank_no\nLIMIT 5000 OFFSET 0;",
        ),
        # ORDER BY of a UNION applies to the whole result
        (
            "SELECT id, name FROM a UNION SELECT id, name FROM b ORDER BY name",
            "SELECT id, name FROM a UNION SELECT id, name FROM b ORDER BY name\nLIMIT 5000 OFFSET 0;",
        ),
        # MySQL executes the content of an executable comment
        (
            "SELECT id, name FROM table_name /*! ORDER BY marks */",
            "SELECT id, name FROM table_name /*! ORDER BY marks */\nLIMIT 5000 OFFSET 0;",
        ),
        (
            "SELECT id, name FROM table_name /*!80000 ORDER BY marks */",
            "SELECT id, name FROM table_name /*!80000 ORDER BY marks */\nLIMIT 5000 OFFSET 0;",
        ),
        # ... but not of an optimizer hint
        (
            "SELECT /*+ ORDER_INDEX(table_name idx) */ id, name FROM table_name",
            "SELECT /*+ ORDER_INDEX(table_name idx) */ id, name FROM table_name\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
        # A backslash-escaped quote doesn't end the literal
        (
            "SELECT id, name FROM table_name WHERE note = 'it\\'s ( order by date'",
            "SELECT id, name FROM table_name WHERE note = 'it\\'s ( order by date'\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
    ],
)
async def test_update_query_with_pagination_attributes(query, updated_query):
    client = await setup_mysql_client()
    expected_updated_query = client._update_query_with_pagination_attributes(
        query=query, offset=0, primary_key_columns=["id"], limit=client.fetch_size
    )
    assert expected_updated_query == updated_query


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query, updated_query",
    [
        # With NO_BACKSLASH_ESCAPES the backslash is a plain character, so the
        # literal ends at the next quote and the query's ORDER BY is found
        (
            "SELECT id FROM t WHERE note = '\\' AND label = '(' ORDER BY id DESC",
            "SELECT id FROM t WHERE note = '\\' AND label = '(' ORDER BY id DESC\nLIMIT 5000 OFFSET 0;",
        ),
        (
            "SELECT id FROM t WHERE note = 'a\\' OR b = 'order by x'",
            "SELECT id FROM t WHERE note = 'a\\' OR b = 'order by x'\nORDER BY id LIMIT 5000 OFFSET 0;",
        ),
    ],
)
async def test_update_query_with_pagination_attributes_no_backslash_escapes(
    query, updated_query
):
    client = await setup_mysql_client()
    client.connection = Mock(
        server_status=SERVER_STATUS.SERVER_STATUS_AUTOCOMMIT
        | SERVER_STATUS.SERVER_STATUS_NO_BACKSLASH_ESCAPES
    )
    assert (
        client._update_query_with_pagination_attributes(
            query=query, offset=0, primary_key_columns=["id"], limit=client.fetch_size
        )
        == updated_query
    )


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


def mocked_mysql_client_with_keys(keys):
    """`keys` maps a table to the name and type of its key columns."""
    client = MagicMock()
    client.get_primary_key_column_names = AsyncMock(
        side_effect=lambda table: list(keys[table])
    )
    client.get_primary_key_column_types = AsyncMock(
        side_effect=lambda table: dict(keys[table])
    )
    client.get_last_update_time = AsyncMock(return_value=None)
    client.get_column_names_for_table = AsyncMock(return_value=["id"])
    client.yield_rows_for_table = Mock(side_effect=lambda *_: AsyncIterator([(1,)]))
    return client


@pytest.mark.asyncio
async def test_fetch_documents_refuses_tables_whose_rows_can_get_the_same_id():
    client = mocked_mysql_client_with_keys(
        {
            "orders": {"year": "year", "number": "int"},
            "orders_2024": {"id": "bigint"},
        }
    )
    async with create_source(MySqlDataSource) as source:
        source.mysql_client = as_async_context_manager_mock(client)

        with pytest.raises(DocumentIdCollisionError) as error:
            async for _ in source.fetch_documents(["orders", "orders_2024", "users"]):
                pass

    assert "table 'orders' and table 'orders_2024'" in str(error.value)
    assert "'orders_2024_1'" in str(error.value)
    client.yield_rows_for_table.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "keys, collide",
    [
        (
            {"orders": {"year": "int", "number": "int"}, "orders_old": {"id": "int"}},
            False,
        ),
        (
            {
                "orders": {"code": "varchar", "number": "int"},
                "orders_old": {"id": "int"},
            },
            True,
        ),
        ({"orders": {}, "orders_2024": {"id": "int"}}, False),
    ],
)
async def test_fetch_documents_compares_table_names_with_key_column_types(
    keys, collide
):
    client = mocked_mysql_client_with_keys(keys)
    async with create_source(MySqlDataSource) as source:
        source.mysql_client = as_async_context_manager_mock(client)

        if collide:
            with pytest.raises(DocumentIdCollisionError):
                async for _ in source.fetch_documents(list(keys)):
                    pass
        else:
            docs = [doc async for doc in source.fetch_documents(list(keys))]
            assert [doc["Table"] for doc in docs] == [
                table for table in keys if keys[table]
            ]


@pytest.mark.asyncio
async def test_get_docs_refuses_queries_whose_rows_can_get_the_same_id():
    client = mocked_mysql_client_with_keys({"orders": {"year": "int", "number": "int"}})
    filtering = Filter(
        {
            ADVANCED_SNIPPET: {
                "value": [
                    {"tables": ["orders"], "query": "SELECT * FROM orders"},
                    {
                        "tables": ["orders", "shipments"],
                        "query": "SELECT * FROM orders, shipments",
                        "id_columns": ["id"],
                    },
                ]
            }
        }
    )
    async with create_source(MySqlDataSource) as source:
        source.mysql_client = as_async_context_manager_mock(client)
        source.fetch_documents = Mock()

        with pytest.raises(DocumentIdCollisionError) as error:
            async for _ in source.get_docs(filtering):
                pass

    assert "the query on orders and the query on orders, shipments" in str(error.value)
    assert "'orders_shipments_1'" in str(error.value)
    source.fetch_documents.assert_not_called()
