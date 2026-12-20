#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

import asyncio
from unittest.mock import AsyncMock, Mock, patch

import pytest
from sqlalchemy.exc import ProgrammingError

from connectors.sources.postgresql.client import (
    Column,
    PostgreSQLClient,
    TableSnapshot,
)
from connectors.sources.postgresql.queries import OVERSIZED_COLUMN, PostgreSQLQueries
from tests.test_checkpointing import (
    real_sleep,
)


class ServerError(Exception):
    def __init__(self, sqlstate, message):
        super().__init__(message)
        self.sqlstate = sqlstate


def denied(statement):
    return ProgrammingError(
        statement, None, ServerError("42501", "permission denied for database xe")
    )


@pytest.fixture(autouse=True)
def no_waiting():
    async def _yield(*_):
        await real_sleep(0)

    with patch.object(asyncio, "sleep", _yield):
        yield


def real_client(**kwargs):
    return PostgreSQLClient(
        host="db",
        port=5432,
        user="admin",
        password="changeme",
        database="xe",
        schema="public",
        tables="*",
        ssl_enabled=False,
        ssl_ca="",
        logger_=Mock(),
        retry_count=1,
        **kwargs,
    )


def test_queries_keep_the_columns_a_table_is_ordered_by():
    key = Column("at", "time without time zone", "D", 0)
    other = Column("until", "time(3) with time zone", "D", None)
    queries = PostgreSQLQueries()

    assert queries.row_values([key, other], [key], in_range=True) == (
        '"at", CASE WHEN CAST("until" AS time) < TIME \'24\\:00\\:00\' THEN "until" END AS "until"'
    )
    assert queries.row_values([key], [], in_range=True) == (
        'CASE WHEN "at" < TIME \'24\\:00\\:00\' THEN "at" END AS "at"'
    )
    assert queries.row_values([key, other], [key]) is None


def sized_client(**kwargs):
    client = real_client(**kwargs)
    client.table_columns = AsyncMock()
    return client


BODY = Column("body", "text", "S", None)
PAGE_KEY = Column("id", "integer", "N", 0)


async def test_client_reads_the_columns_again_when_a_statement_no_longer_fits():
    client = sized_client()
    renamed = Column("text", "text", "S", None)
    client.table_columns.side_effect = [[PAGE_KEY, BODY], [PAGE_KEY, renamed]]
    gone = ProgrammingError("SELECT", None, Exception("column body does not exist"))
    read = AsyncMock(
        side_effect=[(["id", "body"], [(1, "a")]), gone, (["id", "text"], [(1, "a")])]
    )

    await client._rows_of("orders", [PAGE_KEY], read)
    assert await client._rows_of("orders", [PAGE_KEY], read) == (
        ["id", "text"],
        [(1, "a")],
    )

    assert client.table_columns.await_count == 2
    assert '"text"' in read.await_args.args[0]


async def test_client_does_not_repeat_a_statement_that_fails_with_fresh_columns():
    client = sized_client()
    client.table_columns.return_value = [PAGE_KEY, BODY]
    read = AsyncMock(side_effect=denied("SELECT"))

    with pytest.raises(ProgrammingError):
        await client._rows_of("orders", [PAGE_KEY], read)

    assert read.await_count == 1


async def test_client_takes_out_and_logs_the_values_above_the_size_limit():
    client = sized_client(max_column_size=1000)
    client.table_columns.return_value = [PAGE_KEY, BODY]
    names = ["id", "body", OVERSIZED_COLUMN, "_sync_position"]
    rows = [(1, "a", [], ["1"]), (2, "cut", ["body"], ["2"]), (3, None, None, ["3"])]
    read = AsyncMock(return_value=(names, rows))

    assert await client._rows_of("orders", [PAGE_KEY], read) == (
        ["id", "body", "_sync_position"],
        [(1, "a", ["1"]), (2, "cut", ["2"]), (3, None, ["3"])],
    )

    (warning,) = [str(call) for call in client._logger.warning.call_args_list]
    assert (
        "Table 'orders', row {'id': 2}: body above the limit of 1000 bytes" in warning
    )


async def test_client_logs_the_first_rows_above_the_size_limit_and_counts_the_rest():
    client = sized_client(max_column_size=1000)
    for key in range(2000):
        client._log_oversized("orders", {"id": key}, ["body"])

    warnings = [str(call) for call in client._logger.warning.call_args_list]
    assert len(warnings) == 12
    assert "row {'id': 9}" in warnings[9]
    assert "1000 rows with a value above the limit" in warnings[10]
    assert "2000 rows" in warnings[11]


async def test_client_reads_a_table_without_a_snapshot_it_cannot_open():
    client = real_client()
    client.engine = Mock(connect=AsyncMock(side_effect=OSError("down")))

    assert await client.table_snapshot() is None
    assert "reading it without one" in str(client._logger.warning.call_args)

    connection = AsyncMock()
    connection.execute.side_effect = OSError("reset")
    client.engine = Mock(connect=AsyncMock(return_value=connection))

    assert await client.table_snapshot() is None
    connection.close.assert_awaited_once()


async def test_client_opens_a_snapshot_that_may_stay_idle():
    client = real_client()
    connection = AsyncMock()
    client.engine = Mock(connect=AsyncMock(return_value=connection))

    snapshot = await client.table_snapshot()

    assert snapshot.connection is connection
    connection.execution_options.assert_awaited_once_with(
        isolation_level="REPEATABLE READ", postgresql_readonly=True
    )
    assert [str(call.args[0]) for call in connection.execute.await_args_list] == [
        "SET LOCAL idle_in_transaction_session_timeout = 0",
        "SELECT 1+1",
    ]
    await snapshot.close()
    await snapshot.close()
    connection.close.assert_awaited_once()


def snapshot_connection(outcome):
    connection = AsyncMock()
    connection.execute = AsyncMock(side_effect=[outcome])
    return connection


async def test_client_reads_a_page_in_the_snapshot_of_its_table():
    client = real_client()
    client._page = AsyncMock()
    result = Mock(keys=Mock(return_value=["id"]), fetchall=Mock(return_value=[(1,)]))
    snapshot = TableSnapshot(snapshot_connection(result))

    assert await client._snapshot_page("SELECT 1", {"key_0": "1"}, snapshot) == (
        ["id"],
        [(1,)],
    )
    client._page.assert_not_awaited()


async def test_client_reads_on_without_a_table_snapshot_that_is_gone():
    client = real_client()
    client._page = AsyncMock(return_value=(["id"], [(2,)]))
    connection = snapshot_connection(OSError("connection reset"))
    snapshot = TableSnapshot(connection)

    assert await client._snapshot_page("SELECT 1", None, snapshot) == (["id"], [(2,)])
    assert await client._snapshot_page("SELECT 1", None, snapshot) == (["id"], [(2,)])

    assert snapshot.connection is None
    connection.close.assert_awaited_once()
    assert connection.execute.await_count == 1
    client._logger.warning.assert_called_once()
    assert "reading the rest of the table as it is now" in str(
        client._logger.warning.call_args
    )


async def test_client_ends_a_table_snapshot_whose_statement_failed():
    client = real_client()
    client._page = AsyncMock()
    connection = snapshot_connection(denied("SELECT"))
    snapshot = TableSnapshot(connection)

    with pytest.raises(ProgrammingError):
        await client._snapshot_page("SELECT 1", None, snapshot)

    assert snapshot.connection is None
    connection.close.assert_awaited_once()
    client._page.assert_not_awaited()


async def test_client_keeps_a_table_snapshot_after_a_value_it_cannot_decode():
    client = real_client()
    connection = snapshot_connection(ValueError("year 10000 is out of range"))
    snapshot = TableSnapshot(connection)

    with pytest.raises(ValueError):
        await client._snapshot_page("SELECT 1", None, snapshot)

    assert snapshot.connection is connection


def test_queries_cut_text_and_leave_out_other_values_above_the_limit():
    queries = PostgreSQLQueries()
    columns = [
        PAGE_KEY,
        BODY,
        Column("title", "character varying", "S", None),
        Column("raw", "bytea", "U", None),
        Column("doc", "jsonb", "U", None),
        Column("tags", "text[]", "A", None),
        Column("ref", "uuid", "U", None),
        Column("day", "date", "D", None),
        Column("amount", "numeric(10,2)", "N", None),
        Column("mood", "mood", "E", None),
    ]
    stored = 'pg_column_size("{0}")'
    large = (
        "(" + stored + " > 1000 OR (" + stored + " > 10 "
        'AND octet_length(CAST("{0}" AS text)) > 1000))'
    )

    assert queries.row_values(columns, [PAGE_KEY], limit=1000) == ", ".join(
        [
            '"id"',
            'CASE WHEN octet_length("body") > 1000 THEN left(CAST("body" AS text), 1000) ELSE "body" END AS "body"',
            'CASE WHEN octet_length("title") > 1000 THEN left(CAST("title" AS text), 1000) ELSE "title" END AS "title"',
            'CASE WHEN octet_length("raw") > 1000 THEN NULL ELSE "raw" END AS "raw"',
            f'CASE WHEN {large.format("doc")} THEN NULL ELSE "doc" END AS "doc"',
            f'CASE WHEN {large.format("tags")} THEN NULL ELSE "tags" END AS "tags"',
            '"ref"',
            '"day"',
            '"amount"',
            '"mood"',
            (
                "array_remove(ARRAY["
                "CASE WHEN octet_length(\"body\") > 1000 THEN 'body' END, "
                "CASE WHEN octet_length(\"title\") > 1000 THEN 'title' END, "
                "CASE WHEN octet_length(\"raw\") > 1000 THEN 'raw' END, "
                f"CASE WHEN {large.format('doc')} THEN 'doc' END, "
                f"CASE WHEN {large.format('tags')} THEN 'tags' END"
                f'], NULL) AS "{OVERSIZED_COLUMN}"'
            ),
        ]
    )


def test_queries_select_every_column_as_it_is_without_a_limit():
    queries = PostgreSQLQueries()

    assert queries.row_values([PAGE_KEY, BODY], [PAGE_KEY], limit=0) is None
    assert queries.row_values([PAGE_KEY, BODY], [PAGE_KEY, BODY], limit=1000) is None
    assert queries.row_values([PAGE_KEY], [], limit=1000) is None


def test_queries_limit_the_values_of_a_joined_table():
    queries = PostgreSQLQueries()
    odd = Column("it's: big", "text", "S", None)

    assert queries.row_values([PAGE_KEY, odd], [PAGE_KEY], alias="t", limit=5) == (
        't."id", CASE WHEN octet_length(t."it\'s\\: big") > 5 '
        'THEN left(CAST(t."it\'s\\: big" AS text), 5) ELSE t."it\'s\\: big" END AS "it\'s\\: big", '
        "array_remove(ARRAY[CASE WHEN octet_length(t.\"it's\\: big\") > 5 THEN 'it''s\\: big' END], NULL) "
        f'AS "{OVERSIZED_COLUMN}"'
    )


def test_client_bounds_statements_and_connecting():
    assert real_client()._get_connect_args() == {
        "server_settings": {"DateStyle": "ISO, MDY"},
        "command_timeout": 300,
        "timeout": 60,
    }
    assert real_client(query_timeout=0, network_timeout=0)._get_connect_args() == {
        "server_settings": {"DateStyle": "ISO, MDY"}
    }


async def test_client_says_what_did_not_answer_when_the_driver_times_out():
    client = real_client()
    client.retry_count = 1
    client.engine = Mock(connect=Mock(side_effect=asyncio.TimeoutError()))

    with pytest.raises(TimeoutError, match="did not answer.*within 300 seconds"):
        await client.rows("SELECT 1")
    with pytest.raises(TimeoutError, match="PostgreSQL on .* did not answer"):
        await client.get_cursor("SELECT 1")


def test_row_values_leave_short_character_columns_alone():
    queries = PostgreSQLQueries()
    key = Column("id", "integer", "N", 0)
    short = Column("code", "character varying(10)", "S", None)
    long = Column("body", "character varying(600000)", "S", None)

    assert queries.row_values([key, short], [key], limit=1024 * 1024) is None
    assert 'left(CAST("body" AS text), 1048576)' in queries.row_values(
        [key, long], [key], limit=1024 * 1024
    )


async def test_client_repeats_a_statement_when_the_table_changed_after_its_columns_were_read():
    client = sized_client()
    renamed = Column("text", "text", "S", None)
    client.table_columns.side_effect = [[PAGE_KEY, BODY], [PAGE_KEY, renamed]]
    gone = ProgrammingError("SELECT", None, Exception("column body does not exist"))
    read = AsyncMock(side_effect=[gone, (["id", "text"], [(1, "a")])])

    assert await client._rows_of("orders", [PAGE_KEY], read) == (
        ["id", "text"],
        [(1, "a")],
    )
    assert read.await_count == 2


async def test_client_gives_up_on_a_table_that_keeps_changing():
    client = sized_client()
    client.table_columns.side_effect = [
        [PAGE_KEY, Column(f"c{n}", "text", "S", None)] for n in range(10)
    ]
    read = AsyncMock(side_effect=denied("SELECT"))

    with pytest.raises(ProgrammingError):
        await client._rows_of("orders", [PAGE_KEY], read)

    assert read.await_count == 4
