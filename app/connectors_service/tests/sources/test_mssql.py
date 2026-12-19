#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the microsoft sql database source class methods"""

import os
import threading
from contextlib import contextmanager
from unittest.mock import ANY, AsyncMock, Mock, patch

import pytest
from asyncpg.exceptions._base import InternalClientError
from connectors_sdk.filtering.validation import Filter, SyncRuleValidationResult
from connectors_sdk.source import STREAM_FIELD, Checkpoint
from sqlalchemy.exc import ProgrammingError

from connectors.sources.mssql import (
    MSSQLAdvancedRulesValidator,
    MSSQLDataSource,
    MSSQLQueries,
)
from connectors.sources.shared.database.generic_database import (
    DocumentIdCollisionError,
    QueryIdColumnsError,
)
from connectors.sources.shared.database.sql_source import NUMERIC, OTHER, Column
from tests.commons import AsyncIterator
from tests.sources.support import create_source as create_source_with_defaults
from tests.sources.test_generic_database import ConnectionSync, mock_sync_db_engine


def create_source(klass, **extras):
    return create_source_with_defaults(klass, **({"deconflicted_ids": False} | extras))


MSSQL_CREATE_ENGINE = "connectors.sources.mssql.client.create_engine"

ADVANCED_SNIPPET = "advanced_snippet"

ID_ONE = "id1"
ID_TWO = "id2"
ID_THREE = "id3"


def table_columns():
    return [
        Column("ids", "int", NUMERIC, 1),
        Column("names", "nvarchar(50)", OTHER, None),
    ]


async def read_docs(generator):
    """The documents a sync yields, without its checkpoints and the stream it gives every document."""
    docs = []
    async for item in generator:
        if not isinstance(item, Checkpoint):
            docs.append(item[0])
            item[0].pop(STREAM_FIELD, None)
    return docs


class MockEngine:
    """This Class create mock engine for mssql dialect"""

    def connect(self):
        """Make a connection

        Returns:
            connection: Instance of ConnectionSync
        """
        return ConnectionSync(MSSQLQueries())


@pytest.mark.asyncio
async def test_ping():
    async with create_source(MSSQLDataSource) as source:
        with mock_sync_db_engine(MSSQL_CREATE_ENGINE, MSSQLQueries()):
            await source.ping()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_ping_negative():
    with pytest.raises(Exception):
        async with create_source(MSSQLDataSource) as source:
            with mock_sync_db_engine(
                MSSQL_CREATE_ENGINE, MSSQLQueries()
            ) as mock_engine:
                mock_engine.connect.side_effect = Exception()
                await source.ping()


@pytest.mark.asyncio
async def test_get_cursor_resets_connection_on_error():
    """A failed query must drop the shared connection so a retry does not reuse
    a poisoned pytds connection and raise "Invalid TDS marker"."""
    async with create_source(MSSQLDataSource) as source:
        broken_connection = Mock()
        broken_connection.execute = Mock(
            side_effect=Exception("Invalid TDS marker: 0(0)")
        )
        source.mssql_client.connection = broken_connection

        with pytest.raises(Exception, match="Invalid TDS marker"):
            await source.mssql_client.get_cursor("SELECT * FROM dbo.transactions")

        broken_connection.invalidate.assert_called_once()
        assert source.mssql_client.connection is None


@pytest.mark.asyncio
async def test_get_cursor_reconnects_after_reset():
    """After a poisoned connection is dropped, the next query establishes a
    fresh connection instead of failing again."""
    async with create_source(MSSQLDataSource) as source:
        source.mssql_client.engine = MockEngine()

        broken_connection = Mock()
        broken_connection.execute = Mock(
            side_effect=Exception("Invalid TDS marker: 0(0)")
        )
        source.mssql_client.connection = broken_connection

        with pytest.raises(Exception, match="Invalid TDS marker"):
            await source.mssql_client.get_cursor("SELECT * FROM dbo.transactions")
        assert source.mssql_client.connection is None

        cursor = await source.mssql_client.get_cursor("SELECT * FROM dbo.transactions")
        assert cursor is not None
        assert source.mssql_client.connection is not None


@pytest.mark.asyncio
async def test_close_is_resilient_when_connection_close_fails():
    """Closing a connection that still has an interrupted result set must not
    crash cleanup; it should fall back to invalidating the connection."""
    async with create_source(MSSQLDataSource) as source:
        broken_connection = Mock()
        broken_connection.close = Mock(
            side_effect=Exception("Invalid TDS marker: 0(0)")
        )
        source.mssql_client.connection = broken_connection

        source.mssql_client.close()

        broken_connection.invalidate.assert_called_once()
        assert source.mssql_client.connection is None


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_fetch_documents_from_query_negative():
    async with create_source(MSSQLDataSource) as source:
        with patch.object(
            source,
            "get_primary_key",
            side_effect=ProgrammingError(statement=None, params=None, orig=None),
        ):
            with pytest.raises(ProgrammingError):
                async for _ in source.fetch_documents_from_query(
                    ["table"], "select * from table", ["column"]
                ):
                    pass


@pytest.mark.asyncio
async def test_get_docs():
    # Setup
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        tables = {"emp_table": [(1, "abcd"), (2, "xyz")]}
        with mock_tables(source, tables, "2023-02-21T08:37:15+00:00"):
            expected_response = [
                {
                    "dbo_emp_table_ids": 1,
                    "dbo_emp_table_names": "abcd",
                    "_id": "xe_dbo_emp_table_1",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": "emp_table",
                    "schema": "dbo",
                },
                {
                    "dbo_emp_table_ids": 2,
                    "dbo_emp_table_names": "xyz",
                    "_id": "xe_dbo_emp_table_2",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": "emp_table",
                    "schema": "dbo",
                },
            ]

            assert await read_docs(source.get_docs()) == expected_response


@pytest.mark.parametrize(
    "advanced_rules, expected_validation_result",
    [
        (
            # valid: empty array should be valid
            [],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: empty object should also be valid -> default value in Kibana
            {},
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: valid queries
            [
                {
                    "tables": ["emp_table"],
                    "query": "select * from emp_table",
                }
            ],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # invalid: tables not present in database
            [
                {
                    "tables": ["table_name"],
                    "query": "select * from table_name",
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables key missing
            [{"query": "select * from table_name"}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: invalid key
            [
                {
                    "tables": "table_name",
                    "query": "select * from table_name",
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables can be empty
            [
                {
                    "tables": [],
                    "query": "select * from table_name",
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validation(advanced_rules, expected_validation_result):
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        with mock_sync_db_engine(MSSQL_CREATE_ENGINE, MSSQLQueries()):
            validation_result = await MSSQLAdvancedRulesValidator(source).validate(
                advanced_rules
            )

            assert validation_result == expected_validation_result


@pytest.mark.parametrize(
    "advanced_rules, id_in_source, expected_validation_result",
    [
        (
            # valid: empty array should be valid
            [],
            [ID_ONE],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: empty object should also be valid -> default value in Kibana
            {},
            [ID_ONE],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: valid queries
            [
                {
                    "tables": ["emp_table"],
                    "query": "select * from emp_table",
                    "id_columns": [ID_ONE],
                }
            ],
            [ID_ONE],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # invalid: tables not present in database
            [
                {
                    "tables": ["table_name"],
                    "query": "select * from table_name",
                    "id_columns": ["column1"],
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
            # invalid: tables key missing
            [{"query": "select * from table_name"}],
            [ID_ONE],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: invalid key
            [
                {
                    "tables": "table_name",
                    "query": "select * from table_name",
                    "id_columns": [ID_ONE],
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
            # invalid: tables can be empty
            [
                {
                    "tables": [],
                    "query": "select * from table_name",
                    "id_columns": [ID_ONE],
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
            # invalid: id_columns empty
            [
                {
                    "tables": ["table_name"],
                    "query": "select * from table_name",
                    "id_columns": [],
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
            # invalid: invalid id_columns
            [
                {
                    "tables": ["table_name"],
                    "query": "select * from table_name",
                    "id_columns": ["Invalid_column"],
                }
            ],
            [ID_ONE],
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
    advanced_rules, id_in_source, expected_validation_result
):
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        with mock_sync_db_engine(MSSQL_CREATE_ENGINE, MSSQLQueries()):
            validation_result = await MSSQLAdvancedRulesValidator(source).validate(
                advanced_rules
            )

            assert validation_result == expected_validation_result


@pytest.mark.parametrize(
    "filtering, expected_response",
    [
        # Configured valid query
        (
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [
                            {
                                "tables": ["emp_table"],
                                "query": "select * from emp_table",
                            },
                        ]
                    }
                }
            ),
            [
                {
                    "dbo_emp_table_ids": 1,
                    "dbo_emp_table_names": "abcd",
                    "_id": "xe_dbo_emp_table_1",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "dbo",
                },
                {
                    "dbo_emp_table_ids": 2,
                    "dbo_emp_table_names": "xyz",
                    "_id": "xe_dbo_emp_table_2",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "dbo",
                },
            ],
        ),
        (
            # Configured multiple rules
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [
                            {
                                "tables": ["emp_table"],
                                "query": "select * from emp_table",
                            },
                            {"tables": ["customer"], "query": "select * from customer"},
                        ]
                    }
                }
            ),
            [
                {
                    "dbo_emp_table_ids": 1,
                    "dbo_emp_table_names": "abcd",
                    "_id": "xe_dbo_emp_table_1",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "dbo",
                },
                {
                    "dbo_emp_table_ids": 2,
                    "dbo_emp_table_names": "xyz",
                    "_id": "xe_dbo_emp_table_2",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "dbo",
                },
                {
                    "dbo_customer_ids": 1,
                    "dbo_customer_names": "customer_1",
                    "_id": "xe_dbo_customer_1",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": ["customer"],
                    "schema": "dbo",
                },
                {
                    "dbo_customer_ids": 2,
                    "dbo_customer_names": "customer_2",
                    "_id": "xe_dbo_customer_2",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": ["customer"],
                    "schema": "dbo",
                },
            ],
        ),
        (
            # Configured with id_columns using mixed case - tests case sensitivity
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [
                            {
                                "tables": ["emp_table"],
                                "query": "select * from emp_table",
                                "id_columns": [
                                    "IDS"
                                ],  # uppercase to test case insensitivity
                            },
                        ]
                    }
                }
            ),
            [
                {
                    "dbo_emp_table_ids": 1,
                    "dbo_emp_table_names": "abcd",
                    "_id": "xe_dbo_emp_table_1",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "dbo",
                },
                {
                    "dbo_emp_table_ids": 2,
                    "dbo_emp_table_names": "xyz",
                    "_id": "xe_dbo_emp_table_2",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "dbo",
                },
            ],
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules(filtering, expected_response):
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        with mock_sync_db_engine(MSSQL_CREATE_ENGINE, MSSQLQueries()):
            actual_response = await read_docs(source.get_docs(filtering=filtering))

            assert actual_response == expected_response


@pytest.mark.asyncio
async def test_create_pem_file():
    async with create_source(MSSQLDataSource) as source:
        source.mssql_client.create_pem_file()
        assert ".pem" in source.mssql_client.certfile
        try:
            os.remove(source.mssql_client.certfile)
        except Exception:
            pass


@pytest.mark.asyncio
async def test_get_tables_to_fetch():
    actual_response = []
    expected_response = ["table1", "table2"]
    async with create_source(MSSQLDataSource) as source:
        source.mssql_client.tables = expected_response
        async for table in source.mssql_client.get_tables_to_fetch():
            actual_response.append(table)
        assert expected_response == actual_response


@pytest.mark.asyncio
async def test_yield_docs_custom_query():
    async with create_source(MSSQLDataSource) as source:
        source.mssql_client.get_table_primary_key = AsyncMock(return_value=[])
        with pytest.raises(QueryIdColumnsError, match="have no primary key"):
            async for _ in source._yield_docs_custom_query(
                ["tables"], "select * form tables"
            ):
                pass


def mock_data_streamer(column_names, rows):
    async def data_streamer(query):
        yield column_names
        for row in rows:
            yield row

    return data_streamer


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query_columns, id_columns, expected_ids, expected_error",
    [
        # the query selects the primary key: one document per row
        (["ids", "names"], None, ["xe_dbo_emp_table_1", "xe_dbo_emp_table_2"], None),
        # the query does not select the primary key: the sync fails with the SQL column name
        (["names"], None, None, r"does not return its id columns ids\."),
        # the query selects the configured id column: one document per row
        (
            ["names"],
            ["names"],
            ["xe_dbo_emp_table_abcd", "xe_dbo_emp_table_xyz"],
            None,
        ),
        # the query does not select the configured id column: the sync fails with the SQL column name
        (["ids"], ["names"], None, r"does not return its id columns names\."),
        # mixed-case id column omitted from query: preserves the SQL column name
        (["ids"], ["OrderID"], None, r"does not return its id columns OrderID\."),
    ],
)
async def test_yield_docs_custom_query_requires_id_columns_in_query(
    query_columns, id_columns, expected_ids, expected_error
):
    rows = {
        ("ids", "names"): [[1, "abcd"], [2, "xyz"]],
        ("names",): [["abcd"], ["xyz"]],
        ("ids",): [[1], [2]],
    }[tuple(query_columns)]
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        source.mssql_client.get_table_primary_key = AsyncMock(return_value=["ids"])
        source.mssql_client.get_table_last_update_time = AsyncMock(return_value=None)
        source.mssql_client.data_streamer = mock_data_streamer(query_columns, rows)

        docs = source._yield_docs_custom_query(
            ["emp_table"], "select ... from emp_table", id_columns=id_columns
        )

        if expected_ids is None:
            with pytest.raises(QueryIdColumnsError, match=expected_error):
                await anext(docs)
        else:
            assert [doc["_id"] async for doc in docs] == expected_ids


@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules_reports_unprefixed_missing_id_columns():
    filtering = Filter(
        {
            ADVANCED_SNIPPET: {
                "value": [
                    {
                        "tables": ["emp_table"],
                        "query": "select names from emp_table",
                        "id_columns": ["ids"],
                    }
                ]
            }
        }
    )

    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        source.mssql_client.get_table_primary_key = AsyncMock(return_value=["ids"])
        source.mssql_client.get_table_last_update_time = AsyncMock(return_value=None)
        source.mssql_client.data_streamer = mock_data_streamer(["names"], [["abcd"]])

        with pytest.raises(
            QueryIdColumnsError, match=r"does not return its id columns ids\."
        ):
            async for _ in source.get_docs(filtering=filtering):
                pass


def test_table_last_update_time_query_reads_the_current_database_only():
    # sys.dm_db_index_usage_stats is server-wide and has one row per index, and
    # an object_id is only unique within a database
    query = MSSQLQueries().table_last_update_time(schema="dbo", table="emp_table")

    assert query == (
        "SELECT MAX(last_user_update) FROM sys.dm_db_index_usage_stats "
        "WHERE database_id=DB_ID() AND object_id=object_id('dbo.emp_table')"
    )


PERMISSION_DENIED = ProgrammingError(
    statement="SELECT", params=None, orig=Exception("SELECT permission was denied")
)


@contextmanager
def mock_tables(source, tables, last_update_time=None):
    """Serve `tables` ({name: rows}) from the client. An exception in place of the
    rows fails reading the columns; an exception among the rows fails the read there."""

    async def get_tables_to_fetch(is_filtering=False):
        for table in tables:
            yield table

    async def columns(table):
        if isinstance(tables[table], Exception):
            raise tables[table]
        return table_columns()

    async def table_pages(table, order_by, where=None, parameters=None):
        page = []
        for row in tables[table]:
            if isinstance(row, Exception):
                yield ["ids", "names"], page
                raise row
            page.append((*row, [str(row[0])]))
        yield ["ids", "names"], page

    async def data_streamer(query):
        table = next(name for name in tables if name in query)
        yield ["ids", "names"]
        for row in tables[table]:
            if isinstance(row, Exception):
                raise row
            yield row

    client = source.mssql_client
    with (
        patch.object(client, "get_tables_to_fetch", get_tables_to_fetch),
        patch.object(
            client, "cdc_access", AsyncMock(return_value=(False, False, False))
        ),
        patch.object(client, "table_columns", columns),
        patch.object(client, "table_pages", table_pages),
        patch.object(client, "get_table_primary_key", AsyncMock(return_value=["ids"])),
        patch.object(
            client,
            "get_table_last_update_time",
            AsyncMock(return_value=last_update_time),
        ),
        patch.object(client, "data_streamer", data_streamer, create=True),
    ):
        yield


@pytest.mark.parametrize(
    "unreadable_table, expected_ids",
    [
        pytest.param(
            PERMISSION_DENIED,
            ["xe_dbo_emp_table_1", "xe_dbo_emp_table_2"],
            id="columns-fail",
        ),
        pytest.param(
            [(1, "customer_1"), PERMISSION_DENIED, (2, "customer_2")],
            ["xe_dbo_emp_table_1", "xe_dbo_emp_table_2", "xe_dbo_customer_1"],
            id="read-fails-partway",
        ),
        pytest.param(
            [(1, "customer_1"), InternalClientError("connection lost")],
            ["xe_dbo_emp_table_1", "xe_dbo_emp_table_2", "xe_dbo_customer_1"],
            id="client-error-partway",
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_raises_when_a_table_read_fails(unreadable_table, expected_ids):
    tables = {"emp_table": [(1, "abcd"), (2, "xyz")], "customer": unreadable_table}
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        with mock_tables(source, tables):
            ids = []
            with pytest.raises((ProgrammingError, InternalClientError)):
                async for item in source.get_docs():
                    if not isinstance(item, Checkpoint):
                        ids.append(item[0]["_id"])

    assert ids == expected_ids


@pytest.mark.asyncio
async def test_get_docs_reads_an_empty_table_without_error():
    tables = {"emp_table": [(1, "abcd"), (2, "xyz")], "customer": []}
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        with mock_tables(source, tables):
            ids = [doc["_id"] for doc in await read_docs(source.get_docs())]

    assert ids == ["xe_dbo_emp_table_1", "xe_dbo_emp_table_2"]


@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules_raises_when_a_query_fails():
    tables = {
        "emp_table": [(1, "abcd"), (2, "xyz")],
        "customer": [(1, "customer_1"), PERMISSION_DENIED],
    }
    filtering = Filter(
        {
            ADVANCED_SNIPPET: {
                "value": [
                    {"tables": ["emp_table"], "query": "select * from emp_table"},
                    {"tables": ["customer"], "query": "select * from customer"},
                ]
            }
        }
    )
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        with mock_tables(source, tables):
            ids = []
            with pytest.raises(ProgrammingError):
                async for item in source.get_docs(filtering=filtering):
                    if not isinstance(item, Checkpoint):
                        ids.append(item[0]["_id"])

    assert ids == ["xe_dbo_emp_table_1", "xe_dbo_emp_table_2", "xe_dbo_customer_1"]


@pytest.mark.asyncio
async def test_page_runs_and_fetches_a_statement_in_a_thread():
    threads = []

    class Cursor:
        def keys(self):
            return ["ids"]

        def fetchall(self):
            threads.append(threading.current_thread())
            return [(1,)]

    class Connection:
        def execute(self, statement, parameters=None):
            threads.append(threading.current_thread())
            self.executed = str(statement), parameters
            return Cursor()

    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        client = source.mssql_client
        client.connection = connection = Connection()

        page = await client._page("SELECT :key_0", {"key_0": "1"})
        client.connection = None

    assert page == (["ids"], [(1,)])
    assert connection.executed == ("SELECT :key_0", {"key_0": "1"})
    assert len(threads) == 2
    assert threading.current_thread() not in threads


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key, id_columns, collide",
    [
        (["year", "month", "number"], ["year", "number"], True),
        (["id"], ["id"], False),
    ],
)
async def test_get_docs_counts_the_key_columns_of_a_query_without_id_columns(
    key, id_columns, collide
):
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        source.mssql_client.get_table_primary_key = AsyncMock(return_value=key)
        source.fetch_documents_from_query = Mock(
            side_effect=lambda **_: AsyncIterator([])
        )
        filtering = Filter(
            {
                ADVANCED_SNIPPET: {
                    "value": [
                        {"tables": ["orders"], "query": "SELECT * FROM orders"},
                        {
                            "tables": ["orders", "shipments"],
                            "query": "SELECT * FROM orders, shipments",
                            "id_columns": id_columns,
                        },
                    ]
                }
            }
        )

        if collide:
            with pytest.raises(DocumentIdCollisionError):
                async for _ in source.get_docs(filtering):
                    pass
            source.fetch_documents_from_query.assert_not_called()
        else:
            items = [item async for item in source.get_docs(filtering)]
            assert all(isinstance(item, Checkpoint) for item in items)
            assert source.fetch_documents_from_query.call_count == 2
