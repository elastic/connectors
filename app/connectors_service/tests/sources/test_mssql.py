#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the microsoft sql database source class methods"""

import asyncio
import os
import threading
from contextlib import aclosing, contextmanager
from unittest.mock import ANY, AsyncMock, Mock, patch

import pytest
from asyncpg.exceptions._base import InternalClientError
from connectors_sdk.filtering.validation import Filter, SyncRuleValidationResult
from sqlalchemy.exc import ProgrammingError

from connectors.sources.mssql import (
    MSSQLAdvancedRulesValidator,
    MSSQLDataSource,
    MSSQLQueries,
)
from connectors.sources.shared.database.generic_database import (
    DEFAULT_LOGIN_TIMEOUT,
    DEFAULT_QUERY_TIMEOUT,
    QueryIdColumnsError,
)
from tests.sources.support import create_source
from tests.sources.test_generic_database import ConnectionSync, mock_sync_db_engine

MSSQL_CREATE_ENGINE = "connectors.sources.mssql.client.create_engine"

ADVANCED_SNIPPET = "advanced_snippet"

ID_ONE = "id1"
ID_TWO = "id2"
ID_THREE = "id3"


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
async def test_fetch_documents_from_table_negative():
    async with create_source(MSSQLDataSource) as source:
        with patch.object(
            source.mssql_client,
            "get_table_row_count",
            side_effect=ProgrammingError(statement=None, params=None, orig=None),
        ):
            with pytest.raises(ProgrammingError):
                async for _ in source.fetch_documents_from_table("table"):
                    pass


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
        with mock_sync_db_engine(MSSQL_CREATE_ENGINE, MSSQLQueries()):
            actual_response = []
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

            # Execute
            async for doc in source.get_docs():
                actual_response.append(doc[0])

            # Assert
            assert actual_response == expected_response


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
            actual_response = []

            async for doc in source.get_docs(filtering=filtering):
                actual_response.append(doc[0])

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
    async def data_streamer(table=None, query=None):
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
def mock_tables(source, tables):
    """Serve `tables` ({name: rows}) from the client. An exception in place of the
    rows fails the row count; an exception among the rows fails the read there."""

    async def get_tables_to_fetch():
        for table in tables:
            yield table

    async def get_table_row_count(table):
        if isinstance(tables[table], Exception):
            raise tables[table]
        return len([row for row in tables[table] if not isinstance(row, Exception)])

    async def data_streamer(table=None, query=None):
        if table is None:
            table = next(name for name in tables if name in query)
        yield ["ids", "names"]
        for row in tables[table]:
            if isinstance(row, Exception):
                raise row
            yield row

    client = source.mssql_client
    with (
        patch.object(client, "get_tables_to_fetch", get_tables_to_fetch),
        patch.object(client, "get_table_row_count", get_table_row_count),
        patch.object(client, "get_table_primary_key", AsyncMock(return_value=["ids"])),
        patch.object(
            client, "get_table_last_update_time", AsyncMock(return_value=None)
        ),
        patch.object(client, "data_streamer", data_streamer),
    ):
        yield


@pytest.mark.parametrize(
    "unreadable_table, expected_ids",
    [
        pytest.param(
            PERMISSION_DENIED,
            ["xe_dbo_emp_table_1", "xe_dbo_emp_table_2"],
            id="row-count-fails",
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
                async for doc, _ in source.get_docs():
                    ids.append(doc["_id"])

    assert ids == expected_ids


@pytest.mark.asyncio
async def test_get_docs_reads_an_empty_table_without_error():
    tables = {"emp_table": [(1, "abcd"), (2, "xyz")], "customer": []}
    async with create_source(
        MSSQLDataSource, database="xe", tables="*", schema="dbo"
    ) as source:
        with mock_tables(source, tables):
            ids = [doc["_id"] async for doc, _ in source.get_docs()]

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
                async for doc, _ in source.get_docs(filtering=filtering):
                    ids.append(doc["_id"])

    assert ids == ["xe_dbo_emp_table_1", "xe_dbo_emp_table_2", "xe_dbo_customer_1"]


@pytest.mark.asyncio
async def test_mssql_engine_configures_driver_timeouts():
    async with create_source(MSSQLDataSource, database="xe", schema="dbo") as source:
        with patch(MSSQL_CREATE_ENGINE) as mock_create_engine:
            _ = source.mssql_client.engine

        _, kwargs = mock_create_engine.call_args
        assert kwargs["connect_args"] == {
            "timeout": DEFAULT_QUERY_TIMEOUT,
            "login_timeout": DEFAULT_LOGIN_TIMEOUT,
        }


@pytest.mark.asyncio
async def test_mssql_blocking_reads_keep_event_loop_responsive_and_respect_thread_affinity():
    loop_thread_id = threading.get_ident()
    thread_ops: list[tuple[str, int]] = []
    exec_started = threading.Event()
    exec_release = threading.Event()
    fetch_started = threading.Event()
    fetch_release = threading.Event()

    class BlockingCursor:
        def __init__(self):
            self._batches = [[(1, "alice"), (2, "bob")], [(3, "carol")]]

        def keys(self):
            thread_ops.append(("keys", threading.get_ident()))
            return ["ids", "names"]

        def fetchmany(self, size):
            thread_ops.append(("fetchmany", threading.get_ident()))
            if not fetch_started.is_set():
                fetch_started.set()
                assert fetch_release.wait(timeout=2)
            return self._batches.pop(0) if self._batches else []

        def close(self):
            thread_ops.append(("cursor.close", threading.get_ident()))

    class BlockingConnection:
        def execute(self, statement):
            thread_ops.append(("execute", threading.get_ident()))
            exec_started.set()
            assert exec_release.wait(timeout=2)
            return BlockingCursor()

        def close(self):
            thread_ops.append(("connection.close", threading.get_ident()))

    class BlockingEngine:
        def connect(self):
            thread_ops.append(("connect", threading.get_ident()))
            return BlockingConnection()

        def dispose(self):
            thread_ops.append(("dispose", threading.get_ident()))

    async with create_source(
        MSSQLDataSource, database="xe", schema="dbo", fetch_size=2
    ) as source:
        source.mssql_client.engine = BlockingEngine()

        async def collect():
            return [row async for row in source.mssql_client.data_streamer("emp_table")]

        task = asyncio.create_task(collect())

        await asyncio.to_thread(exec_started.wait, 2)
        exec_ticks = 0
        while exec_ticks < 4:
            exec_ticks += 1
            await asyncio.sleep(0.005)
        assert not task.done()
        exec_release.set()

        await asyncio.to_thread(fetch_started.wait, 2)
        fetch_ticks = 0
        while fetch_ticks < 4:
            fetch_ticks += 1
            await asyncio.sleep(0.005)
        assert not task.done()
        fetch_release.set()

        rows = await task

    assert rows == [["ids", "names"], (1, "alice"), (2, "bob"), (3, "carol")]
    assert [op for op, _ in thread_ops] == [
        "connect",
        "execute",
        "keys",
        "fetchmany",
        "fetchmany",
        "cursor.close",
        "connection.close",
        "dispose",
    ]
    tids = {tid for _, tid in thread_ops}
    assert len(tids) == 1
    assert next(iter(tids)) != loop_thread_id


@pytest.mark.asyncio
async def test_mssql_data_streamer_bounds_batches():
    fetch_calls = 0

    class PagedCursor:
        def __init__(self):
            self._batches = [[(1, "a"), (2, "b")], [(3, "c")]]

        def keys(self):
            return ["ids", "names"]

        def fetchmany(self, size):
            nonlocal fetch_calls
            fetch_calls += 1
            return self._batches.pop(0) if self._batches else []

        def close(self):
            pass

    class PagedConnection:
        def execute(self, statement):
            return PagedCursor()

        def close(self):
            pass

    class PagedEngine:
        def connect(self):
            return PagedConnection()

    async with create_source(
        MSSQLDataSource, database="xe", schema="dbo", fetch_size=2
    ) as source:
        source.mssql_client.engine = PagedEngine()
        async with aclosing(source.mssql_client.data_streamer("emp_table")) as streamer:
            assert await anext(streamer) == ["ids", "names"]
            assert fetch_calls == 0

            assert await anext(streamer) == (1, "a")
            for _ in range(5):
                await asyncio.sleep(0.005)
            assert fetch_calls == 1

            assert await anext(streamer) == (2, "b")
            assert fetch_calls == 1

            assert await anext(streamer) == (3, "c")
            assert fetch_calls == 2


@pytest.mark.asyncio
async def test_mssql_cancellation_mid_read_releases_connection_without_blocking_close():
    fetch_started = threading.Event()
    fetch_release = threading.Event()
    connection_closed = threading.Event()
    cursor_closed = threading.Event()
    thread_ids: list[int] = []

    class StuckCursor:
        def keys(self):
            thread_ids.append(threading.get_ident())
            return ["ids", "names"]

        def fetchmany(self, size):
            thread_ids.append(threading.get_ident())
            fetch_started.set()
            assert fetch_release.wait(timeout=2)
            msg = "query timeout"
            raise TimeoutError(msg)

        def close(self):
            thread_ids.append(threading.get_ident())
            cursor_closed.set()

    class StuckConnection:
        def execute(self, statement):
            thread_ids.append(threading.get_ident())
            return StuckCursor()

        def close(self):
            thread_ids.append(threading.get_ident())
            connection_closed.set()

        def invalidate(self):
            thread_ids.append(threading.get_ident())
            connection_closed.set()

    class StuckEngine:
        def connect(self):
            thread_ids.append(threading.get_ident())
            return StuckConnection()

    async with create_source(
        MSSQLDataSource, database="xe", schema="dbo", retry_count=1
    ) as source:
        source.mssql_client.engine = StuckEngine()

        async def consume():
            async for _ in source.mssql_client.data_streamer("emp_table"):
                pass

        task = asyncio.create_task(consume())
        await asyncio.to_thread(fetch_started.wait, 2)
        worker_threads = (
            list(source.mssql_client._worker._executor._threads)
            if source.mssql_client._worker._executor is not None
            else []
        )

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        await source.close()
        assert not connection_closed.is_set()

        fetch_release.set()
        assert await asyncio.to_thread(cursor_closed.wait, 2)
        assert await asyncio.to_thread(connection_closed.wait, 2)

        for thread in worker_threads:
            thread.join(timeout=2)
            assert not thread.is_alive()

    assert len(set(thread_ids)) == 1


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_mssql_fetchmany_error_resets_connection_and_retries():
    connects = 0
    invalidated = []

    class FlakyCursor:
        def __init__(self, should_fail):
            self._should_fail = should_fail
            self._done = False

        def keys(self):
            return ["ids", "names"]

        def fetchmany(self, size):
            if self._should_fail:
                msg = "Invalid TDS marker: 0(0)"
                raise RuntimeError(msg)
            if self._done:
                return []
            self._done = True
            return [("ok",)]

        def close(self):
            pass

    class FlakyConnection:
        def __init__(self, attempt):
            self._attempt = attempt

        def execute(self, statement):
            return FlakyCursor(should_fail=(self._attempt == 1))

        def invalidate(self):
            invalidated.append(self._attempt)

        def close(self):
            pass

    class FlakyEngine:
        def connect(self):
            nonlocal connects
            connects += 1
            return FlakyConnection(connects)

    async with create_source(
        MSSQLDataSource, database="xe", schema="dbo", retry_count=2
    ) as source:
        source.mssql_client.engine = FlakyEngine()
        keys = await source.mssql_client.get_table_primary_key("emp_table")

    assert keys == ["ok"]
    assert connects == 2
    assert invalidated == [1]


@pytest.mark.asyncio
async def test_mssql_early_aclosing_data_streamer_closes_cursor_immediately():
    cursor_closed = False

    class Cursor:
        def keys(self):
            return ["ids", "names"]

        def fetchmany(self, size):
            return [(1, "a"), (2, "b")]

        def close(self):
            nonlocal cursor_closed
            cursor_closed = True

    class Connection:
        def execute(self, statement):
            return Cursor()

        def close(self):
            pass

    class Engine:
        def connect(self):
            return Connection()

    async with create_source(
        MSSQLDataSource, database="xe", schema="dbo", fetch_size=2
    ) as source:
        source.mssql_client.engine = Engine()
        async with aclosing(source.mssql_client.data_streamer("emp_table")) as streamer:
            assert await anext(streamer) == ["ids", "names"]
            assert not cursor_closed

        assert cursor_closed
