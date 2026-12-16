#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Oracle Database source class methods"""

from contextlib import contextmanager
from unittest.mock import AsyncMock, Mock, patch

import pytest
from asyncpg.exceptions._base import InternalClientError
from sqlalchemy.exc import ProgrammingError

from connectors.sources.oracle import OracleClient, OracleDataSource, OracleQueries
from connectors.sources.shared.database.generic_database import (
    DocumentIdCollisionError,
)
from tests.commons import AsyncIterator
from tests.sources.support import create_source
from tests.sources.test_generic_database import mock_sync_db_engine

DSN_SID = "oracle+oracledb://admin:Password_123@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=127.0.0.1)(PORT=9090))(CONNECT_DATA=(SID=xe)))"
DSN_SERVICE_NAME = "oracle+oracledb://admin:Password_123@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=127.0.0.1)(PORT=9090))(CONNECT_DATA=(service_name=xe)))"
SID = "sid"
SERVICE_NAME = "service_name"
ORACLE_CREATE_ENGINE = "connectors.sources.oracle.client.create_engine"


@contextmanager
def oracle_client(**extras):
    arguments = {
        "host": "127.0.0.1",
        "port": 9090,
        "user": "admin",
        "password": "Password_123",
        "connection_source": SID,
        "sid": "xe",
        "service_name": "xe",
        "tables": "*",
        "protocol": "TCP",
        "oracle_home": "",
        "wallet_config": "",
        "logger_": None,
    } | extras

    client = OracleClient(**arguments)
    try:
        yield client
    finally:
        client.close()


@patch(ORACLE_CREATE_ENGINE)
@pytest.mark.parametrize(
    "connection_source, DSN",
    [
        (SID, DSN_SID),
        (SERVICE_NAME, DSN_SERVICE_NAME),
    ],
)
def test_engine_in_thin_mode(mock_fun, connection_source, DSN):
    """Test engine method of OracleClient class in thin mode"""
    # Setup
    with oracle_client() as client:
        # Execute
        client.connection_source = connection_source
        _ = client.engine

        # Assert
        mock_fun.assert_called_with(DSN)


@patch(ORACLE_CREATE_ENGINE)
@pytest.mark.parametrize(
    "connection_source, DSN",
    [
        (SID, DSN_SID),
        (SERVICE_NAME, DSN_SERVICE_NAME),
    ],
)
def test_engine_in_thick_mode(mock_fun, connection_source, DSN):
    """Test engine method of OracleClient class in thick mode"""
    oracle_home = "/home/devuser"
    config_file_path = {"lib_dir": f"{oracle_home}/lib", "config_dir": ""}

    # Setup
    with oracle_client(oracle_home="/home/devuser") as client:
        client.connection_source = connection_source
        mock_fun.return_value = "Mock Response"

        # Execute
        _ = client.engine

        # Assert
        mock_fun.assert_called_with(DSN, thick_mode=config_file_path)


@pytest.mark.asyncio
async def test_ping():
    async with create_source(OracleDataSource) as source:
        with mock_sync_db_engine(ORACLE_CREATE_ENGINE, OracleQueries()):
            await source.ping()


@pytest.mark.asyncio
async def test_get_docs():
    # Setup
    async with create_source(
        OracleDataSource,
        username="admin",
        password="changeme",
        data_source=SID,
        sid="xe",
        tables="*",
    ) as source:
        with mock_sync_db_engine(ORACLE_CREATE_ENGINE, OracleQueries()):
            actual_response = []
            expected_response = [
                {
                    "emp_table_ids": 1,
                    "emp_table_names": "abcd",
                    "_id": "xe_emp_table_1_",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "Database": "xe",
                    "Table": "emp_table",
                },
                {
                    "emp_table_ids": 2,
                    "emp_table_names": "xyz",
                    "_id": "xe_emp_table_2_",
                    "_timestamp": "2023-02-21T08:37:15+00:00",
                    "Database": "xe",
                    "Table": "emp_table",
                },
            ]

            # Execute
            async for doc in source.get_docs():
                actual_response.append(doc[0])

            # Assert
            assert actual_response == expected_response


async def fetch_document_ids(keys, rows):
    async with create_source(OracleDataSource, sid="xe") as source:

        async def data_streamer(table):
            yield ["ids", "names"]
            for row in rows:
                yield row

        with (
            patch.object(
                source.oracle_client, "get_table_row_count", return_value=len(rows)
            ),
            patch.object(
                source.oracle_client, "get_table_primary_key", return_value=keys
            ),
            patch.object(
                source.oracle_client,
                "get_table_last_update_time",
                return_value="2023-02-21T08:37:15+00:00",
            ),
            patch.object(
                source.oracle_client, "data_streamer", side_effect=data_streamer
            ),
        ):
            docs = [doc async for doc in source.fetch_documents(table="emp_table")]

    return [doc["_id"] for doc in docs]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "keys, rows, expected_ids",
    [
        (["ids"], [(0, "zero")], ["xe_emp_table_0_"]),
        (
            ["ids", "names"],
            [(0, 1), (1, 0)],
            ["xe_emp_table_0_1_", "xe_emp_table_1_0_"],
        ),
    ],
)
async def test_fetch_documents_keeps_zero_primary_key_values_in_id(
    keys, rows, expected_ids
):
    assert await fetch_document_ids(keys, rows) == expected_ids


@pytest.mark.asyncio
async def test_fetch_documents_gives_rows_with_underscores_in_keys_their_own_id():
    ids = await fetch_document_ids(
        ["ids", "names"], [(1, "2_3"), ("1_2", 3), ("50%", "a")]
    )

    assert ids == [
        "xe_emp_table_1_2%5F3_",
        "xe_emp_table_1%5F2_3_",
        "xe_emp_table_50%25_a_",
    ]


@pytest.mark.parametrize(
    "table, dictionary_name",
    [
        # Oracle stores a nonquoted identifier in uppercase, so a table configured
        # in lowercase or mixed case must still find its primary key.
        ("employees", "EMPLOYEES"),
        ("Emp_Table", "EMP_TABLE"),
        ("EMPLOYEES", "EMPLOYEES"),
        # A quoted identifier is stored exactly as written.
        ('"MyTable"', "MyTable"),
    ],
)
def test_table_primary_key_looks_up_the_dictionary_name(table, dictionary_name):
    query = OracleQueries().table_primary_key(user="admin", table=table)

    assert f"cols.table_name = '{dictionary_name}'" in query
    assert "cons.owner = UPPER('admin')" in query


PERMISSION_DENIED = ProgrammingError(
    statement="SELECT",
    params=None,
    orig=Exception("ORA-01031: insufficient privileges"),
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

    async def data_streamer(table):
        yield ["ids", "names"]
        for row in tables[table]:
            if isinstance(row, Exception):
                raise row
            yield row

    client = source.oracle_client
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
            ["xe_emp_table_1_", "xe_emp_table_2_"],
            id="row-count-fails",
        ),
        pytest.param(
            [(1, "customer_1"), PERMISSION_DENIED, (2, "customer_2")],
            ["xe_emp_table_1_", "xe_emp_table_2_", "xe_customer_1_"],
            id="read-fails-partway",
        ),
        pytest.param(
            [(1, "customer_1"), InternalClientError("connection lost")],
            ["xe_emp_table_1_", "xe_emp_table_2_", "xe_customer_1_"],
            id="client-error-partway",
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_raises_when_a_table_read_fails(unreadable_table, expected_ids):
    tables = {"emp_table": [(1, "abcd"), (2, "xyz")], "customer": unreadable_table}
    async with create_source(OracleDataSource, sid="xe") as source:
        with mock_tables(source, tables):
            ids = []
            with pytest.raises((ProgrammingError, InternalClientError)):
                async for doc, _ in source.get_docs():
                    ids.append(doc["_id"])

    assert ids == expected_ids


@pytest.mark.asyncio
async def test_get_docs_reads_an_empty_table_without_error():
    tables = {"emp_table": [(1, "abcd"), (2, "xyz")], "customer": []}
    async with create_source(OracleDataSource, sid="xe") as source:
        with mock_tables(source, tables):
            ids = [doc["_id"] async for doc, _ in source.get_docs()]

    assert ids == ["xe_emp_table_1_", "xe_emp_table_2_"]


def mock_keys(client, keys):
    """`keys` maps a table to the name and type of its key columns."""
    client.get_table_primary_key = AsyncMock(
        side_effect=lambda table: list(keys[table])
    )
    client.get_table_primary_key_types = AsyncMock(
        side_effect=lambda table: dict(keys[table])
    )


@pytest.mark.asyncio
async def test_get_docs_refuses_tables_whose_rows_can_get_the_same_id():
    async with create_source(OracleDataSource, sid="xe") as source:
        client = source.oracle_client
        client.get_tables_to_fetch = Mock(
            return_value=AsyncIterator(["ORDERS", "ORDERS_2024", "USERS"])
        )
        mock_keys(
            client,
            {
                "ORDERS": {"YEAR": "NUMBER", "NUM": "NUMBER"},
                "ORDERS_2024": {"ID": "NUMBER"},
            },
        )
        source.fetch_documents = Mock()

        with pytest.raises(DocumentIdCollisionError) as error:
            async for _ in source.get_docs():
                pass

    assert "table 'ORDERS' and table 'ORDERS_2024'" in str(error.value)
    assert "'xe_ORDERS_2024_1'" in str(error.value)
    source.fetch_documents.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "keys, collide",
    [
        (
            {
                "ORDERS": {"YEAR": "NUMBER", "NUM": "NUMBER"},
                "ORDERS_OLD": {"ID": "NUMBER"},
            },
            False,
        ),
        (
            {
                "ORDERS": {"CODE": "VARCHAR2", "NUM": "NUMBER"},
                "ORDERS_OLD": {"ID": "NUMBER"},
            },
            True,
        ),
        ({"ORDERS": {}, "ORDERS_2024": {"ID": "NUMBER"}}, False),
    ],
)
async def test_get_docs_compares_table_names_with_key_column_types(keys, collide):
    async with create_source(OracleDataSource, sid="xe") as source:
        source.oracle_client.get_tables_to_fetch = Mock(
            return_value=AsyncIterator(list(keys))
        )
        mock_keys(source.oracle_client, keys)
        source.fetch_documents = Mock(
            side_effect=lambda table: AsyncIterator([{"_id": table}])
        )

        if collide:
            with pytest.raises(DocumentIdCollisionError):
                async for _ in source.get_docs():
                    pass
        else:
            docs = [doc async for doc, _ in source.get_docs()]
            assert docs == [{"_id": table} for table in keys]


def test_primary_key_types_query_reads_the_key_columns_of_one_table():
    query = OracleQueries().table_primary_key_types(user="admin", table="orders")

    assert query.startswith("SELECT cols.column_name, tabcols.data_type FROM ")
    assert "cols.table_name = 'ORDERS'" in query
    assert "cons.constraint_type = 'P'" in query
    assert "cons.owner = UPPER('admin')" in query
