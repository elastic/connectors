#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Oracle Database source class methods"""

import threading
from contextlib import contextmanager
from unittest.mock import AsyncMock, patch

import pytest
from asyncpg.exceptions._base import InternalClientError
from connectors_sdk.source import STREAM_FIELD, Checkpoint
from sqlalchemy.exc import ProgrammingError

from connectors.sources.oracle import OracleClient, OracleDataSource, OracleQueries
from connectors.sources.shared.database.sql_source import NUMERIC, OTHER, Column
from tests.sources.support import create_source as create_source_with_defaults
from tests.sources.test_generic_database import mock_sync_db_engine


def create_source(klass, **extras):
    return create_source_with_defaults(klass, **({"deconflicted_ids": False} | extras))


DSN_SID = "oracle+oracledb://admin:Password_123@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=127.0.0.1)(PORT=9090))(CONNECT_DATA=(SID=xe)))"
DSN_SERVICE_NAME = "oracle+oracledb://admin:Password_123@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=127.0.0.1)(PORT=9090))(CONNECT_DATA=(service_name=xe)))"
SID = "sid"
SERVICE_NAME = "service_name"
ORACLE_CREATE_ENGINE = "connectors.sources.oracle.client.create_engine"


def table_columns(keys=("ids",)):
    return [
        Column(name, type_, category, keys.index(name) + 1 if name in keys else None)
        for name, type_, category in (
            ("ids", "NUMBER", NUMERIC),
            ("names", "VARCHAR2", OTHER),
        )
    ]


async def read_docs(generator):
    """The documents a sync yields, without its checkpoints and the stream it gives every document."""
    docs = []
    async for item in generator:
        if not isinstance(item, Checkpoint):
            docs.append(item[0])
            item[0].pop(STREAM_FIELD, None)
    return docs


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
        tables = {"emp_table": [(1, "abcd"), (2, "xyz")]}
        with mock_tables(source, tables, "2023-02-21T08:37:15+00:00"):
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

            assert await read_docs(source.get_docs()) == expected_response


async def fetch_document_ids(keys, rows):
    async with create_source(OracleDataSource, sid="xe") as source:
        with mock_tables(source, {"emp_table": rows}, keys=tuple(keys)):
            docs = await read_docs(source.get_docs())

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
def mock_tables(source, tables, last_update_time=None, keys=("ids",)):
    """Serve `tables` ({name: rows}) from the client. An exception in place of the
    rows fails reading the columns; an exception among the rows fails the read there."""

    async def get_tables_to_fetch():
        for table in tables:
            yield table

    async def columns(table):
        if isinstance(tables[table], Exception):
            raise tables[table]
        return table_columns(keys)

    async def table_pages(table, order_by, where=None, parameters=None):
        page = []
        for row in tables[table]:
            if isinstance(row, Exception):
                yield ["ids", "names"], page
                raise row
            page.append((*row, [str(row[0])]))
        yield ["ids", "names"], page

    client = source.oracle_client
    with (
        patch.object(client, "get_tables_to_fetch", get_tables_to_fetch),
        patch.object(client, "table_columns", columns),
        patch.object(client, "table_pages", table_pages),
        patch.object(
            client,
            "get_table_last_update_time",
            AsyncMock(return_value=last_update_time),
        ),
    ):
        yield


@pytest.mark.parametrize(
    "unreadable_table, expected_ids",
    [
        pytest.param(
            PERMISSION_DENIED,
            ["xe_emp_table_1_", "xe_emp_table_2_"],
            id="columns-fail",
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
                async for item in source.get_docs():
                    if not isinstance(item, Checkpoint):
                        ids.append(item[0]["_id"])

    assert ids == expected_ids


@pytest.mark.asyncio
async def test_get_docs_reads_an_empty_table_without_error():
    tables = {"emp_table": [(1, "abcd"), (2, "xyz")], "customer": []}
    async with create_source(OracleDataSource, sid="xe") as source:
        with mock_tables(source, tables):
            ids = [doc["_id"] for doc in await read_docs(source.get_docs())]

    assert ids == ["xe_emp_table_1_", "xe_emp_table_2_"]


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

    async with create_source(OracleDataSource, sid="xe") as source:
        client = source.oracle_client
        client.connection = connection = Connection()

        page = await client._page("SELECT :key_0", {"key_0": "1"})
        client.connection = None

    assert page == (["ids"], [(1,)])
    assert connection.executed == ("SELECT :key_0", {"key_0": "1"})
    assert len(threads) == 2
    assert threading.current_thread() not in threads
