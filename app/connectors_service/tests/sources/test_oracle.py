#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Oracle Database source class methods"""

import asyncio
import threading
from contextlib import aclosing, contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from asyncpg.exceptions._base import InternalClientError
from sqlalchemy.exc import ProgrammingError

from connectors.sources.oracle import OracleClient, OracleDataSource, OracleQueries
from connectors.sources.shared.database.generic_database import DEFAULT_QUERY_TIMEOUT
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

    assert [doc["_id"] for doc in docs] == expected_ids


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


@pytest.mark.asyncio
async def test_oracle_connect_sets_call_timeout():
    dbapi_conn = SimpleNamespace(call_timeout=0)

    class Cursor:
        def fetchmany(self, size):
            return [(1,)]

        def close(self):
            pass

    class Connection:
        def __init__(self):
            self.connection = SimpleNamespace(dbapi_connection=dbapi_conn)

        def execute(self, statement):
            return Cursor()

        def close(self):
            pass

    class Engine:
        def connect(self):
            return Connection()

    async with create_source(OracleDataSource, sid="xe") as source:
        source.oracle_client.engine = Engine()
        await source.ping()

    assert dbapi_conn.call_timeout == DEFAULT_QUERY_TIMEOUT * 1000


@pytest.mark.asyncio
async def test_oracle_blocking_reads_keep_event_loop_responsive_and_respect_thread_affinity():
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

    async with create_source(OracleDataSource, sid="xe", fetch_size=2) as source:
        source.oracle_client.engine = BlockingEngine()

        async def collect():
            return [
                row async for row in source.oracle_client.data_streamer("emp_table")
            ]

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
async def test_oracle_data_streamer_bounds_batches():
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

    async with create_source(OracleDataSource, sid="xe", fetch_size=2) as source:
        source.oracle_client.engine = PagedEngine()
        async with aclosing(
            source.oracle_client.data_streamer("emp_table")
        ) as streamer:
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
async def test_oracle_cancellation_mid_read_cancels_dbapi_and_releases_connection():
    fetch_started = threading.Event()
    fetch_release = threading.Event()
    connection_closed = threading.Event()
    cursor_closed = threading.Event()
    cancel_called = threading.Event()
    thread_ids: list[int] = []

    class FakeDbapiConnection:
        def __init__(self):
            self.call_timeout = 0

        def cancel(self):
            cancel_called.set()
            fetch_release.set()

    dbapi_conn = FakeDbapiConnection()

    class StuckCursor:
        def keys(self):
            thread_ids.append(threading.get_ident())
            return ["ids", "names"]

        def fetchmany(self, size):
            thread_ids.append(threading.get_ident())
            fetch_started.set()
            assert fetch_release.wait(timeout=2)
            msg = "ORA-01013: user requested cancel of current operation"
            raise RuntimeError(msg)

        def close(self):
            thread_ids.append(threading.get_ident())
            cursor_closed.set()

    class StuckConnection:
        def __init__(self):
            self.connection = SimpleNamespace(dbapi_connection=dbapi_conn)

        def execute(self, statement):
            thread_ids.append(threading.get_ident())
            return StuckCursor()

        def close(self):
            thread_ids.append(threading.get_ident())
            connection_closed.set()

    class StuckEngine:
        def connect(self):
            thread_ids.append(threading.get_ident())
            return StuckConnection()

    async with create_source(OracleDataSource, sid="xe", retry_count=1) as source:
        source.oracle_client.engine = StuckEngine()

        async def consume():
            async for _ in source.oracle_client.data_streamer("emp_table"):
                pass

        task = asyncio.create_task(consume())
        await asyncio.to_thread(fetch_started.wait, 2)
        worker_threads = (
            list(source.oracle_client._worker._executor._threads)
            if source.oracle_client._worker._executor is not None
            else []
        )

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        await source.close()

        assert await asyncio.to_thread(cancel_called.wait, 2)
        assert await asyncio.to_thread(cursor_closed.wait, 2)
        assert await asyncio.to_thread(connection_closed.wait, 2)

        for thread in worker_threads:
            thread.join(timeout=2)
            assert not thread.is_alive()

    assert len(set(thread_ids)) == 1
