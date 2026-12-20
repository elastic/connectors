#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Generic Database source class methods"""

import asyncio
import threading
from contextlib import aclosing, contextmanager
from functools import partial
from unittest.mock import Mock, patch

import pytest

from connectors.sources.mssql import MSSQLQueries
from connectors.sources.shared.blocking import BlockingThread
from connectors.sources.shared.database.generic_database import (
    configured_tables,
    fetch,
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
            elif self.query == self.query_object.table_data_count(
                schema=SCHEMA, table=TABLE
            ):
                return [(10,)]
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


@pytest.mark.asyncio
async def test_fetch_blocking_keeps_event_loop_responsive():
    started = threading.Event()
    release = threading.Event()
    ticks = 0

    class BlockingCursor:
        def __init__(self):
            self.calls = 0
            self.closed = False

        def keys(self):
            return ["id"]

        def fetchmany(self, size):
            self.calls += 1
            if self.calls == 1:
                started.set()
                assert release.wait(timeout=2)
                return [(1,), (2,)]
            return []

        def close(self):
            self.closed = True

    cursor = BlockingCursor()

    async def open_cursor():
        return cursor

    async def consume():
        return [
            item
            async for item in fetch(
                cursor_func=open_cursor,
                fetch_columns=True,
                fetch_size=2,
                retry_count=1,
                blocking=True,
            )
        ]

    async def heartbeat():
        nonlocal ticks
        while not release.is_set():
            ticks += 1
            await asyncio.sleep(0.005)

    fetch_task = asyncio.create_task(consume())
    await asyncio.to_thread(started.wait, 2)
    heartbeat_task = asyncio.create_task(heartbeat())

    while ticks < 5:
        await asyncio.sleep(0.005)

    assert not fetch_task.done()
    release.set()
    result = await fetch_task
    await heartbeat_task

    assert result == [["id"], (1,), (2,)]
    assert cursor.closed


@pytest.mark.asyncio
async def test_fetch_preserves_thread_affinity_with_shared_worker():
    worker = BlockingThread("test-db", max_outstanding=1)
    loop_thread_id = threading.get_ident()
    thread_ids: list[int] = []

    class AffinityCursor:
        def __init__(self):
            self.batches = [[(1,), (2,)], [(3,)]]

        def keys(self):
            thread_ids.append(threading.get_ident())
            return ["id"]

        def fetchmany(self, size):
            thread_ids.append(threading.get_ident())
            return self.batches.pop(0) if self.batches else []

        def close(self):
            thread_ids.append(threading.get_ident())

    def execute():
        thread_ids.append(threading.get_ident())
        return AffinityCursor()

    async def open_cursor():
        return await worker.run(execute)

    try:
        items = [
            item
            async for item in fetch(
                cursor_func=open_cursor,
                fetch_columns=True,
                fetch_size=2,
                retry_count=1,
                worker=worker,
            )
        ]
    finally:
        await worker.aclose()

    assert items == [["id"], (1,), (2,), (3,)]
    assert len(thread_ids) == 5
    assert len(set(thread_ids)) == 1
    assert thread_ids[0] != loop_thread_id


@pytest.mark.asyncio
async def test_fetch_bounds_buffered_batches_with_backpressure():
    class CountingCursor:
        def __init__(self):
            self.fetch_calls = 0
            self.closed = False
            self._batches = [[(1,), (2,)], [(3,), (4,)], [(5,)]]

        def fetchmany(self, size):
            self.fetch_calls += 1
            return self._batches.pop(0) if self._batches else []

        def close(self):
            self.closed = True

    cursor = CountingCursor()

    async def open_cursor():
        return cursor

    async with aclosing(
        fetch(
            cursor_func=open_cursor,
            fetch_size=2,
            retry_count=1,
            blocking=True,
        )
    ) as stream:
        assert await anext(stream) == (1,)
        for _ in range(5):
            await asyncio.sleep(0.005)
        assert cursor.fetch_calls == 1

        assert await anext(stream) == (2,)
        assert cursor.fetch_calls == 1

        assert await anext(stream) == (3,)
        assert cursor.fetch_calls == 2

        remaining = [row async for row in stream]
        assert remaining == [(4,), (5,)]
        assert cursor.fetch_calls == 3

    assert cursor.closed


@pytest.mark.asyncio
async def test_fetch_cancellation_mid_read_closes_cursor_on_worker_thread():
    started = threading.Event()
    release = threading.Event()
    closed = threading.Event()
    thread_ids: list[int] = []

    class StuckCursor:
        def fetchmany(self, size):
            thread_ids.append(threading.get_ident())
            started.set()
            assert release.wait(timeout=2)
            return [(1,)]

        def close(self):
            thread_ids.append(threading.get_ident())
            closed.set()

    async def open_cursor():
        return StuckCursor()

    async def consume():
        async for _ in fetch(
            cursor_func=open_cursor,
            fetch_size=1,
            retry_count=1,
            blocking=True,
        ):
            pass

    task = asyncio.create_task(consume())
    await asyncio.to_thread(started.wait, 2)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert not closed.is_set()
    release.set()
    assert await asyncio.to_thread(closed.wait, 2)
    assert len(thread_ids) == 2
    assert len(set(thread_ids)) == 1


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_fetch_calls_on_error_and_retries_after_fetchmany_failure():
    attempts = 0
    resets = 0

    class FlakyCursor:
        def __init__(self, fail):
            self._fail = fail
            self._done = False

        def fetchmany(self, size):
            if self._fail:
                msg = "socket timeout"
                raise TimeoutError(msg)
            if self._done:
                return []
            self._done = True
            return [(1,)]

    async def open_cursor():
        nonlocal attempts
        attempts += 1
        return FlakyCursor(fail=(attempts == 1))

    async def on_error():
        nonlocal resets
        resets += 1

    rows = [
        row
        async for row in fetch(
            cursor_func=open_cursor,
            fetch_size=10,
            retry_count=2,
            blocking=True,
            on_error=on_error,
        )
    ]

    assert rows == [(1,)]
    assert attempts == 2
    assert resets == 1


@pytest.mark.asyncio
async def test_fetch_early_aclosing_closes_cursor_immediately_on_worker_thread():
    loop_thread_id = threading.get_ident()
    thread_ids: list[int] = []
    closed = False

    class PagedCursor:
        def fetchmany(self, size):
            thread_ids.append(threading.get_ident())
            return [(1,), (2,)]

        def close(self):
            nonlocal closed
            thread_ids.append(threading.get_ident())
            closed = True

    async def open_cursor():
        return PagedCursor()

    async with aclosing(
        fetch(
            cursor_func=open_cursor,
            fetch_size=2,
            retry_count=1,
            blocking=True,
        )
    ) as stream:
        assert await anext(stream) == (1,)
        assert not closed

    assert closed
    assert len(thread_ids) == 2
    assert len(set(thread_ids)) == 1
    assert thread_ids[0] != loop_thread_id
