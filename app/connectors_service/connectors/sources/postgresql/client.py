#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import contextlib
import ssl
from dataclasses import dataclass
from functools import cached_property, partial
from urllib.parse import quote

from asyncpg.exceptions import PostgresConnectionError, PostgresError
from asyncpg.exceptions._base import InternalClientError
from sqlalchemy import event, text
from sqlalchemy.exc import InterfaceError, ProgrammingError
from sqlalchemy.ext.asyncio import create_async_engine

from connectors.sources.postgresql.queries import PostgreSQLQueries
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_RETRY_COUNT,
    DEFAULT_WAIT_MULTIPLIER,
    configured_tables,
    fetch,
    is_wildcard,
)
from connectors.utils import RetryStrategy, get_pem_format, retryable


@dataclass
class TableSnapshot:
    """A REPEATABLE READ transaction in which the pages of one table are read. `connection` is `None` once it is gone."""

    connection: object | None

    async def close(self):
        connection, self.connection = self.connection, None
        if connection is not None:
            # It is closed because it is no longer needed or already broken.
            with contextlib.suppress(Exception):
                await connection.close()  # pyright: ignore


# What the driver says when a statement is sent on a connection whose backend is gone before it noticed the closed socket.
BROKEN_PROTOCOL_MESSAGES = (
    "cannot switch to",
    "cannot process message",
    "not connected",
)
SESSION_ENDING_SEVERITIES = ("FATAL", "PANIC")


def connection_is_dead(error):
    """Whether a driver error means that its connection can't run another statement."""
    if isinstance(error, InternalClientError):
        return str(error).startswith(BROKEN_PROTOCOL_MESSAGES)
    if isinstance(error, PostgresConnectionError):
        return True
    if isinstance(error, PostgresError):
        severity = getattr(error, "severity_en", None) or getattr(
            error, "severity", None
        )
        return severity in SESSION_ENDING_SEVERITIES
    return False


class PostgreSQLClient:
    def __init__(
        self,
        host,
        port,
        user,
        password,
        database,
        schema,
        tables,
        ssl_enabled,
        ssl_ca,
        logger_,
        retry_count=DEFAULT_RETRY_COUNT,
        fetch_size=DEFAULT_FETCH_SIZE,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.schema = schema
        self.tables = tables
        self.retry_count = retry_count
        self.fetch_size = fetch_size
        self.ssl_enabled = ssl_enabled
        self.ssl_ca = ssl_ca
        self.queries = PostgreSQLQueries()
        self._table_snapshots = []
        self._stream_connections = []
        self._table_key_types = {}
        self.connection_pool = None
        self.connection = None
        self._logger = logger_

    def set_logger(self, logger_):
        self._logger = logger_

    @cached_property
    def engine(self):
        connection_string = f"postgresql+asyncpg://{self.user}:{quote(self.password)}@{self.host}:{self.port}/{self.database}"
        engine = create_async_engine(
            connection_string,
            connect_args=self._get_connect_args(),
        )

        @event.listens_for(engine.sync_engine, "handle_error")
        def _replace_dead_connection(context):
            error = context.original_exception
            if (
                context.connection is None
                or context.is_disconnect
                or not connection_is_dead(error.__cause__ or error)
            ):
                return None
            # The pool would hand the connection out again. What ended it usually ended the idle ones too, so they are replaced with it.
            context.is_disconnect = True
            if context.sqlalchemy_exception is not None:
                return None
            return InterfaceError(
                context.statement,
                context.parameters,
                error,
                connection_invalidated=True,
            )

        return engine

    async def _connect(self):
        try:
            return await self.engine.connect()  # pyright: ignore
        except InternalClientError as e:
            if not connection_is_dead(e):
                raise
            # A backend that ends while its connection is set up fails outside of the statements the engine watches.
            raise InterfaceError(None, None, e, connection_invalidated=True) from e

    @contextlib.asynccontextmanager
    async def _connection(self):
        connection = await self._connect()
        try:
            yield connection
        finally:
            await asyncio.shield(connection.close())

    async def close(self):
        # A sync that is stopped does not get to end an open snapshot or query stream, and disposing the engine leaves checked-out connections open.
        for snapshot in self._table_snapshots:
            await snapshot.close()
        self._table_snapshots = []
        for stream in self._stream_connections:
            await stream.close()
        self._stream_connections = []
        if "engine" in self.__dict__:
            await self.engine.dispose()

    async def get_cursor(self, query):
        """Execute the passed query on the Async supported Database server and return cursor.

        Args:
            query (str): Database query to be executed.

        Returns:
            cursor: Asynchronous cursor
        """
        self._logger.debug(f"Retrieving the cursor for query '{query}'")
        try:
            async with self._connection() as connection:
                cursor = await connection.execute(text(query))
                return cursor
        except Exception as exception:
            self._logger.warning(
                f"Something went wrong while getting cursor. Exception: {exception}"
            )
            raise

    async def ping(self):
        return await anext(
            fetch(
                cursor_func=partial(self.get_cursor, self.queries.ping()),
                fetch_size=1,
                retry_count=self.retry_count,
            )
        )

    async def get_tables_to_fetch(self, is_filtering=False):
        tables = configured_tables(self.tables)
        if is_wildcard(tables) or is_filtering:
            self._logger.info("Fetching all tables")
            async for row in fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.all_tables(
                        database=self.database,
                        schema=self.schema,
                    ),
                ),
                fetch_size=self.fetch_size,
                retry_count=self.retry_count,
            ):
                yield row[0]
        else:
            self._logger.info(f"Fetching user configured tables: {tables}")
            for table in tables:
                yield table

    async def get_table_primary_key(self, table):
        rows = [
            row
            async for row in fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.table_primary_key(
                        schema=self.schema,
                        table=table,
                    ),
                ),
                fetch_size=self.fetch_size,
                retry_count=self.retry_count,
            )
        ]
        primary_keys = [row[0] for row in rows]
        if rows and len(rows[0]) >= 3:
            self._table_key_types[table] = [None if row[2] else row[1] for row in rows]
        else:
            self._table_key_types.pop(table, None)

        self._logger.debug(f"Found primary keys for table '{table}': {primary_keys}")

        return primary_keys

    def _retryable(self, func):
        return retryable(
            retries=self.retry_count,
            interval=DEFAULT_WAIT_MULTIPLIER,
            strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
            skipped_exceptions=[InternalClientError, ProgrammingError],
        )(func)

    async def data_streamer(
        self,
        table=None,
        query=None,
        order_by_columns=None,
        snapshot=None,
        key_types=None,
    ):
        """Streams a table in primary key order, or the result of a query.

        Args:
            table (str): Table.
            query (str): Query.
            order_by_columns (list): Primary key columns of the table.
            snapshot (TableSnapshot): Snapshot of the database to read every page of the table in.
            key_types (list): Optional per-key PostgreSQL type names for text-cast keyset continuation.

        Yields:
            list: It will first yield the column names, then data in each row
        """
        if query is None:
            self._logger.debug(f"Streaming records from database for table '{table}'")
            rows = self._table_rows(table, order_by_columns, snapshot, key_types)
            source = f"from table '{table}'"
        else:
            self._logger.debug(f"Streaming records from database using query: {query}")
            rows = self._query_rows(query)
            source = f"for '{query}' query"

        record_count = 0
        try:
            yield await anext(rows)
            async for row in rows:
                record_count += 1
                yield row
        finally:
            await rows.aclose()
        self._logger.info(f"Found {record_count} records {source}")

    async def _table_rows(
        self, table, primary_key_columns, snapshot=None, key_types=None
    ):
        resolved_key_types = key_types
        if resolved_key_types is None:
            cached = self._table_key_types.get(table)
            if cached is not None and len(cached) == len(primary_key_columns):
                resolved_key_types = cached
        cast_positions = (
            [i for i, key_type in enumerate(resolved_key_types) if key_type is not None]
            if resolved_key_types
            else []
        )
        extra_count = len(cast_positions)
        cast_slot = {pk_idx: slot for slot, pk_idx in enumerate(cast_positions)}

        last_key = None
        while True:
            column_names, rows = await self._table_page(  # pyright: ignore
                table, primary_key_columns, last_key, snapshot, resolved_key_types
            )
            table_columns = column_names[:-extra_count] if extra_count else column_names
            if last_key is None:
                yield table_columns
            for row in rows:
                yield row[:-extra_count] if extra_count else row

            if not rows or len(rows) < self.fetch_size:
                return
            last_row = rows[-1]
            key_positions = [table_columns.index(key) for key in primary_key_columns]
            last_key = [
                last_row[-extra_count + cast_slot[idx]]
                if idx in cast_slot
                else last_row[position]
                for idx, position in enumerate(key_positions)
            ]
            await asyncio.sleep(0)

    async def _table_page(
        self, table, primary_key_columns, last_key, snapshot=None, key_types=None
    ):
        query = self.queries.table_data(
            schema=self.schema,
            table=table,
            columns=primary_key_columns,
            limit=self.fetch_size,
            after_key=last_key is not None,
            key_types=key_types,
        )
        parameters = self.queries.table_data_parameters(last_key or [])
        return await self._snapshot_page(query, parameters, snapshot)

    async def table_snapshot(self):
        """Opens a snapshot of the database in which a table is read, `None` if it can't be opened."""
        connection = None
        try:
            connection = await self._connect()
            await connection.execution_options(
                isolation_level="REPEATABLE READ", postgresql_readonly=True
            )
            # The transaction is idle while the documents of a page are indexed.
            await connection.execute(
                text("SET LOCAL idle_in_transaction_session_timeout = 0")
            )
            await connection.execute(text(self.queries.ping()))
        except Exception as e:
            self._logger.warning(
                f"Could not open a snapshot to read a table in ({e}), reading it without one. "
                "Rows whose key moves meanwhile can be missed until the next full sync."
            )
            if connection is not None:
                await TableSnapshot(connection).close()
            return None
        snapshot = TableSnapshot(connection)
        self._table_snapshots = [
            opened for opened in self._table_snapshots if opened.connection is not None
        ]
        self._table_snapshots.append(snapshot)
        return snapshot

    async def _snapshot_page(self, query, parameters, snapshot):
        if snapshot is not None and snapshot.connection is not None:
            try:
                result = await snapshot.connection.execute(
                    text(query), parameters or {}
                )
                return list(result.keys()), result.fetchall()
            except (ValueError, OverflowError):
                raise
            except ProgrammingError:
                # The failed statement ended the transaction.
                await snapshot.close()
                raise
            except Exception as e:
                self._logger.warning(
                    f"The snapshot a table is read in is gone ({e or type(e).__name__}), reading the rest of the table as it is now. "
                    "Rows whose key moves meanwhile can be missed until the next full sync."
                )
                await snapshot.close()
        return await self._page(query, parameters)  # pyright: ignore

    async def _page(self, query, parameters=None):
        async def _execute():
            async with self._connection() as connection:
                # A single statement needs no transaction, and skipping it saves two round trips per page.
                await connection.execution_options(isolation_level="AUTOCOMMIT")
                result = await connection.execute(text(query), parameters or {})
                return list(result.keys()), result.fetchall()

        return await self._retryable(_execute)()  # pyright: ignore

    async def _query_rows(self, query):
        async def _open():
            connection = await self._connect()
            try:
                # The transaction is idle while yielded rows are indexed downstream.
                await connection.execute(
                    text("SET LOCAL idle_in_transaction_session_timeout = 0")
                )
                result = await connection.stream(text(query))
            except BaseException:
                await connection.close()
                raise
            return connection, result

        # Rows are handed on as they arrive, so only opening the query can be retried.
        connection, result = await self._retryable(_open)()  # pyright: ignore
        stream = TableSnapshot(connection)
        self._stream_connections = [
            opened
            for opened in self._stream_connections
            if opened.connection is not None
        ]
        self._stream_connections.append(stream)
        try:
            yield list(result.keys())
            async for rows in result.partitions(self.fetch_size):
                for row in rows:
                    yield row
        finally:
            await stream.close()
            with contextlib.suppress(ValueError):
                self._stream_connections.remove(stream)

    def _get_connect_args(self):
        """Convert string to pem format and create an SSL context

        Returns:
            dictionary: Connection arguments
        """
        # Keys that are paged by their text must come back exactly: below 1, a float is rounded to 15 digits.
        connect_args: dict[str, object] = {
            "server_settings": {"extra_float_digits": "3"}
        }
        if not self.ssl_enabled:
            return connect_args

        pem_format = get_pem_format(key=self.ssl_ca)
        ctx = ssl.create_default_context()
        ctx.load_verify_locations(cadata=pem_format)
        connect_args["ssl"] = ctx
        return connect_args
