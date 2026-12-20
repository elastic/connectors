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

from asyncpg.exceptions import (
    PostgresConnectionError,
    PostgresError,
    QueryCanceledError,
    ReadOnlySQLTransactionError,
)
from asyncpg.exceptions._base import InternalClientError
from sqlalchemy import URL, event, text
from sqlalchemy.exc import DBAPIError, InterfaceError, ProgrammingError
from sqlalchemy.ext.asyncio import create_async_engine

from connectors.sources.postgresql.queries import (
    OVERSIZED_COLUMN,
    PostgreSQLQueries,
)
from connectors.sources.postgresql.replication import (
    DEFAULT_NETWORK_TIMEOUT,
    ReplicationConnection,
    quote_literal,
    set_keepalive,
)
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_RETRY_COUNT,
    DEFAULT_WAIT_MULTIPLIER,
    configured_tables,
    fetch,
    is_wildcard,
)
from connectors.utils import RetryStrategy, get_pem_format, retryable


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    category: str
    key_position: int | None


def primary_key(columns):
    key = [column for column in columns if column.key_position is not None]
    return sorted(key, key=lambda column: column.key_position)


@dataclass
class ExportedSnapshot:
    """A snapshot another session exported. `name` is `None` once that session is gone."""

    name: str | None


class SnapshotLostError(Exception):
    pass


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


DEFAULT_QUERY_TIMEOUT = 300
COLUMN_CHANGE_RETRIES = 3
DEFAULT_MAX_COLUMN_SIZE = 1024 * 1024
# Rows with a value above the size limit that are logged one by one per table, the rest is counted.
OVERSIZED_ROWS_LOGGED = 10
OVERSIZED_ROWS_COUNTED = 1000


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
        advanced_rules_statement_timeout=0,
        query_timeout=DEFAULT_QUERY_TIMEOUT,
        network_timeout=DEFAULT_NETWORK_TIMEOUT,
        max_column_size=DEFAULT_MAX_COLUMN_SIZE,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.schema = schema
        self.tables = tables
        # The retry helper counts attempts, with 0 it would run nothing and every read would come back empty.
        self.retry_count = max(retry_count or 0, 1)
        self.fetch_size = fetch_size
        # A job queued before the field existed has no value for it.
        self.advanced_rules_statement_timeout = advanced_rules_statement_timeout or 0
        self.ssl_enabled = ssl_enabled
        self.ssl_ca = ssl_ca
        self.queries = PostgreSQLQueries()
        self._table_snapshots = []
        self.connection_pool = None
        self.connection = None
        self._logger = logger_
        self.query_timeout = query_timeout
        self.network_timeout = network_timeout
        self.max_column_size = max_column_size
        # Tables with date or time values the driver can't decode, which are read as NULL.
        self._out_of_range = set()
        self._columns = {}
        self._oversized_rows = {}

    def set_logger(self, logger_):
        self._logger = logger_

    @cached_property
    def engine(self):
        url = URL.create(
            "postgresql+asyncpg",
            username=self.user,
            password=self.password,
            host=self.host,
            port=self.port,
            database=self.database,
        )
        engine = create_async_engine(
            url,
            connect_args=self._get_connect_args(),
        )

        @event.listens_for(engine.sync_engine, "connect")
        def _keepalive(dbapi_connection, _record):
            transport = getattr(dbapi_connection.driver_connection, "_transport", None)
            sock = transport.get_extra_info("socket") if transport else None
            if sock is not None:
                set_keepalive(sock, self.network_timeout)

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
        # A sync that is stopped does not get to end the snapshot of the table it reads, and disposing the engine leaves its connection open.
        for snapshot in self._table_snapshots:
            await snapshot.close()
        self._table_snapshots = []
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
        except asyncio.TimeoutError as e:
            raise self._no_answer() from e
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
        primary_keys = [
            key
            async for [key] in fetch(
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

        self._logger.debug(f"Found primary keys for table '{table}': {primary_keys}")

        return primary_keys

    def _retryable(self, func):
        return retryable(
            retries=self.retry_count,
            interval=DEFAULT_WAIT_MULTIPLIER,
            strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
            skipped_exceptions=[
                InternalClientError,
                ProgrammingError,
                QueryCanceledError,
                ReadOnlySQLTransactionError,
                SnapshotLostError,
                ValueError,
                OverflowError,
            ],
        )(func)

    async def existing_tables(self):
        return {
            table
            async for [table] in fetch(
                cursor_func=partial(
                    self.get_cursor, self.queries.existing_tables(schema=self.schema)
                ),
                fetch_size=self.fetch_size,
                retry_count=self.retry_count,
            )
        }

    async def unreadable_tables(self):
        rows = await self.rows(self.queries.unreadable_tables(schema=self.schema))
        return {table for [table] in rows}

    async def table_columns(self, table):
        columns = [
            Column(*row)
            async for row in fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.table_columns(schema=self.schema, table=table),
                ),
                fetch_size=self.fetch_size,
                retry_count=self.retry_count,
            )
        ]
        self._columns[table] = columns
        return columns

    async def schema_columns(self):
        """The columns of every table of the schema the user may read, by table."""
        tables = {}
        async for table, *column in fetch(
            cursor_func=partial(
                self.get_cursor, self.queries.schema_columns(schema=self.schema)
            ),
            fetch_size=self.fetch_size,
            retry_count=self.retry_count,
        ):
            tables.setdefault(table, []).append(Column(*column))
        return tables

    async def cursor_high_water(self, table, column, snapshot=None):
        query = self.queries.cursor_high_water(
            schema=self.schema, table=table, column=column
        )
        _, rows = await self._snapshot_page(query, None, snapshot)  # pyright: ignore
        return rows[0][0] if rows else None

    async def cursor_ceiling(self, column, value):
        """The cursor value `value`, or the ceiling of the column if that is lower."""
        query = self.queries.cursor_ceiling(column)
        if query is None:
            return value
        _, rows = await self._page(  # pyright: ignore
            query, self.queries.position_parameters([value])
        )
        return rows[0][0]

    async def table_pages(
        self, table, order_by, where=None, parameters=None, snapshot=None
    ):
        """Reads a table in the order of the columns `order_by`, which have to identify a row.

        Args:
            table (str): Table.
            order_by (list): Columns to order by.
            where (str): Condition for the first page, built by the queries.
            parameters (dict): Parameters of `where`.
            snapshot (ExportedSnapshot): Snapshot of the database to read every page in.

        Yields:
            tuple: The column names and the rows of one page. The last value of a row is its position.
        """
        self._logger.debug(f"Streaming records from database for table '{table}'")
        record_count = 0
        while True:

            async def _read(select, where=where, parameters=parameters):
                query = self.queries.table_data(
                    schema=self.schema,
                    table=table,
                    order_by=order_by,
                    limit=self.fetch_size,
                    where=where,
                    select=select,
                )
                return await self._snapshot_page(query, parameters, snapshot)

            column_names, rows = await self._rows_of(table, order_by, _read)
            record_count += len(rows)
            yield column_names[:-1], rows

            if len(rows) < self.fetch_size:
                break
            where = self.queries.after(order_by)
            parameters = self.queries.position_parameters(rows[-1][-1])
            await asyncio.sleep(0)
        self._logger.info(f"Found {record_count} records from table '{table}'")

    async def table_chunk(self, table, key, after=None):
        """Reads the next `fetch_size` rows of a table in the order of its key `key`, as they are now.

        `after` is the position of the last row that was read before. Returns the column names and
        the rows, the last value of a row is its position.
        """
        where = parameters = None
        if after is not None:
            where = self.queries.after(key)
            parameters = self.queries.position_parameters(after)

        async def _read(select):
            query = self.queries.table_data(
                schema=self.schema,
                table=table,
                order_by=key,
                limit=self.fetch_size,
                where=where,
                select=select,
            )
            return await self._page(query, parameters)

        column_names, rows = await self._rows_of(table, key, _read)
        return column_names[:-1], rows

    def forget_columns(self, table):
        """The definition of the table changed, its columns are read again before its next rows."""
        self._columns.pop(table, None)

    async def _rows_of(self, table, keep, read, alias=None):
        """Runs `read` with the select list of the table and returns column names and rows.

        Values above the size limit are cut or left out. Date and time values outside the range of Python
        are read as NULL once the driver could not decode a row, one such value would otherwise fail every sync of the table.
        """
        attempts = 0
        while True:
            columns = self._columns.get(table)
            if columns is None:
                columns = self._columns[table] = await self.table_columns(table)
            select = self.queries.row_values(
                columns,
                keep,
                alias,
                self.max_column_size,
                table in self._out_of_range,
            )
            try:
                column_names, rows = await read(select)
                break
            except (ValueError, OverflowError) as e:
                if table in self._out_of_range:
                    raise
                self._logger.warning(
                    f"Table '{table}' has a date or time value that Python can't represent ({e}). "
                    "Values before year 1, after year 9999 and the time 24:00 are indexed as null."
                )
                self._out_of_range.add(table)
            except ProgrammingError:
                # The statement names the columns of the table, which can have changed since they were read.
                attempts += 1
                if select is None or attempts > COLUMN_CHANGE_RETRIES:
                    raise
                current = await self.table_columns(table)
                if current == columns:
                    raise
                self._columns[table] = current
        if OVERSIZED_COLUMN not in column_names:
            return column_names, rows
        return self._without_oversized(table, keep, list(column_names), rows)

    def _without_oversized(self, table, keep, column_names, rows):
        """Takes the column that names the values above the size limit out of the rows, and logs those rows."""
        marker = column_names.index(OVERSIZED_COLUMN)
        key = [column_names.index(column.name) for column in keep]
        del column_names[marker]
        cleaned = []
        for row in rows:
            if row[marker]:
                self._log_oversized(
                    table,
                    {
                        column.name: row[index]
                        for column, index in zip(keep, key, strict=True)
                    },
                    row[marker],
                )
            cleaned.append((*row[:marker], *row[marker + 1 :]))
        return column_names, cleaned

    def _log_oversized(self, table, key, columns):
        count = self._oversized_rows[table] = self._oversized_rows.get(table, 0) + 1
        if count <= OVERSIZED_ROWS_LOGGED:
            self._logger.warning(
                f"Table '{table}', row {key}: {', '.join(columns)} above the limit of {self.max_column_size} bytes per value. "
                f"Text is indexed up to its first {self.max_column_size} characters, values of other types are indexed as null."
            )
        elif count % OVERSIZED_ROWS_COUNTED == 0:
            self._logger.warning(
                f"Table '{table}': {count} rows with a value above the limit of {self.max_column_size} bytes were read so far"
            )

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
                f"Could not open a snapshot to read a table in ({e}), reading it without one"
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
        if isinstance(snapshot, TableSnapshot):
            return await self._table_snapshot_page(query, parameters, snapshot)
        if snapshot is None or snapshot.name is None:
            return await self._page(query, parameters)  # pyright: ignore
        try:
            return await self._page(query, parameters, snapshot.name)  # pyright: ignore
        except SnapshotLostError as e:
            self._logger.warning(
                f"The snapshot of the replication slot is gone ({e.__cause__}), reading the rest as it is now. "
                "Streaming repeats the changes made since the slot was created."
            )
            snapshot.name = None
            return await self._page(query, parameters)  # pyright: ignore

    async def _table_snapshot_page(self, query, parameters, snapshot):
        if snapshot.connection is not None:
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

    def _no_answer(self):
        """The driver raises a timeout without a word about what timed out."""
        return TimeoutError(
            f"PostgreSQL on {self.host} did not answer: no connection within {self.network_timeout} seconds "
            f"or no result of a statement within {self.query_timeout} seconds"
        )

    async def _page(self, query, parameters=None, snapshot=None):
        async def _execute():
            try:
                return await _run()
            except asyncio.TimeoutError as e:
                raise self._no_answer() from e

        async def _run():
            async with self._connection() as connection:
                if snapshot is None:
                    # A single statement needs no transaction, and skipping it saves two round trips per page.
                    await connection.execution_options(isolation_level="AUTOCOMMIT")
                else:
                    await connection.execution_options(
                        isolation_level="REPEATABLE READ", postgresql_readonly=True
                    )
                    try:
                        await connection.execute(
                            text(f"SET TRANSACTION SNAPSHOT {quote_literal(snapshot)}")
                        )
                    except DBAPIError as e:
                        if e.connection_invalidated:
                            raise
                        raise SnapshotLostError from e
                result = await connection.execute(text(query), parameters or {})
                return list(result.keys()), result.fetchall()

        return await self._retryable(_execute)()  # pyright: ignore

    async def rows(self, query):
        _, rows = await self._page(query)  # pyright: ignore
        return rows

    async def execute(self, statement):
        async with self._connection() as connection:
            await connection.execution_options(isolation_level="AUTOCOMMIT")
            # Not `text()`, which would read a colon in a quoted name as a parameter.
            await connection.exec_driver_sql(statement)

    async def rows_by_key(self, table, key, keys):
        """Reads the rows with the primary keys `keys`, which are tuples of text values.

        Returns the column names of the table and one row per key: the key in the types of
        its columns, followed by the values of the row or by `NULL`s if there is no such row.
        """
        parameters = {
            f"key_{index}": [values[index] for values in keys]
            for index in range(len(key))
        }

        async def _read(select):
            query = self.queries.rows_by_key(
                schema=self.schema, table=table, key=key, select=select
            )
            return await self._page(query, parameters)

        column_names, rows = await self._rows_of(table, key, _read, alias="t")
        return column_names[len(key) :], rows

    async def replication_connection(self):
        return await ReplicationConnection.connect(
            self.host,
            self.port,
            self.user,
            self.password,
            self.database,
            ssl_context=self._get_connect_args().get("ssl"),
            wait_seconds=self.network_timeout or DEFAULT_NETWORK_TIMEOUT,
            network_timeout=self.network_timeout,
        )

    async def data_streamer(self, query):
        """Streams the result of a query.

        Args:
            query (str): Query.

        Yields:
            list: It will first yield the column names, then data in each row
        """
        self._logger.debug(f"Streaming records from database using query: {query}")
        rows = self._query_rows(query)
        record_count = 0
        try:
            yield await anext(rows)
            async for row in rows:
                record_count += 1
                yield row
        finally:
            await rows.aclose()
        self._logger.info(f"Found {record_count} records for '{query}' query")

    async def _query_rows(self, query):
        async def _open():
            connection = await self._connect()
            try:
                await connection.execution_options(postgresql_readonly=True)
                if self.advanced_rules_statement_timeout > 0:
                    await connection.execute(
                        text(
                            f"SET LOCAL statement_timeout = {self.advanced_rules_statement_timeout * 1000}"
                        )
                    )
                result = await connection.stream(text(query))
            except BaseException:
                await connection.close()
                raise
            return connection, result

        # Rows are handed on as they arrive, so only opening the query can be retried.
        connection, result = await self._retryable(_open)()  # pyright: ignore
        try:
            yield list(result.keys())
            async for rows in result.partitions(self.fetch_size):
                for row in rows:
                    yield row
        finally:
            await connection.close()

    def _get_connect_args(self):
        """Convert string to pem format and create an SSL context

        Returns:
            dictionary: Connection arguments
        """
        # Positions are stored as text. In another date style a later sync could not read them, or would swap day and month.
        connect_args: dict = {"server_settings": {"DateStyle": "ISO, MDY"}}
        if self.query_timeout:
            # Without it a statement on a connection that was dropped without a word never returns.
            connect_args["command_timeout"] = self.query_timeout
        if self.network_timeout:
            connect_args["timeout"] = self.network_timeout
        if not self.ssl_enabled:
            return connect_args

        pem_format = get_pem_format(key=self.ssl_ca)
        ctx = ssl.create_default_context()
        ctx.load_verify_locations(cadata=pem_format)
        connect_args["ssl"] = ctx
        return connect_args
