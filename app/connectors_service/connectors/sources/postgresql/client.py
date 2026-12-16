#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import ssl
from dataclasses import dataclass
from functools import cached_property, partial

from asyncpg.exceptions import QueryCanceledError, ReadOnlySQLTransactionError
from asyncpg.exceptions._base import InternalClientError
from sqlalchemy import URL, text
from sqlalchemy.exc import DBAPIError, ProgrammingError
from sqlalchemy.ext.asyncio import create_async_engine

from connectors.sources.postgresql.queries import PostgreSQLQueries
from connectors.sources.postgresql.replication import (
    ReplicationConnection,
    quote_literal,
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
        self.advanced_rules_statement_timeout = advanced_rules_statement_timeout
        self.ssl_enabled = ssl_enabled
        self.ssl_ca = ssl_ca
        self.queries = PostgreSQLQueries()
        self.connection_pool = None
        self.connection = None
        self._logger = logger_
        # Tables with date or time values the driver can't decode, which are read as NULL.
        self._out_of_range = set()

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
        return create_async_engine(
            url,
            connect_args=self._get_connect_args(),
        )

    async def close(self):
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
            async with self.engine.connect() as connection:  # pyright: ignore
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
        return [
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

    async def cursor_high_water(self, table, column):
        query = self.queries.cursor_high_water(
            schema=self.schema, table=table, column=column
        )
        _, rows = await self._page(query)  # pyright: ignore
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

            column_names, rows = await self._representable(table, order_by, _read)
            record_count += len(rows)
            yield column_names[:-1], rows

            if len(rows) < self.fetch_size:
                break
            where = self.queries.after(order_by)
            parameters = self.queries.position_parameters(rows[-1][-1])
            await asyncio.sleep(0)
        self._logger.info(f"Found {record_count} records from table '{table}'")

    async def _representable(self, table, keep, read, alias=None):
        """Runs `read`, and again with date and time values outside the range of Python as NULL when the driver can't decode a row.

        One such value would otherwise fail every sync of the table.
        """
        if table not in self._out_of_range:
            try:
                return await read(None)
            except (ValueError, OverflowError) as e:
                self._logger.warning(
                    f"Table '{table}' has a date or time value that Python can't represent ({e}). "
                    "Values before year 1, after year 9999 and the time 24:00 are indexed as null."
                )
                self._out_of_range.add(table)
        columns = await self.table_columns(table)
        return await read(self.queries.representable(columns, keep, alias))

    async def _snapshot_page(self, query, parameters, snapshot):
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

    async def _page(self, query, parameters=None, snapshot=None):
        async def _execute():
            async with self.engine.connect() as connection:  # pyright: ignore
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
                        raise SnapshotLostError from e
                result = await connection.execute(text(query), parameters or {})
                return list(result.keys()), result.fetchall()

        return await self._retryable(_execute)()  # pyright: ignore

    async def rows(self, query):
        _, rows = await self._page(query)  # pyright: ignore
        return rows

    async def execute(self, statement):
        async with self.engine.connect() as connection:  # pyright: ignore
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

        column_names, rows = await self._representable(table, key, _read, alias="t")
        return column_names[len(key) :], rows

    async def replication_connection(self):
        return await ReplicationConnection.connect(
            self.host,
            self.port,
            self.user,
            self.password,
            self.database,
            ssl_context=self._get_connect_args().get("ssl"),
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
            connection = await self.engine.connect()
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
        if not self.ssl_enabled:
            return connect_args

        pem_format = get_pem_format(key=self.ssl_ca)
        ctx = ssl.create_default_context()
        ctx.load_verify_locations(cadata=pem_format)
        connect_args["ssl"] = ctx
        return connect_args
