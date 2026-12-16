#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import re

import aiomysql
from connectors_sdk.source import ConfigurableFieldValueError
from connectors_sdk.utils import iso_utc
from pymysql.constants import SERVER_STATUS

from connectors.sources.mysql.common import (
    DEFAULT_FETCH_SIZE,
    MAX_POOL_SIZE,
    RETRIES,
    RETRY_INTERVAL,
)
from connectors.sources.shared.database.generic_database import encode_id_value
from connectors.utils import (
    CancellableSleeps,
    RetryStrategy,
    retryable,
    ssl_context,
)


def strip_trailing_semicolons(query):
    """Drop the statement terminator, and any whitespace around it, from a custom
    query so that it can be wrapped in a subquery or extended with ORDER BY/LIMIT."""
    return re.sub(r"[\s;]+$", "", query)


def _order_by_scan(backslash_escapes):
    """Tokens that matter when looking for the ORDER BY of the query itself:
    string literals, quoted identifiers and comments (skipped), parentheses and
    ORDER BY. A backslash escapes a quote unless the server runs with the
    NO_BACKSLASH_ESCAPES SQL mode. The content of an executable comment
    (`/*! ... */`, `/*!80000 ... */`) is SQL, so only its delimiters are skipped."""
    escape = r"|\\." if backslash_escapes else ""
    single = r"\\'" if backslash_escapes else "'"
    double = r'\\"' if backslash_escapes else '"'
    return re.compile(
        rf"'(?:[^{single}]{escape}|'')*'"
        rf'|"(?:[^{double}]{escape}|"")*"'
        r"|`(?:[^`]|``)*`"
        r"|(?:--(?=\s)|\#)[^\n]*"
        r"|/\*(?!!).*?\*/"
        r"|(?P<open>\()"
        r"|(?P<close>\))"
        r"|(?P<order_by>\bORDER\s+BY\b)",
        flags=re.IGNORECASE | re.DOTALL,
    )


_ORDER_BY_SCAN = _order_by_scan(backslash_escapes=True)
_ORDER_BY_SCAN_NO_BACKSLASH_ESCAPES = _order_by_scan(backslash_escapes=False)


def has_top_level_order_by(query, backslash_escapes=True):
    """Whether the query orders its own result.

    An ORDER BY inside parentheses belongs to a subquery, a derived table or a
    window definition (`ROW_NUMBER() OVER (ORDER BY ...)`) and doesn't order the
    rows the query returns. One inside a string literal or a comment isn't SQL.
    """
    scan = _ORDER_BY_SCAN if backslash_escapes else _ORDER_BY_SCAN_NO_BACKSLASH_ESCAPES
    depth = 0
    for match in scan.finditer(query):
        if match.group("open"):
            depth += 1
        elif match.group("close"):
            depth = max(depth - 1, 0)
        elif match.group("order_by") and depth == 0:
            return True
    return False


def as_derived_table(query):
    # The newline keeps a trailing `-- comment` from swallowing the closing parenthesis
    return f"({strip_trailing_semicolons(query)}\n) AS q"


class QuerySnapshotLostError(RuntimeError):
    """A failed page can no longer be read in the original transaction."""


class MySQLClient:
    def __init__(
        self,
        host,
        port,
        user,
        password,
        ssl_enabled,
        ssl_certificate,
        logger_,
        database=None,
        max_pool_size=MAX_POOL_SIZE,
        fetch_size=DEFAULT_FETCH_SIZE,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.max_pool_size = max_pool_size
        self.fetch_size = DEFAULT_FETCH_SIZE if fetch_size is None else fetch_size
        if self.fetch_size <= 0:
            msg = f"'Rows fetched per request' (fetch_size) is {self.fetch_size} and must be greater than 0. Set it to a positive number, or clear it to use the default of {DEFAULT_FETCH_SIZE}."
            raise ConfigurableFieldValueError(msg)
        self.ssl_enabled = ssl_enabled
        self.ssl_certificate = ssl_certificate
        self.connection_pool = None
        self.connection = None
        self._logger = logger_

    async def __aenter__(self):
        connection_string = {
            "host": self.host,
            "port": int(self.port),
            "user": self.user,
            "password": self.password,
            "db": self.database,
            "maxsize": self.max_pool_size,
            "ssl": ssl_context(certificate=self.ssl_certificate)
            if self.ssl_enabled
            else None,
        }
        self.connection_pool = await aiomysql.create_pool(**connection_string)
        self.connection = await self.connection_pool.acquire()

        self._sleeps = CancellableSleeps()

        return self

    async def __aexit__(self, exception_type, exception_value, exception_traceback):
        self._sleeps.cancel()

        self.connection_pool.release(self.connection)
        self.connection_pool.close()
        await self.connection_pool.wait_closed()

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def get_all_table_names(self):
        async with self.connection.cursor(aiomysql.cursors.SSCursor) as cursor:
            await cursor.execute(
                f"SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '{self.database}'"
            )
            return [table[0] for table in await cursor.fetchall()]

    async def ping(self):
        try:
            await self.connection.ping()
            self._logger.info("Successfully connected to the MySQL Server.")
        except Exception:
            self._logger.exception("Error while connecting to the MySQL Server.")
            raise

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def get_column_names_for_query(self, query):
        async with self.connection.cursor(aiomysql.cursors.SSCursor) as cursor:
            await cursor.execute(f"SELECT q.* FROM {as_derived_table(query)} LIMIT 0")

            return [f"{column[0]}" for column in cursor.description]

    async def get_column_names_for_table(self, table):
        return await self.get_column_names_for_query(
            f"SELECT * FROM `{self.database}`.`{table}`"
        )

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def get_primary_key_column_names(self, table):
        async with self.connection.cursor(aiomysql.cursors.SSCursor) as cursor:
            await cursor.execute(
                f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '{self.database}' AND TABLE_NAME = '{table}' AND COLUMN_KEY = 'PRI'"
            )

            return [f"{column[0]}" for column in await cursor.fetchall()]

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def get_primary_key_column_types(self, table):
        async with self.connection.cursor(aiomysql.cursors.SSCursor) as cursor:
            await cursor.execute(
                f"SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '{self.database}' AND TABLE_NAME = '{table}' AND COLUMN_KEY = 'PRI'"
            )

            return {name: type_.lower() for name, type_ in await cursor.fetchall()}

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def get_last_update_time(self, table):
        async with self.connection.cursor(aiomysql.cursors.SSCursor) as cursor:
            await cursor.execute(
                f"SELECT UPDATE_TIME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '{self.database}' AND TABLE_NAME = '{table}'"
            )

            result = await cursor.fetchone()

            if result is not None:
                return result[0]

            return None

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def yield_rows_for_table(self, table, primary_keys):
        last_primary_key_values = None
        primary_keys_str = ", ".join(f"`{pk}`" for pk in primary_keys)

        while True:
            # Build WHERE clause for cursor-based pagination
            where_clause = ""
            params = []

            if last_primary_key_values:
                # For composite keys, we need a more sophisticated WHERE clause
                # to handle cases like (a,b) > (last_a, last_b)
                if len(primary_keys) == 1:
                    # Simple case: single primary key
                    where_clause = f"WHERE `{primary_keys[0]}` > %s"
                    params = [last_primary_key_values[0]]
                else:
                    # Complex case: composite primary key using tuple comparison
                    pk_tuple = f"({primary_keys_str})"
                    param_tuple = f"({', '.join(['%s'] * len(primary_keys))})"
                    # (a,b) > (last_a, last_b)
                    where_clause = f"WHERE {pk_tuple} > {param_tuple}"
                    params = last_primary_key_values

            query = f"""
                SELECT * FROM `{self.database}`.`{table}`
                {where_clause}
                ORDER BY {primary_keys_str}
                LIMIT {self.fetch_size}
            """
            self._logger.debug(f"Running query: {query}")

            batch_count = 0
            async with self.connection.cursor(aiomysql.cursors.SSCursor) as cursor:
                if params:
                    self._logger.debug(f"Params: {params}")
                    await cursor.execute(query, params)
                else:
                    await cursor.execute(query)

                column_names = [desc[0] for desc in cursor.description]
                pk_positions = [column_names.index(pk) for pk in primary_keys]

                async for row in cursor:
                    yield row  # noqa: ASYNC119
                    # Update the cursor to this row's primary key values
                    # Since we SELECT * and order by primary keys first,
                    # we need to find the primary key values by column position
                    last_primary_key_values = [row[pos] for pos in pk_positions]
                    batch_count += 1

            # If we got fewer rows than fetch_size, we've reached the end
            if batch_count < self.fetch_size:
                self._logger.debug(
                    f"Fetched final batch of {batch_count} rows. Fetch size: {self.fetch_size}."
                )
                break

    async def begin_query_snapshot(self):
        """Start the rule's transaction on a fresh connection before reading its metadata."""
        async with self.connection.cursor() as cursor:
            await cursor.execute(
                "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"
            )
            await cursor.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")

    def _backslash_escapes(self):
        """Whether a backslash escapes a quote in string literals. The server
        reports the NO_BACKSLASH_ESCAPES SQL mode in the status of every reply,
        which is also what pymysql escapes parameters by."""
        server_status = getattr(self.connection, "server_status", None) or 0
        return not server_status & SERVER_STATUS.SERVER_STATUS_NO_BACKSLASH_ESCAPES

    def _update_query_with_pagination_attributes(
        self, query, offset, primary_key_columns, limit
    ):
        updated_query = ""
        # Paging with LIMIT/OFFSET needs a stable order, so add one unless the
        # query already orders its result.
        has_orderby = has_top_level_order_by(
            query, backslash_escapes=self._backslash_escapes()
        )
        query = strip_trailing_semicolons(query)
        # The newline keeps a trailing `-- comment` from swallowing the generated suffix
        if has_orderby:
            updated_query = f"{query}\nLIMIT {limit} OFFSET {offset};"
        else:
            updated_query = f"{query}\nORDER BY {', '.join(primary_key_columns)} LIMIT {limit} OFFSET {offset};"

        return updated_query

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
        skipped_exceptions=[QuerySnapshotLostError],
    )
    async def _fetch_query_rows(self, query):
        try:
            async with self.connection.cursor(aiomysql.cursors.SSCursor) as cursor:
                await cursor.execute(query)
                return await cursor.fetchall()
        except Exception as read_error:
            # An error can roll back the transaction. PING refreshes its status
            # without running another SELECT or reconnecting to a new session.
            msg = "Cannot retry the MySQL query because its transaction snapshot was lost."
            try:
                await self.connection.ping(reconnect=False)
            except Exception as ping_error:
                raise QuerySnapshotLostError(msg) from ping_error
            if not self.connection.get_transaction_status():
                raise QuerySnapshotLostError(msg) from read_error
            raise

    async def yield_rows_for_query(self, query, primary_key_columns):
        # We count through the same derived table as the column lookup, so a query that passed the lookup can be counted.
        [(row_count,)] = await self._fetch_query_rows(
            f"SELECT COUNT(*) FROM {as_derived_table(query)}"
        )
        for offset in range(0, row_count, self.fetch_size):
            limit = min(self.fetch_size, row_count - offset)
            page_query = self._update_query_with_pagination_attributes(
                query=query,
                offset=offset,
                primary_key_columns=primary_key_columns,
                limit=limit,
            )
            rows = await self._fetch_query_rows(page_query)
            if len(rows) != limit:
                msg = f"Incomplete MySQL query result at offset {offset} (expected {limit}, received {len(rows)})."
                raise RuntimeError(msg)
            for row in rows:
                yield row
            await self._sleeps.sleep(0)


def row2doc(row, column_names, primary_key_columns, table, timestamp):
    row = dict(zip(column_names, row, strict=True))
    row.update(
        {
            "_id": generate_id(table, row, primary_key_columns),
            "_timestamp": timestamp or iso_utc(),
            "Table": table,
        }
    )

    return row


def generate_id(tables, row, primary_key_columns):
    """Generates an id using table names as prefix in sorted order and primary key values.

    Example:
        tables: table1, table2
        primary key values: 1, 42
        table1_table2_1_42
    """

    if not isinstance(tables, list):
        tables = [tables]

    return (
        f"{'_'.join(sorted(tables))}_"
        f"{'_'.join(encode_id_value(row.get(pk)) for pk in primary_key_columns)}"
    )
