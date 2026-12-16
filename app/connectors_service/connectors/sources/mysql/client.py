#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import re
from functools import partial

import aiomysql
from connectors_sdk.utils import iso_utc
from pymysql.constants import ER, SERVER_STATUS

from connectors.sources.mysql.common import (
    DEFAULT_FETCH_SIZE,
    MAX_POOL_SIZE,
    RETRIES,
    RETRY_INTERVAL,
)
from connectors.sources.mysql.queries import MySQLQueries
from connectors.sources.shared.database.generic_database import encode_id_value
from connectors.sources.shared.database.sql_source import keyset_pages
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
        self.fetch_size = fetch_size
        self.ssl_enabled = ssl_enabled
        self.ssl_certificate = ssl_certificate
        self.connection_pool = None
        self.connection = None
        self.queries = MySQLQueries()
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
            # The newline keeps a trailing `-- comment` from swallowing the closing parenthesis
            await cursor.execute(
                f"SELECT q.* FROM ({strip_trailing_semicolons(query)}\n) as q LIMIT 0"
            )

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
    async def get_last_update_time(self, table):
        async with self.connection.cursor(aiomysql.cursors.SSCursor) as cursor:
            await cursor.execute(
                f"SELECT UPDATE_TIME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '{self.database}' AND TABLE_NAME = '{table}'"
            )

            result = await cursor.fetchone()

            if result is not None:
                return result[0]

            return None

    async def existing_tables(self):
        _, rows = await self._page(
            self.queries.can_select_every_table(), [self.database]
        )
        if not rows:
            # INFORMATION_SCHEMA leaves out the tables this user has no privilege on.
            return None
        return set(await self.get_all_table_names())

    async def table_columns(self, table):
        _, rows = await self._page(self.queries.table_columns(), [self.database, table])
        return [self.queries.column(*row) for row in rows]

    async def cursor_high_water(self, table, column):
        _, rows = await self._page(
            self.queries.cursor_high_water(self.database, table, column)
        )
        return rows[0][0] if rows else None

    async def table_pages(self, table, order_by, where=None, parameters=None):
        record_count = 0
        async for column_names, rows in keyset_pages(
            queries=self.queries,
            run=self._page,
            select=partial(
                self.queries.table_data,
                database=self.database,
                table=table,
                order_by=order_by,
                limit=self.fetch_size,
            ),
            order_by=order_by,
            fetch_size=self.fetch_size,
            where=where,
            parameters=parameters,
        ):
            record_count += len(rows)
            yield column_names, rows
            await self._sleeps.sleep(0)
        self._logger.info(f"Found {record_count} records from table '{table}'")

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def _page(self, query, parameters=None):
        self._logger.debug(f"Running query: {query} with {parameters}")
        async with self.connection.cursor() as cursor:
            await cursor.execute(query, parameters or None)
            return [column[0] for column in cursor.description], await cursor.fetchall()

    async def _query(self, query, parameters=None):
        async with self.connection.cursor() as cursor:
            await cursor.execute(query, parameters)
            return await cursor.fetchall()

    async def global_variables(self, names):
        placeholders = ", ".join(["%s"] * len(names))
        rows = await self._query(
            f"SHOW GLOBAL VARIABLES WHERE Variable_name IN ({placeholders})",
            list(names),
        )
        return {name.lower(): value for name, value in rows}

    async def binary_log_status(self):
        """The file and offset the binary log is at, `None` when the user may not see it or there is none."""
        # SHOW MASTER STATUS was removed in MySQL 8.4, its replacement exists since 8.2.
        for statement in ("SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"):
            try:
                rows = await self._query(statement)
            except aiomysql.Error as e:
                code = e.args[0] if e.args else None
                if code == ER.PARSE_ERROR:
                    continue
                if code == ER.SPECIFIC_ACCESS_DENIED_ERROR:
                    return None
                raise
            return (rows[0][0], rows[0][1]) if rows else None
        return None

    async def binary_logs(self):
        """The names of the binary log files, `None` when the user may not list them."""
        try:
            rows = await self._query("SHOW BINARY LOGS")
        except aiomysql.Error as e:
            if e.args and e.args[0] == ER.SPECIFIC_ACCESS_DENIED_ERROR:
                return None
            raise
        return {row[0] for row in rows}

    async def grants(self):
        return [row[0] for row in await self._query("SHOW GRANTS")]

    async def gtid_subsets(self, gtid_set):
        """Whether everything the server purged is in `gtid_set`, and whether the server executed all of `gtid_set`."""
        rows = await self._query(
            "SELECT GTID_SUBSET(@@global.gtid_purged, %s), GTID_SUBSET(%s, @@global.gtid_executed)",
            [gtid_set, gtid_set],
        )
        return bool(rows[0][0]), bool(rows[0][1])

    async def gtid_intersection(self, first, second):
        rows = await self._query(
            "SELECT GTID_SUBTRACT(%s, GTID_SUBTRACT(%s, %s))", [first, first, second]
        )
        return rows[0][0].replace("\n", "")

    def _backslash_escapes(self):
        """Whether a backslash escapes a quote in string literals. The server
        reports the NO_BACKSLASH_ESCAPES SQL mode in the status of every reply,
        which is also what pymysql escapes parameters by."""
        server_status = getattr(self.connection, "server_status", None) or 0
        return not server_status & SERVER_STATUS.SERVER_STATUS_NO_BACKSLASH_ESCAPES

    def _update_query_with_pagination_attributes(
        self, query, offset, primary_key_columns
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
            updated_query = f"{query}\nLIMIT {self.fetch_size} OFFSET {offset};"
        else:
            updated_query = f"{query}\nORDER BY {', '.join(primary_key_columns)} LIMIT {self.fetch_size} OFFSET {offset};"

        return updated_query

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def yield_rows_for_query(self, query, primary_key_columns):
        offset = 0
        while True:
            page_row_count = 0
            async for row in self._fetchmany_in_batches(
                query=self._update_query_with_pagination_attributes(
                    query=query, offset=offset, primary_key_columns=primary_key_columns
                )
            ):
                yield row
                page_row_count += 1

            if page_row_count < self.fetch_size:
                break
            offset += self.fetch_size

    async def _fetchmany_in_batches(self, query):
        async with self.connection.cursor(aiomysql.cursors.SSCursor) as cursor:
            await cursor.execute(query)

            fetched_rows = 0
            successful_batches = 0

            try:
                rows = await cursor.fetchall()

                for row in rows:
                    yield row  # noqa: ASYNC119

                fetched_rows += len(rows)
                successful_batches += 1

                await self._sleeps.sleep(0)
            except IndexError as e:
                self._logger.exception(
                    f"Fetched {fetched_rows} rows in {successful_batches} batches. Encountered exception {e} in batch {successful_batches + 1}."
                )
                raise


def row2doc(row, column_names, primary_key_columns, table, timestamp, make_id=None):
    row = dict(zip(column_names, row, strict=True))
    row.update(
        {
            "_id": (make_id or generate_id)(table, row, primary_key_columns),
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
