#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#


import asyncio
import os
import threading
from contextlib import aclosing
from functools import cached_property, partial
from tempfile import NamedTemporaryFile

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from connectors.sources.mssql.queries import MSSQLQueries
from connectors.sources.shared.blocking import BlockingThread
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_LOGIN_TIMEOUT,
    DEFAULT_QUERY_TIMEOUT,
    DEFAULT_RETRY_COUNT,
    close_cursor,
    configured_tables,
    fetch,
    is_wildcard,
)
from connectors.utils import get_pem_format


class MSSQLClient:
    def __init__(
        self,
        host,
        port,
        user,
        password,
        database,
        tables,
        schema,
        ssl_enabled,
        ssl_ca,
        validate_host,
        logger_,
        retry_count=DEFAULT_RETRY_COUNT,
        fetch_size=DEFAULT_FETCH_SIZE,
        query_timeout=DEFAULT_QUERY_TIMEOUT,
        login_timeout=DEFAULT_LOGIN_TIMEOUT,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.tables = tables
        self.schema = schema
        self.retry_count = retry_count
        self.fetch_size = fetch_size
        self.query_timeout = query_timeout
        self.login_timeout = login_timeout
        self.ssl_enabled = ssl_enabled
        self.ssl_ca = ssl_ca
        self.validate_host = validate_host

        self.connection = None
        self.certfile = ""
        self.queries = MSSQLQueries()
        self._logger = logger_
        self._worker = BlockingThread("mssql", max_outstanding=1)

    def set_logger(self, logger_):
        self._logger = logger_

    def _remove_certfile(self):
        if self.certfile and os.path.exists(self.certfile):
            try:
                os.remove(self.certfile)
            except Exception as exception:
                if self._logger is not None:
                    self._logger.warning(
                        f"Something went wrong while removing temporary certificate file. Exception: {exception}"
                    )
            finally:
                self.certfile = ""

    def _close_connection(self):
        connection = self.connection
        self.connection = None
        if connection is not None:
            try:
                connection.close()
            except Exception as exception:
                # Closing an interrupted pytds connection triggers a rollback on a corrupted TDS stream.
                if self._logger is not None:
                    self._logger.warning(
                        f"Something went wrong while closing the MSSQL connection. Exception: {exception}"
                    )
                invalidate = getattr(connection, "invalidate", None)
                if callable(invalidate):
                    try:
                        invalidate()
                    except Exception as invalidate_exception:
                        if self._logger is not None:
                            self._logger.debug(
                                f"Something went wrong while invalidating the MSSQL connection. Exception: {invalidate_exception}"
                            )
        engine = self.__dict__.get("engine")
        dispose = getattr(engine, "dispose", None)
        if callable(dispose):
            try:
                dispose()
            except Exception as exception:
                if self._logger is not None:
                    self._logger.debug(
                        f"Something went wrong while disposing the MSSQL engine. Exception: {exception}"
                    )
        self._remove_certfile()

    def close(self):
        self._worker.close(cleanup=self._close_connection)

    async def aclose(self):
        await self._worker.aclose(cleanup=self._close_connection)

    @cached_property
    def engine(self):
        """Create sync engine for mssql"""
        connection_string = URL.create(
            "mssql+pytds",
            username=self.user,
            password=self.password,
            host=self.host,
            port=self.port,
            database=self.database,
        )
        connect_args: dict[str, object] = {
            "timeout": self.query_timeout,
            "login_timeout": self.login_timeout,
        }
        if self.ssl_enabled:
            self.create_pem_file()
            connect_args["cafile"] = self.certfile
            connect_args["validate_host"] = self.validate_host
        return create_engine(connection_string, connect_args=connect_args)

    def create_pem_file(self):
        """Create pem file for SSL Verification"""
        pem_certificates = get_pem_format(key=self.ssl_ca)
        with NamedTemporaryFile(mode="w", suffix=".pem", delete=False) as cert:
            cert.write(pem_certificates)
            self.certfile = cert.name

    def _execute_query(self, query, cancelled):
        if self.connection is None:
            connection = self.engine.connect()  # pyright: ignore
            if cancelled.is_set():
                try:
                    connection.close()
                except Exception as exception:
                    if self._logger is not None:
                        self._logger.debug(
                            f"Something went wrong while closing canceled MSSQL connection. Exception: {exception}"
                        )
                return None
            self.connection = connection
        cursor = self.connection.execute(statement=text(query))
        if cancelled.is_set():
            close_cursor(cursor)
            return None
        return cursor

    async def get_cursor(self, query):
        """Executes the passed query on the Non-Async supported Database server and return cursor.

        Args:
            query (str): Database query to be executed.

        Returns:
            cursor: Synchronous cursor
        """
        cancelled = threading.Event()
        try:
            return await self._worker.run(self._execute_query, query, cancelled)
        except asyncio.CancelledError:
            cancelled.set()
            raise
        except Exception as exception:
            if self._logger is not None:
                self._logger.warning(
                    f"Something went wrong while executing query. Exception: {exception}"
                )
            # Reusing an interrupted pytds connection corrupts the TDS stream on retry.
            await self._reset_connection()
            raise

    def _invalidate_connection(self):
        connection = self.connection
        self.connection = None
        if connection is None:
            return
        try:
            connection.invalidate()
        except Exception as exception:
            if self._logger is not None:
                self._logger.debug(
                    f"Something went wrong while resetting the MSSQL connection. Exception: {exception}"
                )

    async def _reset_connection(self):
        if self.connection is None:
            return
        await self._worker.close_resource(self._invalidate_connection)

    def _fetch(
        self,
        cursor_func,
        fetch_columns=False,
        fetch_size=None,
        retry_count=None,
    ):
        return fetch(
            cursor_func=cursor_func,
            fetch_columns=fetch_columns,
            fetch_size=self.fetch_size if fetch_size is None else fetch_size,
            retry_count=self.retry_count if retry_count is None else retry_count,
            worker=self._worker,
            on_error=self._reset_connection,
        )

    async def ping(self):
        async with aclosing(
            self._fetch(
                cursor_func=partial(self.get_cursor, self.queries.ping()),
                fetch_size=1,
            )
        ) as rows:
            return await anext(rows)

    async def get_tables_to_fetch(self, is_filtering=False):
        tables = configured_tables(self.tables)
        if is_wildcard(tables) or is_filtering:
            if is_filtering:
                self._logger.info("Syncing all tables: advanced sync rules are enabled")
            else:
                self._logger.info("Syncing all tables: 'tables' is set to '*'")

            rows = self._fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.all_tables(
                        database=self.database,
                        schema=self.schema,
                    ),
                ),
            )
            try:
                async for row in rows:
                    yield row[0]
            finally:
                await rows.aclose()
        else:
            self._logger.info(f"Fetching configured tables: {tables}")
            for table in tables:
                yield table

    async def get_table_row_count(self, table):
        async with aclosing(
            self._fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.table_data_count(
                        schema=self.schema,
                        table=table,
                    ),
                ),
                fetch_size=1,
            )
        ) as rows:
            [row_count] = await anext(rows)
        self._logger.info(f'Table "{table}" has {row_count} records')
        return row_count

    async def get_table_primary_key(self, table):
        async with aclosing(
            self._fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.table_primary_key(
                        schema=self.schema,
                        table=table,
                    ),
                ),
            )
        ) as rows:
            primary_keys = [key async for [key] in rows]

        self._logger.debug(f'Found primary keys for table "{table}": {primary_keys}')

        return primary_keys

    async def get_table_last_update_time(self, table):
        self._logger.debug(f"Fetching last updated time for table: {table}")
        async with aclosing(
            self._fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.table_last_update_time(
                        schema=self.schema, table=table
                    ),
                ),
                fetch_size=1,
            )
        ) as rows:
            async for [last_update_time] in rows:
                return last_update_time
        return None

    async def data_streamer(self, table=None, query=None):
        """Streaming data from a table

        Args:
            table (str): Table.

        Raises:
            exception: Raise an exception after retrieving

        Yields:
            list: It will first yield the column names, then data in each row
        """
        record_count = 0
        if query is not None:
            cursor_query = query
            self._logger.debug(f"Streaming records from database using query: {query}")
        else:
            cursor_query = self.queries.table_data(
                schema=self.schema,
                table=table,
            )
            self._logger.debug(f'Streaming records from database for table "{table}"')

        rows = self._fetch(
            cursor_func=partial(
                self.get_cursor,
                cursor_query,
            ),
            fetch_columns=True,
        )
        try:
            async for data in rows:
                record_count += 1
                yield data
        finally:
            await rows.aclose()
