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
from urllib.parse import quote

from sqlalchemy import create_engine, text

from connectors.sources.oracle.queries import OracleQueries
from connectors.sources.shared.blocking import BlockingThread
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_QUERY_TIMEOUT,
    DEFAULT_RETRY_COUNT,
    close_cursor,
    configured_tables,
    fetch,
    is_wildcard,
)

DEFAULT_PROTOCOL = "TCP"
DEFAULT_ORACLE_HOME = ""
SID = "sid"
SERVICE_NAME = "service_name"


def _dbapi_connection(connection):
    fairy = getattr(connection, "connection", None)
    return getattr(fairy, "dbapi_connection", None)


class OracleClient:
    def __init__(
        self,
        host,
        port,
        user,
        password,
        connection_source,
        sid,
        service_name,
        tables,
        protocol,
        oracle_home,
        wallet_config,
        logger_,
        retry_count=DEFAULT_RETRY_COUNT,
        fetch_size=DEFAULT_FETCH_SIZE,
        query_timeout=DEFAULT_QUERY_TIMEOUT,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.connection_source = connection_source
        self.sid = sid
        self.service_name = service_name
        self.tables = tables
        self.protocol = protocol
        self.oracle_home = oracle_home
        self.wallet_config = wallet_config
        self.retry_count = retry_count
        self.fetch_size = fetch_size
        self.query_timeout = query_timeout

        self.connection = None
        self.queries = OracleQueries()
        self._logger = logger_
        self._worker = BlockingThread("oracle", max_outstanding=1)

    def set_logger(self, logger_):
        self._logger = logger_

    def _cancel_active_call(self):
        connection = self.connection
        if connection is None:
            return
        dbapi_connection = _dbapi_connection(connection)
        cancel = getattr(dbapi_connection, "cancel", None)
        if callable(cancel):
            try:
                cancel()
            except Exception as exception:
                if self._logger is not None:
                    self._logger.debug(
                        f"Something went wrong while canceling the Oracle call; error: {exception}"
                    )

    def _close_connection(self):
        connection = self.connection
        self.connection = None
        if connection is not None:
            try:
                connection.close()
            except Exception as exception:
                if self._logger is not None:
                    self._logger.warning(
                        f"Something went wrong while closing the Oracle connection; error: {exception}"
                    )
                invalidate = getattr(connection, "invalidate", None)
                if callable(invalidate):
                    try:
                        invalidate()
                    except Exception as invalidate_exception:
                        if self._logger is not None:
                            self._logger.debug(
                                f"Something went wrong while invalidating the Oracle connection; error: {invalidate_exception}"
                            )
        engine = self.__dict__.get("engine")
        dispose = getattr(engine, "dispose", None)
        if callable(dispose):
            try:
                dispose()
            except Exception as exception:
                if self._logger is not None:
                    self._logger.debug(
                        f"Something went wrong while disposing the Oracle engine; error: {exception}"
                    )

    def close(self):
        self._worker.close(
            cleanup=self._close_connection,
            abort=self._cancel_active_call,
        )

    async def aclose(self):
        await self._worker.aclose(
            cleanup=self._close_connection,
            abort=self._cancel_active_call,
        )

    @cached_property
    def engine(self):
        """Create sync engine for oracle"""
        if self.connection_source == SID:
            dsn = f"(DESCRIPTION=(ADDRESS=(PROTOCOL={self.protocol})(HOST={self.host})(PORT={self.port}))(CONNECT_DATA=(SID={self.sid})))"
        else:
            dsn = f"(DESCRIPTION=(ADDRESS=(PROTOCOL={self.protocol})(HOST={self.host})(PORT={self.port}))(CONNECT_DATA=(service_name={self.service_name})))"
        connection_string = (
            f"oracle+oracledb://{self.user}:{quote(self.password)}@{dsn}"
        )
        if self.oracle_home != "":
            os.environ["ORACLE_HOME"] = self.oracle_home
            return create_engine(
                connection_string,
                thick_mode={
                    "lib_dir": f"{self.oracle_home}/lib",
                    "config_dir": self.wallet_config,
                },
            )
        else:
            return create_engine(connection_string)

    def _connect(self):
        connection = self.engine.connect()  # pyright: ignore
        dbapi_connection = _dbapi_connection(connection)
        if dbapi_connection is not None and hasattr(dbapi_connection, "call_timeout"):
            dbapi_connection.call_timeout = int(self.query_timeout * 1000)
        return connection

    def _execute_query(self, query, cancelled):
        if self.connection is None:
            connection = self._connect()
            if cancelled.is_set():
                try:
                    connection.close()
                except Exception as exception:
                    if self._logger is not None:
                        self._logger.debug(
                            f"Something went wrong while closing canceled Oracle connection; error: {exception}"
                        )
                return None
            self.connection = connection
        cursor = self.connection.execute(statement=text(query))
        if cancelled.is_set():
            close_cursor(cursor)
            return None
        return cursor

    def _invalidate_connection(self):
        connection = self.connection
        self.connection = None
        if connection is None:
            return
        invalidate = getattr(connection, "invalidate", None)
        if callable(invalidate):
            try:
                invalidate()
            except Exception as exception:
                if self._logger is not None:
                    self._logger.debug(
                        f"Something went wrong while resetting the Oracle connection; error: {exception}"
                    )
        else:
            try:
                connection.close()
            except Exception as exception:
                if self._logger is not None:
                    self._logger.debug(
                        f"Something went wrong while closing the Oracle connection; error: {exception}"
                    )

    async def _reset_connection(self):
        if self.connection is None:
            return
        await self._worker.close_resource(self._invalidate_connection)

    async def get_cursor(self, query):
        """Executes the passed query on the Non-Async supported Database server and return cursor.

        Args:
            query (str): Database query to be executed.

        Returns:
            cursor: Synchronous cursor
        """
        if self._logger is not None:
            self._logger.debug(f"Retrieving the cursor for query '{query}'")
        cancelled = threading.Event()
        try:
            return await self._worker.run(self._execute_query, query, cancelled)
        except asyncio.CancelledError:
            cancelled.set()
            raise
        except Exception as exception:
            if self._logger is not None:
                self._logger.warning(
                    f"Something went wrong while getting cursor; error: {exception}"
                )
            await self._reset_connection()
            raise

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

    async def get_tables_to_fetch(self):
        tables = configured_tables(self.tables)
        if is_wildcard(tables):
            self._logger.info(
                "Fetching all tables as the configuration field 'tables' is set to '*'"
            )
            rows = self._fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.all_tables(
                        user=self.user,
                    ),
                ),
            )
            try:
                async for row in rows:
                    yield row[0]
            finally:
                await rows.aclose()
        else:
            self._logger.info(f"Fetching user-configured tables '{tables}'")
            for table in tables:
                yield table

    async def get_table_row_count(self, table):
        async with aclosing(
            self._fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.table_data_count(
                        table=table,
                    ),
                ),
                fetch_size=1,
            )
        ) as rows:
            [row_count] = await anext(rows)
        return row_count

    async def get_table_primary_key(self, table):
        self._logger.debug(f"Extracting primary keys for table '{table}'")
        async with aclosing(
            self._fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.table_primary_key(
                        user=self.user,
                        table=table,
                    ),
                ),
            )
        ) as rows:
            primary_keys = [key async for [key] in rows]
        self._logger.debug(f"Found primary keys for table '{table}'")
        return primary_keys

    async def get_table_last_update_time(self, table):
        self._logger.debug(f"Fetching last updated time for table '{table}'")
        async with aclosing(
            self._fetch(
                cursor_func=partial(
                    self.get_cursor,
                    self.queries.table_last_update_time(
                        table=table,
                    ),
                ),
                fetch_size=1,
            )
        ) as rows:
            [last_update_time] = await anext(rows)
        return last_update_time

    async def data_streamer(self, table):
        """Streaming data from a table

        Args:
            table (str): Table.

        Raises:
            exception: Raise an exception after retrieving

        Yields:
            list: It will first yield the column names, then data in each row
        """
        self._logger.debug(f"Streaming records from database for table '{table}'")
        record_count = 0
        rows = self._fetch(
            cursor_func=partial(
                self.get_cursor,
                self.queries.table_data(
                    table=table,
                ),
            ),
            fetch_columns=True,
        )
        try:
            async for data in rows:
                record_count += 1
                yield data
        finally:
            await rows.aclose()
        self._logger.info(f"Found {record_count} records for table '{table}'")
