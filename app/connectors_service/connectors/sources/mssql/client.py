#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#


import asyncio
import os
from functools import cached_property, partial
from tempfile import NamedTemporaryFile

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import ProgrammingError

from connectors.sources.mssql.cdc import CaptureInstance, ChangeRow, Position
from connectors.sources.mssql.queries import MSSQLQueries
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_RETRY_COUNT,
    DEFAULT_WAIT_MULTIPLIER,
    configured_tables,
    is_wildcard,
)
from connectors.sources.shared.database.generic_database import fetch as fetch_rows
from connectors.sources.shared.database.sql_source import keyset_pages
from connectors.utils import RetryStrategy, get_pem_format, retryable

# pytds reads from the socket when a cursor fetches.
fetch = partial(fetch_rows, blocking=True)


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
        self.ssl_enabled = ssl_enabled
        self.ssl_ca = ssl_ca
        self.validate_host = validate_host

        self.connection = None
        self.certfile = ""
        self.queries = MSSQLQueries()
        self._logger = logger_

    def set_logger(self, logger_):
        self._logger = logger_

    def close(self):
        if os.path.exists(self.certfile):
            try:
                os.remove(self.certfile)
            except Exception as exception:
                self._logger.warning(
                    f"Something went wrong while removing temporary certificate file. Exception: {exception}"
                )
        if self.connection is not None:
            try:
                self.connection.close()
            except Exception as exception:
                # Closing a pytds connection that still has an interrupted result
                # set triggers a rollback/cancel that reads a corrupted TDS stream
                # ("Invalid TDS marker"). Fall back to invalidating the underlying
                # connection so cleanup never crashes.
                self._logger.warning(
                    f"Something went wrong while closing the MSSQL connection. Exception: {exception}"
                )
                try:
                    self.connection.invalidate()
                except Exception as invalidate_exception:
                    self._logger.debug(
                        f"Something went wrong while invalidating the MSSQL connection. Exception: {invalidate_exception}"
                    )
            finally:
                self.connection = None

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
        connect_args = {}
        if self.ssl_enabled:
            self.create_pem_file()
            connect_args = {
                "cafile": self.certfile,
                "validate_host": self.validate_host,
            }
        return create_engine(connection_string, connect_args=connect_args)

    def create_pem_file(self):
        """Create pem file for SSL Verification"""
        pem_certificates = get_pem_format(key=self.ssl_ca)
        with NamedTemporaryFile(mode="w", suffix=".pem", delete=False) as cert:
            cert.write(pem_certificates)
            self.certfile = cert.name

    async def get_cursor(self, query, parameters=None):
        """Executes the passed query on the Non-Async supported Database server and return cursor.

        Args:
            query (str): Database query to be executed.
            parameters (dict): Parameters of the query.

        Returns:
            cursor: Synchronous cursor
        """
        try:
            loop = asyncio.get_running_loop()
            if self.connection is None:
                self.connection = await loop.run_in_executor(
                    executor=None,
                    func=self.engine.connect,  # pyright: ignore
                )
            cursor = await loop.run_in_executor(
                executor=None,
                func=partial(
                    self.connection.execute,
                    statement=text(query),
                    **({"parameters": parameters} if parameters else {}),
                ),
            )
            return cursor
        except Exception as exception:
            self._logger.warning(
                f"Something went wrong while executing query. Exception: {exception}"
            )
            # The shared connection may be left with an interrupted result set
            # (e.g. when a large streaming query is retried). Reusing it makes
            # pytds cancel the pending request and read a corrupted stream,
            # surfacing as "Invalid TDS marker". Drop it so the retry reconnects.
            await self._reset_connection()
            raise

    async def _reset_connection(self):
        """Discard the current connection so the next query reconnects cleanly.

        Uses ``invalidate`` rather than ``close`` because a poisoned pytds
        connection cannot be gracefully closed: the implicit rollback/cancel
        reads a corrupted TDS stream and raises again.
        """
        if self.connection is None:
            return
        connection = self.connection
        self.connection = None
        try:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(executor=None, func=connection.invalidate)
        except Exception as exception:
            self._logger.debug(
                f"Something went wrong while resetting the MSSQL connection. Exception: {exception}"
            )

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
            if is_filtering:
                self._logger.info("Syncing all tables: advanced sync rules are enabled")
            else:
                self._logger.info("Syncing all tables: 'tables' is set to '*'")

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
            self._logger.info(f"Fetching configured tables: {tables}")
            for table in tables:
                yield table

    async def get_all_table_names(self):
        _, rows = await self._page(
            self.queries.all_tables(database=self.database, schema=self.schema)
        )
        return [table for [table] in rows]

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

        self._logger.debug(f'Found primary keys for table "{table}": {primary_keys}')

        return primary_keys

    async def get_table_last_update_time(self, table):
        self._logger.debug(f"Fetching last updated time for table: {table}")
        async for [last_update_time] in fetch(
            cursor_func=partial(
                self.get_cursor,
                self.queries.table_last_update_time(schema=self.schema, table=table),
            ),
            fetch_size=1,
            retry_count=self.retry_count,
        ):
            return last_update_time

    async def data_streamer(self, query):
        """Streams the result of a query.

        Args:
            query (str): Query.

        Yields:
            list: It will first yield the column names, then data in each row
        """
        self._logger.debug(f"Streaming records from database using query: {query}")
        async for data in fetch(
            cursor_func=partial(self.get_cursor, query),
            fetch_columns=True,
            fetch_size=self.fetch_size,
            retry_count=self.retry_count,
        ):
            yield data

    async def existing_tables(self):
        _, [[sees_every_table]] = await self._page(
            self.queries.sees_every_table(self.schema)
        )
        if not sees_every_table:
            # The catalog leaves out the tables this user has no privilege on.
            return None
        _, rows = await self._page(self.queries.existing_tables(self.schema))
        return {table for [table] in rows}

    async def table_columns(self, table):
        _, rows = await self._page(self.queries.table_columns(self.schema, table))
        return [self.queries.column(*row) for row in rows]

    async def cursor_high_water(self, table, column):
        _, rows = await self._page(
            self.queries.cursor_high_water(self.schema, table, column)
        )
        return rows[0][0] if rows else None

    async def table_pages(self, table, order_by, where=None, parameters=None):
        record_count = 0
        async for column_names, rows in keyset_pages(
            queries=self.queries,
            run=self._page,
            select=partial(
                self.queries.table_data,
                schema=self.schema,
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
        self._logger.info(f"Found {record_count} records from table '{table}'")

    async def cdc_access(self):
        """Whether the database has change data capture, the user may read the change tables, and it may see the capture job."""
        _, [[enabled, readable, sees_capture_job]] = await self._page(
            self.queries.cdc_access()
        )
        return bool(enabled), bool(readable), bool(sees_capture_job)

    async def capture_instances(self):
        """The capture instances of every table of the schema, in the order they were created."""
        _, rows = await self._page(self.queries.capture_instances(self.schema))
        instances = {}
        for table, name, start_lsn, modified in rows:
            instances.setdefault(table, []).append(
                CaptureInstance(name, bytes(start_lsn), modified)
            )
        return instances

    async def captured_columns(self, capture_instance):
        _, rows = await self._page(self.queries.captured_columns(capture_instance))
        return [column for [column] in rows]

    async def capture_instance_start_lsn(self, capture_instance):
        _, rows = await self._page(
            self.queries.capture_instance_start_lsn(capture_instance)
        )
        return bytes(rows[0][0]) if rows else None

    async def cdc_max_lsn(self):
        """The commit LSN of the last captured transaction, its commit time in UTC and the seconds since then.

        The LSN is `None` until the capture job has captured a transaction.
        """
        _, [[lsn, committed_at, seconds_ago]] = await self._page(
            self.queries.cdc_max_lsn()
        )
        if lsn is None:
            return None, None, None
        return (
            bytes(lsn),
            committed_at,
            float(seconds_ago) if seconds_ago is not None else None,
        )

    async def seconds_since_capture_scan(self):
        _, [[seconds]] = await self._page(self.queries.seconds_since_capture_scan())
        return seconds

    async def capture_scans(self):
        """The seconds since the capture job last ended a log scan, and since it last ended one that found nothing to capture.

        Both are `None` when there was none since the server started.
        """
        _, [[scanned, found_nothing]] = await self._page(self.queries.capture_scans())
        return (
            None if scanned is None else scanned / 1000,
            None if found_nothing is None else found_nothing / 1000,
        )

    async def cdc_change_pages(
        self, capture_instance, columns, position, to_lsn, limit
    ):
        """Yields the rows of a change table after `position` up to the commit LSN `to_lsn`, `limit` rows at a time.

        A row is the commit LSN, command id, sequence value and operation of a change, then the values of `columns`.
        """
        while True:
            in_transaction = position.row is not None
            _, rows = await self._page(
                self.queries.cdc_changes(
                    capture_instance, columns, limit, position, to_lsn
                )
            )
            if rows:
                lsn, command_id, seqval, operation = rows[-1][:4]
                if command_id is None:
                    msg = f"The change table of capture instance '{capture_instance}' has rows without a command id, which this connector needs to order the changes of a transaction."
                    raise ValueError(msg)
                position = Position(
                    bytes(lsn), ChangeRow(command_id, bytes(seqval), operation)
                )
                yield [(bytes(row[0]), row[1], bytes(row[2]), *row[3:]) for row in rows]
            if len(rows) == limit:
                continue
            if not in_transaction:
                return
            # The rest of that transaction was read, the transactions after it follow.
            position = Position(position.lsn)

    async def _page(self, query, parameters=None):
        """Runs a statement and fetches its whole result in a thread."""

        def _read(cursor):
            return list(cursor.keys()), cursor.fetchall()

        @retryable(
            retries=self.retry_count,
            interval=DEFAULT_WAIT_MULTIPLIER,
            strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
            skipped_exceptions=[ProgrammingError],
        )
        async def _execute():
            cursor = await self.get_cursor(query, parameters)
            try:
                return await asyncio.get_running_loop().run_in_executor(
                    None, _read, cursor
                )
            except Exception:
                await self._reset_connection()
                raise

        return await _execute()
