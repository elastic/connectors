#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
from abc import ABC, abstractmethod
from functools import partial

from asyncpg.exceptions._base import InternalClientError
from connectors_sdk.logger import logger
from sqlalchemy.exc import ProgrammingError

from connectors.sources.shared.blocking import BlockingThread
from connectors.utils import RetryStrategy, retryable

WILDCARD = "*"

DEFAULT_FETCH_SIZE = 50
DEFAULT_RETRY_COUNT = 3
DEFAULT_WAIT_MULTIPLIER = 2
DEFAULT_QUERY_TIMEOUT = 300
DEFAULT_LOGIN_TIMEOUT = 30


def configured_tables(tables):
    """Split a string containing a comma-seperated list of tables by comma and strip the table names.

    Filter out `None` and zero-length values from the tables.
    If `tables` is a list return the list also without `None` and zero-length values.

    Arguments:
    - `tables`: string containing a comma-seperated list of tables or a list of tables
    """

    def table_filter(table):
        return table is not None and len(table) > 0

    return (
        list(
            filter(
                lambda table: table_filter(table),
                (table.strip() for table in tables.split(",")),
            )
        )
        if isinstance(tables, str)
        else list(filter(lambda table: table_filter(table), tables))
    )


def is_wildcard(tables):
    return tables in (WILDCARD, [WILDCARD])


class QueryIdColumnsError(Exception):
    """The rows of an advanced sync rule query cannot get a document id."""

    @classmethod
    def no_key(cls, tables, query):
        return cls(
            f"The advanced sync rule with the query '{query}' has no id columns: the tables {', '.join(tables)} have no primary key and the rule has no 'id_columns'. "
            "Add 'id_columns' to the rule or a primary key to the tables. No documents were deleted."
        )

    @classmethod
    def not_returned(cls, tables, query, missing):
        return cls(
            f"The advanced sync rule with the query '{query}' on the tables {', '.join(tables)} does not return its id columns {', '.join(sorted(missing))}. "
            "Select them in the query or name the columns it returns in 'id_columns'. No documents were deleted."
        )


def map_column_names(column_names, schema=None, tables=None):
    prefix = ""
    if schema and len(schema.strip()) > 0:
        prefix += schema.strip() + "_"
    if tables and len(tables) > 0:
        prefix += f"{'_'.join(sorted(tables))}_"
    return [f"{prefix}{column}".lower() for column in column_names]


def hash_id(tables, row, primary_key_columns):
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
        f"{'_'.join([str(pk_value) for pk in primary_key_columns if (pk_value := row.get(pk)) is not None])}"
    )


def close_cursor(cursor):
    close = getattr(cursor, "close", None)
    if callable(close):
        try:
            close()
        except Exception as exception:
            logger.debug(f"Failed to close database cursor: {exception}")


async def fetch(
    cursor_func,
    fetch_columns=False,
    fetch_size=DEFAULT_FETCH_SIZE,
    retry_count=DEFAULT_RETRY_COUNT,
    blocking=False,
    worker: BlockingThread | None = None,
    on_error=None,
):
    owned_worker = (
        BlockingThread("sql-fetch", max_outstanding=1)
        if blocking and worker is None
        else None
    )
    active_worker = worker or owned_worker

    def _fetchmany(cursor):
        return cursor.fetchmany(size=fetch_size)  # pyright: ignore

    @retryable(
        retries=retry_count,
        interval=DEFAULT_WAIT_MULTIPLIER,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
        skipped_exceptions=[InternalClientError, ProgrammingError],
    )
    async def _execute():
        cursor = await cursor_func()
        failed = False
        try:
            if fetch_columns:
                if active_worker is not None:
                    yield await active_worker.run(cursor.keys)
                else:
                    yield cursor.keys()

            while True:
                if active_worker is not None:
                    rows = await active_worker.run(_fetchmany, cursor)
                else:
                    rows = _fetchmany(cursor)
                rows_length = len(rows)

                if not rows_length:
                    break

                for row in rows:
                    yield row

                rows = ()

                if rows_length < fetch_size:
                    break

                await asyncio.sleep(0)
        except Exception:
            failed = True
            if on_error is not None:
                await on_error()
            raise
        finally:
            if not failed or on_error is None:
                if active_worker is not None:
                    await active_worker.close_resource(partial(close_cursor, cursor))
                else:
                    close_cursor(cursor)

    results = _execute()
    try:
        async for result in results:
            yield result
    finally:
        try:
            await results.aclose()
        finally:
            if owned_worker is not None:
                await owned_worker.aclose()


class Queries(ABC):
    """Class contains abstract methods for queries"""

    @abstractmethod
    def ping(self):
        """Query to ping source"""
        pass

    @abstractmethod
    def all_tables(self, **kwargs):
        """Query to get all tables"""
        pass

    @abstractmethod
    def table_primary_key(self, **kwargs):
        """Query to get the primary key"""
        pass

    @abstractmethod
    def table_data(self, **kwargs):
        """Query to get the table data"""
        pass

    @abstractmethod
    def table_last_update_time(self, **kwargs):
        """Query to get the last update time of the table"""
        pass

    @abstractmethod
    def table_data_count(self, **kwargs):
        """Query to get the number of rows in the table"""
        pass

    @abstractmethod
    def all_schemas(self):
        """Query to get all schemas of database"""
        pass
