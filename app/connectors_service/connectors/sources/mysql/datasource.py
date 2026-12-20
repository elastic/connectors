#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from datetime import timedelta

import aiomysql
from connectors_sdk.source import ConfigurableFieldValueError

from connectors.sources.mysql.client import MySQLClient, generate_id, row2doc
from connectors.sources.mysql.common import (
    DEFAULT_FETCH_SIZE,
    RETRIES,
    RETRY_INTERVAL,
    format_list,
)
from connectors.sources.mysql.validator import MySQLAdvancedRulesValidator
from connectors.sources.shared.database.generic_database import (
    QueryIdColumnsError,
    check_fetch_size,
    configured_tables,
    is_wildcard,
)
from connectors.sources.shared.database.sql_source import (
    TABLE_STREAM_PREFIX,
    CheckpointedSqlSource,
    cursor_configuration,
    document_id_configuration,
)
from connectors.utils import (
    CancellableSleeps,
    RetryStrategy,
    retryable,
)


def time_text(value):
    """A TIME value as MySQL writes it, it can be negative and longer than a day."""
    sign = "-" if value < timedelta(0) else ""
    value = abs(value)
    seconds = value.days * 86400 + value.seconds
    fraction = f".{value.microseconds:06d}" if value.microseconds else ""
    return f"{sign}{seconds // 3600:02d}:{seconds % 3600 // 60:02d}:{seconds % 60:02d}{fraction}"


class MySqlDataSource(CheckpointedSqlSource):
    """MySQL"""

    name = "MySQL"
    service_type = "mysql"
    advanced_rules_enabled = True
    incremental_sync_enabled = True
    checkpointing_enabled = True

    def __init__(self, configuration):
        super().__init__(configuration=configuration)
        self._sleeps = CancellableSleeps()
        self.retry_count = self.configuration["retry_count"]
        self.ssl_enabled = self.configuration["ssl_enabled"]
        self.certificate = self.configuration["ssl_ca"]
        self.database = self.configuration["database"]
        self.tables = self.configuration["tables"]

    @classmethod
    def get_default_configuration(cls):
        return {
            "host": {
                "label": "Host",
                "order": 1,
                "type": "str",
            },
            "port": {
                "display": "numeric",
                "label": "Port",
                "order": 2,
                "type": "int",
            },
            "user": {
                "label": "Username",
                "order": 3,
                "type": "str",
            },
            "password": {
                "label": "Password",
                "order": 4,
                "sensitive": True,
                "type": "str",
            },
            "database": {
                "label": "Database",
                "order": 5,
                "type": "str",
            },
            "tables": {
                "display": "textarea",
                "label": "Comma-separated list of tables",
                "order": 6,
                "type": "list",
                "value": "*",
            },
            "ssl_enabled": {
                "display": "toggle",
                "label": "Enable SSL",
                "order": 7,
                "type": "bool",
                "value": False,
            },
            "ssl_ca": {
                "depends_on": [{"field": "ssl_enabled", "value": True}],
                "label": "SSL certificate",
                "order": 8,
                "type": "str",
            },
            "fetch_size": {
                "default_value": DEFAULT_FETCH_SIZE,
                "display": "numeric",
                "label": "Rows fetched per request",
                "order": 9,
                "required": False,
                "type": "int",
                "ui_restrictions": ["advanced"],
                "validations": [{"type": "greater_than", "constraint": 0}],
            },
            "retry_count": {
                "default_value": RETRIES,
                "display": "numeric",
                "label": "Retries per request",
                "order": 10,
                "required": False,
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            **cursor_configuration(order=11),
            **document_id_configuration(order=14),
        }

    def serialize(self, doc):
        for key, value in doc.items():
            if isinstance(value, timedelta):
                doc[key] = time_text(value)
        return super().serialize(doc)

    def mysql_client(self):
        return MySQLClient(
            host=self.configuration["host"],
            port=self.configuration["port"],
            user=self.configuration["user"],
            password=self.configuration["password"],
            database=self.configuration["database"],
            fetch_size=self.configuration["fetch_size"],
            ssl_enabled=self.configuration["ssl_enabled"],
            ssl_certificate=self.configuration["ssl_ca"],
            logger_=self._logger,
        )

    def advanced_rules_validators(self):
        return [MySQLAdvancedRulesValidator(self)]

    async def close(self):
        self._sleeps.cancel()

    async def validate_config(self):
        """Validates that user input is not empty and adheres to the specified constraints.
        Also validate, if the configured database and the configured tables are present and accessible using the configured user.

        Raises:
            ConfigurableFieldValueError: The database or the tables do not exist or aren't accessible, or a field contains an empty or wrong value
            ConfigurableFieldDependencyError: A inter-field dependency is not met
        """
        await super().validate_config()
        check_fetch_size(self.configuration["fetch_size"], default=DEFAULT_FETCH_SIZE)
        self._table_cursor_columns()
        await self._remote_validation()

    @retryable(
        retries=RETRIES,
        interval=RETRY_INTERVAL,
        strategy=RetryStrategy.EXPONENTIAL_BACKOFF,
    )
    async def _remote_validation(self):
        async with self.mysql_client() as client:
            async with client.connection.cursor() as cursor:
                await self._validate_database_accessible(cursor)
                await self._validate_tables_accessible(cursor)

    async def _validate_database_accessible(self, cursor):
        try:
            await cursor.execute(f"USE `{self.database}`;")
        except aiomysql.Error as e:
            msg = f"The database '{self.database}' is either not present or not accessible for the user '{self.configuration['user']}'."
            raise ConfigurableFieldValueError(msg) from e

    async def _validate_tables_accessible(self, cursor):
        non_accessible_tables = []
        tables_to_validate = await self.get_tables_to_fetch()

        for table in tables_to_validate:
            try:
                await cursor.execute(f"SELECT 1 FROM `{table}` LIMIT 1;")
            except aiomysql.Error:
                non_accessible_tables.append(table)

        if len(non_accessible_tables) > 0:
            msg = f"The tables '{format_list(non_accessible_tables)}' are either not present or not accessible for user '{self.configuration['user']}'."
            raise ConfigurableFieldValueError(msg)

    async def ping(self):
        async with self.mysql_client() as client:
            await client.ping()

    async def get_docs(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Reads every table, or every advanced rule query, as one stream.

        Yields:
            The document of every row, and checkpoints from which an interrupted sync continues.
        """
        self._full_sync_writes_ids()
        read_streams = set()
        tables_can_be_hidden = False
        async with self.mysql_client() as client:
            if filtering and filtering.has_advanced_rules():
                self._check_query_ids(
                    [
                        (
                            rule.get("tables", []),
                            await self._query_id_columns(client, rule),
                        )
                        for rule in filtering.get_advanced_rules()
                    ]
                )
                for rule in filtering.get_advanced_rules():
                    tables = rule.get("tables", [])
                    query = rule.get("query", "")
                    id_columns = rule.get("id_columns", [])
                    self._logger.debug(
                        f"Fetching rows from table '{format_list(tables)}' in database '{self.database}' with a custom query and given ID column '{id_columns}'."
                    )
                    stream = self._query_stream(rule)
                    read_streams.add(stream)
                    async for item in self._snapshot_query(
                        stream, self.fetch_documents(tables, query, id_columns)
                    ):
                        yield item  # noqa: ASYNC119

                    await self._sleeps.sleep(0)
            else:
                tables, tables_can_be_hidden = await self._tables(client)
                await self._check_table_ids(client, tables)
                for table in tables:
                    read_streams.add(self._table_stream(table))
                    async for item in self._snapshot_table(client, table):
                        yield item  # noqa: ASYNC119

            async for checkpoint in self._streams_not_read(
                client, read_streams, tables_can_be_hidden
            ):
                yield checkpoint  # noqa: ASYNC119

    async def get_docs_incrementally(self, sync_cursor, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Reads the rows of every table whose cursor column is above the last synced value.

        Yields:
            The document of every such row, and checkpoints from which the next incremental sync continues.
        """
        self._incremental_sync_keeps_ids(sync_cursor)
        if filtering and filtering.has_advanced_rules():
            self._logger.warning(
                "Incremental syncs do not run advanced sync rules. Changes are picked up by the next full sync."
            )
            return

        async with self.mysql_client() as client:
            tables, _ = await self._tables(client)
            await self._check_table_ids(client, tables)
            for table in tables:
                async for item in self._incremental_table(client, table):
                    yield item  # noqa: ASYNC119

    def _selected_tables(self):
        selected = self.selected_streams()
        if selected is None:
            return None
        return {
            name.removeprefix(TABLE_STREAM_PREFIX): stream
            for name, stream in selected.items()
            if name.startswith(TABLE_STREAM_PREFIX)
        }

    async def _tables(self, client):
        """The tables to read, and whether a table that is missing from them can still exist."""
        selected = self._selected_tables()
        if selected is None:
            tables = configured_tables(self.tables)
            if not is_wildcard(tables):
                return tables, False
            # INFORMATION_SCHEMA only lists the tables the user has a privilege on.
            return await client.get_all_table_names(), True

        if not selected:
            self._logger.warning(
                f"None of the selected streams is a table of database '{self.database}'"
            )
        readable = set(await client.get_all_table_names())
        for table in selected.keys() - readable:
            self._logger.warning(
                f"Skipping the selected table '{table}', it does not exist or user '{self.configuration['user']}' may not read it"
            )
        return [table for table in selected if table in readable], True

    async def discover(self):
        """Every table of the database the user may read and that has a primary key is a stream."""
        async with self.mysql_client() as client:
            return await self._table_streams(client, await client.get_all_table_names())

    def _id_prefix(self, tables):
        return "_".join(sorted(tables))

    def _id_names(self):
        return []

    def _doc_id(self, tables, row, key_names):
        if self._deconflicted_ids:
            tables = tables if isinstance(tables, list) else [tables]
            return self._deconflicted_id(tables, row, key_names)
        return generate_id(tables, row, key_names)

    def _id_columns(self, columns):
        return [column for column in columns if column.key_position is not None]

    async def _query_id_columns(self, client, rule):
        if rule.get("id_columns"):
            return len(rule["id_columns"])
        return sum(
            [
                len(await client.get_primary_key_column_names(table))
                for table in rule.get("tables", [])
            ]
        )

    async def _doc_factory(self, client, table, columns):
        id_columns = [
            column.name for column in columns if column.key_position is not None
        ]
        last_update_time = await client.get_last_update_time(table)

        def make_doc(column_names, values):
            return row2doc(
                row=values,
                column_names=column_names,
                primary_key_columns=id_columns,
                table=table,
                timestamp=last_update_time,
                make_id=self._doc_id,
            )

        return make_doc

    async def fetch_documents(self, tables, query, id_columns=None):
        """Runs the query of an advanced sync rule.

        Args:
            tables (str): Name of tables
            query (str): Custom query

        Yields:
            Dict: Document representing a row and its metadata
        """
        if not isinstance(tables, list):
            tables = [tables]

        async with self.mysql_client() as client:
            async for doc in self._yield_docs_custom_query(
                client, tables, query, id_columns
            ):
                yield self.serialize(doc=doc)  # noqa: ASYNC119

    async def _yield_docs_custom_query(self, client, tables, query, id_columns):
        primary_key_columns = [
            await client.get_primary_key_column_names(table) for table in tables
        ]
        primary_key_columns = sorted(
            [column for columns in primary_key_columns for column in columns]
        )

        if id_columns:
            primary_key_columns = id_columns

        if not primary_key_columns:
            raise QueryIdColumnsError.no_key(tables, query)

        last_update_times = list(
            filter(
                lambda update_time: update_time is not None,
                [await client.get_last_update_time(table) for table in tables],
            )
        )
        column_names = await client.get_column_names_for_query(query)

        missing = set(primary_key_columns) - set(column_names)
        if missing:
            raise QueryIdColumnsError.not_returned(tables, query, missing)

        async for row in client.yield_rows_for_query(query):
            yield row2doc(
                row=row,
                column_names=column_names,
                primary_key_columns=primary_key_columns,
                table=tables,
                timestamp=max(last_update_times) if len(last_update_times) else None,
                make_id=self._doc_id,
            )

    async def get_tables_to_fetch(self):
        tables = configured_tables(self.tables)

        async with self.mysql_client() as client:
            return await client.get_all_table_names() if is_wildcard(tables) else tables
