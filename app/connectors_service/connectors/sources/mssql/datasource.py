#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

from asyncpg.exceptions._base import InternalClientError
from connectors_sdk.utils import iso_utc
from sqlalchemy.exc import ProgrammingError

from connectors.sources.mssql.client import MSSQLClient
from connectors.sources.mssql.validator import MSSQLAdvancedRulesValidator
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_RETRY_COUNT,
    QueryIdColumnsError,
    Row,
    check_fetch_size,
    configured_tables,
    document_id_configuration,
    hash_id,
    is_wildcard,
    map_column_names,
)
from connectors.sources.shared.database.sql_source import (
    TABLE_STREAM_PREFIX,
    CheckpointedSqlSource,
    cursor_configuration,
)

# Connector will skip the below tables if it gets from the input
TABLES_TO_SKIP = {"msdb": ["sysutility_ucp_configuration_internal"]}


class MSSQLDataSource(CheckpointedSqlSource):
    """Microsoft SQL Server"""

    name = "Microsoft SQL Server"
    service_type = "mssql"
    advanced_rules_enabled = True
    incremental_sync_enabled = True
    checkpointing_enabled = True

    def __init__(self, configuration):
        """Setup connection to the Microsoft SQL database-server configured by user

        Args:
            configuration (DataSourceConfiguration): Instance of DataSourceConfiguration class.
        """
        super().__init__(configuration=configuration)
        self.database = self.configuration["database"]
        self.schema = self.configuration["schema"]
        self.mssql_client = MSSQLClient(
            host=self.configuration["host"],
            port=self.configuration["port"],
            user=self.configuration["username"],
            password=self.configuration["password"],
            database=self.configuration["database"],
            tables=self.configuration["tables"],
            schema=self.configuration["schema"],
            ssl_enabled=self.configuration["ssl_enabled"],
            ssl_ca=self.configuration["ssl_ca"],
            validate_host=self.configuration["validate_host"],
            retry_count=self.configuration["retry_count"],
            fetch_size=self.configuration["fetch_size"],
            logger_=self._logger,
        )

    def _set_internal_logger(self):
        self.mssql_client.set_logger(self._logger)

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
            "username": {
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
                "options": [],
                "order": 6,
                "tooltip": "This configurable field is ignored when Advanced Sync Rules are used.",
                "type": "list",
                "value": "*",
            },
            "fetch_size": {
                "default_value": DEFAULT_FETCH_SIZE,
                "display": "numeric",
                "label": "Rows fetched per request",
                "order": 7,
                "required": False,
                "type": "int",
                "ui_restrictions": ["advanced"],
                "validations": [{"type": "greater_than", "constraint": 0}],
            },
            "retry_count": {
                "default_value": DEFAULT_RETRY_COUNT,
                "display": "numeric",
                "label": "Retries per request",
                "order": 8,
                "required": False,
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            "schema": {
                "label": "Schema",
                "order": 9,
                "type": "str",
            },
            "ssl_enabled": {
                "display": "toggle",
                "label": "Enable SSL verification",
                "order": 10,
                "type": "bool",
                "value": False,
            },
            "ssl_ca": {
                "depends_on": [{"field": "ssl_enabled", "value": True}],
                "label": "SSL certificate",
                "order": 11,
                "type": "str",
            },
            "validate_host": {
                "display": "toggle",
                "label": "Validate host",
                "order": 12,
                "type": "bool",
                "value": False,
            },
            **cursor_configuration(order=13),
            **document_id_configuration(order=16),
        }

    async def validate_config(self):
        await super().validate_config()
        check_fetch_size(self.configuration["fetch_size"])
        self._table_cursor_columns()

    def advanced_rules_validators(self):
        return [MSSQLAdvancedRulesValidator(self)]

    async def close(self):
        self.mssql_client.close()

    async def ping(self):
        """Verify the connection with the database-server configured by user"""
        self._logger.debug("Validating the Connector Configuration...")
        try:
            await self.mssql_client.ping()
        except Exception as e:
            msg = f"Can't connect to Microsoft SQL on {self.mssql_client.host}"
            raise Exception(msg) from e

    def row2doc(self, row, doc_id, table, timestamp):
        row.update(
            {
                "_id": doc_id,
                "_timestamp": timestamp,
                "database": self.database,
                "table": table,
                "schema": self.schema,
            }
        )
        return row

    async def get_primary_key(self, tables):
        self._logger.debug(f"Extracting primary keys for tables: {tables}")
        primary_key_columns = []
        for table in tables:
            primary_key_columns.extend(
                await self.mssql_client.get_table_primary_key(table)
            )
        primary_key_columns = sorted(primary_key_columns)
        return map_column_names(
            column_names=primary_key_columns, schema=self.schema, tables=tables
        )

    async def _key_columns(self, tables):
        """The key columns by the names of the database, in the order `get_primary_key` has their field names."""
        columns = []
        for table in tables:
            columns.extend(await self.mssql_client.get_table_primary_key(table))
        return sorted(columns)

    async def yield_rows_for_query(self, primary_key_columns, tables, query):
        streamer = self.mssql_client.data_streamer(query=query)
        columns = await anext(streamer)
        column_names = map_column_names(
            column_names=columns, schema=self.schema, tables=tables
        )

        missing = set(primary_key_columns) - set(column_names)
        if missing:
            raise QueryIdColumnsError.not_returned(tables, query, missing)

        async for row in streamer:
            yield Row(column_names, columns, row)

    def _table_stream(self, table):
        return f"{TABLE_STREAM_PREFIX}{self.schema}.{table}"

    def _id_prefix(self, tables):
        return f"{self.database}_{self.schema}_{'_'.join(sorted(tables))}"

    def _id_columns(self, columns):
        key = [column for column in columns if column.key_position is not None]
        return sorted(key, key=lambda column: column.name)

    def _id_names(self):
        return [self.database, self.schema]

    def _doc_id(self, tables, row, key_names, key_columns=None):
        if self._deconflicted_ids:
            return self._deconflicted_id(tables, row, key_names, key_columns)
        return f"{self.database}_{self.schema}_{hash_id(list(tables), row, key_names)}"

    async def _doc_factory(self, client, table, columns):
        # Document ids have always been built from the key columns in alphabetical order.
        key_columns = sorted(
            column.name for column in columns if column.key_position is not None
        )
        keys = map_column_names(
            column_names=key_columns, schema=self.schema, tables=[table]
        )
        try:
            last_update_time = await client.get_table_last_update_time(table=table)
        except Exception:
            self._logger.warning(
                f'Unable to fetch last_updated_time for table "{table}"'
            )
            last_update_time = None

        def make_doc(column_names, values):
            names = map_column_names(
                column_names=column_names, schema=self.schema, tables=[table]
            )
            row = Row(names, column_names, values)
            return self.row2doc(
                row=row,
                doc_id=self._doc_id([table], row, keys, key_columns),
                table=table,
                timestamp=last_update_time or iso_utc(),
            )

        return make_doc

    async def fetch_documents_from_query(
        self, tables, query, id_columns, id_column_names=None
    ):
        """Fetches all the data from the given query and format them in Elasticsearch documents

        Args:
            table (str): Name of table
            query (str): Database Query

        Yields:
            Dict: Document to be indexed
        """
        self._logger.info(
            f"Fetching records for tables {tables} using the custom query: {query} and available id_columns: {id_columns}"
        )
        try:
            docs_generator = self._yield_docs_custom_query(
                tables=tables,
                query=query,
                id_columns=id_columns,
                id_column_names=id_column_names,
            )
            async for doc in docs_generator:
                yield doc
        except (InternalClientError, ProgrammingError) as exception:
            self._logger.warning(
                f"Something went wrong while fetching document for query {query} and tables {', '.join(tables)}. Error: {exception}"
            )
            raise

    async def _yield_docs_custom_query(
        self, tables, query, id_columns=None, id_column_names=None
    ):
        """`id_column_names` are the id columns of the rule as it has them, `id_columns` their field names."""
        primary_key_columns = await self.get_primary_key(tables=tables)
        key_columns = None
        if self._deconflicted_ids:
            key_columns = await self._key_columns(tables)

        if id_columns:
            primary_key_columns, key_columns = id_columns, id_column_names

        if not primary_key_columns:
            raise QueryIdColumnsError.no_key(tables, query)

        last_update_times = list(
            filter(
                lambda update_time: update_time is not None,
                [
                    await self.mssql_client.get_table_last_update_time(table)
                    for table in tables
                ],
            )
        )

        last_update_times = [
            time_value for time_value in last_update_times if time_value is not None
        ]

        last_update_time = (
            max(last_update_times) if len(last_update_times) else iso_utc()
        )

        async for row in self.yield_rows_for_query(
            primary_key_columns=primary_key_columns,
            tables=tables,
            query=query,
        ):
            yield self.serialize(
                doc=self.row2doc(
                    row=row,
                    doc_id=self._doc_id(tables, row, primary_key_columns, key_columns),
                    table=tables,
                    timestamp=last_update_time,
                )
            )

    async def _tables_to_fetch(self):
        async for table in self.mssql_client.get_tables_to_fetch():
            if table in TABLES_TO_SKIP.get(self.database, []):
                self._logger.debug(f"Skip table: {table} in database: {self.database}")
                continue
            yield table

    async def _tables(self):
        tables = [table async for table in self._tables_to_fetch()]
        await self._check_table_ids(self.mssql_client, tables)
        return tables

    async def get_docs(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Reads every table, or every advanced rule query, as one stream.

        Args:
            filtering (Filtering): Object of class Filtering

        Yields:
            The document of every row, and checkpoints from which an interrupted sync continues.
        """
        self._logger.info("Successfully connected to Microsoft SQL")
        self._full_sync_writes_ids()
        read_streams = set()
        tables_can_be_hidden = False
        if filtering and filtering.has_advanced_rules():
            advanced_rules = filtering.get_advanced_rules()
            self._logger.info(
                f"Fetching records from the database using advanced sync rules: {advanced_rules}"
            )
            self._check_query_ids(
                [
                    (
                        rule.get("tables"),
                        len(
                            rule.get("id_columns")
                            or await self.get_primary_key(tables=rule.get("tables"))
                        ),
                    )
                    for rule in advanced_rules
                ]
            )
            for rule in advanced_rules:
                query = rule.get("query")
                tables = rule.get("tables")
                id_columns = rule.get("id_columns", [])

                if id_columns:
                    id_columns = map_column_names(
                        column_names=id_columns, schema=self.schema, tables=tables
                    )

                stream = self._query_stream(rule)
                read_streams.add(stream)
                async for item in self._snapshot_query(
                    stream,
                    self.fetch_documents_from_query(
                        tables=tables,
                        query=query,
                        id_columns=id_columns,
                        id_column_names=rule.get("id_columns"),
                    ),
                ):
                    yield item
        else:
            # The catalog only lists the tables the user has a privilege on.
            tables_can_be_hidden = is_wildcard(
                configured_tables(self.mssql_client.tables)
            )
            for table in await self._tables():
                read_streams.add(self._table_stream(table))
                async for item in self._snapshot_table(self.mssql_client, table):
                    yield item
            if not read_streams:
                self._logger.warning(
                    f"Fetched 0 tables for schema: {self.schema} and database: {self.database}"
                )

        async for checkpoint in self._streams_not_read(
            self.mssql_client, read_streams, tables_can_be_hidden
        ):
            yield checkpoint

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

        for table in await self._tables():
            async for item in self._incremental_table(self.mssql_client, table):
                yield item
