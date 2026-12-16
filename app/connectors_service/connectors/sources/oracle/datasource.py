#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

from connectors_sdk.utils import iso_utc

from connectors.sources.oracle.client import OracleClient
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_RETRY_COUNT,
    Row,
    check_fetch_size,
    map_column_names,
)
from connectors.sources.shared.database.sql_source import (
    CheckpointedSqlSource,
    cursor_configuration,
    document_id_configuration,
    primary_key,
)

DEFAULT_PROTOCOL = "TCP"
DEFAULT_ORACLE_HOME = ""
SID = "sid"
SERVICE_NAME = "service_name"


class OracleDataSource(CheckpointedSqlSource):
    """Oracle Database"""

    name = "Oracle Database"
    service_type = "oracle"
    incremental_sync_enabled = True
    checkpointing_enabled = True
    _id_suffix = "_"

    def __init__(self, configuration):
        """Setup connection to the Oracle database-server configured by user

        Args:
            configuration (DataSourceConfiguration): Instance of DataSourceConfiguration class.
        """
        super().__init__(configuration=configuration)
        self.database = (
            self.configuration["sid"]
            if self.configuration["connection_source"] == SID
            else self.configuration["service_name"]
        )
        self.oracle_client = OracleClient(
            host=self.configuration["host"],
            port=self.configuration["port"],
            user=self.configuration["username"],
            password=self.configuration["password"],
            connection_source=self.configuration["connection_source"],
            sid=self.configuration["sid"],
            service_name=self.configuration["service_name"],
            tables=self.configuration["tables"],
            protocol=self.configuration["oracle_protocol"],
            oracle_home=self.configuration["oracle_home"],
            wallet_config=self.configuration["wallet_configuration_path"],
            retry_count=self.configuration["retry_count"],
            fetch_size=self.configuration["fetch_size"],
            logger_=self._logger,
        )

    def _set_internal_logger(self):
        self.oracle_client.set_logger(self._logger)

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
            "connection_source": {
                "display": "dropdown",
                "label": "Connection Source",
                "options": [
                    {"label": "SID", "value": SID},
                    {"label": "Service Name", "value": SERVICE_NAME},
                ],
                "order": 5,
                "type": "str",
                "value": SID,
                "tooltip": "Select 'Service Name' option if connecting to a pluggable database",
            },
            "sid": {
                "depends_on": [{"field": "connection_source", "value": SID}],
                "label": "SID",
                "order": 6,
                "type": "str",
            },
            "service_name": {
                "depends_on": [{"field": "connection_source", "value": SERVICE_NAME}],
                "label": "Service Name",
                "order": 7,
                "type": "str",
            },
            "tables": {
                "display": "textarea",
                "label": "Comma-separated list of tables",
                "options": [],
                "order": 8,
                "type": "list",
                "value": "*",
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
                "default_value": DEFAULT_RETRY_COUNT,
                "display": "numeric",
                "label": "Retries per request",
                "order": 10,
                "required": False,
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            "oracle_protocol": {
                "default_value": DEFAULT_PROTOCOL,
                "display": "dropdown",
                "label": "Oracle connection protocol",
                "options": [
                    {"label": "TCP", "value": "TCP"},
                    {"label": "TCPS", "value": "TCPS"},
                ],
                "order": 11,
                "type": "str",
                "value": DEFAULT_PROTOCOL,
                "ui_restrictions": ["advanced"],
            },
            "oracle_home": {
                "default_value": DEFAULT_ORACLE_HOME,
                "label": "Path to Oracle Home",
                "order": 12,
                "required": False,
                "type": "str",
                "value": DEFAULT_ORACLE_HOME,
                "ui_restrictions": ["advanced"],
            },
            "wallet_configuration_path": {
                "default_value": "",
                "label": "Path to SSL Wallet configuration files",
                "order": 13,
                "required": False,
                "type": "str",
                "ui_restrictions": ["advanced"],
            },
            **cursor_configuration(order=14),
            **document_id_configuration(order=17),
        }

    async def validate_config(self):
        await super().validate_config()
        check_fetch_size(self.configuration["fetch_size"])
        self._table_cursor_columns()

    async def close(self):
        self.oracle_client.close()

    async def ping(self):
        """Verify the connection with the database-server configured by user"""
        self._logger.debug("Validating that the Connector can connect to Oracle...")
        try:
            await self.oracle_client.ping()
            self._logger.debug("Successfully connected to Oracle")
        except Exception as e:
            msg = f"Can't connect to Oracle on {self.oracle_client.host}"
            raise Exception(msg) from e

    def _id_prefix(self, tables):
        return f"{self.database}_{'_'.join(sorted(tables))}"

    def _id_names(self):
        return [self.database]

    def _doc_id(self, table, row, key_names, key_columns=None):
        if self._deconflicted_ids:
            return self._deconflicted_id([table], row, key_names, key_columns)
        keys_value = "".join(
            f"{value}_" for key in key_names if (value := row.get(key)) is not None
        )
        return f"{self.database}_{table}_{keys_value}"

    async def _tables(self):
        tables = [table async for table in self.oracle_client.get_tables_to_fetch()]
        await self._check_table_ids(self.oracle_client, tables)
        return tables

    async def _doc_factory(self, client, table, columns):
        key_columns = [column.name for column in primary_key(columns)]
        keys = map_column_names(column_names=key_columns, tables=[table])
        try:
            last_update_time = await client.get_table_last_update_time(table=table)
        except Exception as e:
            self._logger.warning(
                f"Unable to fetch last updated time for table '{table}'; error: {e}"
            )
            last_update_time = None

        def make_doc(column_names, values):
            names = map_column_names(column_names=column_names, tables=[table])
            row = Row(names, column_names, values)
            row.update(
                {
                    "_id": self._doc_id(table, row, keys, key_columns),
                    "_timestamp": last_update_time or iso_utc(),
                    "Database": self.database,
                    "Table": table,
                }
            )
            return row

        return make_doc

    async def get_docs(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Reads every table as one stream.

        Yields:
            The document of every row, and checkpoints from which an interrupted sync continues.
        """
        self._full_sync_writes_ids()
        read_streams = set()
        for table in await self._tables():
            read_streams.add(self._table_stream(table))
            async for item in self._snapshot_table(self.oracle_client, table):
                yield item
        if not read_streams:
            self._logger.warning(f"Fetched 0 tables for the database '{self.database}'")

        async for checkpoint in self._streams_not_read(
            self.oracle_client, read_streams, tables_can_be_hidden=False
        ):
            yield checkpoint

    async def get_docs_incrementally(self, sync_cursor, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Reads the rows of every table whose cursor column is above the last synced value.

        Yields:
            The document of every such row, and checkpoints from which the next incremental sync continues.
        """
        self._incremental_sync_keeps_ids(sync_cursor)
        for table in await self._tables():
            async for item in self._incremental_table(self.oracle_client, table):
                yield item
