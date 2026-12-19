#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

import asyncio
import time
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone

from asyncpg.exceptions._base import InternalClientError
from connectors_sdk.catalog import SYNC_MODE_STREAMING, Catalog
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    StreamingResyncRequired,
    StreamPosition,
)
from connectors_sdk.utils import iso_utc
from sqlalchemy.exc import ProgrammingError

from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.sources.mssql.cdc import (
    CDC_STATE_KEY,
    OPERATION_DELETE,
    OPERATION_UPDATE_OLD,
    CdcSetupError,
    ChangeRow,
    InvalidCdcPositionError,
    Position,
    decrement_lsn,
    instance_to_read,
    lsn_text,
    table_instances,
)
from connectors.sources.mssql.client import MSSQLClient
from connectors.sources.mssql.validator import MSSQLAdvancedRulesValidator
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_RETRY_COUNT,
    QueryIdColumnsError,
    Row,
    check_fetch_size,
    configured_tables,
    hash_id,
    is_wildcard,
    map_column_names,
)
from connectors.sources.shared.database.sql_source import (
    TABLE_STREAM_PREFIX,
    CheckpointedSqlSource,
    TableNotReadableError,
    cursor_configuration,
    document_id_configuration,
    primary_key,
)

# Connector will skip the below tables if it gets from the input
TABLES_TO_SKIP = {"msdb": ["sysutility_ucp_configuration_internal"]}

DEFAULT_CDC_POLL_INTERVAL = 2
CDC_PAGE_ROWS = 1000
# A streaming sync yields a checkpoint for every table this often, whatever the poll interval, so it can be stopped.
CDC_IDLE_CHECKPOINT_SECONDS = 2
CAPTURE_JOB_CHECK_SECONDS = 60
# The capture job scans the log every 5 seconds by default.
CAPTURE_JOB_STALE_SECONDS = 300
# A capture job that found nothing to capture longer ago than this may have changes it did not capture yet.
CAPTURE_SCAN_FRESH_SECONDS = 20
CDC_SUMMARY_SECONDS = 60


class StreamNotSelectedError(Exception):
    pass


@dataclass
class StreamedTable:
    """A table of a streaming sync and how far its changes were read."""

    name: str
    stream: str
    position: Position
    # What the checkpoint of the stream holds besides the position, incremental syncs continue from it.
    state: dict
    committed_at: str | None = None
    # The clock of the server when the table last had nothing left to read in its change table.
    caught_up_at: datetime | None = None
    # The capture instance and source table version `columns` and `make_doc` were made for.
    prepared: tuple | None = None
    columns: list | None = None
    make_doc: object = None
    # The capture instance and LSN range of a read whose position is not saved yet.
    read: tuple | None = None


class MSSQLDataSource(CheckpointedSqlSource):
    """Microsoft SQL Server"""

    name = "Microsoft SQL Server"
    service_type = "mssql"
    advanced_rules_enabled = True
    incremental_sync_enabled = True
    checkpointing_enabled = True
    streaming_sync_enabled = True
    position_safe_fields = (
        "password",
        "fetch_size",
        "retry_count",
        "cdc_poll_interval",
    )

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
        self._capture_instances = {}
        self._streamed = []
        # Whether every streamed table was at the last captured LSN when the server was last asked for it.
        self._caught_up = False
        self._sees_capture_job = False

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
            "cdc_poll_interval": {
                "default_value": DEFAULT_CDC_POLL_INTERVAL,
                "display": "numeric",
                "label": "Change data capture poll interval",
                "order": 16,
                "required": False,
                "tooltip": "Seconds between two reads of the change tables by a streaming sync. The capture job of SQL Server writes them every 5 seconds by default.",
                "type": "int",
                "ui_restrictions": ["advanced"],
                "validations": [{"type": "greater_than", "constraint": 0}],
            },
            **document_id_configuration(order=17),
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
        return map_column_names(
            column_names=await self._key_columns(tables),
            schema=self.schema,
            tables=tables,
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
        try:
            last_update_time = await client.get_table_last_update_time(table=table)
        except Exception:
            self._logger.warning(
                f'Unable to fetch last_updated_time for table "{table}"'
            )
            last_update_time = None

        return self._row_doc_factory(table, columns, last_update_time)

    def _row_doc_factory(self, table, columns, last_update_time=None):
        # Document ids have always been built from the key columns in alphabetical order.
        key_columns = sorted(
            column.name for column in columns if column.key_position is not None
        )
        keys = map_column_names(
            column_names=key_columns, schema=self.schema, tables=[table]
        )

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
            tables, tables_can_be_hidden = await self._tables()
            await self._check_table_ids(self.mssql_client, tables)
            capture_instances = await self._readable_capture_instances()
            continues, lsn = self._continued_cdc_lsn()
            if not continues and capture_instances:
                lsn, _, _ = await self.mssql_client.cdc_max_lsn()
            for table in tables:
                read_streams.add(self._table_stream(table))
                async for item in self._snapshot_table_with_position(
                    table, table_instances(capture_instances, table), lsn, continues
                ):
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

        tables, _ = await self._tables()
        await self._check_table_ids(self.mssql_client, tables)
        for table in tables:
            checkpoint = self.checkpoint(self._table_stream(table))
            state = (checkpoint.state if checkpoint is not None else None) or {}
            async for item in self._incremental_table(self.mssql_client, table):
                yield self._with_cdc_position(item, state.get(CDC_STATE_KEY))

    def _selected_tables(self):
        selected = self.selected_streams()
        if selected is None:
            return None
        prefix = f"{TABLE_STREAM_PREFIX}{self.schema}."
        return {
            name.removeprefix(prefix): stream
            for name, stream in selected.items()
            if name.startswith(prefix)
        }

    async def _tables(self):
        """The tables to read, and whether a table that is missing from them can still exist."""
        selected = self._selected_tables()
        if selected is None:
            tables = [table async for table in self._tables_to_fetch()]
            # The catalog only lists the tables the user has a privilege on.
            return tables, is_wildcard(configured_tables(self.mssql_client.tables))

        if not selected:
            self._logger.warning(
                f"None of the selected streams is a table of schema '{self.schema}'"
            )
        readable = set(await self.mssql_client.get_all_table_names())
        for table in selected.keys() - readable:
            self._logger.warning(
                f"Skipping the selected table '{table}', it does not exist or user '{self.mssql_client.user}' may not read it"
            )
        return [table for table in selected if table in readable], True

    async def discover(self):
        """Every table of the schema the user may read and that has a primary key is a stream.

        A table with a capture instance the user may read can be streamed.
        """
        tables = [
            table
            for table in await self.mssql_client.get_all_table_names()
            if table not in TABLES_TO_SKIP.get(self.database, [])
        ]
        catalog = await self._table_streams(self.mssql_client, tables)
        captured = {
            self._table_stream(table)
            for table in await self._readable_capture_instances()
        }
        return Catalog(
            [
                replace(
                    stream,
                    supported_sync_modes=[
                        *stream.supported_sync_modes,
                        SYNC_MODE_STREAMING,
                    ],
                )
                if stream.name in captured
                else stream
                for stream in catalog.streams
            ]
        )

    async def _readable_capture_instances(self):
        """The capture instances by table, none when the database has no change data capture or the user may not read the change tables."""
        enabled, readable, _ = await self.mssql_client.cdc_access()
        if not enabled or not readable:
            return {}
        return await self.mssql_client.capture_instances()

    def _with_cdc_position(self, item, position):
        if (
            position is None
            or not isinstance(item, Checkpoint)
            or not isinstance(item.state, dict)
        ):
            return item
        return Checkpoint(
            item.stream, {**item.state, CDC_STATE_KEY: position}, item.complete
        )

    def _continued_cdc_lsn(self):
        """Whether this full sync continues an interrupted one, and the LSN that one stored as the position of its tables.

        The interrupted sync wrote documents for rows it has no checkpoint for. Only the position it took covers what happened to those rows since.
        """
        positions = [
            checkpoint.state.get(CDC_STATE_KEY)
            for checkpoint in self._checkpoints.values()
            if isinstance(checkpoint.state, dict)
        ]
        lsns = []
        for position in positions:
            try:
                lsns.append(Position.from_state(position).lsn)
            except InvalidCdcPositionError:
                continue
        return bool(self._checkpoints), min(lsns, default=None)

    async def _snapshot_table_with_position(
        self, table, capture_instances, lsn, continues
    ):
        """Reads a table and stores the change data capture position of the full sync with its checkpoints.

        Args:
            capture_instances: The capture instances of the table.
            lsn: The last captured LSN from before the first row of the first table, `None` if there is none.
            continues: Whether this sync continues an interrupted one, which took `lsn`.
        """
        checkpoint = self.checkpoint(self._table_stream(table))
        if checkpoint is not None:
            # The rows the interrupted sync read are only covered by the position it took.
            position = (checkpoint.state or {}).get(CDC_STATE_KEY)
        elif lsn is not None and (continues or not capture_instances):
            position = Position(lsn).to_state()
        elif capture_instances and not continues:
            position = self._cdc_start_position(lsn, capture_instances)
        else:
            position = None

        async for item in self._snapshot_table(self.mssql_client, table):
            yield self._with_cdc_position(item, position)

    def _cdc_start_position(self, lsn, capture_instances):
        """The position that has every change after it in a change table, and every change up to it committed."""
        before_instance = decrement_lsn(
            min(instance.start_lsn for instance in capture_instances)
        )
        # Until the capture job has caught up with a new capture instance, the last captured LSN is below the start of the instance.
        return Position(max(lsn or before_instance, before_instance)).to_state()

    async def get_docs_streaming(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Applies the changes of the change tables of every streamed table, until it is cancelled.

        Yields:
            Index and delete operations in the order the changes were made, and the position of every table after each read of the change tables.
        """
        if filtering is not None and filtering.has_advanced_rules():
            msg = "Streaming sync does not support advanced sync rules."
            raise NotImplementedError(msg)

        client = self.mssql_client
        await self._check_table_ids(self.mssql_client, (await self._tables())[0])
        tables = self._streamed = await self._streamed_tables()
        self._streaming_sync_keeps_ids({table.stream: table.state for table in tables})
        self._logger.info(
            f"Streaming the changes of {len(tables)} tables of schema '{self.schema}' from their change tables"
        )
        for table in tables:
            self._instance_to_read(table)
            if table.position.row is not None:
                self._logger.info(
                    f"Continuing table '{table.name}' inside the transaction with commit LSN {lsn_text(table.position.lsn)}, after command {table.position.row.command_id}"
                )

        poll_interval = self.configuration["cdc_poll_interval"]
        pause = min(poll_interval, CDC_IDLE_CHECKPOINT_SECONDS)
        since_poll = poll_interval
        next_capture_job_check = time.monotonic()
        next_summary = time.monotonic() + CDC_SUMMARY_SECONDS
        changes, lag = 0, None
        while True:
            captured = None
            if since_poll >= poll_interval:
                since_poll = 0
                lsn, committed_at, seconds_ago = await client.cdc_max_lsn()
                if lsn is not None and committed_at and seconds_ago is not None:
                    complete_at, drained = await self._captured_until(
                        committed_at.replace(tzinfo=timezone.utc), seconds_ago
                    )
                    captured = (lsn, complete_at, drained)
                if lsn is not None and any(
                    table.position.next_lsn <= lsn for table in tables
                ):
                    await self._reload_capture_instances()
                    self._caught_up = False
                    read = 0
                    for table in tables:
                        async for item in self._table_changes(table, lsn):
                            read += not isinstance(item, StreamPosition)
                            yield item
                    await self._save_read_positions(tables, lsn, committed_at)
                    if read:
                        lag = seconds_ago
                        self._logger.debug(
                            f"Read {read} changes up to LSN {lsn_text(lsn)}, which was committed {lag} seconds ago"
                        )
                    changes += read

                if time.monotonic() >= next_capture_job_check:
                    next_capture_job_check = (
                        time.monotonic() + CAPTURE_JOB_CHECK_SECONDS
                    )
                    await self._check_capture_job()
                if time.monotonic() >= next_summary:
                    next_summary = time.monotonic() + CDC_SUMMARY_SECONDS
                    if changes:
                        self._logger.info(
                            f"Read {changes} changes of {len(tables)} tables in the last {CDC_SUMMARY_SECONDS} seconds, "
                            f"the newest was committed {lag} seconds before it was read"
                        )
                    changes = 0

            for table in tables:
                # A table that is at the last captured LSN has nothing left to read in its change table.
                if (
                    captured is not None
                    and table.position.row is None
                    and table.position.next_lsn > captured[0]
                ):
                    table.caught_up_at = captured[1]
            if captured is not None:
                self._caught_up = captured[2] and all(
                    table.caught_up_at == captured[1] for table in tables
                )
            yield self._cdc_position()
            await asyncio.sleep(pause)
            since_poll += pause

    async def _captured_until(self, committed_at, seconds_ago):
        """Until when every committed change is in the change tables, and whether that is now.

        Args:
            committed_at: The commit time of the last captured transaction.
            seconds_ago: How long ago that was on the clock of the server.
        """
        server_time = committed_at + timedelta(seconds=seconds_ago)
        if not self._sees_capture_job:
            return server_time, True
        scanned, found_nothing = await self.mssql_client.capture_scans()
        if found_nothing is None:
            return committed_at, False
        complete_at = max(server_time - timedelta(seconds=found_nothing), committed_at)
        # A scan that captured transactions does not say that the log has no more of them.
        drained = (
            found_nothing <= scanned and found_nothing <= CAPTURE_SCAN_FRESH_SECONDS
        )
        return complete_at, drained

    async def _streamed_tables(self):
        """The tables a streaming sync reads, which all need a capture instance and a position."""
        client = self.mssql_client
        enabled, readable, self._sees_capture_job = await client.cdc_access()
        if not enabled:
            msg = (
                f"Change data capture is not enabled for database '{self.database}'. "
                "Enable it with: EXEC sys.sp_cdc_enable_db"
            )
            raise CdcSetupError(msg)
        if not readable:
            msg = (
                f"User '{client.user}' may not read the change tables of database '{self.database}'. "
                f"Allow it with: GRANT SELECT ON SCHEMA::cdc TO {client.queries.quote(client.user)}"
            )
            raise CdcSetupError(msg)
        if not self._sees_capture_job:
            self._logger.info(
                f"User '{client.user}' has no VIEW DATABASE STATE permission, so a stopped capture job is not reported"
            )
        self._capture_instances = await client.capture_instances()

        selected = self._selected_tables()
        if selected is None:
            names = [table async for table in self._tables_to_fetch()]
        else:
            names = [
                table
                for table, stream in selected.items()
                if stream.sync_mode == SYNC_MODE_STREAMING
            ]
            if not names:
                msg = f"No table of schema '{self.schema}' is selected with the sync mode 'streaming'."
                raise StreamNotSelectedError(msg)

        streamed, not_captured = [], []
        for name in names:
            columns = await self._readable_columns(client, name)
            if not primary_key(columns):
                if selected is not None:
                    msg = f"Table '{name}' is selected for streaming but has no primary key."
                    raise CdcSetupError(msg)
                self._logger.info(
                    f"Not streaming table '{name}' since no primary key is associated with it"
                )
            elif not table_instances(self._capture_instances, name):
                not_captured.append(name)
            else:
                streamed.append(name)

        if not_captured:
            commands = " ".join(
                f"EXEC sys.sp_cdc_enable_table @source_schema = {client.queries.text(self.schema)}, "
                f"@source_name = {client.queries.text(name)}, @role_name = NULL;"
                for name in not_captured
            )
            only_selected = (
                ""
                if selected is not None
                else " Without selected streams a streaming sync streams every table the connector syncs. To stream some of them, select those streams with the sync mode 'streaming'."
            )
            msg = (
                f"Change data capture is not enabled for {', '.join(repr(name) for name in not_captured)} in schema '{self.schema}'. "
                f"Enable it and run a full sync: {commands}{only_selected}"
            )
            raise CdcSetupError(msg)
        if not streamed:
            msg = f"Schema '{self.schema}' has no table with a primary key to stream."
            raise CdcSetupError(msg)
        return [self._streamed_table(name) for name in streamed]

    def _streamed_table(self, name):
        stream = self._table_stream(name)
        checkpoint = self.checkpoint(stream)
        state = dict((checkpoint.state if checkpoint is not None else None) or {})
        position = state.pop(CDC_STATE_KEY, None)
        if position is not None:
            # A change table is read on its own, so the position of the sync is the place in each of them.
            position = (self.streaming_position() or {}).get(stream, position)
        if position is None:
            raise StreamingResyncRequired(
                stream,
                "no full sync stored a change data capture position for the table",
            )
        try:
            position = Position.from_state(position)
        except InvalidCdcPositionError as e:
            raise StreamingResyncRequired(stream, str(e).rstrip(".")) from e
        return StreamedTable(name, stream, position, state)

    def _cdc_position(self):
        positions = {}
        for table in self._streamed:
            positions[table.stream] = table.position.to_state()
            if table.committed_at is not None:
                positions[table.stream]["committed_at"] = table.committed_at
        caught_up = [
            table.caught_up_at
            for table in self._streamed
            if table.caught_up_at is not None
        ]
        return StreamPosition(
            positions,
            # The table that is furthest behind decides how far the sync has read.
            source_time=min(caught_up)
            if len(caught_up) == len(self._streamed)
            else None,
            caught_up=self._caught_up,
        )

    async def _reload_capture_instances(self):
        """Loads the capture instances again and fails when a streamed table that still has one can't be read anymore."""
        client = self.mssql_client
        instances = await client.capture_instances()
        for table in self._streamed:
            if table_instances(instances, table.name):
                continue
            for known in table_instances(self._capture_instances, table.name):
                # Dropping the table or disabling change data capture removes the capture instance, losing SELECT on the table only hides it from the user.
                if await client.capture_instance_start_lsn(known.name) is not None:
                    msg = (
                        f"User '{client.user}' may not read table '{table.name}', which is streamed. Its capture instance '{known.name}' still exists. "
                        f"Grant it SELECT on the table, streaming then continues from its position: GRANT SELECT ON {client.queries.quote(self.schema)}.{client.queries.quote(table.name)} TO {client.queries.quote(client.user)}"
                    )
                    raise TableNotReadableError(msg)
        self._capture_instances = instances

    def _instance_to_read(self, table):
        instances = table_instances(self._capture_instances, table.name)
        if not instances:
            raise StreamingResyncRequired(
                table.stream,
                "change data capture is not enabled for the table anymore, so changes were not captured",
            )
        instance, limit = instance_to_read(instances, table.position)
        if instance is None:
            oldest = min(instance.start_lsn for instance in instances)
            raise StreamingResyncRequired(
                table.stream,
                f"the changes after LSN {lsn_text(table.position.lsn)} are not in the change table anymore, it starts at LSN {lsn_text(oldest)}. "
                "The cleanup job removed them or the capture instance was created later",
            )
        return instance, limit

    async def _table_changes(self, table, to_lsn):
        """Yields the operations for the changes of a table after its position, up to the commit LSN `to_lsn`."""
        table.read = None
        instance, limit = self._instance_to_read(table)
        if limit is not None:
            to_lsn = min(to_lsn, limit)
        from_lsn = table.position.next_lsn
        if from_lsn > to_lsn:
            return

        await self._prepare(table, instance)
        try:
            async for item in self._instance_changes(table, instance, to_lsn):
                yield item
        except ProgrammingError:
            # The change table is gone when its capture instance was dropped.
            await self._reload_capture_instances()
            if instance.name in {
                existing.name
                for existing in table_instances(self._capture_instances, table.name)
            }:
                raise
            self._logger.warning(
                f"Capture instance '{instance.name}' of table '{table.name}' was dropped while it was read"
            )
            return
        table.read = (instance, from_lsn, to_lsn)

    async def _instance_changes(self, table, instance, to_lsn):
        from_lsn = table.position.next_lsn
        old_id = None
        async for rows in self.mssql_client.cdc_change_pages(
            instance.name, table.columns, table.position, to_lsn, CDC_PAGE_ROWS
        ):
            for _, _, _, operation, *values in rows:
                doc = table.make_doc(values)
                if operation == OPERATION_UPDATE_OLD:
                    old_id = doc["_id"]
                    continue
                if operation == OPERATION_DELETE:
                    yield self._delete_operation(table, doc["_id"])
                else:
                    # An update that changed the primary key in place leaves the document of the old key behind.
                    if old_id is not None and old_id != doc["_id"]:
                        yield self._delete_operation(table, old_id)
                    yield doc, None, OP_INDEX
                old_id = None

            lsn, command_id, seqval, operation = rows[-1][:4]
            row = ChangeRow(int(command_id), seqval, int(operation))
            if len(rows) == CDC_PAGE_ROWS and row.operation != OPERATION_UPDATE_OLD:
                self._fail_if_cleaned(
                    table,
                    await self.mssql_client.capture_instance_start_lsn(instance.name),
                    from_lsn,
                )
                table.position = Position(lsn, row)
                table.committed_at = None
                yield self._cdc_position()

    def _delete_operation(self, table, doc_id):
        return {"_id": doc_id, STREAM_FIELD: table.stream}, None, OP_DELETE

    def _fail_if_cleaned(self, table, start_lsn, from_lsn):
        # The cleanup job moves the start of a change table up before it deletes rows.
        if start_lsn is not None and start_lsn > from_lsn:
            raise StreamingResyncRequired(
                table.stream,
                f"the cleanup job removed changes after LSN {lsn_text(table.position.lsn)} before they were read",
            )

    async def _save_read_positions(self, tables, lsn, committed_at):
        """Moves every table to the end of what was read of it, unless the cleanup job ran into the range meanwhile."""
        await self._reload_capture_instances()
        for table in tables:
            if table.read is None:
                continue
            instance, from_lsn, to_lsn = table.read
            start_lsn = next(
                (
                    existing.start_lsn
                    for existing in table_instances(self._capture_instances, table.name)
                    if existing.name == instance.name
                ),
                None,
            )
            self._fail_if_cleaned(table, start_lsn, from_lsn)
            table.position = Position(to_lsn)
            table.committed_at = (
                f"{committed_at.isoformat()}Z"
                if to_lsn == lsn and committed_at is not None
                else None
            )
            table.read = None

    async def _prepare(self, table, instance):
        """Works out which columns to read from a capture instance and how a row of them becomes a document."""
        version = (instance.name, instance.table_modified)
        if table.prepared == version:
            return

        client = self.mssql_client
        columns = await client.table_columns(table.name)
        key = primary_key(columns)
        if not key:
            msg = f"Table '{table.name}' can't be streamed, it does not exist anymore or has no primary key."
            raise CdcSetupError(msg)

        captured = set(await client.captured_columns(instance.name))
        names = [column.name for column in columns]
        not_captured = [name for name in names if name not in captured]
        if not captured.issuperset(column.name for column in key):
            msg = (
                f"Capture instance '{instance.name}' of table '{table.name}' does not capture the primary key. "
                "Create a capture instance that captures every column."
            )
            raise CdcSetupError(msg)
        if not_captured:
            self._logger.warning(
                f"Capture instance '{instance.name}' of table '{table.name}' does not capture {', '.join(repr(name) for name in not_captured)}: "
                "columns that were added after it was created, are computed or were left out. A streaming sync indexes them as null in changed rows. "
                "For added columns, create a second capture instance with sys.sp_cdc_enable_table and a new @capture_instance name, the stream switches to it, "
                "then drop the old one with sys.sp_cdc_disable_table and run a full sync."
            )

        if table.prepared is not None and table.prepared[0] != instance.name:
            self._logger.info(
                f"Table '{table.name}' is now read from capture instance '{instance.name}'"
            )
        table.columns = [name for name in names if name in captured]
        positions = {name: index for index, name in enumerate(table.columns)}
        make_row_doc = self._row_doc_factory(table.name, columns)

        def make_doc(values):
            doc = self.serialize(
                doc=make_row_doc(
                    names,
                    [
                        values[positions[name]] if name in positions else None
                        for name in names
                    ],
                )
            )
            doc[STREAM_FIELD] = table.stream
            return doc

        table.make_doc = make_doc
        table.prepared = version

    async def _check_capture_job(self):
        if not self._sees_capture_job:
            return
        seconds = await self.mssql_client.seconds_since_capture_scan()
        if seconds is None or seconds > CAPTURE_JOB_STALE_SECONDS:
            since = (
                "since the server started"
                if seconds is None
                else f"for {seconds} seconds"
            )
            self._logger.warning(
                f"The capture job of database '{self.database}' has not scanned the transaction log {since}, so changes are not captured. "
                "Check that SQL Server Agent is running and start the job with: EXEC sys.sp_cdc_start_job"
            )
