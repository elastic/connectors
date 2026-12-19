#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import aiomysql
from connectors_sdk.catalog import SYNC_MODE_STREAMING, Catalog
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    ConfigurableFieldValueError,
    StreamingResyncRequired,
    StreamPosition,
)
from connectors_sdk.utils import iso_utc

from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.sources.mysql.binlog import (
    MAX_TRANSACTION_ROWS,
    BinlogReader,
    BinlogResyncRequired,
    Commit,
    RowChanges,
)
from connectors.sources.mysql.client import MySQLClient, generate_id, row2doc
from connectors.sources.mysql.common import (
    DEFAULT_FETCH_SIZE,
    RETRIES,
    RETRY_INTERVAL,
    format_list,
)
from connectors.sources.mysql.streaming import (
    BINLOG_STATE,
    SERVER_VARIABLES,
    BinlogConfigurationError,
    check_privileges,
    check_server,
    current_position,
    start_position,
    streaming_problems,
    uncommitted_transactions,
)
from connectors.sources.mysql.validator import MySQLAdvancedRulesValidator
from connectors.sources.shared.database.generic_database import (
    QueryIdColumnsError,
    check_fetch_size,
    configured_tables,
    is_wildcard,
)
from connectors.sources.shared.database.sql_source import (
    RETIRED,
    TABLE_STREAM_PREFIX,
    CheckpointedSqlSource,
    cursor_configuration,
    document_id_configuration,
)
from connectors.utils import (
    CancellableSleeps,
    RetryStrategy,
    retryable,
    ssl_context,
)

# A checkpoint follows a commit when the reader has nothing more to hand over, and at the latest after this many changes or seconds.
BINLOG_CHECKPOINT_CHANGES = 1000
BINLOG_CHECKPOINT_SECONDS = 1
BINLOG_IDLE_CHECKPOINT_SECONDS = 2
BINLOG_POLL_SECONDS = 0.5


class StreamNotSelectedError(Exception):
    pass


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
    streaming_sync_enabled = True
    position_safe_fields = (
        "password",
        "fetch_size",
        "retry_count",
        "binlog_server_id",
        "binlog_max_transaction_rows",
    )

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
            "binlog_server_id": {
                "display": "numeric",
                "label": "Server id for streaming syncs",
                "order": 14,
                "required": False,
                "tooltip": "The server id a streaming sync uses when it reads the binary log as a replica. It must differ from the id of every server, replica and other connector of the same MySQL topology. Leave empty to use a random id.",
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            "binlog_max_transaction_rows": {
                "default_value": MAX_TRANSACTION_ROWS,
                "display": "numeric",
                "label": "Rows of a transaction held by streaming syncs",
                "order": 15,
                "required": False,
                "tooltip": "A streaming sync holds the changed rows of a transaction in memory until the transaction commits. A transaction that changes more rows of the streamed tables fails the streaming sync, which then needs a full sync.",
                "type": "int",
                "ui_restrictions": ["advanced"],
                "validations": [{"type": "greater_than", "constraint": 0}],
            },
            **document_id_configuration(order=16),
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
                binlog_position = await self._snapshot_binlog_position(client)
                tables, tables_can_be_hidden = await self._tables(client)
                await self._check_table_ids(client, tables)
                for table in tables:
                    read_streams.add(self._table_stream(table))
                    async for item in self._snapshot_table(client, table):
                        yield self._with_binlog_position(item, binlog_position)  # noqa: ASYNC119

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
                    yield self._with_binlog_position(  # noqa: ASYNC119
                        item, self._binlog_position(item)
                    )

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
            catalog = await self._table_streams(
                client, await client.get_all_table_names()
            )
            variables = await client.global_variables(SERVER_VARIABLES)
        if streaming_problems(variables):
            return catalog
        return Catalog(
            [
                replace(
                    stream,
                    supported_sync_modes=[
                        *stream.supported_sync_modes,
                        SYNC_MODE_STREAMING,
                    ],
                )
                for stream in catalog.streams
            ]
        )

    def _binlog_position(self, item):
        """The binlog position that is stored for the stream of a checkpoint."""
        if not isinstance(item, Checkpoint):
            return None
        checkpoint = self.checkpoint(item.stream)
        state = checkpoint.state if checkpoint is not None else None
        return state.get(BINLOG_STATE) if isinstance(state, dict) else None

    def _with_binlog_position(self, item, position):
        if (
            position is None
            or not isinstance(item, Checkpoint)
            or not isinstance(item.state, dict)
            or item.state == RETIRED
        ):
            return item
        return replace(item, state=item.state | {BINLOG_STATE: position})

    async def _snapshot_binlog_position(self, client):
        """The position a streaming sync continues from after this full sync, read before the first row."""
        if self._checkpoints:
            # The rows the interrupted sync read are only covered by the position it took.
            return next(
                (
                    checkpoint.state[BINLOG_STATE]
                    for checkpoint in self._checkpoints.values()
                    if isinstance(checkpoint.state, dict)
                    and checkpoint.state.get(BINLOG_STATE)
                ),
                None,
            )

        try:
            position, reason = await current_position(client)
        except aiomysql.Error as e:
            position, reason = None, str(e)
        if position is None:
            self._logger.info(
                f"Not storing a binary log position, so a streaming sync can't follow this sync: {reason}"
            )
        return position

    def _streamed_tables(self):
        """The stored state of every table a streaming sync follows, by table."""
        selected = self._selected_tables()
        if selected is None:
            configured = configured_tables(self.tables)
            wanted = None if is_wildcard(configured) else set(configured)
        else:
            wanted = {
                table
                for table, stream in selected.items()
                if stream.sync_mode == SYNC_MODE_STREAMING
            }
            if not wanted:
                msg = "No table is selected with the sync mode 'streaming'."
                raise StreamNotSelectedError(msg)

        states = {}
        without_position = []
        for stream, checkpoint in self._checkpoints.items():
            table = stream.removeprefix(TABLE_STREAM_PREFIX)
            if table == stream or (wanted is not None and table not in wanted):
                continue
            state = checkpoint.state
            if isinstance(state, dict) and state.get(BINLOG_STATE):
                states[table] = state
            elif state != RETIRED:
                without_position.append(table)
        without_position += sorted((wanted or set()) - set(self._checkpoints_tables()))

        if not states:
            reason = "no full sync stored a binary log position, which needs a server with log_bin enabled"
            if not without_position:
                msg = f"Streaming can't start: {reason}. Run a full sync."
                raise BinlogConfigurationError(msg)
            streams = [self._table_stream(table) for table in without_position]
            raise StreamingResyncRequired(streams, reason)
        if without_position:
            self._logger.warning(
                f"Not streaming the tables {format_list(sorted(without_position))}: they have no binary log position yet. The next full sync stores one."
            )
        return states

    def _checkpoints_tables(self):
        return [
            stream.removeprefix(TABLE_STREAM_PREFIX)
            for stream in self._checkpoints
            if stream.startswith(TABLE_STREAM_PREFIX)
        ]

    def _resync_required(self, error, states):
        if error.table is not None:
            return StreamingResyncRequired(
                self._table_stream(error.table), error.reason
            )
        streams = [self._table_stream(table) for table in states]
        return StreamingResyncRequired(streams, error.reason)

    def _replication_settings(self):
        return {
            "host": self.configuration["host"],
            "port": int(self.configuration["port"]),
            "user": self.configuration["user"],
            "password": self.configuration["password"],
            "charset": "utf8mb4",
            "ssl": ssl_context(certificate=self.certificate)
            if self.ssl_enabled
            else None,
        }

    def _change_operations(self, changes):
        """The operations on the documents of the rows a binlog event changed, with the ids and values of a full sync."""
        table = changes.table
        stream = self._table_stream(table)
        timestamp = iso_utc(
            datetime.fromtimestamp(changes.timestamp, tz=timezone.utc)
            if changes.timestamp
            else None
        )
        for change in changes.rows:
            before_id = (
                self._doc_id(table, change.before, changes.primary_key)
                if change.before is not None
                else None
            )
            doc = None
            if change.after is not None:
                doc = self.serialize(
                    doc=row2doc(
                        row=list(change.after.values()),
                        column_names=list(change.after),
                        primary_key_columns=changes.primary_key,
                        table=table,
                        timestamp=timestamp,
                        make_id=self._doc_id,
                    )
                )
                doc[STREAM_FIELD] = stream
            # A row whose primary key changed is another document.
            if before_id is not None and (doc is None or doc["_id"] != before_id):
                yield {"_id": before_id, STREAM_FIELD: stream}, None, OP_DELETE
            if doc is not None:
                yield doc, None, OP_INDEX

    async def get_docs_streaming(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Follows the binary log from the position a full sync or an earlier streaming sync stored.

        Yields:
            The index and delete operations of every row change, and after a transaction the position.
        """
        if filtering is not None and filtering.has_advanced_rules():
            msg = "Streaming sync does not support advanced sync rules."
            raise NotImplementedError(msg)

        async with self.mysql_client() as client:
            variables = await client.global_variables(SERVER_VARIABLES)
            # A full sync of a server that can't be streamed stored no position, and the next one would store none either.
            check_server(variables)
            states = self._streamed_tables()
            self._streaming_sync_keeps_ids(
                {self._table_stream(table): state for table, state in states.items()}
            )
            positions = []
            if self.streaming_position() is not None:
                positions.append(self.streaming_position())
            else:
                # Without a saved position the log is read from where the full sync read the tables.
                for state in states.values():
                    if state[BINLOG_STATE] not in positions:
                        positions.append(state[BINLOG_STATE])
            await self._check_table_ids(client, (await self._tables(client))[0])
            check_privileges(
                await client.grants(), self.configuration["user"], positions[0]
            )
            try:
                position = await start_position(client, positions, variables)
            except BinlogResyncRequired as e:
                raise self._resync_required(e, states) from e

        if variables.get("binlog_row_metadata", "").upper() != "FULL":
            self._logger.info(
                "binlog_row_metadata is not FULL: column names come from the tables as they are when a change is read, "
                "and a change of columns that is read late needs a full sync"
            )
        self._logger.info(
            f"Streaming the tables {format_list(sorted(states))} of database '{self.database}'"
        )

        source_time = None

        reader = BinlogReader(
            connection_settings=self._replication_settings(),
            database=self.database,
            tables=list(states),
            position=position,
            logger_=self._logger,
            server_id=self.configuration["binlog_server_id"],
            max_transaction_rows=self.configuration["binlog_max_transaction_rows"],
            uncommitted_transactions=uncommitted_transactions(variables),
        )
        unsaved = 0
        moved = False
        last_checkpoint = time.monotonic()
        try:
            async with reader:
                while True:
                    item = await reader.get(BINLOG_POLL_SECONDS)
                    if isinstance(item, RowChanges):
                        for operation in self._change_operations(item):
                            yield operation  # noqa: ASYNC119
                        unsaved += len(item.rows)
                        source_time = item.timestamp or source_time
                    elif item is None and reader.idle_at is not None:
                        # The server sends a heartbeat when it has nothing else to send.
                        source_time = max(source_time or 0, reader.idle_at)
                    elif isinstance(item, Commit):
                        moved = moved or item.position != position
                        position = item.position
                        # A busy server sends no heartbeats, and its transactions need not change a followed table.
                        if item.timestamp:
                            source_time = max(source_time or 0, item.timestamp)

                    waited = time.monotonic() - last_checkpoint
                    if item is None:
                        due = waited >= BINLOG_IDLE_CHECKPOINT_SECONDS
                    else:
                        # Inside a transaction the checkpoint has the position before it, which is where a restart continues.
                        due = (moved or unsaved) and (
                            (isinstance(item, Commit) and not reader.pending())
                            or unsaved >= BINLOG_CHECKPOINT_CHANGES
                            or waited >= BINLOG_CHECKPOINT_SECONDS
                        )
                    if due:
                        yield StreamPosition(  # noqa: ASYNC119
                            position,
                            source_time=source_time,
                            # A heartbeat is the server saying that its binary log has nothing more.
                            caught_up=item is None and reader.caught_up,
                        )
                        unsaved = 0
                        moved = False
                        last_checkpoint = time.monotonic()
        except BinlogResyncRequired as e:
            raise self._resync_required(e, states) from e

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
