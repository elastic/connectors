#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import hashlib
import json
import re
from ipaddress import (
    IPv4Address,
    IPv4Interface,
    IPv4Network,
    IPv6Address,
    IPv6Interface,
    IPv6Network,
)
from uuid import UUID

from asyncpg.exceptions._base import InternalClientError
from asyncpg.types import (
    BitString,
    Box,
    Circle,
    Line,
    LineSegment,
    Path,
    Point,
    Polygon,
)
from connectors_sdk.catalog import (
    SYNC_MODE_FULL,
    SYNC_MODE_INCREMENTAL,
    Catalog,
    Field,
    Stream,
)
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    ConfigurableFieldValueError,
)
from connectors_sdk.utils import iso_utc
from sqlalchemy.exc import ProgrammingError

from connectors.es.sink import OP_INDEX
from connectors.sources.postgresql.client import PostgreSQLClient
from connectors.sources.postgresql.queries import (
    DATETIME_CATEGORY,
    NUMERIC_CATEGORY,
)
from connectors.sources.postgresql.validator import PostgreSQLAdvancedRulesValidator
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_RETRY_COUNT,
    ID_ANY,
    ID_BOOLEAN,
    ID_INTEGER,
    ID_NUMBER,
    ID_TEMPORAL,
    ID_UUID,
    RETIRED,
    QueryIdColumnsError,
    Row,
    SqlDocumentIds,
    check_fetch_size,
    configured_tables,
    document_id_configuration,
    hash_id,
    id_text,
    is_wildcard,
    map_column_names,
)

TABLE_STREAM_PREFIX = "table:"
QUERY_STREAM_PREFIX = "query:"
CHECKPOINT_ROWS = 1000
DEFAULT_CURSOR_OVERLAP = 300
OVERLAP_CATEGORIES = (DATETIME_CATEGORY, NUMERIC_CATEGORY)
CURSOR_NAMES = (
    "updated_at",
    "modified_at",
    "last_modified",
    "last_updated",
    "changed_at",
    "updated",
    "modified",
)
CURSOR_NAME_PARTS = ("updat", "modif")
# Cursor values, as text, that sort above every number. Saved as a position they would hide every row that changes later.
NOT_A_CURSOR_POSITION = ("NaN", "Infinity")
INTEGER_TYPES = ("smallint", "integer", "bigint")
FLOAT_TYPES = ("real", "double precision", "numeric")
CHARACTER_TYPE = re.compile(r"character(?: varying)?\((\d+)\)")


def primary_key(columns):
    key = [column for column in columns if column.key_position is not None]
    return sorted(key, key=lambda column: column.key_position)


def is_timestamp(column):
    return column.category == DATETIME_CATEGORY and column.type.startswith(
        ("timestamp", "date")
    )


def is_cursor_candidate(column):
    return is_timestamp(column) or (
        column.category == NUMERIC_CATEGORY
        and column.type.startswith(INTEGER_TYPES + FLOAT_TYPES)
    )


def guess_cursor_column(columns):
    """The timestamp column that looks most like a modification time, if any."""
    timestamps = {
        column.name.lower(): column for column in columns if is_timestamp(column)
    }
    for name in CURSOR_NAMES:
        if name in timestamps:
            return timestamps[name]
    return next(
        (
            column
            for name, column in timestamps.items()
            if any(part in name for part in CURSOR_NAME_PARTS)
        ),
        None,
    )


def field_mapping(column):
    """The Elasticsearch mapping of a column, `None` to leave it to the dynamic mapping of the index."""
    type_ = column.type
    if type_.endswith("[]"):
        return None
    if type_ in INTEGER_TYPES:
        return {"type": "long"}
    if type_.startswith(FLOAT_TYPES):
        return {"type": "double"}
    if type_ == "boolean":
        return {"type": "boolean"}
    if is_timestamp(column):
        return {"type": "date"}
    if type_ == "uuid":
        return {"type": "keyword"}
    return None


def id_values(column):
    """The text a key column can put into a document id."""
    type_ = column.type
    if type_ in INTEGER_TYPES:
        return ID_INTEGER
    if type_ == "boolean":
        return ID_BOOLEAN
    if type_ == "uuid":
        return ID_UUID
    if type_.endswith("[]"):
        return ID_ANY
    if type_.startswith(FLOAT_TYPES):
        return ID_NUMBER
    if column.category == DATETIME_CATEGORY:
        return ID_TEMPORAL
    limited = CHARACTER_TYPE.fullmatch(type_)
    if limited:
        return id_text(int(limited.group(1)))
    return ID_ANY


class PostgreSQLDataSource(SqlDocumentIds):
    """PostgreSQL"""

    name = "PostgreSQL"
    service_type = "postgresql"
    advanced_rules_enabled = True
    incremental_sync_enabled = True
    checkpointing_enabled = True

    def __init__(self, configuration):
        """Setup connection to the PostgreSQL database-server configured by user

        Args:
            configuration (DataSourceConfiguration): Instance of DataSourceConfiguration class.
        """
        super().__init__(configuration=configuration)
        self.database = self.configuration["database"]
        self.schema = self.configuration["schema"]
        self.postgresql_client = PostgreSQLClient(
            host=self.configuration["host"],
            port=self.configuration["port"],
            user=self.configuration["username"],
            password=self.configuration["password"],
            database=self.configuration["database"],
            schema=self.configuration["schema"],
            tables=self.configuration["tables"],
            ssl_enabled=self.configuration["ssl_enabled"],
            ssl_ca=self.configuration["ssl_ca"],
            retry_count=self.configuration["retry_count"],
            fetch_size=self.configuration["fetch_size"],
            advanced_rules_statement_timeout=self.configuration[
                "advanced_rules_statement_timeout"
            ],
            logger_=self._logger,
        )

    def _set_internal_logger(self):
        self.postgresql_client.set_logger(self._logger)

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
            "schema": {
                "label": "Schema",
                "order": 6,
                "type": "str",
            },
            "tables": {
                "display": "textarea",
                "label": "Comma-separated list of tables",
                "options": [],
                "order": 7,
                "tooltip": "This configurable field is ignored when Advanced Sync Rules are used.",
                "type": "list",
                "value": "*",
            },
            "fetch_size": {
                "default_value": DEFAULT_FETCH_SIZE,
                "display": "numeric",
                "label": "Rows fetched per request",
                "order": 8,
                "required": False,
                "type": "int",
                "ui_restrictions": ["advanced"],
                "validations": [{"type": "greater_than", "constraint": 0}],
            },
            "retry_count": {
                "default_value": DEFAULT_RETRY_COUNT,
                "display": "numeric",
                "label": "Retries per request",
                "order": 9,
                "required": False,
                "type": "int",
                "ui_restrictions": ["advanced"],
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
            "advanced_rules_statement_timeout": {
                "default_value": 0,
                "display": "numeric",
                "label": "Advanced sync rule statement timeout (seconds)",
                "order": 12,
                "required": False,
                "tooltip": "The database cancels an advanced sync rule query when it needs longer than this to return the next batch of rows. 0 means no limit.",
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            "cursor_column": {
                "label": "Cursor column for incremental syncs",
                "order": 13,
                "required": False,
                "tooltip": "Name of a column that increases whenever a row is inserted or updated, such as updated_at. An incremental sync reads the rows above the last synced value in every table that has this column. Tables without it are only read by full syncs.",
                "type": "str",
                "value": "",
            },
            "table_cursor_columns": {
                "display": "textarea",
                "label": "Cursor columns per table",
                "order": 14,
                "required": False,
                "tooltip": "Comma-separated list of table:column entries for tables whose cursor column has another name.",
                "type": "list",
                "value": "",
            },
            "cursor_overlap": {
                "default_value": DEFAULT_CURSOR_OVERLAP,
                "display": "numeric",
                "label": "Cursor overlap",
                "order": 15,
                "required": False,
                "tooltip": "An incremental sync reads again from this far below the last synced cursor value, to find rows that were committed late. In seconds for date and time columns, in units of the column for numeric columns.",
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            **document_id_configuration(order=16),
        }

    def advanced_rules_validators(self):
        return [PostgreSQLAdvancedRulesValidator(self)]

    async def close(self):
        await self.postgresql_client.close()

    async def ping(self):
        """Verify the connection with the database-server configured by user"""
        self._logger.debug("Pinging the PostgreSQL instance")
        try:
            await self.postgresql_client.ping()
        except Exception as e:
            msg = f"Can't connect to Postgresql on {self.postgresql_client.host}."
            raise Exception(msg) from e

    def serialize(self, doc):
        """Override base serialize to handle PostgreSQL-specific types.

        PostgreSQL connector uses asyncpg which returns special Python objects for certain
        PostgreSQL data types that need to be serialized to strings:
        - Network types (INET, CIDR) -> ipaddress module objects
        - UUID type -> uuid.UUID objects
        - Geometric types (POINT, LINE, POLYGON, etc.) -> asyncpg.types objects
        - BitString type (BIT, VARBIT) -> asyncpg.types.BitString objects

        Args:
            doc (Dict): Dictionary to be serialized

        Returns:
            doc (Dict): Serialized version of dictionary
        """

        def _serialize(value):
            """Serialize input value with respect to its datatype.

            Args:
                value (Any): Value to be serialized

            Returns:
                value (Any): Serialized version of input value.
            """
            match value:
                case (
                    IPv4Address()
                    | IPv6Address()
                    | IPv4Interface()
                    | IPv6Interface()
                    | IPv4Network()
                    | IPv6Network()
                ):
                    return str(value)
                case UUID():
                    return str(value)
                case Point():
                    return f"({value.x}, {value.y})"
                case LineSegment():
                    return (
                        f"[({value.p1.x}, {value.p1.y}), ({value.p2.x}, {value.p2.y})]"
                    )
                case Box():
                    return f"[({value.high.x}, {value.high.y}), ({value.low.x}, {value.low.y})]"
                case Polygon():
                    # Polygon inherits from Path, so check it first
                    coords = [(p.x, p.y) for p in value.points]
                    return str(coords)
                case Path():
                    coords = [(p.x, p.y) for p in value.points]
                    status = "closed" if value.is_closed else "open"
                    return f"{status} {str(coords)}"
                case Line() | Circle():
                    return str(value)
                case BitString():
                    return value.as_string()
                case list() | tuple():
                    return [_serialize(item) for item in value]
                case dict():
                    return {k: _serialize(v) for k, v in value.items()}
                case _:
                    return value

        for key, value in doc.items():
            doc[key] = _serialize(value)

        return super().serialize(doc)

    def row2doc(self, row, doc_id, table):
        row.update(
            {
                "_id": doc_id,
                "_timestamp": iso_utc(),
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
                await self.postgresql_client.get_table_primary_key(table)
            )

        return (
            map_column_names(
                column_names=primary_key_columns, schema=self.schema, tables=tables
            ),
            primary_key_columns,
        )

    def _table_stream(self, table):
        return f"{TABLE_STREAM_PREFIX}{self.schema}.{table}"

    def _id_prefix(self, tables):
        return f"{self.database}_{self.schema}_{'_'.join(sorted(tables))}"

    def _id_names(self):
        return [self.database, self.schema]

    def _doc_id(self, tables, row, key_names, key_columns=None):
        if self._deconflicted_ids:
            return self._deconflicted_id(tables, row, key_names, key_columns)
        return f"{self.database}_{self.schema}_{hash_id(list(tables), row, key_names)}"

    async def _key_id_values(self, table):
        columns = await self.postgresql_client.table_columns(table)
        return [id_values(column) for column in primary_key(columns)]

    async def _synced_tables(self):
        """The tables to sync, after a check that no two of them can give rows the same document id."""
        tables = [table async for table in self._tables()]
        await self._check_table_ids(
            {table: self._id_prefix([table]) for table in tables},
            self._key_id_values,
        )
        return tables

    async def _check_rule_ids(self, rules):
        queries = []
        for rule in rules:
            tables = rule.get("tables")
            id_columns = (
                rule.get("id_columns") or (await self.get_primary_key(tables=tables))[0]
            )
            queries.append((tables, self._id_prefix(tables), len(id_columns)))
        self._check_query_ids(queries)

    def _query_stream(self, rule):
        digest = hashlib.sha256(json.dumps(rule, sort_keys=True).encode()).hexdigest()
        return f"{QUERY_STREAM_PREFIX}{digest[:16]}"

    def _table_cursor_columns(self):
        cursor_columns = {}
        for entry in self.configuration["table_cursor_columns"]:
            table, separator, column = entry.rpartition(":")
            if not separator or not table.strip() or not column.strip():
                msg = f"'{entry}' in the cursor columns per table is not of the form 'table:column'."
                raise ConfigurableFieldValueError(msg)
            cursor_columns[table.strip()] = column.strip()
        return cursor_columns

    def _configured_cursor_column(self, table, columns):
        name = self._table_cursor_columns().get(
            table, self.configuration["cursor_column"]
        )
        return next((column for column in columns if column.name == name), None)

    def _cursor_column(self, table, columns):
        selected = self._selected_tables()
        if selected is None:
            return self._configured_cursor_column(table, columns)

        stream = selected.get(table)
        if stream is None or stream.sync_mode != SYNC_MODE_INCREMENTAL:
            return None
        return next(
            (column for column in columns if column.name == stream.cursor_field), None
        )

    def _selected_tables(self):
        """The selected streams of this schema by table, `None` when the configuration decides what to sync."""
        selected = self.selected_streams()
        if selected is None:
            return None
        prefix = self._table_stream("")
        return {
            name.removeprefix(prefix): stream
            for name, stream in selected.items()
            if name.startswith(prefix)
        }

    async def _tables(self):
        selected = self._selected_tables()
        if selected is None:
            async for table in self.postgresql_client.get_tables_to_fetch():
                yield table
            return

        if not selected:
            self._logger.warning(
                f"None of the selected streams is a table of schema '{self.schema}'"
            )
            return
        readable = await self.postgresql_client.schema_columns()
        for table in selected:
            if table in readable:
                yield table
            else:
                self._logger.warning(
                    f"Skipping the selected table '{table}', it does not exist or user '{self.postgresql_client.user}' may not read it"
                )

    async def discover(self):
        """Every table of the schema the user may read and that has a primary key is a stream."""
        streams = []
        tables = await self.postgresql_client.schema_columns()
        for table, columns in tables.items():
            key = primary_key(columns)
            if not key:
                self._logger.debug(
                    f"Table '{table}' is not in the catalog, it has no primary key"
                )
                continue

            modes = [SYNC_MODE_FULL]
            if any(is_cursor_candidate(column) for column in columns):
                modes.append(SYNC_MODE_INCREMENTAL)
            cursor = self._configured_cursor_column(
                table, columns
            ) or guess_cursor_column(columns)
            streams.append(
                Stream(
                    name=self._table_stream(table),
                    fields=[Field(column.name, column.type) for column in columns],
                    primary_key=[column.name for column in key],
                    supported_sync_modes=modes,
                    default_cursor_field=cursor.name if cursor else None,
                )
            )
        return Catalog(streams)

    async def stream_mappings(self):
        selected = self._selected_tables()
        if not selected:
            return {}

        mappings = {}
        tables = await self.postgresql_client.schema_columns()
        for table in selected:
            columns = tables.get(table, [])
            fields = map_column_names(
                column_names=[column.name for column in columns],
                schema=self.schema,
                tables=[table],
            )
            for field, column in zip(fields, columns, strict=True):
                mapping = field_mapping(column)
                if mapping is not None:
                    mappings[field] = mapping
        return mappings

    async def validate_config(self):
        await super().validate_config()
        check_fetch_size(self.configuration["fetch_size"])
        self._table_cursor_columns()

    async def _table_docs(
        self, table, key, order_by, where=None, parameters=None, snapshot=None
    ):
        """Yields the document and the position of every row of a table, in the order of the columns `order_by`."""
        stream = self._table_stream(table)
        key_names = map_column_names(
            column_names=[column.name for column in key],
            schema=self.schema,
            tables=[table],
        )
        try:
            key_columns = [column.name for column in key]
            async for columns, rows in self.postgresql_client.table_pages(
                table, order_by, where, parameters, snapshot=snapshot
            ):
                column_names = map_column_names(
                    column_names=columns, schema=self.schema, tables=[table]
                )
                for *values, position in rows:
                    row = Row(column_names, columns, values)
                    doc_id = self._doc_id([table], row, key_names, key_columns)
                    doc = self.row2doc(row=row, doc_id=doc_id, table=table)
                    doc[STREAM_FIELD] = stream
                    yield self.serialize(doc=doc), position
        except (InternalClientError, ProgrammingError) as exception:
            self._logger.warning(
                f"Something went wrong while fetching document for table '{table}'. Error: {exception}"
            )
            raise

    async def _snapshot_table(self, table):
        """Reads a table in primary key order, from the position an interrupted full sync saved."""
        stream = self._table_stream(table)
        checkpoint = self.checkpoint(stream)
        if checkpoint is not None and checkpoint.complete:
            self._logger.info(
                f"Skipping table '{table}', the interrupted sync read all of it"
            )
            return

        self._logger.info(f"Fetching records for table '{table}'")
        columns = await self.postgresql_client.table_columns(table)
        key = primary_key(columns)
        if not key:
            self._logger.warning(
                f"Skipping table '{table}' from database '{self.database}' since no primary key is associated with it. Assign primary key to the table to index it in the next sync interval."
            )
            if stream in self.synced_streams():
                # The table was synced when it had a primary key, an incomplete stream keeps those documents.
                yield Checkpoint(stream, None)
            return

        if len(key) > 1:
            await self._warn_ambiguous_key(
                table, self._key_id_values, [column.name for column in key]
            )
        state = (checkpoint.state if checkpoint is not None else None) or {}
        position = state.get("pk")
        where, parameters = None, None
        if position is not None:
            queries = self.postgresql_client.queries
            where = queries.after(key)
            parameters = queries.position_parameters(position)

        # Read page by page without one, a row whose key moves behind the reader is missed and its document deleted.
        snapshot = await self.postgresql_client.table_snapshot()
        unsaved = 0
        try:
            if "cursor" in state:
                cursor_state = state["cursor"]
            else:
                # Read in the snapshot of the rows, the first incremental sync starts at the changes they don't have.
                cursor_state = await self._cursor_high_water(table, columns, snapshot)
            async for doc, position in self._table_docs(
                table, key, key, where, parameters, snapshot=snapshot
            ):
                yield doc, None
                unsaved += 1
                if unsaved == CHECKPOINT_ROWS:
                    yield Checkpoint(
                        stream,
                        {"pk": position, "cursor": cursor_state} | self._id_state(),
                    )
                    unsaved = 0
        finally:
            if snapshot is not None:
                await snapshot.close()
        yield Checkpoint(
            stream,
            {"pk": position, "cursor": cursor_state} | self._id_state(),
            complete=True,
        )

    async def _cursor_high_water(self, table, columns, snapshot=None):
        cursor = self._cursor_column(table, columns)
        if cursor is None:
            return None
        value = await self.postgresql_client.cursor_high_water(table, cursor, snapshot)
        return {"column": cursor.name, "value": value, "pk": None}

    async def _snapshot_query(self, rule):
        """Reads an advanced rule query from start to end, a query cannot be resumed."""
        stream = self._query_stream(rule)
        checkpoint = self.checkpoint(stream)
        tables, query = rule["tables"], rule["query"]
        if checkpoint is not None and checkpoint.complete:
            self._logger.info(
                f"Skipping query '{query}', the interrupted sync read all of it"
            )
            return

        self._logger.info(
            f"Fetching records for {tables} tables using custom query: {query}"
        )
        id_columns, key_columns = await self.get_primary_key(tables=tables)
        if rule.get("id_columns"):
            key_columns = rule["id_columns"]
            id_columns = map_column_names(
                column_names=key_columns, schema=self.schema, tables=tables
            )
        if not id_columns:
            raise QueryIdColumnsError.no_key(tables, query)

        streamer = self.postgresql_client.data_streamer(query)
        try:
            columns = await anext(streamer)
            column_names = map_column_names(
                column_names=columns, schema=self.schema, tables=tables
            )
            missing = set(id_columns) - set(column_names)
            if missing:
                raise QueryIdColumnsError.not_returned(tables, query, missing)

            async for values in streamer:
                row = Row(column_names, columns, values)
                doc_id = self._doc_id(tables, row, id_columns, key_columns)
                doc = self.row2doc(row=row, doc_id=doc_id, table=tables)
                doc[STREAM_FIELD] = stream
                yield self.serialize(doc=doc), None
        except (InternalClientError, ProgrammingError) as exception:
            self._logger.warning(
                f"Something went wrong while fetching document for query '{query}' and tables {', '.join(tables)}. Error: {exception}"
            )
            raise
        finally:
            await streamer.aclose()
        yield Checkpoint(stream, None, complete=True)

    async def _streams_not_read(self, read_streams, tables_can_be_hidden):
        """Decides for every stream of an earlier sync that this sync did not read whether its documents are deleted."""
        synced = self.synced_streams() | self._checkpoints
        not_read = set(synced) - read_streams
        if not not_read:
            return

        hidden = set()
        if tables_can_be_hidden:
            hidden = {
                self._table_stream(table)
                for table in await self.postgresql_client.existing_tables()
            }
            selected = self._selected_tables()
            if selected is not None:
                # A table that is not selected anymore is retired like one that is no longer configured.
                hidden &= {self._table_stream(table) for table in selected}
        for stream in sorted(not_read):
            if stream in hidden:
                self._logger.warning(
                    f"'{stream}' still exists but user '{self.postgresql_client.user}' has no privilege on it anymore. Its documents are kept and no longer updated."
                )
                yield Checkpoint(stream, None)
            elif synced[stream].state != RETIRED:
                self._logger.info(
                    f"'{stream}' does not exist anymore or is no longer configured or selected, its documents are deleted"
                )
                yield Checkpoint(stream, RETIRED, complete=True)

    async def get_docs(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Reads every table, or every advanced rule query, as one stream.

        Yields:
            The document of every row, and checkpoints from which an interrupted sync continues.
        """
        self._logger.info("Successfully connected to Postgresql.")
        self._full_sync_writes_ids()
        read_streams = set()
        tables_can_be_hidden = False
        if filtering and filtering.has_advanced_rules():
            advanced_rules = filtering.get_advanced_rules()
            self._logger.info(
                f"Fetching records from the database using advanced sync rules: {advanced_rules}"
            )
            await self._check_rule_ids(advanced_rules)
            for rule in advanced_rules:
                read_streams.add(self._query_stream(rule))
                async for item in self._snapshot_query(rule):
                    yield item
        else:
            # Without a privilege on a table the user no longer sees it in information_schema.
            tables_can_be_hidden = self._selected_tables() is not None or is_wildcard(
                configured_tables(self.postgresql_client.tables)
            )
            for table in await self._synced_tables():
                read_streams.add(self._table_stream(table))
                async for item in self._snapshot_table(table):
                    yield item

            if not read_streams:
                self._logger.warning(
                    f"Fetched 0 tables for schema: {self.schema} and database: {self.database}"
                )

        async for checkpoint in self._streams_not_read(
            read_streams, tables_can_be_hidden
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

        for table in await self._synced_tables():
            async for item in self._incremental_table(table):
                yield item

    async def _incremental_table(self, table):
        stream = self._table_stream(table)
        selected = self.selected_stream(stream)
        if selected is not None and selected.sync_mode != SYNC_MODE_INCREMENTAL:
            self._logger.info(
                f"Skipping table '{table}', it is selected with sync mode '{selected.sync_mode}'. Changes are picked up by the next full sync."
            )
            return

        columns = await self.postgresql_client.table_columns(table)
        key = primary_key(columns)
        cursor = self._cursor_column(table, columns)
        if not key or cursor is None:
            missing = "primary key" if not key else "cursor column"
            self._logger.info(
                f"Skipping table '{table}' since it has no {missing}. Changes are picked up by the next full sync."
            )
            return

        if len(key) > 1:
            await self._warn_ambiguous_key(
                table, self._key_id_values, [column.name for column in key]
            )
        checkpoint = self.checkpoint(stream)
        state = (checkpoint.state if checkpoint is not None else None) or {}
        last = state.get("cursor") or {}
        if last.get("column") != cursor.name:
            last = {}

        queries = self.postgresql_client.queries
        order_by = [cursor, *(column for column in key if column != cursor)]
        overlap = self.configuration["cursor_overlap"]
        can_overlap = overlap and cursor.category in OVERLAP_CATEGORIES
        if last.get("value") is None:
            self._logger.info(
                f"Reading all of table '{table}', it has no position for cursor column '{cursor.name}' yet"
            )
            where, parameters = queries.has_cursor(cursor), None
        elif last["pk"] is None or can_overlap:
            where = queries.from_cursor(cursor, overlap)
            parameters = queries.position_parameters([last["value"]])
        else:
            where = queries.after(order_by)
            parameters = queries.position_parameters([last["value"], *last["pk"]])

        high_water = None
        if queries.cursor_ceiling(cursor) is not None:
            # Read before the rows, so every row up to it is one this sync reads.
            high_water = await self._cursor_high_water(table, columns)

        unsaved = 0
        last_position = None
        async for doc, position in self._table_docs(
            table, key, order_by, where, parameters
        ):
            yield doc, None, OP_INDEX
            if position[0] not in NOT_A_CURSOR_POSITION:
                last_position = position
            unsaved += 1
            if unsaved == CHECKPOINT_ROWS and last_position is not None:
                yield await self._cursor_checkpoint(
                    stream, cursor, last_position, high_water
                )
                unsaved = 0
        if unsaved and last_position is not None:
            yield await self._cursor_checkpoint(
                stream, cursor, last_position, high_water
            )

    async def _cursor_checkpoint(self, stream, cursor, position, high_water):
        value, *pk = position
        state = {"column": cursor.name, "value": value, "pk": pk}
        if await self.postgresql_client.cursor_ceiling(cursor, value) != value:
            # Rows above the ceiling are read again by every sync until the ceiling has passed them.
            state = high_water
        return Checkpoint(stream, {"cursor": state} | self._id_state())
