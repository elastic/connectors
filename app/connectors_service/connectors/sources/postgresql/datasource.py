#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import hashlib
import json
import math
import re
import time
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from ipaddress import (
    IPv4Address,
    IPv4Interface,
    IPv4Network,
    IPv6Address,
    IPv6Interface,
    IPv6Network,
)
from uuid import UUID

from asyncpg import Record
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
    Range,
)
from connectors_sdk.catalog import (
    SYNC_MODE_FULL,
    SYNC_MODE_INCREMENTAL,
    SYNC_MODE_STREAMING,
    Catalog,
    Field,
    Stream,
)
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    ConfigurableFieldValueError,
    StreamingResyncRequired,
    StreamPosition,
    StreamTruncated,
)
from connectors_sdk.utils import iso_utc
from sqlalchemy.exc import ProgrammingError

from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.sources.postgresql.cdc import (
    DEFAULT_SLOT_CREATION_TIMEOUT,
    KEY_BATCH_SIZE,
    ChangeStream,
    Idle,
    KeyBatch,
    LogicalReplication,
    SlotInUseError,
    SlotWatch,
    StreamedTable,
    StreamingSetupError,
    StreamNotSelectedError,
    Truncated,
    key_change,
    table_state,
)
from connectors.sources.postgresql.client import (
    DEFAULT_MAX_COLUMN_SIZE,
    DEFAULT_QUERY_TIMEOUT,
    ExportedSnapshot,
    PostgreSQLClient,
    primary_key,
)
from connectors.sources.postgresql.queries import (
    DATETIME_CATEGORY,
    NUMERIC_CATEGORY,
)
from connectors.sources.postgresql.replication import (
    DEFAULT_NETWORK_TIMEOUT,
    format_lsn,
    parse_lsn,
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
    IdShape,
    QueryIdColumnsError,
    Row,
    ambiguous_key,
    ambiguous_pairs,
    check_document_ids,
    check_fetch_size,
    configured_tables,
    hash_id,
    id_text,
    is_wildcard,
    map_column_names,
)
from connectors.sources.shared.database.sql_source import (
    SqlDocumentIds,
    document_id_configuration,
)

TABLE_STREAM_PREFIX = "table:"
QUERY_STREAM_PREFIX = "query:"
CHECKPOINT_ROWS = 1000
DEFAULT_CURSOR_OVERLAP = 300
OVERLAP_CATEGORIES = (DATETIME_CATEGORY, NUMERIC_CATEGORY)
# Cursor values, as text, that sort above every number. Saved as a position they would hide every row that changes later.
NOT_A_CURSOR_POSITION = ("NaN", "Infinity")
# How often a streaming sync checks that its tables are still the ones the full sync read.
TABLE_CHECK_SECONDS = 60
# How long a streaming job reads rows of a snapshot it takes itself before it returns to the changes,
# and how long it applies changes before it reads rows again while they keep coming.
SNAPSHOT_SLICE_SECONDS = 1.0
STREAM_SLICE_SECONDS = 1.0
# State of a stream whose documents a full sync deleted, the next one forgets the stream.
RETIRED = {"retired": True}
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
INTEGER_TYPES = ("smallint", "integer", "bigint")
FLOAT_TYPES = ("real", "double precision", "numeric")
CHARACTER_TYPE = re.compile(r"character(?: varying)?\((\d+)\)")


def is_timestamp(column):
    return column.category == DATETIME_CATEGORY and column.type.startswith(
        ("timestamp", "date")
    )


def is_cursor_candidate(column):
    return is_timestamp(column) or (
        column.category == NUMERIC_CATEGORY
        and column.type.startswith(INTEGER_TYPES + FLOAT_TYPES)
    )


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


@dataclass
class StreamingSnapshot:
    """What a full sync hands to the streaming syncs that follow it.

    `lsn` is the consistent point of the replication slot `slot`. `exported` is the snapshot of the
    database at that point, which exists while `connection` is open.
    """

    lsn: str
    slot: str
    system: str | None
    timeline: int | None
    tables: dict
    exported: ExportedSnapshot | None = None
    connection: object | None = None

    def state(self, table):
        if table not in self.tables:
            return {}
        return {
            "lsn": self.lsn,
            "slot": self.slot,
            "system": self.system,
            "timeline": self.timeline,
        } | self.tables[table]

    def close(self):
        if self.connection is not None:
            self.connection.close()  # pyright: ignore


@dataclass
class OwnSnapshot:
    """A table whose snapshot the streaming job takes itself, between the changes it applies."""

    table: StreamedTable
    # The key of the last row that was read, as text.
    pk: list | None = None
    # No row is read before these ended.
    open_transactions: object | None = None
    # The stream entry of the job does not have the state yet.
    unsaved: bool = False
    rows: int = 0
    started: float = 0.0

    def __post_init__(self):
        self.started = time.monotonic()


def interval_text(value):
    """An interval as an ISO 8601 duration. The driver has already turned months into 30 days."""
    sign = "-" if value < timedelta(0) else ""
    value = abs(value)
    minutes, seconds = divmod(value.seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if value.microseconds:
        seconds = f"{seconds}.{value.microseconds:06d}".rstrip("0")
    return f"{sign}P{value.days}DT{hours}H{minutes}M{seconds}S"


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


class PostgreSQLDataSource(SqlDocumentIds):
    """PostgreSQL"""

    name = "PostgreSQL"
    service_type = "postgresql"
    advanced_rules_enabled = True
    incremental_sync_enabled = True
    checkpointing_enabled = True
    streaming_sync_enabled = True
    streaming_snapshot_enabled = True
    position_safe_fields = (
        "password",
        "fetch_size",
        "retry_count",
        "advanced_rules_statement_timeout",
        "cursor_column",
        "table_cursor_columns",
        "cursor_overlap",
        "query_timeout",
        "network_timeout",
        "slot_creation_timeout",
    )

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
            query_timeout=self.configuration["query_timeout"],
            network_timeout=self.configuration["network_timeout"],
            max_column_size=self.configuration["max_column_size"],
            logger_=self._logger,
        )
        self._change_stream = None
        self._slot_watch = None

    def _set_internal_logger(self):
        self.postgresql_client.set_logger(self._logger)

    @classmethod
    def can_stream_from(cls, state):
        return isinstance(state, dict) and bool(state.get("lsn"))

    @property
    def _replication(self):
        return LogicalReplication(
            self.postgresql_client,
            self.connector_id,
            self.cluster_uuid,
            self._logger,
            slot_creation_timeout=self.configuration["slot_creation_timeout"],
        )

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
            "query_timeout": {
                "default_value": DEFAULT_QUERY_TIMEOUT,
                "display": "numeric",
                "label": "Statement timeout (seconds)",
                "order": 16,
                "required": False,
                "tooltip": "The connector gives up on a statement, or on the next batch of rows of an advanced sync rule query, that does not return within this time. It bounds how long a connection that was dropped without notice can hold up a sync. 0 means no limit.",
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            "network_timeout": {
                "default_value": DEFAULT_NETWORK_TIMEOUT,
                "display": "numeric",
                "label": "Network timeout (seconds)",
                "order": 17,
                "required": False,
                "tooltip": "A connection counts as lost when the server gives no sign of life for this long: TCP keepalive on every connection, and the replies to status updates on the replication connection of a streaming sync. Also the time to connect. 0 leaves it to the operating system.",
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            "slot_creation_timeout": {
                "default_value": DEFAULT_SLOT_CREATION_TIMEOUT,
                "display": "numeric",
                "label": "Wait for open transactions (seconds)",
                "order": 18,
                "required": False,
                "tooltip": "A full sync of tables selected for streaming creates a replication slot, which waits for every transaction that is writing at that moment. The full sync fails when they are still open after this time, and names them.",
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            "max_column_size": {
                "default_value": DEFAULT_MAX_COLUMN_SIZE,
                "display": "numeric",
                "label": "Largest column value (bytes)",
                "order": 19,
                "required": False,
                "tooltip": "A text value above this size is indexed up to this many characters, a value of another type above it is indexed as null, and a warning names the table and the key of the row. 0 means no limit.",
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            **document_id_configuration(order=20),
        }

    def advanced_rules_validators(self):
        return [PostgreSQLAdvancedRulesValidator(self)]

    async def close(self):
        if self._change_stream is not None:
            self._change_stream.close()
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
                case timedelta():
                    return interval_text(value)
                case Range():
                    if value.isempty:
                        return {"empty": True}
                    bounds = {
                        ("gte" if value.lower_inc else "gt"): value.lower,
                        ("lte" if value.upper_inc else "lt"): value.upper,
                    }
                    return {
                        bound: _serialize(limit)
                        for bound, limit in bounds.items()
                        if limit is not None
                    }
                case Record():
                    return {k: _serialize(v) for k, v in value.items()}
                case float() if not math.isfinite(value):
                    # JSON has no NaN and no infinity.
                    return None
                case Decimal() if not value.is_finite():
                    return None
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
            unreadable = set()
            if is_wildcard(configured_tables(self.postgresql_client.tables)):
                # information_schema lists a table on any privilege, such as SELECT on some of its columns.
                unreadable = await self.postgresql_client.unreadable_tables()
            async for table in self.postgresql_client.get_tables_to_fetch():
                if table in unreadable:
                    self._logger.warning(
                        f"Skipping table '{table}', user '{self.postgresql_client.user}' has no SELECT privilege on the whole table"
                    )
                    continue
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

    async def _streamable_tables(self):
        """The tables whose changes can be streamed, none if the server or the user is not set up for it."""
        if self.connector_id is None:
            return set()
        try:
            replication = self._replication
            problem = await replication.server_problem()
            if problem is not None:
                self._logger.debug(f"Streaming is not offered: {problem}")
                return set()
            return {
                table
                for table, identity in (await replication.table_identities()).items()
                if identity.problem(self.schema) is None
            }
        except Exception as e:
            self._logger.warning(
                f"Could not find out whether the server supports streaming: {e}"
            )
            return set()

    async def discover(self):
        """Every table of the schema the user may read and that has a primary key is a stream."""
        streams = []
        tables = await self.postgresql_client.schema_columns()
        streamable = await self._streamable_tables()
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
            if table in streamable:
                modes.append(SYNC_MODE_STREAMING)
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

    def _id_names(self):
        return [self.database, self.schema]

    def _doc_id(self, tables, row, key_names, key_columns=None):
        if self._deconflicted_ids:
            return self._deconflicted_id(tables, row, key_names, key_columns)
        return f"{self.database}_{self.schema}_{hash_id(list(tables), row, key_names)}"

    def _id_prefix(self, tables):
        return f"{self.database}_{self.schema}_{'_'.join(sorted(tables))}"

    async def _synced_tables(self):
        """The tables to sync, after a check that no two of them can give rows the same document id."""
        tables = [table async for table in self._tables()]
        if self._deconflicted_ids:
            return tables
        readable = await self.postgresql_client.schema_columns()
        keys = {
            table: key
            for table in tables
            if (key := primary_key(readable.get(table, ())))
        }
        for table, key in keys.items():
            self._warn_same_field_key(table, [column.name for column in key])
        shapes = [
            IdShape(
                f"table '{table}'",
                self._id_prefix([table]),
                tuple(id_values(column) for column in key),
            )
            for table, key in keys.items()
        ]
        check_document_ids(shapes)
        self._warn_ambiguous_ids(
            [
                *(shape.name for shape in shapes if ambiguous_key(shape)),
                *(f"{first} and {second}" for first, second in ambiguous_pairs(shapes)),
            ]
        )
        return tables

    async def _check_query_ids(self, rules):
        """Raises if the queries of two advanced rules can give rows the same document id. Queries on the same tables share ids."""
        if self._deconflicted_ids:
            return
        shapes = {}
        for rule in rules:
            tables = rule["tables"]
            id_columns = (
                rule.get("id_columns") or (await self.get_primary_key(tables=tables))[0]
            )
            prefix = self._id_prefix(tables)
            shapes[tuple(sorted(tables)), len(id_columns)] = IdShape(
                f"the query on {', '.join(sorted(tables))}",
                prefix,
                (ID_ANY,) * len(id_columns),
            )
        check_document_ids(list(shapes.values()))

    def _key_names(self, table, key):
        return map_column_names(
            column_names=[column.name for column in key],
            schema=self.schema,
            tables=[table],
        )

    def _row_doc(self, table, row, key_names, key_columns):
        doc = self.row2doc(
            row=row,
            doc_id=self._doc_id([table], row, key_names, key_columns),
            table=table,
        )
        doc[STREAM_FIELD] = self._table_stream(table)
        return self.serialize(doc=doc)

    async def _table_docs(
        self, table, key, order_by, where=None, parameters=None, snapshot=None
    ):
        """Yields the document and the position of every row of a table, in the order of the columns `order_by`."""
        key_columns = [column.name for column in key]
        key_names = self._key_names(table, key)
        try:
            async for columns, rows in self.postgresql_client.table_pages(
                table, order_by, where, parameters, snapshot=snapshot
            ):
                column_names = map_column_names(
                    column_names=columns, schema=self.schema, tables=[table]
                )
                for *values, position in rows:
                    row = Row(column_names, columns, values)
                    yield (
                        self._row_doc(table, row, key_names, key_columns),
                        position,
                    )
        except (InternalClientError, ProgrammingError) as exception:
            self._logger.warning(
                f"Something went wrong while fetching document for table '{table}'. Error: {exception}"
            )
            raise

    async def _snapshot_table(self, table, streaming=None):
        """Reads a table in primary key order, unless an interrupted full sync read all of it.

        A table the interrupted sync did not finish is read from its start, or after the saved key
        when the replication slot of that sync repeats every change made since.
        """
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

        state = (checkpoint.state if checkpoint is not None else None) or {}
        streaming_state = streaming.state(table) if streaming is not None else {}
        position, where, parameters = None, None, None
        continued = (
            state.get("pk") is not None
            and state.get("slot") is not None
            and state.get("slot") == streaming_state.get("slot")
        )
        if continued:
            position = state["pk"]
            queries = self.postgresql_client.queries
            where = queries.after(key)
            parameters = queries.position_parameters(position)
        elif state:
            # A row whose key moved in front of the saved key since then is in neither part of the table.
            self._logger.info(
                f"Reading table '{table}' from its start, the interrupted sync did not finish it"
            )

        snapshot = streaming.exported if streaming is not None else None
        own_snapshot = None
        if snapshot is None:
            # Read page by page without one, a row whose key moves behind the reader is missed and its document deleted.
            snapshot = own_snapshot = await self.postgresql_client.table_snapshot()
        unsaved = 0
        try:
            if continued and "cursor" in state:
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
                        {"pk": position, "cursor": cursor_state}
                        | streaming_state
                        | self._id_state(),
                    )
                    unsaved = 0
        finally:
            if own_snapshot is not None:
                await own_snapshot.close()
        yield Checkpoint(
            stream,
            {"pk": position, "cursor": cursor_state}
            | streaming_state
            | self._id_state(),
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
            returned = {column.lower() for column in columns}
            missing = {
                column for column in key_columns if column.lower() not in returned
            }
            if missing:
                raise QueryIdColumnsError.not_returned(tables, query, missing)

            column_names = map_column_names(
                column_names=columns, schema=self.schema, tables=tables
            )

            async for values in streamer:
                row = Row(column_names, columns, values)
                doc = self.row2doc(
                    row=row,
                    doc_id=self._doc_id(tables, row, id_columns, key_columns),
                    table=tables,
                )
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
            await self._check_query_ids(advanced_rules)
            for rule in advanced_rules:
                read_streams.add(self._query_stream(rule))
                async for item in self._snapshot_query(rule):
                    yield item
        else:
            # Without a privilege on a table the user no longer sees it in information_schema.
            tables_can_be_hidden = self._selected_tables() is not None or is_wildcard(
                configured_tables(self.postgresql_client.tables)
            )
            tables = await self._synced_tables()
            streaming = await self._streaming_snapshot()
            watch = None
            try:
                if streaming is not None:
                    watch = self._slot_watch = SlotWatch(
                        self._replication, streaming.slot, self._logger
                    )
                    await watch.estimate(tables)
                for table in tables:
                    read_streams.add(self._table_stream(table))
                    async for item in self._snapshot_table(table, streaming):
                        yield item
                        if watch is None:
                            continue
                        if not isinstance(item, Checkpoint):
                            watch.rows += 1
                        if watch.due():
                            await watch.check()
            finally:
                self._slot_watch = None
                if streaming is not None:
                    streaming.close()

            if not read_streams:
                self._logger.warning(
                    f"Fetched 0 tables for schema: {self.schema} and database: {self.database}"
                )

        async for checkpoint in self._streams_not_read(
            read_streams, tables_can_be_hidden
        ):
            yield checkpoint

    def health_issues(self):
        return [] if self._slot_watch is None else self._slot_watch.issues()

    async def can_continue_full_sync(self):
        """An interrupted full sync continues only while the replication slot it created can still deliver every change since.

        Documents it wrote for rows that were deleted afterwards are otherwise in no slot, and a continued sync does not delete them.
        """
        positions = {
            (
                state["lsn"],
                state.get("slot"),
                state.get("system"),
                state.get("timeline"),
            )
            for state in map(
                self._streaming_state, self._streaming_selection().values()
            )
            if state is not None
        }
        if not positions:
            return True
        if len(positions) == 1:
            ((lsn, slot, system, timeline),) = positions
            if await self._replication.slot_serves(
                slot, parse_lsn(lsn), system, timeline
            ):
                return True
        self._logger.info(
            "The replication slot of the interrupted full sync is gone or was read past its start, so the full sync starts over"
        )
        return False

    def _streaming_selection(self):
        """The streams of the tables that are selected with the sync mode `streaming`, by table."""
        return {
            table: selected.name
            for table, selected in (self._selected_tables() or {}).items()
            if selected.sync_mode == SYNC_MODE_STREAMING
        }

    def _streaming_state(self, stream):
        checkpoint = self.checkpoint(stream)
        state = checkpoint.state if checkpoint is not None else None
        return state if isinstance(state, dict) and state.get("lsn") else None

    def _streamed_state(self, stream):
        """Where a streaming sync continues the table: at the saved position if it is in the slot the table was read with, otherwise where the full sync read it."""
        state = self._streaming_state(stream)
        position = self.streaming_position()
        if (
            state is not None
            and isinstance(position, dict)
            and position.get("lsn")
            and position.get("slot") == state.get("slot")
        ):
            return state | {"lsn": position["lsn"], "timeline": position["timeline"]}
        return state

    async def _streaming_snapshot(self):
        """Prepares the server for streaming the selected tables from the point at which this full sync reads them.

        A new replication slot comes with a snapshot of the database at the point where the slot starts,
        so what the full sync reads and what the slot delivers afterwards neither overlap nor leave a gap.
        """
        selection = self._streaming_selection()
        if not selection:
            return None

        replication = self._replication
        if replication.unnamed:
            raise StreamingSetupError(replication.unnamed)
        problem = await replication.server_problem(warn=True)
        if problem is not None:
            raise StreamingSetupError(problem)

        readable = await self.postgresql_client.schema_columns()
        identities = await replication.table_identities()
        tables = {}
        for table in selection:
            identity = identities.get(table)
            if identity is None or table not in readable:
                continue
            problem = identity.problem(self.schema)
            if problem is not None:
                raise StreamingSetupError(problem)
            tables[table] = table_state(identity.oid, primary_key(readable[table]))
        if not tables:
            return None

        await replication.ensure_publication(list(tables))
        await replication.check_row_filters(set(tables))

        positions = {
            (
                state["lsn"],
                state.get("slot"),
                state.get("system"),
                state.get("timeline"),
            )
            for state in map(self._streaming_state, selection.values())
            if state is not None
        }
        if len(positions) == 1:
            ((lsn, slot, system, timeline),) = positions
            if await replication.slot_serves(slot, parse_lsn(lsn), system, timeline):
                self._logger.info(
                    f"Continuing with replication slot '{slot}' of the interrupted full sync. "
                    "Its snapshot is gone, so the remaining rows are read as they are now and streaming repeats the changes made since."
                )
                return StreamingSnapshot(lsn, slot, system, timeline, tables)  # pyright: ignore

        # Rows that were read before the new slot starts can have changed since, unseen by it.
        for stream in selection.values():
            self._checkpoints.pop(stream, None)
        # The slot of the last completed full sync stays: if this sync fails, the stream continues from it.
        slot = replication.other_slot(self._stored_slot(selection.values()))
        connection, lsn, snapshot, system, timeline = await replication.create_slot(
            slot
        )
        self._logger.info(
            f"Reading the tables in the snapshot of replication slot '{slot}' at {format_lsn(lsn)}"
        )
        return StreamingSnapshot(
            format_lsn(lsn),
            slot,
            system,
            timeline,
            tables,
            ExportedSnapshot(snapshot),
            connection,
        )

    def _stored_slot(self, streams):
        """The slot the stream reads, or the one the positions of the last completed sync belong to. `None` if neither is stored."""
        position = self.streaming_position()
        if isinstance(position, dict) and position.get("slot"):
            return position["slot"]
        synced = self.synced_streams()
        for stream in streams:
            state = synced[stream].state if stream in synced else None
            if isinstance(state, dict) and state.get("lsn"):
                return state.get("slot")
        return None

    async def _streamed_tables(self):
        """The tables a streaming sync reads, and the ones among the selected that are still to join it.

        The first are prepared: a full sync read them, or this job is taking their snapshot. The second are
        tables whose snapshot the job has not started, as (table, stream, oid, key).
        """
        selection = self._streaming_selection()
        if not selection:
            msg = f"No table of schema '{self.schema}' is selected with the sync mode 'streaming'."
            raise StreamNotSelectedError(msg)

        replication = self._replication
        if replication.unnamed:
            raise StreamingSetupError(replication.unnamed)
        problem = await replication.server_problem()
        if problem is not None:
            raise StreamingSetupError(problem)

        readable = await self.postgresql_client.schema_columns()
        identities = await replication.table_identities()
        tables, joining, unprepared = [], [], []
        for table, stream in selection.items():
            state = self._streamed_state(stream)
            identity = identities.get(table)
            if state is None:
                checkpoint = self.checkpoint(stream)
                if checkpoint is None or checkpoint.complete:
                    unprepared.append(stream)
                elif identity is None or table not in readable:
                    self._logger.warning(
                        f"Skipping the selected table '{table}', it does not exist or user '{self.postgresql_client.user}' may not read it"
                    )
                else:
                    problem = identity.problem(self.schema)
                    if problem is not None:
                        raise StreamingSetupError(problem)
                    joining.append(
                        (table, stream, identity.oid, primary_key(readable[table]))
                    )
                continue
            if identity is None:
                raise StreamingResyncRequired(
                    stream, f"table '{table}' does not exist anymore"
                )
            if table not in readable:
                # The table is still the one the position belongs to, so the position is kept until the user can read it again.
                msg = f"User '{self.postgresql_client.user}' may not read table '{table}', which is streamed. Grant it SELECT on the table, streaming then continues from its position."
                raise StreamingSetupError(msg)
            key = primary_key(readable[table])
            if identity.oid != state.get("oid"):
                raise StreamingResyncRequired(
                    stream, "the table was dropped and created again"
                )
            changed = key_change(table_state(identity.oid, key), state)
            if changed is not None:
                raise StreamingResyncRequired(stream, changed)
            problem = identity.problem(self.schema)
            if problem is not None:
                raise StreamingSetupError(problem)
            tables.append(StreamedTable(table, stream, identity.oid, key, state))

        if not tables and not joining:
            if not unprepared:
                msg = f"None of the tables selected for streaming exists in schema '{self.schema}' or can be read by user '{self.postgresql_client.user}'."
                raise StreamingSetupError(msg)
            raise StreamingResyncRequired(
                unprepared, "no full sync has prepared the server for streaming it"
            )
        if unprepared:
            self._logger.warning(
                f"Not streaming {', '.join(unprepared)} yet: streaming starts after the next full sync, which reads them at the start of the replication slot"
            )
        if not tables:
            return tables, joining

        published = await replication.published_tables()
        missing = [
            table.stream for table in tables if table.name not in (published or ())
        ]
        if missing:
            raise StreamingResyncRequired(
                missing,
                f"publication '{replication.name}' does not contain the table anymore",
            )
        unpublished = await replication.unpublished_operations()
        if unpublished:
            raise StreamingResyncRequired(
                [table.stream for table in tables],
                f"publication '{replication.name}' no longer publishes {', '.join(unpublished)}, so the index lacks such changes made since. "
                f"The next full sync runs this, or run it before: {replication.publish_everything()}",
            )
        await replication.check_row_filters({table.name for table in tables})
        return tables, joining

    async def _join_stream(self, replication, tables, joining, base):
        """Publishes the tables whose snapshot starts and returns them as tables of the stream that `base` describes.

        With `tables`, the ones the stream reads already, the stream runs: the new ones are read once
        the transactions that are open now have ended.
        """
        names = [name for name, *_ in joining]
        published = [table.name for table in tables] + names
        await replication.ensure_publication(published)
        await replication.check_row_filters(set(published))
        open_transactions = None
        if tables:
            open_transactions = await replication.open_transactions(names)
        if "slot" not in base:
            # The slot waits for the transactions that are open itself.
            slot = replication.slots[0]
            connection, lsn, _, system, timeline = await replication.create_slot(
                slot, streaming=True
            )
            connection.close()
            base = {
                "slot": slot,
                "lsn": format_lsn(lsn),
                "system": system,
                "timeline": timeline,
            }
        snapshots = []
        for name, stream, oid, key in joining:
            state = base | table_state(oid, key) | self._id_state() | {"pk": None}
            self._checkpoints[stream] = Checkpoint(stream, state)
            snapshots.append(
                OwnSnapshot(
                    StreamedTable(name, stream, oid, key, state),
                    open_transactions=open_transactions,
                    unsaved=True,
                )
            )
        self._logger.info(
            f"Taking the snapshot of {', '.join(names)} next to the stream of replication slot '{base['slot']}'"
        )
        return snapshots

    def _own_state(self, snapshot):
        return snapshot.table.state | {"pk": snapshot.pk}

    async def _snapshot_slice(self, snapshots):
        """Yields the next rows of the first table whose snapshot is not done, as they are now, and how far it was read.

        Whoever calls reads no change while this runs and applies none that it read before: the rows
        must be queued in the order they were read, between the rows of the changes.
        """
        snapshot = snapshots[0]
        table = snapshot.table
        if snapshot.open_transactions is not None:
            if not await snapshot.open_transactions.wait():
                return
            snapshot.open_transactions = None
        if snapshot.unsaved:
            snapshot.unsaved = False
            yield Checkpoint(table.stream, self._own_state(snapshot))

        client = self.postgresql_client
        key_columns = [column.name for column in table.key]
        key_names = self._key_names(table.name, table.key)
        deadline = time.monotonic() + SNAPSHOT_SLICE_SECONDS
        while True:
            columns, rows = await client.table_chunk(table.name, table.key, snapshot.pk)
            column_names = map_column_names(
                column_names=columns, schema=self.schema, tables=[table.name]
            )
            for *values, position in rows:
                row = Row(column_names, columns, values)
                yield (
                    self._row_doc(table.name, row, key_names, key_columns),
                    None,
                    OP_INDEX,
                )
                snapshot.pk = position
            snapshot.rows += len(rows)
            complete = len(rows) < client.fetch_size
            if complete or time.monotonic() >= deadline:
                break
        checkpoint = Checkpoint(
            table.stream, self._own_state(snapshot), complete=complete
        )
        self._checkpoints[table.stream] = checkpoint
        yield checkpoint
        if complete:
            snapshots.pop(0)
            self._logger.info(
                f"Read the snapshot of table '{table.name}': {snapshot.rows} rows in {int(time.monotonic() - snapshot.started)} seconds"
            )

    async def _current_rows(self, table, keys):
        """Yields the row of every key as it is now, and a delete for every key that has no row anymore.

        Reading the row gives the same document as a full sync, whatever the types of its columns
        and whatever the change contained.
        """
        key_columns = [column.name for column in table.key]
        key_names = self._key_names(table.name, table.key)
        width = len(key_names)
        for start in range(0, len(keys), KEY_BATCH_SIZE):
            columns, rows = await self.postgresql_client.rows_by_key(
                table.name, table.key, keys[start : start + KEY_BATCH_SIZE]
            )
            column_names = map_column_names(
                column_names=columns, schema=self.schema, tables=[table.name]
            )
            exists = width + column_names.index(key_names[0])
            for row in rows:
                key = Row(key_names, key_columns, row[:width])
                deleted = {
                    "_id": self._doc_id([table.name], key, key_names, key_columns),
                    STREAM_FIELD: table.stream,
                }
                if row[exists] is None:
                    yield deleted, None, OP_DELETE
                    continue
                doc = self._row_doc(
                    table.name,
                    Row(column_names, columns, row[width:]),
                    key_names,
                    key_columns,
                )
                if doc["_id"] != deleted["_id"]:
                    # An update can store an equal key that prints differently, such as 1.0 as 1.00, and the id is built from the printed key.
                    yield deleted, None, OP_DELETE
                yield doc, None, OP_INDEX

    async def get_docs_streaming(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Streams the changes of the selected tables from the replication slot of the connector.

        Yields:
            The current document of every changed row, deletes, and checkpoints at transaction boundaries.
        """
        if filtering is not None and filtering.has_advanced_rules():
            msg = "Streaming sync does not support advanced sync rules."
            raise NotImplementedError(msg)

        self._streaming_sync_keeps_ids(
            {
                stream: state
                for stream in self._streaming_selection().values()
                if (state := self._streaming_state(stream)) is not None
            }
        )
        await self._synced_tables()
        tables, joining = await self._streamed_tables()
        replication = self._replication
        # A table whose checkpoint is not complete is one whose snapshot an earlier job started.
        snapshots = [
            OwnSnapshot(table, pk=table.state.get("pk"))
            for table in tables
            if not self.checkpoint(table.stream).complete
        ]
        base = {}
        start = 0
        if tables:
            slots = {table.state.get("slot") for table in tables}
            if len(slots) > 1 or not slots <= set(replication.slots):
                raise StreamingResyncRequired(
                    [table.stream for table in tables],
                    "the positions do not belong to one replication slot of the connector",
                )
            start = min(parse_lsn(table.state["lsn"]) for table in tables)
            base = {
                "slot": tables[0].state.get("slot"),
                "lsn": format_lsn(start),
                "system": tables[0].state.get("system"),
                "timeline": tables[0].state.get("timeline"),
            }
        if joining:
            joined = await self._join_stream(replication, tables, joining, base)
            base = joined[0].table.state
            start = parse_lsn(base["lsn"])
            snapshots += joined
            tables = tables + [snapshot.table for snapshot in joined]
        snapshots.sort(key=lambda snapshot: snapshot.table.name)
        slot = base["slot"]
        # What a full sync that did not complete, or the full sync before the last, left behind only retains WAL.
        try:
            await replication.drop_slot(replication.other_slot(slot))
        except SlotInUseError as e:
            self._logger.warning(f"{e} The next streaming job tries again.")
        self._logger.info(
            f"Streaming the changes of {len(tables)} tables from replication slot '{slot}' at {format_lsn(start)}"
        )
        self._change_stream = ChangeStream(
            replication,
            self.postgresql_client,
            tables,
            slot,
            start,
            retry_count=self.postgresql_client.retry_count,
            logger_=self._logger,
            network_timeout=self.postgresql_client.network_timeout,
        )
        self._change_stream.idle_events = bool(snapshots)
        events = self._change_stream.events()
        checked = resumed = time.monotonic()
        try:
            if snapshots:
                # Saved before the first row, so a full sync that starts meanwhile leaves this slot alone.
                yield StreamPosition(
                    {
                        "lsn": format_lsn(start),
                        "timeline": base["timeline"],
                        "slot": slot,
                    }
                )
            async for event in events:
                if isinstance(event, KeyBatch):
                    async for operation in self._current_rows(event.table, event.keys):
                        yield operation
                    continue
                if isinstance(event, Truncated):
                    self._logger.info(f"Table '{event.table.name}' was truncated")
                    yield StreamTruncated(event.table.stream)
                    continue
                if not isinstance(event, Idle):
                    if time.monotonic() - checked >= TABLE_CHECK_SECONDS:
                        # A table that was dropped, created again or taken out of the publication sends no change that says so,
                        # and neither does a publication that stops publishing a kind of change.
                        await self._streamed_tables()
                        checked = time.monotonic()
                    yield StreamPosition(
                        {
                            "lsn": format_lsn(event.lsn),
                            "timeline": self._change_stream.timeline,
                            "slot": slot,
                        },
                        source_time=event.source_time,
                        caught_up=event.caught_up,
                    )
                    # While changes keep coming, the snapshot gets its turn after the stream had its own.
                    if time.monotonic() - resumed < STREAM_SLICE_SECONDS:
                        continue
                if snapshots:
                    async for item in self._snapshot_slice(snapshots):
                        yield item
                    resumed = time.monotonic()
                    self._change_stream.idle_events = bool(snapshots)
        finally:
            await events.aclose()
            self._change_stream = None

    async def position_saved(self, position):
        """Lets the replication slot advance to the saved position, which releases the WAL before it."""
        stream = self._change_stream
        if stream is None or not isinstance(position, dict):
            return
        if position.get("lsn") and position.get("slot") == stream.slot:
            stream.acknowledge(parse_lsn(position["lsn"]))

    async def release_streaming_resources(self):
        await self._replication.release()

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
