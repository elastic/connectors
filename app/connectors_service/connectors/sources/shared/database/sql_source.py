#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Checkpointed full syncs and cursor column incremental syncs of SQL sources.

A source extends `CheckpointedSqlSource` and hands it a client with:

- `queries`: a `SqlQueries` of its dialect
- `table_columns(table)`: the `Column`s of a table in table order
- `cursor_high_water(table, column)`: the highest value of a column as position text
- `table_pages(table, order_by, where, parameters)`: pages of `(column names, rows)`,
  the last value of a row is its position, the text of its `order_by` values
- `existing_tables()`: every table whatever the privileges of the user, or `None`
  when the database does not tell
"""

import hashlib
import json
from dataclasses import dataclass

from connectors_sdk.catalog import (
    SYNC_MODE_FULL,
    SYNC_MODE_INCREMENTAL,
    Catalog,
    Field,
    Stream,
)
from connectors_sdk.source import (
    STREAM_FIELD,
    BaseDataSource,
    Checkpoint,
    ConfigurableFieldValueError,
    StreamingResyncRequired,
)

from connectors.es.sink import OP_INDEX
from connectors.sources.shared.database.generic_database import (
    DECONFLICTED_IDS_LABEL,
    ID_ANY,
    ID_NUMBER,
    IdShape,
    ambiguous_ids_warning,
    ambiguous_key,
    ambiguous_pairs,
    check_document_ids,
    deconflicted_id,
    related_id_prefixes,
    same_field_columns,
    same_field_key_warning,
)

TABLE_STREAM_PREFIX = "table:"
QUERY_STREAM_PREFIX = "query:"
POSITION_COLUMN = "_sync_position"
CHECKPOINT_ROWS = 1000
DEFAULT_CURSOR_OVERLAP = 300
# State of a stream whose documents a full sync deleted, the next one forgets the stream.
RETIRED = {"retired": True}

DATETIME = "datetime"
NUMERIC = "numeric"
OTHER = "other"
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
DECONFLICTED_IDS = "deconflicted_ids"


@dataclass(frozen=True)
class Column:
    name: str
    # What the dialect needs to turn position text back into a value of the column.
    type: str | None
    category: str
    key_position: int | None
    # The type as the database names it, for the catalog.
    source_type: str | None = None


class TableNotReadableError(Exception):
    pass


class UnknownTableVisibilityError(Exception):
    pass


def primary_key(columns):
    key = [column for column in columns if column.key_position is not None]
    return sorted(key, key=lambda column: column.key_position)


def guess_cursor_column(columns):
    """The date and time column that looks most like a modification time, if any."""
    candidates = {
        column.name.lower(): column for column in columns if column.category == DATETIME
    }
    for name in CURSOR_NAMES:
        if name in candidates:
            return candidates[name]
    return next(
        (
            column
            for name, column in candidates.items()
            if any(part in name for part in CURSOR_NAME_PARTS)
        ),
        None,
    )


def cursor_configuration(order):
    """The configuration fields of cursor column incremental syncs, placed from `order` on."""
    return {
        "cursor_column": {
            "label": "Cursor column for incremental syncs",
            "order": order,
            "required": False,
            "tooltip": "Name of a column that increases whenever a row is inserted or updated, such as updated_at. An incremental sync reads the rows above the last synced value in every table that has this column. Tables without it are only read by full syncs.",
            "type": "str",
            "value": "",
        },
        "table_cursor_columns": {
            "display": "textarea",
            "label": "Cursor columns per table",
            "order": order + 1,
            "required": False,
            "tooltip": "Comma-separated list of table:column entries for tables whose cursor column has another name.",
            "type": "list",
            "value": "",
        },
        "cursor_overlap": {
            "default_value": DEFAULT_CURSOR_OVERLAP,
            "display": "numeric",
            "label": "Cursor overlap",
            "order": order + 2,
            "required": False,
            "tooltip": "An incremental sync reads again from this far below the last synced cursor value, to find rows that were committed late. In seconds for date and time columns, in units of the column for numeric columns.",
            "type": "int",
            "ui_restrictions": ["advanced"],
        },
    }


def document_id_configuration(order):
    return {
        DECONFLICTED_IDS: {
            "display": "toggle",
            "label": DECONFLICTED_IDS_LABEL,
            "order": order,
            "tooltip": "Gives every row an id that no row of another table can have, so tables such as user and user_role can be synced into one index. Changing this setting changes document ids and costs a full reindex: incremental and streaming syncs fail until a full sync has indexed every row again, which also deletes the documents with the old ids.",
            "type": "bool",
            "ui_restrictions": ["advanced"],
            "value": True,
        }
    }


class DocumentIdsChangedError(Exception):
    """The index holds documents with ids of the other scheme, which only a full sync replaces."""


class SqlDocumentIds(BaseDataSource):
    """Builds the document ids of a SQL source and keeps the two schemes out of one index."""

    _id_suffix = ""

    @classmethod
    def existing_connector_values(cls):
        return {DECONFLICTED_IDS: False}

    @property
    def _deconflicted_ids(self):
        # A configuration without the field was stored before the field existed, and reading it would return the default of new connectors.
        return self.configuration.has_field(DECONFLICTED_IDS) and bool(
            self.configuration[DECONFLICTED_IDS]
        )

    def _id_names(self):
        """The names a deconflicted id starts with, the ones the released ids start with."""
        raise NotImplementedError

    def _deconflicted_id(self, tables, row, key_names, key_columns=None):
        """`key_columns` are the key columns by the names of the database, for a `Row`."""
        if key_columns is not None:
            row, key_names = row.columns, key_columns
        return deconflicted_id(
            self._id_names(),
            tables,
            [row.get(name) for name in key_names],
            self._id_suffix,
        )

    def _warn_ambiguous_ids(self, names):
        """Logs once per sync for the tables in `names`, whose rows share a released id for some key values."""
        seen = self.__dict__.setdefault("_ambiguous_ids", set())
        names = [name for name in names if name not in seen]
        if names:
            seen.update(names)
            self._logger.warning(ambiguous_ids_warning(names))

    def _warn_same_field_key(self, table, key_columns):
        """Logs once per sync for a table whose rows share a released id because key columns get the same field name."""
        if self._deconflicted_ids:
            return
        same_field = same_field_columns(key_columns)
        warned = self.__dict__.setdefault("_same_field_keys", set())
        if same_field and table not in warned:
            warned.add(table)
            self._logger.warning(same_field_key_warning(table, same_field))

    def _id_state(self):
        """What the stored state of a sync says about the ids of its documents."""
        return {DECONFLICTED_IDS: True} if self._deconflicted_ids else {}

    def _full_sync_writes_ids(self):
        # The cursor is saved with a partial update, which can't remove a key, so off is written out.
        self._sync_cursor = {DECONFLICTED_IDS: self._deconflicted_ids}
        if any(
            isinstance(checkpoint.state, dict)
            and checkpoint.state != RETIRED
            and bool(checkpoint.state.get(DECONFLICTED_IDS)) != self._deconflicted_ids
            for checkpoint in self.synced_streams().values()
        ):
            self._logger.warning(
                f"'{DECONFLICTED_IDS_LABEL}' was turned {'on' if self._deconflicted_ids else 'off'} since the last full sync. "
                "This sync indexes every row under its new id and deletes the documents with the old ids when it completes, until then the index has both."
            )

    def _incremental_sync_keeps_ids(self, sync_cursor):
        """Raises `DocumentIdsChangedError` unless the last completed full sync wrote the ids this sync would write."""
        if bool((sync_cursor or {}).get(DECONFLICTED_IDS)) != self._deconflicted_ids:
            msg = (
                f"'{DECONFLICTED_IDS_LABEL}' is {'on' if self._deconflicted_ids else 'off'} and no full sync has completed with that setting. "
                "An incremental sync would index rows under new ids next to the documents they already have, so nothing is synced. Run a full sync."
            )
            raise DocumentIdsChangedError(msg)
        self._sync_cursor = {DECONFLICTED_IDS: self._deconflicted_ids}

    def _streaming_sync_keeps_ids(self, states):
        """Raises `StreamingResyncRequired` for the streams in `states`, stored states by stream, whose documents have ids of the other scheme."""
        changed = sorted(
            stream
            for stream, state in states.items()
            if bool(state.get(DECONFLICTED_IDS)) != self._deconflicted_ids
        )
        if changed:
            raise StreamingResyncRequired(
                changed,
                f"'{DECONFLICTED_IDS_LABEL}' was turned {'on' if self._deconflicted_ids else 'off'} and the documents have the ids from before",
            )


class SqlQueries:
    """Conditions on the position of a row. A dialect says how it quotes a name and how
    a value becomes text and a value again, the database does every conversion."""

    def quote(self, name):
        raise NotImplementedError

    def position_text(self, column):
        """Expression for the value of a column as text that `position_value` reads back"""
        raise NotImplementedError

    def position_value(self, column, index):
        """Expression for parameter `index` as a value of the column"""
        raise NotImplementedError

    def minus(self, value, column, overlap):
        """Expression for `value` minus the overlap, for the categories that have one"""
        raise NotImplementedError

    def parameter(self, index):
        return f":key_{index}"

    def position_parameters(self, position):
        return {f"key_{index}": value for index, value in enumerate(position)}

    def position_columns(self, order_by):
        return ", ".join(
            f"{self.position_text(column)} AS {self.quote(f'{POSITION_COLUMN}_{index}')}"
            for index, column in enumerate(order_by)
        )

    def order(self, columns, descending=False):
        direction = " DESC" if descending else ""
        return ", ".join(f"{self.quote(column.name)}{direction}" for column in columns)

    def after(self, columns):
        """Condition for the rows after a position, `(a, b) > (x, y)` written out"""
        terms = [
            (self.quote(column.name), self.position_value(column, index))
            for index, column in enumerate(columns)
        ]
        name, value = terms[-1]
        condition = f"{name} > {value}"
        for name, value in reversed(terms[:-1]):
            condition = f"{name} > {value} OR ({name} = {value} AND ({condition}))"
        if len(terms) > 1:
            # A bound on the first column alone lets the database seek in an index.
            name, value = terms[0]
            condition = f"{name} >= {value} AND ({condition})"
        return condition

    def from_cursor(self, column, overlap=0):
        """Condition for the rows at or after a cursor value, or `overlap` before it"""
        value = self.position_value(column, 0)
        if overlap and column.category in (DATETIME, NUMERIC):
            value = self.minus(value, column, int(overlap))
        return f"{self.quote(column.name)} >= {value}"

    def has_cursor(self, column):
        return f"{self.quote(column.name)} IS NOT NULL"


async def keyset_pages(
    queries, run, select, order_by, fetch_size, where=None, parameters=None
):
    """Reads a table in the order of the columns `order_by`, which have to identify a row.

    Args:
        run: Coroutine function that runs a statement and returns its column names and rows.
        select: Function that returns the statement for one page under the condition `where`.

    Yields:
        tuple: The column names and the rows of one page. The last value of a row is its position.
    """
    width = len(order_by)
    while True:
        column_names, rows = await run(select(where=where), parameters)
        rows = [(*row[:-width], list(row[-width:])) for row in rows]
        yield list(column_names)[:-width], rows

        if len(rows) < fetch_size:
            break
        where = queries.after(order_by)
        parameters = queries.position_parameters(rows[-1][-1])


class CheckpointedSqlSource(SqlDocumentIds):
    """A data source that reads tables as streams."""

    overlap_categories = (DATETIME, NUMERIC)

    def _table_stream(self, table):
        return f"{TABLE_STREAM_PREFIX}{table}"

    def _query_stream(self, rule):
        digest = hashlib.sha256(json.dumps(rule, sort_keys=True).encode()).hexdigest()
        return f"{QUERY_STREAM_PREFIX}{digest[:16]}"

    async def _doc_factory(self, client, table, columns):
        """Returns the function that makes the document of a row from its column names and values."""
        raise NotImplementedError

    def _id_prefix(self, tables):
        """The text of the document ids of the rows of `tables` before their key values."""
        raise NotImplementedError

    def _id_columns(self, columns):
        """The key columns in the order a document id has their values."""
        return primary_key(columns)

    def _id_values(self, column):
        return ID_NUMBER if column.category == NUMERIC else ID_ANY

    async def _check_table_ids(self, client, tables):
        """Raises `DocumentIdCollisionError` if rows of two of the tables can get the same document id."""
        if self._deconflicted_ids:
            return
        prefixes = {table: self._id_prefix([table]) for table in tables}
        shapes = []
        for table in sorted(related_id_prefixes(prefixes)):
            key = self._id_columns(await client.table_columns(table))
            if key:
                shapes.append(
                    IdShape(
                        f"table '{table}'",
                        prefixes[table],
                        tuple(self._id_values(column) for column in key),
                    )
                )
        check_document_ids(shapes)
        self._warn_ambiguous_ids(
            f"{first} and {second}" for first, second in ambiguous_pairs(shapes)
        )

    def _warn_ambiguous_key(self, table, key):
        if self._deconflicted_ids:
            return
        self._warn_same_field_key(table, [column.name for column in key])
        shape = IdShape(
            f"table '{table}'", "", tuple(self._id_values(column) for column in key)
        )
        if ambiguous_key(shape):
            self._warn_ambiguous_ids([shape.name])

    def _check_query_ids(self, queries):
        """Raises `DocumentIdCollisionError` if rows of two advanced rule queries can get the same document id.

        `queries` are pairs of the tables of a rule and the number of its id columns. Queries on the same tables share ids.
        """
        if self._deconflicted_ids:
            return
        shapes = {}
        for tables, id_columns in queries:
            prefix = self._id_prefix(tables)
            shapes[tuple(sorted(tables)), id_columns] = IdShape(
                f"the query on {', '.join(sorted(tables))}",
                prefix,
                (ID_ANY,) * id_columns,
            )
        check_document_ids(list(shapes.values()))

    def _table_cursor_columns(self):
        cursor_columns = {}
        for entry in self.configuration["table_cursor_columns"]:
            table, separator, column = entry.rpartition(":")
            if not separator or not table.strip() or not column.strip():
                msg = f"'{entry}' in the cursor columns per table is not of the form 'table:column'."
                raise ConfigurableFieldValueError(msg)
            cursor_columns[table.strip()] = column.strip()
        return cursor_columns

    def _selected_tables(self) -> dict | None:
        """The selected streams by table, `None` when the configuration decides what to sync."""
        return None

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

    def _configured_cursor_column(self, table, columns):
        # Unquoted names are folded to another case by some databases, so an exact match wins and any case is accepted.
        per_table = self._table_cursor_columns()
        folded = {name.lower(): column for name, column in per_table.items()}
        name = per_table.get(
            table, folded.get(table.lower(), self.configuration["cursor_column"])
        )
        if not name:
            return None
        by_name = {column.name: column for column in columns}
        if name in by_name:
            return by_name[name]
        folded = [column for column in columns if column.name.lower() == name.lower()]
        return folded[0] if len(folded) == 1 else None

    async def _table_streams(self, client, tables):
        """The catalog of the tables that have a primary key, one stream per table."""
        streams = []
        for table in tables:
            columns = await client.table_columns(table)
            key = primary_key(columns)
            if not key:
                self._logger.debug(
                    f"Table '{table}' is not in the catalog, it has no primary key or user '{client.user}' may not read it"
                )
                continue

            modes = [SYNC_MODE_FULL]
            if any(column.category in (DATETIME, NUMERIC) for column in columns):
                modes.append(SYNC_MODE_INCREMENTAL)
            cursor = self._configured_cursor_column(
                table, columns
            ) or guess_cursor_column(columns)
            streams.append(
                Stream(
                    name=self._table_stream(table),
                    fields=[
                        Field(column.name, column.source_type or column.type or "")
                        for column in columns
                    ],
                    primary_key=[column.name for column in key],
                    supported_sync_modes=modes,
                    default_cursor_field=cursor.name if cursor else None,
                )
            )
        return Catalog(streams)

    async def _table_docs(
        self, client, table, columns, order_by, where=None, parameters=None
    ):
        """Yields the document and the position of every row of a table, in the order of the columns `order_by`."""
        stream = self._table_stream(table)
        make_doc = await self._doc_factory(client, table, columns)
        try:
            async for column_names, rows in client.table_pages(
                table, order_by, where, parameters
            ):
                for *values, position in rows:
                    doc = self.serialize(doc=make_doc(column_names, values))
                    doc[STREAM_FIELD] = stream
                    yield doc, position
        except Exception as exception:
            self._logger.warning(
                f"Something went wrong while fetching documents of table '{table}'. Error: {exception}"
            )
            raise

    async def _readable_columns(self, client, table):
        columns = await client.table_columns(table)
        if not columns:
            msg = f"Table '{table}' does not exist or user '{client.user}' may not read it."
            raise TableNotReadableError(msg)
        return columns

    async def _snapshot_table(self, client, table):
        """Reads a table in primary key order, from the position an interrupted full sync saved."""
        stream = self._table_stream(table)
        checkpoint = self.checkpoint(stream)
        if checkpoint is not None and checkpoint.complete:
            self._logger.info(
                f"Skipping table '{table}', the interrupted sync read all of it"
            )
            return

        self._logger.info(f"Fetching records for table '{table}'")
        columns = await self._readable_columns(client, table)
        key = primary_key(columns)
        if not key:
            self._logger.warning(
                f"Skipping table '{table}' since no primary key is associated with it. Assign primary key to the table to index it in the next sync interval."
            )
            if stream in self.synced_streams():
                # The table was synced when it had a primary key, an incomplete stream keeps those documents.
                yield Checkpoint(stream, None)
            return

        self._warn_ambiguous_key(table, self._id_columns(columns))
        state = (checkpoint.state if checkpoint is not None else None) or {}
        position = state.get("pk")
        if "cursor" in state:
            cursor_state = state["cursor"]
        else:
            # Rows that change while the table is read get a cursor value above this one, so the first incremental sync starts here.
            cursor_state = await self._cursor_high_water(client, table, columns)

        where, parameters = None, None
        if position is not None:
            where = client.queries.after(key)
            parameters = client.queries.position_parameters(position)

        unsaved = 0
        async for doc, position in self._table_docs(
            client, table, columns, key, where, parameters
        ):
            yield doc, None
            unsaved += 1
            if unsaved == CHECKPOINT_ROWS:
                yield Checkpoint(
                    stream,
                    {"pk": position, "cursor": cursor_state} | self._id_state(),
                )
                unsaved = 0
        yield Checkpoint(
            stream,
            {"pk": position, "cursor": cursor_state} | self._id_state(),
            complete=True,
        )

    async def _cursor_high_water(self, client, table, columns):
        cursor = self._cursor_column(table, columns)
        if cursor is None:
            return None
        value = await client.cursor_high_water(table, cursor)
        return {"column": cursor.name, "value": value, "pk": None}

    async def _snapshot_query(self, stream, docs):
        """Reads the documents of an advanced rule query from start to end, a query cannot be resumed."""
        checkpoint = self.checkpoint(stream)
        if checkpoint is not None and checkpoint.complete:
            self._logger.info(
                f"Skipping '{stream}', the interrupted sync read all of it"
            )
            await docs.aclose()
            return

        async for doc in docs:
            doc[STREAM_FIELD] = stream
            yield doc, None
        yield Checkpoint(stream, None, complete=True)

    async def _streams_not_read(self, client, read_streams, tables_can_be_hidden):
        """Decides for every stream of an earlier sync that this sync did not read whether its documents are deleted."""
        synced = self.synced_streams() | self._checkpoints
        not_read = {
            stream
            for stream in set(synced) - read_streams
            if synced[stream].state != RETIRED
        }
        if not not_read:
            return

        can_be_hidden = not_read
        selected = self._selected_tables()
        if selected is not None:
            # A table that is not selected anymore is retired like one that is no longer configured.
            can_be_hidden = not_read & {self._table_stream(table) for table in selected}

        hidden = set()
        if tables_can_be_hidden and any(
            stream.startswith(TABLE_STREAM_PREFIX) for stream in can_be_hidden
        ):
            existing = await client.existing_tables()
            if existing is None:
                msg = (
                    f"{', '.join(sorted(can_be_hidden))} were synced before and are no longer listed for user '{client.user}', "
                    "who cannot see tables it has no privilege on. The tables were dropped or the user lost its privileges, "
                    "so no documents are deleted. Let the user see all tables or list the tables to sync in the configuration."
                )
                raise UnknownTableVisibilityError(msg)
            hidden = {self._table_stream(table) for table in existing} & can_be_hidden

        for stream in sorted(not_read):
            if stream in hidden:
                self._logger.warning(
                    f"'{stream}' still exists but user '{client.user}' has no privilege on it anymore. Its documents are kept and no longer updated."
                )
                yield Checkpoint(stream, None)
            else:
                self._logger.info(
                    f"'{stream}' does not exist anymore or is no longer configured or selected, its documents are deleted"
                )
                yield Checkpoint(stream, RETIRED, complete=True)

    async def _incremental_table(self, client, table):
        """Reads the rows of a table whose cursor column is above the last synced value."""
        stream = self._table_stream(table)
        columns = await self._readable_columns(client, table)
        key = primary_key(columns)
        cursor = self._cursor_column(table, columns)
        if not key or cursor is None:
            missing = "primary key" if not key else "cursor column"
            self._logger.info(
                f"Skipping table '{table}' since it has no {missing}. Changes are picked up by the next full sync."
            )
            return

        self._warn_ambiguous_key(table, self._id_columns(columns))
        checkpoint = self.checkpoint(stream)
        state = (checkpoint.state if checkpoint is not None else None) or {}
        last = state.get("cursor") or {}
        if last.get("column") != cursor.name:
            last = {}

        queries = client.queries
        order_by = [cursor, *(column for column in key if column != cursor)]
        overlap = self.configuration["cursor_overlap"]
        can_overlap = overlap and cursor.category in self.overlap_categories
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

        unsaved = 0
        position = None
        async for doc, position in self._table_docs(
            client, table, columns, order_by, where, parameters
        ):
            yield doc, None, OP_INDEX
            unsaved += 1
            if unsaved == CHECKPOINT_ROWS:
                yield self._cursor_checkpoint(stream, cursor, position)
                unsaved = 0
        if unsaved:
            yield self._cursor_checkpoint(stream, cursor, position)

    def _cursor_checkpoint(self, stream, cursor, position):
        value, *pk = position
        return Checkpoint(
            stream,
            {"cursor": {"column": cursor.name, "value": value, "pk": pk}}
            | self._id_state(),
        )
