#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import functools
import hashlib
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass

from asyncpg.exceptions._base import InternalClientError
from connectors_sdk.source import BaseDataSource, ConfigurableFieldValueError
from sqlalchemy.exc import ProgrammingError

from connectors.utils import RetryStrategy, retryable

WILDCARD = "*"

DEFAULT_FETCH_SIZE = 50
DEFAULT_RETRY_COUNT = 3
DEFAULT_WAIT_MULTIPLIER = 2
DECONFLICTED_IDS = "deconflicted_ids"
DECONFLICTED_IDS_LABEL = "Deconflicted document ids"
# The most bytes Elasticsearch takes as a document id.
ID_SIZE_LIMIT = 512
# State of a stream whose documents a full sync deleted, the next one forgets the stream.
RETIRED = {"retired": True}


def document_id_configuration(order):
    return {
        DECONFLICTED_IDS: {
            "display": "toggle",
            "label": DECONFLICTED_IDS_LABEL,
            "order": order,
            "tooltip": "Gives every row an id that no other row can have, so tables such as user and user_role can be synced into one index. Changing this setting changes document ids and costs a full reindex: incremental syncs fail until a full sync has indexed every row again, which also deletes the documents with the old ids.",
            "type": "bool",
            "ui_restrictions": ["advanced"],
            "value": True,
        }
    }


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


def check_fetch_size(fetch_size):
    """A read with a fetch size of 0 returns no rows without an error, and the sync then deletes every document."""
    if fetch_size is not None and fetch_size <= 0:
        msg = f"'Rows fetched per request' (fetch_size) is {fetch_size} and must be greater than 0. Set it to a positive number, or clear it to use the default of {DEFAULT_FETCH_SIZE}."
        raise ConfigurableFieldValueError(msg)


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


class ColumnValues(dict):
    """The values of a row by the column names the database gave.

    A name that is not there is looked up in another case, as the id columns of a rule may be written in any case.
    """

    def get(self, name, default=None):
        if name in self:
            return self[name]
        folded = name.lower()
        return next(
            (value for column, value in self.items() if column.lower() == folded),
            default,
        )


class Row(dict):
    """A row by the field names of its document. `columns` has it by the column names of the database, of which two can become one field name."""

    def __init__(self, fields, columns, values):
        super().__init__(zip(fields, values, strict=True))
        self.columns = ColumnValues(zip(columns, values, strict=True))


def same_field_columns(columns):
    """The columns that share their field name with another one: field names are in lower case."""
    names = [column.lower() for column in columns]
    return [column for column in columns if names.count(column.lower()) > 1]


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


def encode_id_part(value):
    """`_` joins the parts of a deconflicted id and `,` the tables of a query, so both and `%` are percent-encoded inside a part."""
    if value is None:
        return "%null"
    return str(value).replace("%", "%25").replace("_", "%5F").replace(",", "%2C")


def deconflicted_id(names, tables, key_values, suffix=""):
    """An id that splits into its parts in one way, so rows of different tables never share one.

    An id over `ID_SIZE_LIMIT` bytes becomes `hash:<SHA-256 of that id>`, which no other id equals: every other id has a `_`.

    Example:
        names: db, public
        tables: user_role
        key values: 5
        db_public_user%5Frole_5
    """
    doc_id = (
        "_".join(
            [
                *(encode_id_part(name) for name in names),
                ",".join(encode_id_part(table) for table in sorted(tables)),
                *(encode_id_part(value) for value in key_values),
            ]
        )
        + suffix
    )
    encoded = doc_id.encode("utf-8")
    if len(encoded) > ID_SIZE_LIMIT:
        return f"hash:{hashlib.sha256(encoded).hexdigest()}"
    return doc_id


class DocumentIdCollisionError(Exception):
    """Rows of two tables of one sync can get the same document id. The message names the tables."""


@dataclass(frozen=True)
class IdValues:
    """The text the values of a key column can have in a released document id, which is `str` of the value."""

    pattern: re.Pattern
    samples: tuple
    max_length: int | None = None
    # A value can contain `_`, so it can read as several parts of an id.
    splits: bool = False

    def can_be(self, text):
        return self.pattern.fullmatch(text) is not None and (
            self.max_length is None or len(text) <= self.max_length
        )

    def shared(self, other):
        """A text that a value of both columns can have, `None` if there is none among the samples."""
        return next(
            (
                sample
                for sample in (*self.samples, *other.samples)
                if self.can_be(sample) and other.can_be(sample)
            ),
            None,
        )


ID_ANY = IdValues(re.compile(r"[^_]*", re.DOTALL), ("1", "a"), splits=True)
ID_INTEGER = IdValues(re.compile(r"-?\d+"), ("1",))
ID_NUMBER = IdValues(
    re.compile(
        r"-?(?:\d[\d.]*(?:[eE][+-]?\d+)?|\.\d+|Infinity|inf|s?NaN|nan)|True|False"
    ),
    ("1", "1.5", "True"),
)
ID_BOOLEAN = IdValues(re.compile(r"True|False"), ("True",))
ID_TEMPORAL = IdValues(
    re.compile(r"-?\d[\d\-:. ,+a-zA-Z]*"), ("2000-01-01", "2000-01-01 00:00:00", "1")
)
ID_UUID = IdValues(
    re.compile(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"),
    ("00000000-0000-0000-0000-000000000000",),
)


def id_text(max_length):
    """The values of a character column of at most `max_length` characters."""
    return IdValues(ID_ANY.pattern, ID_ANY.samples, max_length, splits=True)


@dataclass(frozen=True)
class IdShape:
    """How the released document ids of one table or query are built: `prefix`, then the values of `key`, joined by `_`."""

    name: str
    prefix: str
    key: tuple


def _shared_id(first, second):
    """A document id that rows of both shapes can get from key values without `_`, `None` if no two rows can."""
    left = [*first.prefix.split("_"), *first.key]
    right = [*second.prefix.split("_"), *second.key]
    if len(left) != len(right):
        return None
    parts = []
    for one, other in zip(left, right, strict=True):
        if isinstance(one, str) and isinstance(other, str):
            part = one if one == other else None
        elif isinstance(one, str):
            part = one if other.can_be(one) else None
        elif isinstance(other, str):
            part = other if one.can_be(other) else None
        else:
            part = one.shared(other)
        if part is None:
            return None
        parts.append(part)
    return "_".join(parts)


def _same_part(one, other):
    if isinstance(one, str) and isinstance(other, str):
        return one == other
    if isinstance(one, str):
        return other.splits or other.can_be(one)
    if isinstance(other, str):
        return one.splits or one.can_be(other)
    return one.splits or other.splits or one.shared(other) is not None


def _can_share_id(first, second):
    """Whether rows of both shapes can get the same id when a key value with `_` reads as several parts."""
    left = [*first.prefix.split("_"), *first.key]
    right = [*second.prefix.split("_"), *second.key]

    def splits(item):
        return not isinstance(item, str) and item.splits

    @functools.cache
    def reachable(i, j):
        """Both sides have written the same parts, the last one from item `i - 1` and item `j - 1`."""
        if i == len(left) and j == len(right):
            return True
        steps = []
        if i < len(left) and j < len(right):
            steps.append((i + 1, j + 1))
        if i < len(left) and j > 0 and splits(right[j - 1]):
            steps.append((i + 1, j))
        if j < len(right) and i > 0 and splits(left[i - 1]):
            steps.append((i, j + 1))
        return any(
            _same_part(left[a - 1], right[b - 1]) and reachable(a, b) for a, b in steps
        )

    return reachable(0, 0)


def ambiguous_key(shape):
    """Whether two rows of the shape can get the same id: with two columns that can hold `_`, `a_b` and `c` read as `a` and `b_c`."""
    return sum(values.splits for values in shape.key) > 1


def ambiguous_pairs(shapes):
    """The names of the shapes whose rows can get the same id only when a key value contains `_`, in pairs."""
    return [
        (first.name, second.name)
        for index, first in enumerate(shapes)
        for second in shapes[index + 1 :]
        if _shared_id(first, second) is None and _can_share_id(first, second)
    ]


def ambiguous_ids_warning(names):
    """What a sync logs for the tables in `names`, whose rows share an id for some key values."""
    return (
        f"Rows of {'; '.join(names)} get the same document id for some key values: the id is the table name and the primary key values joined by '_', "
        "so a value that contains '_' reads like two values or like a part of a table name. One document then replaces the other. "
        f"Turn on '{DECONFLICTED_IDS_LABEL}' to give every row its own id."
    )


def same_field_key_warning(table, columns):
    """What a sync logs for a table whose key has the columns in `columns`, which get the same field name."""
    return (
        f"Rows of table '{table}' get the same document id when they only differ in one of the key columns {', '.join(columns)}: "
        "the columns have the same name in lower case, so the id has the value of one of them for each. One document then replaces the other. "
        f"Turn on '{DECONFLICTED_IDS_LABEL}' to give every row its own id."
    )


def related_id_prefixes(prefixes):
    """The names in `prefixes`, a mapping of name to id prefix, whose ids can only collide with those of another name:
    `_` separates the parts of an id, and one prefix continues where the other one ends."""
    parts = {name: prefix.split("_") for name, prefix in prefixes.items()}
    by_length = sorted(parts, key=lambda name: len(parts[name]))
    related = set()
    for index, shorter in enumerate(by_length):
        short = parts[shorter]
        for longer in by_length[index + 1 :]:
            if parts[longer][: len(short)] == short:
                related.update((shorter, longer))
    return related


def check_document_ids(shapes):
    """Raises `DocumentIdCollisionError` if rows of two of the `IdShape`s can get the same document id.

    One document would replace the other without an error, in every sync mode.
    """
    collisions = []
    for index, first in enumerate(shapes):
        for second in shapes[index + 1 :]:
            shared = _shared_id(first, second)
            if shared is not None:
                collisions.append(
                    f"{first.name} and {second.name} (both can produce '{shared}')"
                )
    if collisions:
        msg = (
            f"Rows of different tables can get the same document id: {'; '.join(collisions[:5])}"
            f"{f' and {len(collisions) - 5} more pairs' if len(collisions) > 5 else ''}. "
            "The id is the table name and the primary key values joined by '_', and one document would replace the other, "
            "so nothing is synced. Rename one table of each pair, sync them with separate connectors into separate indices, "
            f"or turn on '{DECONFLICTED_IDS_LABEL}'."
        )
        raise DocumentIdCollisionError(msg)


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

    async def _check_table_ids(self, prefixes, key_values):
        """Raises `DocumentIdCollisionError` if rows of two tables can get the same document id.

        `prefixes` maps a table to the text of its ids before the key values.
        `key_values` returns the `IdValues` of the key columns of a table, in the order an id has them.
        """
        if self._deconflicted_ids:
            return
        shapes = []
        for table in sorted(related_id_prefixes(prefixes)):
            key = await key_values(table)
            if key:
                shapes.append(IdShape(f"table '{table}'", prefixes[table], tuple(key)))
        check_document_ids(shapes)
        self._warn_ambiguous_ids(
            f"{first} and {second}" for first, second in ambiguous_pairs(shapes)
        )

    async def _warn_ambiguous_key(self, table, key_values, key_columns=()):
        """Logs if two rows of the table can get the same document id. Only a key of several columns can do that."""
        if self._deconflicted_ids:
            return
        same_field = same_field_columns(key_columns)
        warned = self.__dict__.setdefault("_same_field_keys", set())
        if same_field and table not in warned:
            warned.add(table)
            self._logger.warning(same_field_key_warning(table, same_field))
        shape = IdShape(f"table '{table}'", "", tuple(await key_values(table)))
        if ambiguous_key(shape):
            self._warn_ambiguous_ids([shape.name])

    def _check_query_ids(self, queries):
        """Raises `DocumentIdCollisionError` if rows of two advanced rule queries can get the same document id.

        `queries` are triples of the tables of a rule, their id prefix and the number of id columns. Queries on the same tables share ids.
        """
        if self._deconflicted_ids:
            return
        shapes = {}
        for tables, prefix, id_columns in queries:
            shapes[tuple(sorted(tables)), id_columns] = IdShape(
                f"the query on {', '.join(sorted(tables))}",
                prefix,
                (ID_ANY,) * id_columns,
            )
        check_document_ids(list(shapes.values()))


async def fetch(
    cursor_func,
    fetch_columns=False,
    fetch_size=DEFAULT_FETCH_SIZE,
    retry_count=DEFAULT_RETRY_COUNT,
    blocking=False,
):
    """Yields the rows of the cursor that `cursor_func` opens.

    Args:
        blocking (bool): The cursor reads from the network when it fetches, so fetch in a thread.
    """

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
        # sending back column names if required
        if fetch_columns:
            yield cursor.keys()

        while True:
            if blocking:
                rows = await asyncio.get_running_loop().run_in_executor(
                    None, _fetchmany, cursor
                )
            else:
                rows = _fetchmany(cursor)
            rows_length = len(rows)

            if not rows_length:
                break

            for row in rows:
                yield row

            if rows_length < fetch_size:
                break

            await asyncio.sleep(0)

    async for result in _execute():
        yield result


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
    def all_schemas(self):
        """Query to get all schemas of database"""
        pass
