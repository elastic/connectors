#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import re

from connectors.sources.postgresql.replication import quote_identifier, quote_literal
from connectors.sources.shared.database.generic_database import Queries

POSITION_COLUMN = "_sync_position"
KEY_COLUMN = "_sync_key"
OVERSIZED_COLUMN = "_sync_oversized"
# Types with a NaN, which sorts above every number.
NAN_TYPES = ("real", "double precision", "numeric")
# pg_type.typcategory
DATETIME_CATEGORY = "D"
NUMERIC_CATEGORY = "N"
# Categories and types whose values are small whatever they hold: numbers, dates, booleans, time spans, network addresses and enums.
SMALL_CATEGORIES = ("N", "D", "B", "T", "I", "E")
SMALL_TYPES = (
    "uuid",
    "name",
    '"char"',
    "oid",
    "pg_lsn",
    "point",
    "line",
    "lseg",
    "box",
    "circle",
    "macaddr",
    "macaddr8",
)
# Text of these types is cut at the limit, values of other types above it are left out.
CUT_TYPES = ("text", "citext")
# pg_column_size is the stored size, which compression can make this much smaller than the value.
COMPRESSION_GUARD = 100
CHARACTER_LENGTH = re.compile(r"character(?: varying)?\((\d+)\)")


def escape_colons(sql):
    """SQLAlchemy reads `:name` as a parameter, also inside a quoted name."""
    return sql.replace(":", "\\:")


def ident(name):
    return escape_colons(quote_identifier(name))


def literal(value):
    return escape_colons(quote_literal(value))


def relation(schema, table):
    """A table without the rows of the tables that inherit from it, which are streams of their own."""
    return f"ONLY {ident(schema)}.{ident(table)}"


def regclass(schema, table):
    return f"CAST({literal(quote_identifier(schema) + '.' + quote_identifier(table))} AS regclass)"


def _python_limits(type_):
    """Condition for the values of a date or time type that `datetime` can hold, `None` for other types."""
    if type_ == "date":
        return (
            "{c} BETWEEN DATE '0001-01-01' AND DATE '9999-12-31' OR NOT isfinite({c})"
        )
    if type_.startswith("timestamp") and type_.endswith("without time zone"):
        return "{c} BETWEEN TIMESTAMP '0001-01-01' AND TIMESTAMP '9999-12-31 23\\:59\\:59.999999' OR NOT isfinite({c})"
    if type_.startswith("timestamp") and type_.endswith("with time zone"):
        return "{c} BETWEEN TIMESTAMPTZ '0001-01-01 00\\:00\\:00+00' AND TIMESTAMPTZ '9999-12-31 23\\:59\\:59.999999+00' OR NOT isfinite({c})"
    if type_.startswith("time") and type_.endswith("without time zone"):
        return "{c} < TIME '24\\:00\\:00'"
    if type_.startswith("time") and type_.endswith("with time zone"):
        return "CAST({c} AS time) < TIME '24\\:00\\:00'"
    return None


def _fits(type_, limit):
    """Whether a character type with a length can't hold more than `limit` bytes."""
    length = CHARACTER_LENGTH.fullmatch(type_)
    return length is not None and int(length.group(1)) * 4 <= limit


def _oversized(type_, name, limit):
    """Condition for a value of more than `limit` bytes, and the expression for what is indexed of such a value."""
    if type_ in CUT_TYPES or type_.startswith("character varying"):
        return (
            f"octet_length({name}) > {limit}",
            f"left(CAST({name} AS text), {limit})",
        )
    if type_ == "bytea":
        return f"octet_length({name}) > {limit}", "NULL"
    # The text is only built for a value whose stored size leaves a doubt.
    stored = f"pg_column_size({name})"
    return (
        f"({stored} > {limit} OR ({stored} > {limit // COMPRESSION_GUARD} AND octet_length(CAST({name} AS text)) > {limit}))",
        "NULL",
    )


def _cursor_ceiling(type_):
    """The highest value of a date or time type that is surely not in the future, `None` for other types.

    A cursor that is saved above it hides every row that changes until then. Without a time zone the
    values can be the wall clock of any place, and no clock is more than 14 hours ahead of UTC.
    """
    wall_clock = "(now() AT TIME ZONE 'UTC') + interval '14 hours'"
    if type_.startswith("timestamp") and type_.endswith("with time zone"):
        return "now()"
    if type_.startswith("timestamp") and type_.endswith("without time zone"):
        return wall_clock
    if type_ == "date":
        return f"CAST({wall_clock} AS date)"
    return None


class PostgreSQLQueries(Queries):
    """Class contains methods which return query"""

    def ping(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to ping source"""
        return "SELECT 1+1"

    def all_tables(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get all tables"""
        return f"SELECT table_name FROM information_schema.tables WHERE table_catalog = {literal(kwargs['database'])} and table_schema = {literal(kwargs['schema'])}"

    def table_primary_key(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get the primary key"""
        return (
            f"SELECT a.attname AS c "
            f"FROM pg_index i "
            f"JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
            f"JOIN pg_class t ON t.oid = i.indrelid "
            f"JOIN pg_constraint c ON c.conindid = i.indexrelid "
            f"WHERE i.indrelid = {regclass(kwargs['schema'], kwargs['table'])} "
            f"AND t.relkind = 'r' "
            f"AND c.contype = 'p' "
            f"ORDER BY array_position(i.indkey, a.attnum)"
        )

    def existing_tables(self, **kwargs):
        """Query to get every relation of the schema, whatever the privileges of the user"""
        return (
            f"SELECT c.relname FROM pg_catalog.pg_class c "
            f"JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = {literal(kwargs['schema'])}"
        )

    def unreadable_tables(self, **kwargs):
        """Query to get the tables of the schema the user may not read completely"""
        return (
            f"SELECT c.relname FROM pg_catalog.pg_class c "
            f"JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = {literal(kwargs['schema'])} AND c.relkind = 'r' "
            f"AND NOT has_table_privilege(c.oid, 'SELECT')"
        )

    def table_columns(self, **kwargs):
        """Query to get name, type, type category and primary key position of every column"""
        return (
            f"SELECT a.attname, format_type(a.atttypid, a.atttypmod), CAST(t.typcategory AS text), array_position(i.indkey, a.attnum) "
            f"FROM pg_attribute a "
            f"JOIN pg_type t ON t.oid = a.atttypid "
            f"JOIN pg_class c ON c.oid = a.attrelid "
            f"LEFT JOIN pg_index i ON i.indrelid = a.attrelid AND i.indisprimary AND a.attnum = ANY(i.indkey) AND c.relkind = 'r' "
            f"WHERE a.attrelid = {regclass(kwargs['schema'], kwargs['table'])} "
            f"AND a.attnum > 0 AND NOT a.attisdropped "
            f"ORDER BY a.attnum"
        )

    def schema_columns(self, **kwargs):
        """Query to get the columns of every table of the schema the user may read, as in `table_columns` after the table name"""
        return (
            f"SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), CAST(t.typcategory AS text), array_position(i.indkey, a.attnum) "
            f"FROM pg_class c "
            f"JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"JOIN pg_attribute a ON a.attrelid = c.oid "
            f"JOIN pg_type t ON t.oid = a.atttypid "
            f"LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary AND a.attnum = ANY(i.indkey) "
            f"WHERE n.nspname = {literal(kwargs['schema'])} AND c.relkind = 'r' "
            f"AND has_table_privilege(c.oid, 'SELECT') "
            f"AND a.attnum > 0 AND NOT a.attisdropped "
            f"ORDER BY c.relname, a.attnum"
        )

    def table_data(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get one page of the table in the order of `order_by`.

        The last column of the result is the position of the row: its `order_by` values as text.
        """
        columns = ", ".join(ident(column.name) for column in kwargs["order_by"])
        position = ", ".join(
            f"CAST({ident(column.name)} AS text)" for column in kwargs["order_by"]
        )
        where = f" WHERE {kwargs['where']}" if kwargs.get("where") else ""
        return (
            f'SELECT {kwargs.get("select") or "*"}, ARRAY[{position}] AS "{POSITION_COLUMN}" '
            f"FROM {relation(kwargs['schema'], kwargs['table'])}{where} "
            f"ORDER BY {columns} LIMIT {kwargs['limit']}"
        )

    def row_values(self, columns, keep, alias=None, limit=0, in_range=False):
        """Select list for the rows of a table, `None` when every column is selected as it is.

        With `limit`, a value of more than that many bytes is cut or left out, and the last column of the list
        names the columns of the row this was done to. With `in_range`, date and time values outside the range
        of Python are `NULL`. The columns in `keep` are selected as they are.
        """
        prefix = f"{alias}." if alias else ""
        selected, oversized = [], []
        for column in columns:
            name = prefix + ident(column.name)
            small = (
                column in keep
                or column.category in SMALL_CATEGORIES
                or column.type in SMALL_TYPES
                or _fits(column.type, limit)
            )
            limits = (
                _python_limits(column.type) if in_range and column not in keep else None
            )
            if limits is not None:
                selected.append(
                    f"CASE WHEN {limits.format(c=name)} THEN {name} END AS {ident(column.name)}"
                )
            elif limit and not small:
                over, kept = _oversized(column.type, name, int(limit))
                selected.append(
                    f"CASE WHEN {over} THEN {kept} ELSE {name} END AS {ident(column.name)}"
                )
                oversized.append(f"CASE WHEN {over} THEN {literal(column.name)} END")
            else:
                selected.append(name)
        if oversized:
            selected.append(
                f'array_remove(ARRAY[{", ".join(oversized)}], NULL) AS "{OVERSIZED_COLUMN}"'
            )
        elif not in_range:
            return None
        return ", ".join(selected)

    def after(self, columns):
        """Condition for the rows after a position"""
        names = ", ".join(ident(column.name) for column in columns)
        values = ", ".join(
            self._position_value(column, index) for index, column in enumerate(columns)
        )
        return f"({names}) > ({values})"

    def from_cursor(self, column, overlap=0):
        """Condition for the rows at or after a cursor value, or `overlap` before it"""
        value = self._position_value(column, 0)
        if overlap and column.category == DATETIME_CATEGORY:
            value += f" - make_interval(secs => {int(overlap)})"
        elif overlap and column.category == NUMERIC_CATEGORY:
            value += f" - {int(overlap)}"
        return f"{ident(column.name)} >= {value}"

    def has_cursor(self, column):
        return f"{ident(column.name)} IS NOT NULL"

    def cursor_high_water(self, **kwargs):
        """Query to get the highest value of a column as text, at most its ceiling"""
        column = kwargs["column"]
        name = ident(column.name)
        where = f"{name} IS NOT NULL"
        ceiling = _cursor_ceiling(column.type)
        if ceiling:
            where += f" AND {name} <= {ceiling}"
        if column.type.startswith(NAN_TYPES):
            # Compared as text, numeric has no infinity before PostgreSQL 14.
            where += f" AND CAST({name} AS text) NOT IN ('NaN', 'Infinity')"
        return (
            # Unnamed, the text would get the name of the column and ORDER BY would sort by it.
            f'SELECT CAST({name} AS text) AS "{POSITION_COLUMN}" FROM {relation(kwargs["schema"], kwargs["table"])} '
            f"WHERE {where} ORDER BY {name} DESC LIMIT 1"
        )

    def cursor_ceiling(self, column):
        """Query to get the cursor value in `key_0`, or the ceiling of the column if that is lower. `None` for a type without one."""
        ceiling = _cursor_ceiling(column.type)
        if ceiling is None:
            return None
        return f'SELECT CAST(LEAST({self._position_value(column, 0)}, {ceiling}) AS text) AS "{POSITION_COLUMN}"'

    def rows_by_key(self, **kwargs):
        """Query to get one row per primary key in the array parameters `key_<n>`, which hold the keys as text.

        The first columns of the result are the key in the types of its columns, the others are those of
        the table and `NULL` for a key without a row.
        """
        key = kwargs["key"]
        arrays = ", ".join(f"CAST(:key_{index} AS text[])" for index in range(len(key)))
        texts = ", ".join(f"text_{index}" for index in range(len(key)))
        typed = ", ".join(
            f'CAST(text_{index} AS {escape_colons(column.type)}) AS "{KEY_COLUMN}_{index}"'
            for index, column in enumerate(key)
        )
        join = " AND ".join(
            f't.{ident(column.name)} = k."{KEY_COLUMN}_{index}"'
            for index, column in enumerate(key)
        )
        return (
            f"SELECT k.*, {kwargs.get('select') or 't.*'} FROM (SELECT {typed} FROM unnest({arrays}) AS u({texts})) AS k "
            f"LEFT JOIN {relation(kwargs['schema'], kwargs['table'])} AS t ON {join}"
        )

    def replication_settings(self):
        """Query to get what decides whether the user can stream changes: server version, wal_level,
        standby or not, the replication privilege, membership of rds_replication and max_slot_wal_keep_size"""
        return (
            "SELECT CAST(current_setting('server_version_num') AS integer), current_setting('wal_level'), pg_is_in_recovery(), "
            "(SELECT rolsuper OR rolreplication FROM pg_roles WHERE rolname = current_user), "
            "EXISTS (SELECT 1 FROM pg_roles r WHERE r.rolname = 'rds_replication' AND pg_has_role(current_user, r.oid, 'MEMBER')), "
            "current_setting('max_slot_wal_keep_size', true)"
        )

    def table_identities(self, **kwargs):
        """Query to get name, oid, replica identity, primary key columns, replica identity index columns, persistence,
        whether the primary key has a generated column and whether it is deferrable, for every table of the schema or the one with `oid`"""
        index_columns = (
            "(SELECT array_agg(CAST(a.attname AS text) ORDER BY array_position(i.indkey, a.attnum)) "
            "FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
            "WHERE i.indrelid = c.oid AND i.{flag})"
        )
        generated_key = (
            "EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
            "WHERE i.indrelid = c.oid AND i.indisprimary AND a.attgenerated <> '')"
        )
        return (
            f"SELECT CAST(c.relname AS text), CAST(c.oid AS bigint), CAST(c.relreplident AS text), "
            f"{index_columns.format(flag='indisprimary')}, {index_columns.format(flag='indisreplident')}, "
            f"CAST(c.relpersistence AS text), {generated_key}, "
            f"EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary AND NOT i.indimmediate) "
            f"FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = {literal(kwargs['schema'])} AND c.relkind = 'r'"
            + (f" AND c.oid = {int(kwargs['oid'])}" if kwargs.get("oid") else "")
        )

    def publication(self, **kwargs):
        """Query to get whether a publication covers all tables and whether it publishes every kind of change"""
        return (
            f"SELECT puballtables, pubinsert AND pubupdate AND pubdelete AND pubtruncate "
            f"FROM pg_publication WHERE pubname = {literal(kwargs['name'])}"
        )

    def publication_operations(self, **kwargs):
        """Query to get whether a publication publishes inserts, updates, deletes and truncates"""
        return (
            f"SELECT pubinsert, pubupdate, pubdelete, pubtruncate "
            f"FROM pg_publication WHERE pubname = {literal(kwargs['name'])}"
        )

    def publication_tables(self, **kwargs):
        return (
            f"SELECT CAST(schemaname AS text), CAST(tablename AS text) "
            f"FROM pg_publication_tables WHERE pubname = {literal(kwargs['name'])}"
        )

    def publication_row_filters(self, **kwargs):
        """Query to get the tables a publication only publishes some rows of. Before PostgreSQL 15 there is no such column and no row."""
        return (
            f"SELECT CAST(n.nspname AS text), CAST(c.relname AS text) "
            f"FROM pg_publication p JOIN pg_publication_rel r ON r.prpubid = p.oid "
            f"JOIN pg_class c ON c.oid = r.prrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE p.pubname = {literal(kwargs['name'])} AND to_jsonb(r) ->> 'prqual' IS NOT NULL"
        )

    def partitions(self, **kwargs):
        """Query to get the oids of a partitioned table and of everything below it, nothing for another kind of table"""
        return (
            f"WITH RECURSIVE tree AS ("
            f"SELECT c.oid FROM pg_class c WHERE c.oid = {int(kwargs['oid'])} AND c.relkind = 'p' "
            f"UNION ALL SELECT i.inhrelid FROM pg_inherits i JOIN tree ON i.inhparent = tree.oid) "
            f"SELECT CAST(oid AS bigint) FROM tree"
        )

    def wal_end(self):
        """Query to get how far the log of the server reaches, which on a standby is how far it was replayed"""
        return "SELECT CAST(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END AS text)"

    def synchronized_standby_slots(self):
        """Query to get the physical slots a primary waits for before it sends changes to failover slots, null before PostgreSQL 17"""
        return "SELECT current_setting('synchronized_standby_slots', true)"

    def wal_sender_timeout(self):
        """Query to get wal_sender_timeout in milliseconds"""
        return "SELECT CAST(setting AS bigint) FROM pg_settings WHERE name = 'wal_sender_timeout'"

    def blocking_transactions(self, **kwargs):
        """Query to get the transactions the backend `pid` waits for: kind, pid or name, user, application, state and age in seconds.

        Another user's state and age are only visible to a member of pg_read_all_stats. A prepared transaction holds its locks without a backend.
        """
        pid = int(kwargs["pid"])
        return (
            f"SELECT 'backend', CAST(a.pid AS text), CAST(a.usename AS text), a.application_name, a.state, "
            f"CAST(extract(epoch FROM now() - a.xact_start) AS bigint) "
            f"FROM pg_stat_activity a WHERE a.pid = ANY(pg_blocking_pids({pid})) "
            f"UNION ALL SELECT 'prepared', p.gid, CAST(p.owner AS text), NULL, NULL, "
            f"CAST(extract(epoch FROM now() - p.prepared) AS bigint) "
            f"FROM pg_prepared_xacts p WHERE p.database = current_database() AND 0 = ANY(pg_blocking_pids({pid}))"
        )

    def table_sizes(self, **kwargs):
        """Query to get name, estimated rows and bytes without indexes of every table of the schema. The rows are negative for a table that was never analyzed."""
        return (
            f"SELECT CAST(c.relname AS text), CAST(c.reltuples AS bigint), pg_table_size(c.oid) "
            f"FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = {literal(kwargs['schema'])} AND c.relkind = 'r'"
        )

    def slot_wal_limit(self):
        """Query to get max_slot_wal_keep_size in megabytes, -1 when a slot keeps WAL without a limit"""
        return "SELECT CAST(setting AS bigint) FROM pg_settings WHERE name = 'max_slot_wal_keep_size'"

    def snapshot_xmax(self):
        """Query to get the first transaction id that is not assigned yet"""
        return "SELECT CAST(pg_snapshot_xmax(pg_current_snapshot()) AS text)"

    def snapshot_xmin(self):
        """Query to get the lowest transaction id that is still open"""
        return "SELECT CAST(pg_snapshot_xmin(pg_current_snapshot()) AS text)"

    def transactions_below(self, **kwargs):
        """Query to get the open transactions with an id below `xid`, in the columns of `blocking_transactions`.

        Every transaction with an id holds a lock on it, which every user sees. The id in a lock has 32 bits.
        """
        xid = int(kwargs["xid"]) % 2**32
        return (
            f"SELECT 'backend', CAST(l.pid AS text), CAST(a.usename AS text), a.application_name, a.state, "
            f"CAST(extract(epoch FROM now() - a.xact_start) AS bigint) "
            f"FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
            f"WHERE l.locktype = 'transactionid' AND l.mode = 'ExclusiveLock' AND l.granted AND l.pid <> pg_backend_pid() "
            f"AND CAST(CAST(l.transactionid AS text) AS bigint) < {xid} "
            f"UNION ALL SELECT 'prepared', p.gid, CAST(p.owner AS text), NULL, NULL, "
            f"CAST(extract(epoch FROM now() - p.prepared) AS bigint) "
            f"FROM pg_prepared_xacts p WHERE CAST(CAST(p.transaction AS text) AS bigint) < {xid}"
        )

    def replication_slot(self, **kwargs):
        """Query to get the row of a replication slot as JSON, its columns differ between versions"""
        return f"SELECT CAST(to_jsonb(s) AS text) FROM pg_replication_slots s WHERE slot_name = {literal(kwargs['name'])}"

    def drop_replication_slot(self, **kwargs):
        return (
            f"SELECT CAST(pg_drop_replication_slot({literal(kwargs['name'])}) AS text)"
        )

    def terminate_backend(self, **kwargs):
        return f"SELECT pg_terminate_backend({kwargs['pid']})"

    def position_parameters(self, position):
        return {f"key_{index}": value for index, value in enumerate(position)}

    def _position_value(self, column, index):
        # The driver wants a parameter in the Python type of its SQL type, and a position is stored as text.
        return f"CAST(CAST(:key_{index} AS text) AS {escape_colons(column.type)})"

    def all_schemas(self):
        """Query to get all schemas of database"""
        pass
