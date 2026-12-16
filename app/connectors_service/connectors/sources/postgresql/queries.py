#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from connectors.sources.postgresql.replication import quote_identifier, quote_literal
from connectors.sources.shared.database.generic_database import Queries

POSITION_COLUMN = "_sync_position"
KEY_COLUMN = "_sync_key"
# pg_type.typcategory
DATETIME_CATEGORY = "D"
NUMERIC_CATEGORY = "N"


def escape_colons(sql):
    """SQLAlchemy reads `:name` as a parameter, also inside a quoted name."""
    return sql.replace(":", "\\:")


def ident(name):
    return escape_colons(quote_identifier(name))


def literal(value):
    return escape_colons(quote_literal(value))


def relation(schema, table):
    return f"{ident(schema)}.{ident(table)}"


def regclass(schema, table):
    return f"CAST({literal(quote_identifier(schema) + '.' + quote_identifier(table))} AS regclass)"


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
            f'SELECT *, ARRAY[{position}] AS "{POSITION_COLUMN}" '
            f"FROM {relation(kwargs['schema'], kwargs['table'])}{where} "
            f"ORDER BY {columns} LIMIT {kwargs['limit']}"
        )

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
        """Query to get the highest value of a column as text"""
        column = ident(kwargs["column"].name)
        return (
            # Unnamed, the text would get the name of the column and ORDER BY would sort by it.
            f'SELECT CAST({column} AS text) AS "{POSITION_COLUMN}" FROM {relation(kwargs["schema"], kwargs["table"])} '
            f"WHERE {column} IS NOT NULL ORDER BY {column} DESC LIMIT 1"
        )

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
            f"SELECT k.*, t.* FROM (SELECT {typed} FROM unnest({arrays}) AS u({texts})) AS k "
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
        """Query to get name, oid, replica identity, primary key columns and replica identity index columns of every table of the schema"""
        index_columns = (
            "(SELECT array_agg(CAST(a.attname AS text) ORDER BY array_position(i.indkey, a.attnum)) "
            "FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
            "WHERE i.indrelid = c.oid AND i.{flag})"
        )
        return (
            f"SELECT CAST(c.relname AS text), CAST(c.oid AS bigint), CAST(c.relreplident AS text), "
            f"{index_columns.format(flag='indisprimary')}, {index_columns.format(flag='indisreplident')} "
            f"FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = {literal(kwargs['schema'])} AND c.relkind = 'r'"
        )

    def publication(self, **kwargs):
        """Query to get whether a publication covers all tables and whether it publishes every kind of change"""
        return (
            f"SELECT puballtables, pubinsert AND pubupdate AND pubdelete AND pubtruncate "
            f"FROM pg_publication WHERE pubname = {literal(kwargs['name'])}"
        )

    def publication_tables(self, **kwargs):
        return (
            f"SELECT CAST(schemaname AS text), CAST(tablename AS text) "
            f"FROM pg_publication_tables WHERE pubname = {literal(kwargs['name'])}"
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
