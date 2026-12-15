#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from connectors.sources.shared.database.generic_database import Queries

POSITION_COLUMN = "_sync_position"
# pg_type.typcategory
DATETIME_CATEGORY = "D"
NUMERIC_CATEGORY = "N"


class PostgreSQLQueries(Queries):
    """Class contains methods which return query"""

    def ping(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to ping source"""
        return "SELECT 1+1"

    def all_tables(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get all tables"""
        return f"SELECT table_name FROM information_schema.tables WHERE table_catalog = '{kwargs['database']}' and table_schema = '{kwargs['schema']}'"

    def table_primary_key(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get the primary key"""
        return (
            f"SELECT a.attname AS c "
            f"FROM pg_index i "
            f"JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
            f"JOIN pg_class t ON t.oid = i.indrelid "
            f"JOIN pg_constraint c ON c.conindid = i.indexrelid "
            f"""WHERE i.indrelid = '"{kwargs["schema"]}"."{kwargs["table"]}"'::regclass """
            f"AND t.relkind = 'r' "
            f"AND c.contype = 'p' "
            f"ORDER BY array_position(i.indkey, a.attnum)"
        )

    def existing_tables(self, **kwargs):
        """Query to get every relation of the schema, whatever the privileges of the user"""
        return (
            f"SELECT c.relname FROM pg_catalog.pg_class c "
            f"JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = '{kwargs['schema']}'"
        )

    def table_columns(self, **kwargs):
        """Query to get name, type, type category and primary key position of every column"""
        return (
            f"SELECT a.attname, format_type(a.atttypid, a.atttypmod), CAST(t.typcategory AS text), array_position(i.indkey, a.attnum) "
            f"FROM pg_attribute a "
            f"JOIN pg_type t ON t.oid = a.atttypid "
            f"JOIN pg_class c ON c.oid = a.attrelid "
            f"LEFT JOIN pg_index i ON i.indrelid = a.attrelid AND i.indisprimary AND a.attnum = ANY(i.indkey) AND c.relkind = 'r' "
            f"""WHERE a.attrelid = '"{kwargs["schema"]}"."{kwargs["table"]}"'::regclass """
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
            f"WHERE n.nspname = '{kwargs['schema']}' AND c.relkind = 'r' "
            f"AND has_table_privilege(c.oid, 'SELECT') "
            f"AND a.attnum > 0 AND NOT a.attisdropped "
            f"ORDER BY c.relname, a.attnum"
        )

    def table_data(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get one page of the table in the order of `order_by`.

        The last column of the result is the position of the row: its `order_by` values as text.
        """
        columns = ", ".join(f'"{column.name}"' for column in kwargs["order_by"])
        position = ", ".join(
            f'CAST("{column.name}" AS text)' for column in kwargs["order_by"]
        )
        where = f" WHERE {kwargs['where']}" if kwargs.get("where") else ""
        return (
            f'SELECT *, ARRAY[{position}] AS "{POSITION_COLUMN}" '
            f'FROM "{kwargs["schema"]}"."{kwargs["table"]}"{where} '
            f"ORDER BY {columns} LIMIT {kwargs['limit']}"
        )

    def after(self, columns):
        """Condition for the rows after a position"""
        names = ", ".join(f'"{column.name}"' for column in columns)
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
        return f'"{column.name}" >= {value}'

    def has_cursor(self, column):
        return f'"{column.name}" IS NOT NULL'

    def cursor_high_water(self, **kwargs):
        """Query to get the highest value of a column as text"""
        column = kwargs["column"].name
        return (
            # Unnamed, the text would get the name of the column and ORDER BY would sort by it.
            f'SELECT CAST("{column}" AS text) AS "{POSITION_COLUMN}" FROM "{kwargs["schema"]}"."{kwargs["table"]}" '
            f'WHERE "{column}" IS NOT NULL ORDER BY "{column}" DESC LIMIT 1'
        )

    def position_parameters(self, position):
        return {f"key_{index}": value for index, value in enumerate(position)}

    def _position_value(self, column, index):
        # The driver wants a parameter in the Python type of its SQL type, and a position is stored as text.
        return f"CAST(CAST(:key_{index} AS text) AS {column.type})"

    def all_schemas(self):
        """Query to get all schemas of database"""
        pass
