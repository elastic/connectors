#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from dataclasses import replace

from connectors.sources.shared.database.sql_source import (
    DATETIME,
    NUMERIC,
    OTHER,
    POSITION_COLUMN,
    Column,
    SqlQueries,
)

INTEGER_TYPES = ("tinyint", "smallint", "mediumint", "int", "bigint", "year")
BINARY_TYPES = ("binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob")
BINARY = "BINARY"


class MySQLQueries(SqlQueries):
    def quote(self, name):
        return "`" + name.replace("`", "``") + "`"

    def parameter(self, index):
        return f"%(key_{index})s"

    def position_text(self, column):
        if column.type == BINARY:
            return f"HEX({self.quote(column.name)})"
        return f"CAST({self.quote(column.name)} AS CHAR)"

    def position_value(self, column, index):
        parameter = self.parameter(index)
        if column.type == BINARY:
            return f"UNHEX({parameter})"
        if column.type is None:
            # A string parameter takes the collation of the column it is compared with, a cast would not.
            return parameter
        return f"CAST({parameter} AS {column.type})"

    def minus(self, value, column, overlap):
        if column.category == DATETIME:
            return f"{value} - INTERVAL {overlap} SECOND"
        return f"{value} - {overlap}"

    def table_columns(self):
        return (
            "SELECT c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE, c.NUMERIC_PRECISION, c.NUMERIC_SCALE, k.ORDINAL_POSITION "
            "FROM INFORMATION_SCHEMA.COLUMNS c "
            "LEFT JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k ON k.TABLE_SCHEMA = c.TABLE_SCHEMA AND k.TABLE_NAME = c.TABLE_NAME "
            "AND k.COLUMN_NAME = c.COLUMN_NAME AND k.CONSTRAINT_NAME = 'PRIMARY' "
            "WHERE c.TABLE_SCHEMA = %s AND c.TABLE_NAME = %s ORDER BY c.ORDINAL_POSITION"
        )

    def column(self, name, data_type, column_type, precision, scale, key_position):
        column = self._column(
            name, data_type, column_type, precision, scale, key_position
        )
        return replace(column, source_type=column_type)

    def _column(self, name, data_type, column_type, precision, scale, key_position):
        data_type = data_type.lower()
        if data_type in INTEGER_TYPES:
            signed = "UNSIGNED" if "unsigned" in column_type.lower() else "SIGNED"
            return Column(name, signed, NUMERIC, key_position)
        if data_type == "decimal":
            return Column(name, f"DECIMAL({precision},{scale})", NUMERIC, key_position)
        if data_type in ("float", "double"):
            return Column(name, data_type.upper(), NUMERIC, key_position)
        if data_type in ("datetime", "timestamp"):
            return Column(name, "DATETIME(6)", DATETIME, key_position)
        if data_type == "date":
            return Column(name, "DATE", DATETIME, key_position)
        if data_type == "time":
            return Column(name, "TIME(6)", OTHER, key_position)
        if data_type in BINARY_TYPES:
            return Column(name, BINARY, OTHER, key_position)
        return Column(name, None, OTHER, key_position)

    def table_data(self, database, table, order_by, limit, where=None):
        """Query to get one page of the table in the order of `order_by`, with the position of every row in the last columns"""
        where = f" WHERE {where}" if where else ""
        return (
            f"SELECT t.*, {self.position_columns(order_by)} "
            f"FROM {self.quote(database)}.{self.quote(table)} t{where} "
            f"ORDER BY {self.order(order_by)} LIMIT {limit}"
        )

    def cursor_high_water(self, database, table, column):
        name = self.quote(column.name)
        return (
            f"SELECT {self.position_text(column)} AS {self.quote(POSITION_COLUMN)} "
            f"FROM {self.quote(database)}.{self.quote(table)} "
            f"WHERE {name} IS NOT NULL ORDER BY {name} DESC LIMIT 1"
        )

    def can_select_every_table(self):
        """Query that returns a row when the user reads the whole database, so no table can be hidden from it"""
        grantee = "CONCAT('''', SUBSTRING_INDEX(CURRENT_USER(), '@', 1), '''@''', SUBSTRING_INDEX(CURRENT_USER(), '@', -1), '''')"
        return (
            f"SELECT 1 FROM INFORMATION_SCHEMA.USER_PRIVILEGES WHERE PRIVILEGE_TYPE = 'SELECT' AND GRANTEE = {grantee} "
            "UNION ALL "
            f"SELECT 1 FROM INFORMATION_SCHEMA.SCHEMA_PRIVILEGES WHERE PRIVILEGE_TYPE = 'SELECT' AND GRANTEE = {grantee} AND %s LIKE TABLE_SCHEMA "
            "LIMIT 1"
        )
