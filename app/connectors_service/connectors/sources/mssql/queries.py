#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

from connectors.sources.shared.database.generic_database import Queries
from connectors.sources.shared.database.sql_source import (
    DATETIME,
    NUMERIC,
    OTHER,
    POSITION_COLUMN,
    Column,
    SqlQueries,
)

# Connector will skip the below tables if it gets from the input
TABLES_TO_SKIP = {"msdb": ["sysutility_ucp_configuration_internal"]}


NUMERIC_TYPES = (
    "tinyint",
    "smallint",
    "int",
    "bigint",
    "decimal",
    "numeric",
    "float",
    "real",
    "money",
    "smallmoney",
)
DATETIME_TYPES = ("date", "datetime", "datetime2", "smalldatetime", "datetimeoffset")
BINARY_STYLE = 1
# CONVERT styles that keep every digit of a value.
TEXT_STYLES = {
    **dict.fromkeys((*DATETIME_TYPES, "time"), 126),
    "float": 3,
    "real": 3,
    "money": 2,
    "smallmoney": 2,
    "binary": BINARY_STYLE,
    "varbinary": BINARY_STYLE,
}


class MSSQLQueries(Queries, SqlQueries):
    """Class contains methods which return query"""

    def quote(self, name):
        return "[" + name.replace("]", "]]") + "]"

    def _style(self, column):
        return TEXT_STYLES.get(column.type.partition("(")[0])

    def position_text(self, column):
        name = self.quote(column.name)
        style = self._style(column)
        if style is None:
            return f"CAST({name} AS nvarchar(4000))"
        if style == BINARY_STYLE:
            # rowversion only converts to text as the binary(8) it is.
            name = f"CAST({name} AS {column.type})"
        return f"CONVERT(nvarchar(4000), {name}, {style})"

    def position_value(self, column, index):
        parameter = self.parameter(index)
        style = self._style(column)
        if style is None:
            return f"CAST({parameter} AS {column.type})"
        return f"CONVERT({column.type}, {parameter}, {style})"

    def minus(self, value, column, overlap):
        if column.type == "date":
            return f"DATEADD(second, -{overlap}, CAST({value} AS datetime2))"
        if column.category == DATETIME:
            return f"DATEADD(second, -{overlap}, {value})"
        return f"{value} - {overlap}"

    def _table(self, schema, table):
        return f"{self.quote(schema)}.{self.quote(table)}"

    def table_columns(self, schema, table):
        """Query to get name, type, length, precision, scale and primary key position of every column"""
        name = self._table(schema, table).replace("'", "''")
        return (
            "SELECT c.name, TYPE_NAME(c.system_type_id), c.max_length, c.precision, c.scale, k.key_ordinal "
            "FROM sys.columns c "
            "LEFT JOIN (SELECT ic.object_id, ic.column_id, ic.key_ordinal FROM sys.indexes i "
            "JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id "
            "WHERE i.is_primary_key = 1) k ON k.object_id = c.object_id AND k.column_id = c.column_id "
            f"WHERE c.object_id = OBJECT_ID(N'{name}') ORDER BY c.column_id"
        )

    def column(self, name, type_, max_length, precision, scale, key_position):
        category = OTHER
        if type_ in NUMERIC_TYPES:
            category = NUMERIC
        elif type_ in DATETIME_TYPES:
            category = DATETIME

        if type_ in ("char", "varchar", "binary", "varbinary"):
            type_ += f"({'max' if max_length == -1 else max_length})"
        elif type_ in ("nchar", "nvarchar"):
            type_ += f"({'max' if max_length == -1 else max_length // 2})"
        elif type_ in ("decimal", "numeric"):
            type_ += f"({precision},{scale})"
        elif type_ in ("datetime2", "datetimeoffset", "time"):
            type_ += f"({scale})"
        elif type_ == "timestamp":
            # rowversion, which no text converts to.
            type_ = "binary(8)"
        return Column(name, type_, category, key_position)

    def cursor_high_water(self, schema, table, column):
        name = self.quote(column.name)
        return (
            f"SELECT TOP (1) {self.position_text(column)} AS {self.quote(POSITION_COLUMN)} "
            f"FROM {self._table(schema, table)} WHERE {name} IS NOT NULL ORDER BY {name} DESC"
        )

    def sees_every_table(self, schema):
        """Query that returns 1 when the catalog shows the user every table of the schema, whatever its privileges on them"""
        return f"SELECT HAS_PERMS_BY_NAME(N'{self.quote(schema)}', 'SCHEMA', 'VIEW DEFINITION')"

    def existing_tables(self, schema):
        return (
            "SELECT o.name FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id "
            f"WHERE s.name = N'{schema}' AND o.type IN ('U', 'V')"
        )

    def ping(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to ping source"""
        return "SELECT 1+1"

    def all_tables(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get all tables"""
        return f"SELECT table_name FROM information_schema.tables WHERE TABLE_SCHEMA = '{kwargs['schema']}'"

    def table_primary_key(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get the primary key"""
        return f"SELECT C.COLUMN_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS T JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE C ON C.CONSTRAINT_NAME=T.CONSTRAINT_NAME WHERE C.TABLE_NAME='{kwargs['table']}' and C.TABLE_SCHEMA='{kwargs['schema']}' and T.CONSTRAINT_TYPE='PRIMARY KEY'"

    def table_data(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get one page of the table in the order of `order_by`, with the position of every row in the last columns"""
        order_by = kwargs["order_by"]
        where = f" WHERE {kwargs['where']}" if kwargs.get("where") else ""
        return (
            f"SELECT TOP ({kwargs['limit']}) t.*, {self.position_columns(order_by)} "
            f"FROM {self._table(kwargs['schema'], kwargs['table'])} t{where} ORDER BY {self.order(order_by)}"
        )

    def table_last_update_time(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get the last update time of the table

        The view has a row for every index of every database on the server, and
        an object_id is only unique within its database, so restrict it to the
        current database and take the latest update across the table's indexes.
        """
        return f"SELECT MAX(last_user_update) FROM sys.dm_db_index_usage_stats WHERE database_id=DB_ID() AND object_id=object_id('{kwargs['schema']}.{kwargs['table']}')"

    def all_schemas(self):
        """Query to get all schemas of database"""
        pass
