#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

import re

from connectors.sources.shared.database.generic_database import Queries
from connectors.sources.shared.database.sql_source import (
    DATETIME,
    NUMERIC,
    OTHER,
    POSITION_COLUMN,
    Column,
    SqlQueries,
)

NUMERIC_TYPES = ("NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE")
DATE_FORMAT = "YYYY-MM-DD HH24:MI:SS"
TIMESTAMP_FORMAT = f"{DATE_FORMAT}.FF9"
TIMESTAMP_TZ_FORMAT = f"{TIMESTAMP_FORMAT} TZH:TZM"


def _dictionary_name(identifier):
    """Return the name under which Oracle's data dictionary stores ``identifier``.

    Oracle stores a nonquoted identifier in uppercase and a quoted one as written,
    so ``employees`` is looked up as ``EMPLOYEES`` and ``"MyTable"`` as ``MyTable``.
    """
    if len(identifier) >= 2 and identifier[0] == '"' and identifier[-1] == '"':
        return identifier[1:-1]
    return identifier.upper()


class OracleQueries(Queries, SqlQueries):
    """Class contains methods which return query"""

    def quote(self, name):
        return f'"{name}"'

    def _conversion(self, column):
        """The functions that turn a column into text and text into a value of the column, and their format"""
        if column.type == "DATE":
            return "TO_CHAR", "TO_DATE", DATE_FORMAT
        if column.type == "TIMESTAMP WITH TIME ZONE":
            return "TO_CHAR", "TO_TIMESTAMP_TZ", TIMESTAMP_TZ_FORMAT
        if column.type.startswith("TIMESTAMP"):
            return "TO_CHAR", "TO_TIMESTAMP", TIMESTAMP_FORMAT
        if column.type in NUMERIC_TYPES:
            return "TO_CHAR", "TO_NUMBER", None
        if column.type == "RAW":
            return "RAWTOHEX", "HEXTORAW", None
        return None, None, None

    def _convert(self, function, value, format_):
        if function is None:
            return value
        if format_ is None:
            return f"{function}({value})"
        return f"{function}({value}, '{format_}')"

    def position_text(self, column):
        to_text, _, format_ = self._conversion(column)
        return self._convert(to_text, self.quote(column.name), format_)

    def position_value(self, column, index):
        _, to_value, format_ = self._conversion(column)
        return self._convert(to_value, self.parameter(index), format_)

    def minus(self, value, column, overlap):
        if column.category == DATETIME:
            return f"{value} - NUMTODSINTERVAL({overlap}, 'SECOND')"
        return f"{value} - {overlap}"

    def table_columns(self, user, table):
        """Query to get name, type and primary key position of every column"""
        return (
            "SELECT c.column_name, c.data_type, k.position FROM all_tab_columns c "
            "LEFT JOIN (SELECT cols.owner, cols.table_name, cols.column_name, cols.position "
            "FROM all_constraints cons JOIN all_cons_columns cols ON cons.constraint_name = cols.constraint_name AND cons.owner = cols.owner "
            "WHERE cons.constraint_type = 'P') k ON k.owner = c.owner AND k.table_name = c.table_name AND k.column_name = c.column_name "
            f"WHERE c.owner = UPPER('{user}') AND c.table_name = '{_dictionary_name(table)}' ORDER BY c.column_id"
        )

    def column(self, name, type_, key_position):
        # The dictionary reports the precision with the type, as in TIMESTAMP(6) WITH TIME ZONE.
        type_ = re.sub(r"\(\d+\)", "", type_)
        category = OTHER
        if type_ in NUMERIC_TYPES:
            category = NUMERIC
        elif type_ == "DATE" or type_.startswith("TIMESTAMP"):
            category = DATETIME
        return Column(name, type_, category, key_position)

    def cursor_high_water(self, table, column):
        name = self.quote(column.name)
        return (
            f"SELECT {self.position_text(column)} AS {self.quote(POSITION_COLUMN)} FROM {table} "
            f"WHERE {name} IS NOT NULL ORDER BY {name} DESC FETCH FIRST 1 ROWS ONLY"
        )

    def ping(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to ping source"""
        return "SELECT 1+1 FROM DUAL"

    def all_tables(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get all tables"""
        return (
            f"SELECT TABLE_NAME FROM all_tables where OWNER = UPPER('{kwargs['user']}')"
        )

    def table_primary_key(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get the primary key"""
        # The data queries use the configured name as written, so look the table
        # up under the name Oracle resolves that identifier to.
        return f"SELECT cols.column_name FROM all_constraints cons, all_cons_columns cols WHERE cols.table_name = '{_dictionary_name(kwargs['table'])}' AND cons.constraint_type = 'P' AND cons.constraint_name = cols.constraint_name AND cons.owner = UPPER('{kwargs['user']}') AND cons.owner = cols.owner ORDER BY cols.table_name, cols.position"

    def table_data(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get one page of the table in the order of `order_by`, with the position of every row in the last columns"""
        order_by = kwargs["order_by"]
        where = f" WHERE {kwargs['where']}" if kwargs.get("where") else ""
        return (
            f"SELECT t.*, {self.position_columns(order_by)} FROM {kwargs['table']} t{where} "
            f"ORDER BY {self.order(order_by)} FETCH FIRST {kwargs['limit']} ROWS ONLY"
        )

    def table_last_update_time(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get the last update time of the table"""
        return f"SELECT SCN_TO_TIMESTAMP(MAX(ora_rowscn)) from {kwargs['table']}"

    def all_schemas(self):
        """Query to get all schemas of database"""
        pass  # Multiple schemas not supported in Oracle
