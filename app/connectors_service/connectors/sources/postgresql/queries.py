#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from connectors.sources.shared.database.generic_database import Queries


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

    def table_primary_key_types(self, **kwargs):
        """Query to get name, type and type category of the primary key columns"""
        return (
            f"SELECT a.attname, format_type(a.atttypid, a.atttypmod), CAST(ty.typcategory AS text) "
            f"FROM pg_index i "
            f"JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
            f"JOIN pg_type ty ON ty.oid = a.atttypid "
            f"JOIN pg_class t ON t.oid = i.indrelid "
            f"JOIN pg_constraint c ON c.conindid = i.indexrelid "
            f"""WHERE i.indrelid = '"{kwargs["schema"]}"."{kwargs["table"]}"'::regclass """
            f"AND t.relkind = 'r' "
            f"AND c.contype = 'p'"
        )

    def table_data(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get one page of the table in primary key order, starting after a given key"""
        columns = ", ".join(f'"{column}"' for column in kwargs["columns"])
        where = ""
        if kwargs["after_key"]:
            parameters = ", ".join(
                f":{name}" for name in self._key_parameters(kwargs["columns"])
            )
            where = f" WHERE ({columns}) > ({parameters})"
        return f'SELECT * FROM "{kwargs["schema"]}"."{kwargs["table"]}"{where} ORDER BY {columns} LIMIT {kwargs["limit"]}'

    def table_data_parameters(self, key):
        return dict(zip(self._key_parameters(key), key, strict=True))

    def _key_parameters(self, columns):
        return [f"key_{position}" for position in range(len(columns))]

    def all_schemas(self):
        """Query to get all schemas of database"""
        pass
