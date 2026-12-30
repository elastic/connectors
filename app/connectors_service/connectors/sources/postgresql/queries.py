#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from connectors.sources.shared.database.generic_database import Queries

NATIVE_KEY_TYPES = (
    "int2",
    "int4",
    "int8",
    "text",
    "varchar",
    "bpchar",
    "name",
    "uuid",
    "bytea",
    "bool",
    "oid",
)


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
        native_types = ", ".join(f"'{name}'" for name in NATIVE_KEY_TYPES)
        return (
            f"SELECT a.attname AS c, "
            f"pg_catalog.format_type(a.atttypid, a.atttypmod) AS t, "
            f"ty.typtype = 'b' AND ty.typnamespace = 'pg_catalog'::regnamespace "
            f"AND ty.typname IN ({native_types}) AS native "
            f"FROM pg_index i "
            f"JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
            f"JOIN pg_class t ON t.oid = i.indrelid "
            f"JOIN pg_constraint c ON c.conindid = i.indexrelid "
            f"JOIN pg_type ty ON ty.oid = a.atttypid "
            f"""WHERE i.indrelid = '"{kwargs["schema"]}"."{kwargs["table"]}"'::regclass """
            f"AND t.relkind = 'r' "
            f"AND c.contype = 'p' "
            f"ORDER BY array_position(i.indkey, a.attnum)"
        )

    def table_data(self, **kwargs):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Query to get one page of the table in primary key order, starting after a given key"""
        table_ref = f'"{kwargs["schema"]}"."{kwargs["table"]}"'
        raw_columns = list(kwargs["columns"])
        raw_key_types = kwargs.get("key_types")
        typed_keys = (
            list(raw_key_types)
            if raw_key_types and any(key_type is not None for key_type in raw_key_types)
            else None
        )
        if typed_keys is not None:
            columns = ", ".join(f'{table_ref}."{column}"' for column in raw_columns)
            extra = ", ".join(
                f'CAST({table_ref}."{column}" AS text) AS _pg_key_{index}'
                for index, (column, key_type) in enumerate(
                    zip(raw_columns, typed_keys, strict=True)
                )
                if key_type is not None
            )
            select = f"{table_ref}.*, {extra}"
        else:
            columns = ", ".join(f'"{column}"' for column in raw_columns)
            select = "*"
        where = ""
        if kwargs["after_key"]:
            param_names = self._key_parameters(raw_columns)
            if typed_keys is not None:
                parameters = ", ".join(
                    f"CAST(CAST(:{name} AS text) AS {key_type})"
                    if key_type is not None
                    else f":{name}"
                    for name, key_type in zip(param_names, typed_keys, strict=True)
                )
            else:
                parameters = ", ".join(f":{name}" for name in param_names)
            where = f" WHERE ({columns}) > ({parameters})"
        return f"SELECT {select} FROM {table_ref}{where} ORDER BY {columns} LIMIT {kwargs['limit']}"

    def table_data_parameters(self, key):
        return dict(zip(self._key_parameters(key), key, strict=True))

    def _key_parameters(self, columns):
        return [f"key_{position}" for position in range(len(columns))]

    def all_schemas(self):
        """Query to get all schemas of database"""
        pass
