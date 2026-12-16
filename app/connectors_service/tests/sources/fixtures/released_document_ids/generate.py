#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Writes the document ids the released connectors build for the tables and queries of `cases.py`.

Run it with the interpreter of a checkout of the release, from its `app/connectors_service`:

    .venv/bin/python <this directory>/generate.py > <this directory>/ids.json

Every source reads the rows through its own `get_docs`, from a client that returns them as they are.
"""

import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cases import QUERIES, TABLES  # noqa: E402
from connectors_sdk.filtering.validation import Filter  # noqa: E402
from connectors_sdk.source import DataSourceConfiguration  # noqa: E402

from connectors.sources.mssql import MSSQLDataSource  # noqa: E402
from connectors.sources.mysql import MySqlDataSource  # noqa: E402
from connectors.sources.oracle import OracleDataSource  # noqa: E402
from connectors.sources.postgresql import PostgreSQLDataSource  # noqa: E402

BY_NAME = {table.name: table for table in TABLES}
QUERY_TEXT = {f"query {index}": query for index, query in enumerate(QUERIES)}


def source(klass, **values):
    config = klass.get_default_configuration()
    for name, value in values.items():
        config[name]["value"] = value
    return klass(configuration=DataSourceConfiguration(config))


class Client:
    """What the released sources ask of their client, answered from `cases.py`."""

    async def get_tables_to_fetch(self, *_, **__):
        for table in TABLES:
            yield table.name

    async def get_table_row_count(self, table):
        return len(BY_NAME[table].rows)

    async def get_table_primary_key(self, table):
        return list(BY_NAME[table].key) if table in BY_NAME else []

    get_primary_key_column_names = get_table_primary_key

    async def get_table_last_update_time(self, table):
        return None

    get_last_update_time = get_table_last_update_time

    async def data_streamer(self, table=None, query=None, **_):
        case = BY_NAME[table] if query is None else QUERY_TEXT[query]
        yield list(case.column_names)
        for row in case.rows:
            yield [*row, *[None] * (len(case.column_names) - len(row))]

    async def get_column_names_for_table(self, table):
        return list(BY_NAME[table].column_names)

    async def yield_rows_for_table(self, table, primary_keys):
        async for row in self.data_streamer(table=table):
            if row != list(BY_NAME[table].column_names):
                yield row

    async def get_column_names_for_query(self, query):
        return list(QUERY_TEXT[query].column_names)

    async def yield_rows_for_query(self, query, primary_keys):
        for row in QUERY_TEXT[query].rows:
            yield list(row)


def rules():
    return Filter(
        {
            "advanced_snippet": {
                "value": [
                    {"tables": list(query.tables), "query": text}
                    | (
                        {"id_columns": list(query.id_columns)}
                        if query.id_columns
                        else {}
                    )
                    for text, query in QUERY_TEXT.items()
                ]
            }
        }
    )


async def ids(data_source, filtering=None):
    found = []
    async for doc, _ in data_source.get_docs(filtering=filtering):
        found.append(doc["_id"])
    return found


async def released(klass, client_attribute, queries=True, **values):
    data_source = source(klass, **values)
    setattr(data_source, client_attribute, Client())
    return {
        "tables": await ids(data_source),
        "queries": await ids(data_source, rules()) if queries else [],
    }


async def released_mysql():
    data_source = source(MySqlDataSource, database="xe", tables="*")

    @asynccontextmanager
    async def client():
        yield Client()

    data_source.mysql_client = client
    with patch.object(
        MySqlDataSource,
        "get_tables_to_fetch",
        AsyncMock(return_value=[table.name for table in TABLES]),
    ):
        return {
            "tables": await ids(data_source),
            "queries": await ids(data_source, rules()),
        }


async def main():
    names = {"database": "xe", "schema": "sales_eu", "tables": "*"}
    print(
        json.dumps(
            {
                "postgresql": await released(
                    PostgreSQLDataSource, "postgresql_client", port=5432, **names
                ),
                "mssql": await released(
                    MSSQLDataSource, "mssql_client", port=1433, **names
                ),
                "mysql": await released_mysql(),
                "oracle": await released(
                    OracleDataSource,
                    "oracle_client",
                    queries=False,
                    port=1521,
                    sid="xe",
                    tables="*",
                ),
            },
            indent=1,
            ensure_ascii=True,
        )
    )


asyncio.run(main())
