#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""With "Deconflicted document ids" off, every source builds the ids the released connectors build.

`fixtures/released_document_ids/ids.json` was written by the released sources, see `generate.py` there.
"""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, patch
from uuid import UUID

import pytest
from connectors_sdk.filtering.validation import Filter
from connectors_sdk.source import DataSourceConfiguration
from connectors_sdk.utils import hash_id as framework_hash_id

from connectors.sources.mssql import MSSQLDataSource
from connectors.sources.mysql import MySqlDataSource
from connectors.sources.oracle import OracleDataSource
from tests.sources import test_postgresql_checkpointing as postgresql
from tests.sources.fixtures.released_document_ids.cases import QUERIES, TABLES
from tests.test_checkpointing import FakeElasticsearch

FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures", "released_document_ids")
with open(os.path.join(FIXTURES, "ids.json")) as ids_file:
    RELEASED = json.load(ids_file)
BY_NAME = {table.name: table for table in TABLES}
QUERY_TEXT = {f"query {index}": query for index, query in enumerate(QUERIES)}
NUMBERS = (int, Decimal, float)
POSTGRESQL_TYPES = {
    int: "integer",
    str: "text",
    Decimal: "numeric",
    float: "double precision",
    bool: "boolean",
    date: "date",
    datetime: "timestamp without time zone",
    time: "time without time zone",
    timedelta: "interval",
    UUID: "uuid",
    bytes: "bytea",
    type(None): "text",
}


def key_types(table):
    return {
        name: type(value) for name, value in zip(table.key, table.rows[0], strict=False)
    }


class Client:
    """What the sources ask of their client, answered from `cases.py`."""

    def __init__(self, type_names):
        self.type_names = type_names

    async def get_tables_to_fetch(self, *_, **__):
        for table in TABLES:
            yield table.name

    async def get_table_row_count(self, table):
        return len(BY_NAME[table].rows)

    async def get_table_primary_key(self, table):
        return list(BY_NAME[table].key) if table in BY_NAME else []

    get_primary_key_column_names = get_table_primary_key

    async def get_table_primary_key_types(self, table):
        return {
            name: self.type_names(type_)
            for name, type_ in key_types(BY_NAME[table]).items()
        }

    get_primary_key_column_types = get_table_primary_key_types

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

    async def begin_query_snapshot(self):
        pass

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


def source(klass, deconflicted_ids, **values):
    config = klass.get_default_configuration()
    for name, value in (values | {"deconflicted_ids": deconflicted_ids}).items():
        config[name]["value"] = value
    return klass(configuration=DataSourceConfiguration(config))


async def ids(data_source, filtering=None):
    return [doc["_id"] async for doc, _ in data_source.get_docs(filtering=filtering)]


ROWS = sum(len(table.rows) for table in TABLES)
NAMES = {"database": "xe", "schema": "sales_eu", "tables": "*"}


def numeric(name):
    return lambda type_: name if type_ in NUMBERS else "text"


def indexed(ids_):
    """The ids as the index has them: the framework hashes one that is longer than Elasticsearch takes."""
    return sorted(
        {
            framework_hash_id(doc_id) if len(doc_id.encode()) > 512 else doc_id
            for doc_id in ids_
        }
    )


def rows(table):
    names = table.column_names
    return [
        dict(zip(names, (*row, *[None] * (len(names) - len(row))), strict=True))
        for row in table.rows
    ]


# The source does not serialize a time span, so a document with one does not reach the index.
SERIALIZED = [table for table in TABLES if table.name != "interval"]


def postgresql_table(table):
    first = rows(table)[0]
    return postgresql.FakeTable(
        *rows(table),
        key=table.key,
        columns={
            name: POSTGRESQL_TYPES[type(first[name])] for name in table.column_names
        },
    )


@pytest.fixture
def es():
    async def _yield(*_):
        await postgresql.real_sleep(0)

    fake = FakeElasticsearch()
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch.object(asyncio, "sleep", _yield),
    ):
        yield fake


async def postgresql_sync(deconflicted_ids, queries=False):
    database = postgresql.FakeDatabase()
    if queries:
        database.data = {
            name: postgresql.table(1)
            for name in ("emp_table", "orders", "customers", "order_items")
        }
        database.query_results = {
            text: (list(query.column_names), [tuple(row) for row in query.rows])
            for text, query in QUERY_TEXT.items()
        }
    else:
        database.data = {table.name: postgresql_table(table) for table in SERIALIZED}
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", database.client
    ):
        await postgresql.full_sync(
            postgresql.connector_index.__wrapped__(),
            filtering=dict(rules()) if queries else None,
            database="xe",
            schema="sales_eu",
            fetch_size=1000,
            deconflicted_ids=deconflicted_ids,
        )


async def test_postgresql_tables_get_the_released_ids(es):
    await postgresql_sync(False)

    assert sorted(es.docs) == indexed(
        doc_id
        for doc_id in RELEASED["postgresql"]["tables"]
        if "_interval_" not in doc_id
    )


async def test_postgresql_queries_get_the_released_ids(es):
    await postgresql_sync(False, queries=True)

    assert sorted(es.docs) == sorted(set(RELEASED["postgresql"]["queries"]))


async def test_every_postgresql_row_gets_its_own_deconflicted_id(es):
    await postgresql_sync(True)

    assert len(es.docs) == sum(len(table.rows) for table in SERIALIZED)


async def test_every_postgresql_query_row_gets_its_own_deconflicted_id(es):
    await postgresql_sync(True, queries=True)

    assert len(es.docs) == sum(len(query.rows) for query in QUERIES)


def mssql(deconflicted_ids):
    data_source = source(MSSQLDataSource, deconflicted_ids, port=1433, **NAMES)
    data_source.mssql_client = Client(numeric("int"))
    return data_source


def oracle(deconflicted_ids):
    data_source = source(
        OracleDataSource, deconflicted_ids, port=1521, sid="xe", tables="*"
    )
    data_source.oracle_client = Client(numeric("NUMBER"))
    return data_source


@asynccontextmanager
async def mysql(deconflicted_ids):
    data_source = source(MySqlDataSource, deconflicted_ids, database="xe", tables="*")

    @asynccontextmanager
    async def client():
        yield Client(numeric("int"))

    data_source.mysql_client = client
    with patch.object(
        MySqlDataSource,
        "get_tables_to_fetch",
        AsyncMock(return_value=[table.name for table in TABLES]),
    ):
        yield data_source


SOURCES = {"mssql": mssql, "oracle": oracle}


def test_the_pinned_ids_cover_every_row():
    for released in RELEASED.values():
        assert len(released["tables"]) == ROWS
    for name in ("postgresql", "mssql", "mysql"):
        assert len(RELEASED[name]["queries"]) == sum(len(q.rows) for q in QUERIES)


def test_rows_of_the_pair_table_share_a_released_id():
    """`('a_b', 'c')` and `('a', 'b_c')`. SQL Server puts the key columns in alphabetical order, which tells these two apart."""
    for name, released in RELEASED.items():
        ids_ = released["tables"]
        assert len(ids_) - len(set(ids_)) == (0 if name == "mssql" else 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("name", SOURCES)
async def test_tables_get_the_released_ids(name):
    assert await ids(SOURCES[name](False)) == RELEASED[name]["tables"]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["mssql"])
async def test_queries_get_the_released_ids(name):
    assert await ids(SOURCES[name](False), rules()) == RELEASED[name]["queries"]


@pytest.mark.asyncio
async def test_mysql_gets_the_released_ids():
    async with mysql(False) as data_source:
        assert await ids(data_source) == RELEASED["mysql"]["tables"]
        assert await ids(data_source, rules()) == RELEASED["mysql"]["queries"]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", SOURCES)
async def test_every_row_gets_its_own_deconflicted_id(name):
    deconflicted = await ids(SOURCES[name](True))

    assert len(set(deconflicted)) == ROWS


@pytest.mark.asyncio
async def test_every_mysql_row_gets_its_own_deconflicted_id():
    async with mysql(True) as data_source:
        deconflicted = await ids(data_source)

    assert len(set(deconflicted)) == ROWS


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["mssql"])
async def test_every_query_row_gets_its_own_deconflicted_id(name):
    deconflicted = await ids(SOURCES[name](True), rules())

    assert len(set(deconflicted)) == sum(len(query.rows) for query in QUERIES)
