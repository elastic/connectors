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
import sys
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, patch
from uuid import UUID

import pytest
from connectors_sdk.source import DataSourceConfiguration
from connectors_sdk.utils import hash_id as framework_hash_id

from connectors.sources.shared.database.generic_database import SqlDocumentIds
from tests.sources import test_postgresql_checkpointing as postgresql
from tests.sources import test_sql_checkpointing as sql
from tests.sources.fixtures.released_document_ids.cases import (
    QUERIES,
    TABLES,
    Query,
    Table,
)
from tests.test_checkpointing import FakeElasticsearch

FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures", "released_document_ids")
with open(os.path.join(FIXTURES, "ids.json")) as ids_file:
    RELEASED = json.load(ids_file)
QUERY_TEXT = {f"query {index}": query for index, query in enumerate(QUERIES)}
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


def rules():
    return {
        "advanced_snippet": {
            "value": [
                {"tables": list(query.tables), "query": text}
                | ({"id_columns": list(query.id_columns)} if query.id_columns else {})
                for text, query in QUERY_TEXT.items()
            ]
        },
        "rules": [],
    }


def query_results():
    return {
        text: (list(query.column_names), [tuple(row) for row in query.rows])
        for text, query in QUERY_TEXT.items()
    }


ROWS = sum(len(table.rows) for table in TABLES)
DIALECTS = {"mysql": sql.MYSQL, "mssql": sql.MSSQL, "oracle": sql.ORACLE}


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
    async def _yield(*_, **__):
        await postgresql.real_sleep(0)

    fake = FakeElasticsearch()
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch("connectors.sync_job_runner.ESManagementClient", return_value=fake),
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
        database.query_results = query_results()
    else:
        database.data = {table.name: postgresql_table(table) for table in SERIALIZED}
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", database.client
    ):
        await postgresql.full_sync(
            postgresql.connector_index.__wrapped__(),
            filtering=rules() if queries else None,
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


def sql_table(table):
    first = rows(table)[0]
    return sql.FakeTable(
        *rows(table),
        key=table.key,
        columns={name: type(first[name]) for name in table.column_names},
    )


async def sql_sync(name, deconflicted_ids, tables=None, queries=False):
    with sql.connector(DIALECTS[name]) as sync:
        names = {"schema": "sales_eu"} if name == "mssql" else {}
        if queries:
            sync.database.data = {
                table: sql.table(1)
                for table in ("emp_table", "orders", "customers", "order_items", "t")
            }
            sync.database.query_results = query_results()
        else:
            sync.database.data = {table.name: sql_table(table) for table in tables}
        await sync.full(
            filtering=rules() if queries else None,
            fetch_size=1000,
            deconflicted_ids=deconflicted_ids,
            **names,
        )


def sql_tables(name):
    # Only PostgreSQL and MySQL have a type their driver returns as a time span.
    return TABLES if name == "mysql" else SERIALIZED


@pytest.mark.parametrize("name", DIALECTS)
async def test_tables_get_the_released_ids(es, name):
    await sql_sync(name, False, sql_tables(name))

    assert sorted(es.docs) == indexed(
        doc_id
        for doc_id in RELEASED[name]["tables"]
        if name == "mysql" or "_interval_" not in f"_{doc_id}"
    )


@pytest.mark.parametrize("name", ["mssql", "oracle"])
async def test_time_span_keys_get_the_released_ids(name):
    (interval,) = [table for table in TABLES if table.name == "interval"]
    dialect = DIALECTS[name]
    with sql.connector(dialect) as sync:
        names = {"schema": "sales_eu"} if name == "mssql" else {}
        source = dialect.source(
            DataSourceConfiguration(sync.configuration(deconflicted_ids=False, **names))
        )
        make_doc = await source._doc_factory(
            sync.database, "interval", sql_table(interval).columns(dialect)
        )

    assert [
        make_doc(list(interval.column_names), list(row))["_id"] for row in interval.rows
    ] == [doc_id for doc_id in RELEASED[name]["tables"] if "_interval_" in f"_{doc_id}"]


@pytest.mark.parametrize("name", ["mysql", "mssql"])
async def test_queries_get_the_released_ids(es, name):
    await sql_sync(name, False, queries=True)

    # Rows whose id columns are all NULL, or NULL in turns, get the same id as in the release.
    assert sorted(es.docs) == sorted(set(RELEASED[name]["queries"]))


@pytest.mark.parametrize("name", DIALECTS)
async def test_every_row_gets_its_own_deconflicted_id(es, name):
    await sql_sync(name, True, sql_tables(name))

    assert len(es.docs) == sum(len(table.rows) for table in sql_tables(name))


@pytest.mark.parametrize("name", ["mysql", "mssql"])
async def test_every_query_row_gets_its_own_deconflicted_id(es, name):
    await sql_sync(name, True, queries=True)

    assert len(es.docs) == sum(len(query.rows) for query in QUERIES)


TWINS = Table("t", ("Code", "code"), ((1, 7), (2, 7)), ("note",))
TWINS_WITH_ID = Table("t", ("Code", "code"), ((1, 7, 1), (2, 7, 2)), ("id",))


@pytest.mark.parametrize(
    "name, released, deconflicted",
    [
        (
            "mssql",
            ["xe_sales_eu_t_7_7"],
            ["xe_sales%5Feu_t_1_7", "xe_sales%5Feu_t_2_7"],
        ),
        ("oracle", ["xe_t_7_7_"], ["xe_t_1_7_", "xe_t_2_7_"]),
    ],
)
async def test_key_columns_with_the_same_field_name(
    es, monkeypatch, name, released, deconflicted
):
    warned = []
    monkeypatch.setattr(
        SqlDocumentIds,
        "_warn_ambiguous_key",
        AsyncMock(side_effect=lambda table, _, key_columns: warned.append(key_columns)),
    )

    await sql_sync(name, False, [TWINS])

    assert sorted(es.docs) == released
    assert warned == [["Code", "code"]]

    es.docs.clear()
    await sql_sync(name, True, [TWINS])

    assert sorted(es.docs) == deconflicted


async def test_deconflicted_id_of_a_query_row_has_its_id_columns_by_the_names_of_the_query(
    es, monkeypatch
):
    query = Query(("t",), ("code", "CODE2"), ("Code", "code", "Code2"), ((1, 7, 3),))
    monkeypatch.setattr(sys.modules[__name__], "QUERY_TEXT", {"query 0": query})

    await sql_sync("mssql", True, queries=True)

    assert sorted(es.docs) == ["xe_sales%5Feu_t_7_3"]


async def test_postgresql_key_columns_with_the_same_field_name(es, monkeypatch):
    monkeypatch.setattr(sys.modules[__name__], "SERIALIZED", [TWINS_WITH_ID])
    warned = []
    monkeypatch.setattr(
        postgresql.PostgreSQLDataSource,
        "_warn_ambiguous_key",
        AsyncMock(side_effect=lambda table, _, key_columns: warned.append(key_columns)),
    )

    await postgresql_sync(False)

    assert sorted(es.docs) == ["xe_sales_eu_t_7_7"]
    assert warned == [["Code", "code"]]

    es.docs.clear()
    await postgresql_sync(True)

    assert sorted(es.docs) == ["xe_sales%5Feu_t_1_7", "xe_sales%5Feu_t_2_7"]


async def test_postgresql_query_row_has_its_id_columns_by_the_names_of_the_query(
    es, monkeypatch
):
    query = Query(
        ("emp_table",), ("code", "CODE2"), ("Code", "code", "Code2"), ((1, 7, 3),)
    )
    monkeypatch.setattr(sys.modules[__name__], "QUERY_TEXT", {"query 0": query})

    await postgresql_sync(True, queries=True)

    assert sorted(es.docs) == ["xe_sales%5Feu_emp%5Ftable_7_3"]
