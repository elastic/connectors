#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""With "Deconflicted document ids" off, every source builds the ids the released connectors build.

`fixtures/released_document_ids/ids.json` was written by the released sources, see `generate.py` there.
"""

import json
import os
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from unittest.mock import patch
from uuid import UUID

import pytest
from connectors_sdk.source import STREAM_FIELD, DataSourceConfiguration
from connectors_sdk.utils import hash_id as framework_hash_id

from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.sources.mysql.binlog import DELETE, UPDATE, RowChange, RowChanges
from tests.sources import test_postgresql_checkpointing as postgresql
from tests.sources import test_sql_checkpointing as sql
from tests.sources.fixtures.released_document_ids.cases import QUERIES, TABLES
from tests.test_checkpointing import FakeElasticsearch

FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures", "released_document_ids")
with open(os.path.join(FIXTURES, "ids.json")) as ids_file:
    RELEASED = json.load(ids_file)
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
NAMES = {"database": "xe", "schema": "sales_eu", "fetch_size": 1000}
DIALECTS = {"mysql": sql.MYSQL, "mssql": sql.MSSQL, "oracle": sql.ORACLE}


def indexed(ids):
    """The ids as the index has them: the framework hashes one that is longer than Elasticsearch takes."""
    return sorted(
        {
            framework_hash_id(doc_id) if len(doc_id.encode()) > 512 else doc_id
            for doc_id in ids
        }
    )


def rows(table):
    names = table.column_names
    return [
        dict(zip(names, (*row, *[None] * (len(names) - len(row))), strict=True))
        for row in table.rows
    ]


def column_types(table, types=None):
    first = rows(table)[0]
    return {
        name: (types[type(first[name])] if types else type(first[name]))
        for name in table.column_names
    }


def rules():
    return {
        "advanced_snippet": {
            "value": [
                {"tables": list(query.tables), "query": f"query {index}"}
                | ({"id_columns": list(query.id_columns)} if query.id_columns else {})
                for index, query in enumerate(QUERIES)
            ]
        },
        "rules": [],
    }


def query_results():
    return {
        f"query {index}": (list(query.column_names), [tuple(row) for row in query.rows])
        for index, query in enumerate(QUERIES)
    }


@pytest.fixture
def es():
    fake = FakeElasticsearch()
    with patch("connectors.es.sink.ESManagementClient", return_value=fake):
        yield fake


no_waiting = sql.no_waiting


def test_the_pinned_ids_cover_every_row():
    for released in RELEASED.values():
        assert len(released["tables"]) == sum(len(table.rows) for table in TABLES)
    for name in ("postgresql", "mssql", "mysql"):
        assert len(RELEASED[name]["queries"]) == sum(len(q.rows) for q in QUERIES)


def test_rows_of_the_pair_table_share_a_released_id():
    """`('a_b', 'c')` and `('a', 'b_c')`. SQL Server puts the key columns in alphabetical order, which tells these two apart."""
    for name, released in RELEASED.items():
        ids = released["tables"]
        assert len(ids) - len(set(ids)) == (0 if name == "mssql" else 1)


@pytest.mark.parametrize("name", DIALECTS)
async def test_tables_get_the_released_ids(es, name):
    # Only PostgreSQL and MySQL have a type their driver returns as a time span.
    spans = name == "mysql"
    with sql.connector(DIALECTS[name]) as sync:
        names = {"schema": "sales_eu"} if name == "mssql" else {}
        sync.database.data = {
            table.name: sql.FakeTable(
                *rows(table), key=table.key, columns=column_types(table)
            )
            for table in TABLES
            if spans or table.name != "interval"
        }

        await sync.full(fetch_size=1000, **names)

    assert sorted(es.docs) == indexed(
        doc_id
        for doc_id in RELEASED[name]["tables"]
        if spans or "_interval_" not in f"_{doc_id}"
    )


@pytest.mark.parametrize("name", ["mysql", "mssql"])
async def test_queries_get_the_released_ids(es, name):
    with sql.connector(DIALECTS[name]) as sync:
        names = {"schema": "sales_eu"} if name == "mssql" else {}
        sync.database.data = {
            "emp_table": sql.table(1),
            "orders": sql.table(1),
            "customers": sql.table(1),
            "order_items": sql.table(1),
        }
        sync.database.query_results = query_results()

        await sync.full(filtering=rules(), fetch_size=1000, **names)

    # Rows whose id columns are all NULL, or NULL in turns, get the same id as in the release.
    assert sorted(es.docs) == sorted(set(RELEASED[name]["queries"]))


async def test_postgresql_tables_get_the_released_ids(es):
    database = postgresql.FakeDatabase()
    database.data = {
        table.name: postgresql.FakeTable(
            *rows(table),
            key=table.key,
            columns=column_types(table, POSTGRESQL_TYPES),
        )
        for table in TABLES
    }
    connector_index = postgresql.connector_index.__wrapped__()
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", database.client
    ):
        await postgresql.full_sync(connector_index, **NAMES)

    assert sorted(es.docs) == indexed(RELEASED["postgresql"]["tables"])


async def test_postgresql_queries_get_the_released_ids(es):
    database = postgresql.FakeDatabase()
    database.data = {
        name: postgresql.table(1)
        for name in ("emp_table", "orders", "customers", "order_items")
    }
    database.query_results = query_results()
    connector_index = postgresql.connector_index.__wrapped__()
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", database.client
    ):
        await postgresql.full_sync(connector_index, filtering=rules(), **NAMES)

    assert sorted(es.docs) == sorted(set(RELEASED["postgresql"]["queries"]))


def test_mysql_streaming_gets_the_released_ids():
    with sql.connector(sql.MYSQL) as sync:
        source = sql.MySqlDataSource(DataSourceConfiguration(sync.configuration()))
    ids = []
    for table in TABLES:
        for row in rows(table):
            changes = RowChanges(
                table.name,
                list(table.key),
                [RowChange(UPDATE, row, row), RowChange(DELETE, row, None)],
                1_700_000_000,
            )
            (updated, _, index), (deleted, _, delete) = source._change_operations(
                changes
            )
            assert (index, delete) == (OP_INDEX, OP_DELETE)
            assert deleted == {
                "_id": updated["_id"],
                STREAM_FIELD: f"table:{table.name}",
            }
            ids.append(updated["_id"])

    assert ids == RELEASED["mysql"]["tables"]
