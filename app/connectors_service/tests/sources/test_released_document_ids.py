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
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from unittest.mock import patch
from uuid import UUID

import pytest
from connectors_sdk.source import STREAM_FIELD, DataSourceConfiguration
from connectors_sdk.utils import hash_id as framework_hash_id

from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.sources.mysql.binlog import DELETE, UPDATE, RowChange, RowChanges
from connectors.sources.postgresql import PostgreSQLDataSource
from connectors.sources.postgresql.cdc import StreamedTable
from connectors.sources.shared.database.generic_database import (
    same_field_key_warning,
)
from tests.sources import test_mssql_cdc as mssql_cdc
from tests.sources import test_postgresql_checkpointing as postgresql
from tests.sources import test_postgresql_streaming as postgresql_streaming
from tests.sources import test_sql_checkpointing as sql
from tests.sources.fixtures.released_document_ids.cases import QUERIES, TABLES
from tests.test_checkpointing import FakeElasticsearch, until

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
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch("connectors.sync_job_runner.ESManagementClient", return_value=fake),
    ):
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


TWIN_KEY = ("Code", "code")
ON = {"deconflicted_ids": True}


def twin(first, second, name="row", updated_at=1):
    """A row of a table whose key columns get the same field name, which is in lower case."""
    return {
        "Code": first,
        "code": second,
        "id": first,
        "name": name,
        "updated_at": updated_at,
    }


def twins(fake_table, columns, type_):
    return fake_table(
        twin(1, 7),
        twin(2, 7),
        key=TWIN_KEY,
        columns={"Code": type_, "code": type_} | columns,
    )


@pytest.fixture
def same_field_warnings():
    with patch(
        "connectors.sources.shared.database.sql_source.same_field_key_warning",
        wraps=same_field_key_warning,
    ) as warning:
        yield warning


def test_warning_about_key_columns_with_the_same_field_name():
    warning = same_field_key_warning("t", ["Code", "code"])

    assert "Rows of table 't'" in warning
    assert "key columns Code, code" in warning
    assert "Turn on 'Deconflicted document ids'" in warning


@pytest.mark.parametrize("dialect", [sql.MSSQL, sql.ORACLE], ids=lambda d: d.name)
async def test_key_columns_with_the_same_field_name(es, same_field_warnings, dialect):
    with sql.connector(dialect) as sync:
        fake_table = twins(sql.FakeTable, sql.COLUMNS, int)
        sync.database.data = {"t": fake_table}

        await sync.full()

        assert set(es.docs) == {sync.id("t", 7, 7)}
        same_field_warnings.assert_called_once_with("t", ["Code", "code"])

        await sync.full(**ON)

        ids = [sql.deconflicted(sync, "t", 1, 7), sql.deconflicted(sync, "t", 2, 7)]
        assert sorted(es.docs) == ids
        # The body still has one field for the two columns.
        assert [es.docs[id_][sync.field("t", "code")] for id_ in ids] == [7, 7]

        fake_table.rows[0].update(name="changed", updated_at=2)
        await sync.incremental(**ON)

    assert sorted(es.docs) == ids
    assert es.docs[ids[0]][sync.field("t", "name")] == "changed"
    same_field_warnings.assert_called_once()


async def test_postgresql_key_columns_with_the_same_field_name(es, same_field_warnings):
    database = postgresql.FakeDatabase()
    fake_table = twins(postgresql.FakeTable, postgresql.COLUMNS, "integer")
    database.data = {"t": fake_table}
    connector_index = postgresql.connector_index.__wrapped__()
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", database.client
    ):
        await postgresql.full_sync(connector_index)

        assert set(es.docs) == {"xe_public_t_7_7"}
        same_field_warnings.assert_called_once_with("t", ["Code", "code"])

        await postgresql.full_sync(connector_index, **ON)

        ids = ["xe_public_t_1_7", "xe_public_t_2_7"]
        assert sorted(es.docs) == ids
        assert [es.docs[id_]["public_t_code"] for id_ in ids] == [7, 7]

        fake_table.rows[0].update(name="changed", updated_at=2)
        await postgresql.incremental_sync(connector_index, **ON)

    assert sorted(es.docs) == ids
    assert es.docs[ids[0]]["public_t_name"] == "changed"
    same_field_warnings.assert_called_once()


TWIN_QUERY = (["Code", "code", "name"], [(1, 7, "a"), (2, 7, "b")])
# The rule writes its id columns in the case it likes, `code` is a column of the query and `CODE2` is not.
RENAMED_QUERY = (["Code", "code", "Code2"], [(1, 7, 3)])


def twin_rules(id_columns=None):
    rule = {"tables": ["t"], "query": "twins"}
    if id_columns:
        rule["id_columns"] = id_columns
    return {"advanced_snippet": {"value": [rule]}, "rules": []}


@pytest.mark.parametrize(
    "setting, expected",
    [({}, ["xe_dbo_t_7_7"]), (ON, ["xe_dbo_t_1_7", "xe_dbo_t_2_7"])],
)
async def test_mssql_query_on_key_columns_with_the_same_field_name(
    es, setting, expected
):
    with sql.connector(sql.MSSQL) as sync:
        sync.database.data = {"t": twins(sql.FakeTable, sql.COLUMNS, int)}
        sync.database.query_results = {"twins": TWIN_QUERY}

        await sync.full(filtering=twin_rules(), **setting)

    assert sorted(es.docs) == expected


@pytest.mark.parametrize(
    "setting, expected",
    [({}, ["xe_public_t_7_7"]), (ON, ["xe_public_t_1_7", "xe_public_t_2_7"])],
)
async def test_postgresql_query_on_key_columns_with_the_same_field_name(
    es, setting, expected
):
    database = postgresql.FakeDatabase()
    database.data = {"t": twins(postgresql.FakeTable, postgresql.COLUMNS, "integer")}
    database.query_results = {"twins": TWIN_QUERY}
    connector_index = postgresql.connector_index.__wrapped__()
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", database.client
    ):
        await postgresql.full_sync(connector_index, filtering=twin_rules(), **setting)

    assert sorted(es.docs) == expected


@pytest.mark.parametrize("setting", [{}, ON], ids=["released", "deconflicted"])
async def test_mssql_query_row_has_its_id_columns_by_the_names_of_the_query(
    es, setting
):
    with sql.connector(sql.MSSQL) as sync:
        sync.database.data = {"t": sql.table(1)}
        sync.database.query_results = {"twins": RENAMED_QUERY}

        await sync.full(filtering=twin_rules(["code", "CODE2"]), **setting)

    assert list(es.docs) == ["xe_dbo_t_7_3"]


@pytest.mark.parametrize("setting", [{}, ON], ids=["released", "deconflicted"])
async def test_postgresql_query_row_has_its_id_columns_by_the_names_of_the_query(
    es, setting
):
    database = postgresql.FakeDatabase()
    database.data = {"t": postgresql.table(1)}
    database.query_results = {"twins": RENAMED_QUERY}
    connector_index = postgresql.connector_index.__wrapped__()
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", database.client
    ):
        await postgresql.full_sync(
            connector_index, filtering=twin_rules(["code", "CODE2"]), **setting
        )

    assert list(es.docs) == ["xe_public_t_7_3"]


@pytest.mark.parametrize(
    "setting, indexed_ids, deleted_id",
    [
        ({}, ["xe_public_t_7_7"] * 2, "xe_public_t_7_7"),
        (ON, ["xe_public_t_1_7", "xe_public_t_2_7"], "xe_public_t_3_7"),
    ],
)
async def test_postgresql_streaming_of_key_columns_with_the_same_field_name(
    setting, indexed_ids, deleted_id
):
    database = postgresql_streaming.FakeReplicatedDatabase()
    database.data = {"t": twins(postgresql.FakeTable, postgresql.COLUMNS, "integer")}
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", database.client
    ):
        source = PostgreSQLDataSource(
            DataSourceConfiguration(postgresql.configuration(**setting))
        )
    streamed = StreamedTable("t", "table:public.t", 1, database.key("t"), {})

    operations = [
        (doc["_id"], operation)
        async for doc, _, operation in source._current_rows(
            streamed, [("1", "7"), ("2", "7"), ("3", "7")]
        )
    ]

    assert operations == [
        *((doc_id, OP_INDEX) for doc_id in indexed_ids),
        (deleted_id, OP_DELETE),
    ]


@pytest.mark.parametrize(
    "setting, full, streamed",
    [
        ({}, ["xe_dbo_t_7_7"], ["xe_dbo_t_7_7"]),
        (ON, ["xe_dbo_t_1_7", "xe_dbo_t_2_7"], ["xe_dbo_t_1_7", "xe_dbo_t_3_7"]),
    ],
)
async def test_mssql_streaming_of_key_columns_with_the_same_field_name(
    es, setting, full, streamed
):
    database = mssql_cdc.FakeCdcDatabase()
    database.data["t"] = twins(sql.FakeTable, sql.COLUMNS, int)
    database.enable_cdc("t")
    with contextmanager(mssql_cdc.sync.__wrapped__)(database) as sync:
        await sync.full(**setting)
        assert sorted(es.docs) == full

        database.update("t", (1, 7), name="changed")
        if setting:
            database.delete("t", (2, 7))
            database.insert("t", twin(3, 7))
        _, task = sync.start(**setting)
        await until(lambda: sync.caught_up("t"))
        await mssql_cdc.stop(task)

    assert sorted(es.docs) == streamed
    assert es.docs[streamed[0]]["dbo_t_name"] == "changed"
