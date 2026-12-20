#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs full and incremental sync jobs of the MySQL, Microsoft SQL Server and Oracle
sources through the real job runner, extractor and sink, against tables and an
Elasticsearch index in memory."""

import asyncio
import re
from contextlib import contextmanager
from dataclasses import dataclass
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.catalog import Field, Stream
from connectors_sdk.source import STREAM_FIELD, Checkpoint, DataSourceConfiguration
from sqlalchemy.exc import ProgrammingError

from connectors.catalog import NOT_DISCOVERED, CatalogPublisher
from connectors.checkpoints import SNAPSHOT_FIELD
from connectors.protocol import Connector, JobStatus, JobType
from connectors.sources.mssql import MSSQLDataSource, MSSQLQueries
from connectors.sources.mysql import MySqlDataSource
from connectors.sources.mysql.queries import MySQLQueries
from connectors.sources.oracle import OracleDataSource, OracleQueries
from connectors.sources.shared.database.generic_database import (
    configured_tables,
    deconflicted_id,
    is_wildcard,
)
from connectors.sources.shared.database.sql_source import (
    DATETIME,
    NUMERIC,
    OTHER,
    Column,
    guess_cursor_column,
    keyset_pages,
)
from connectors.sync_job_runner import SyncJobRunner
from tests.test_checkpointing import (
    BULK_OPTIONS,
    INDEX,
    PREVIOUS_SNAPSHOT,
    FakeElasticsearch,
    FakeIndex,
    checkpoint_state,
    connector_settings,
    crash,
    destination,
    job_document,
    real_sleep,
    snapshot_streams,
    streamed_states,
    streaming_job,
    streams,
    until,
)

PERMISSION_DENIED = ProgrammingError(
    statement="SELECT", params=None, orig=Exception("permission denied for table")
)
COLUMNS = {"id": int, "name": str, "updated_at": int}
COMPOSITE = {"area": str, "id": int, "name": str, "updated_at": int}


@dataclass(frozen=True)
class Dialect:
    name: str
    source: type
    client: str
    queries: object
    int_type: str | None
    text_type: str | None
    configuration: dict
    id_format: str
    stream_format: str
    field_format: str
    tables_can_be_hidden: bool = True
    advanced_rules: bool = True


MYSQL = Dialect(
    name="mysql",
    source=MySqlDataSource,
    client="connectors.sources.mysql.datasource.MySQLClient",
    queries=MySQLQueries(),
    int_type="SIGNED",
    text_type=None,
    configuration={"port": 3306, "user": "admin", "database": "xe"},
    id_format="{table}_{key}",
    stream_format="table:{table}",
    field_format="{column}",
)
MSSQL = Dialect(
    name="mssql",
    source=MSSQLDataSource,
    client="connectors.sources.mssql.datasource.MSSQLClient",
    queries=MSSQLQueries(),
    int_type="int",
    text_type="nvarchar(50)",
    configuration={
        "port": 1433,
        "username": "admin",
        "database": "xe",
        "schema": "dbo",
    },
    id_format="xe_dbo_{table}_{key}",
    stream_format="table:dbo.{table}",
    field_format="dbo_{table}_{column}",
)
ORACLE = Dialect(
    name="oracle",
    source=OracleDataSource,
    client="connectors.sources.oracle.datasource.OracleClient",
    queries=OracleQueries(),
    int_type="NUMBER",
    text_type="VARCHAR2",
    configuration={"port": 1521, "username": "admin", "sid": "xe"},
    id_format="xe_{table}_{key}_",
    stream_format="table:{table}",
    field_format="{table}_{column}",
    tables_can_be_hidden=False,
    advanced_rules=False,
)


class FakeTable:
    def __init__(self, *rows, key=("id",), columns=None):
        self.rows = list(rows)
        self.key = key
        self.column_types = columns or COLUMNS

    def columns(self, dialect):
        return [
            Column(
                name,
                dialect.int_type if type_ is int else dialect.text_type,
                NUMERIC if type_ is int else OTHER,
                self.key.index(name) + 1 if name in self.key else None,
            )
            for name, type_ in self.column_types.items()
        ]


def row(id_, updated_at=1, name=None):
    return {"id": id_, "name": name or f"row {id_}", "updated_at": updated_at}


def table(*ids, **kwargs):
    return FakeTable(*(row(id_) for id_ in ids), **kwargs)


class FakeDatabase:
    """Stands in for the client of a source with tables in memory.

    A condition is recognised by comparing it with the ones the queries of the
    dialect build, so these tests tell that the source asks for the right rows and
    the tests against a database tell that the SQL says the same.
    """

    def __init__(self, dialect):
        self.dialect = dialect
        self.queries = dialect.queries
        self.data = {}
        self.hidden = set()
        self.sees_every_table = True
        self.failing = {}
        self.query_results = {}
        self.read_ids = []
        self.statements = []
        self.user = "admin"
        self.tables = "*"
        self.fetch_size = None
        self.variables = {}

    def client(self, **kwargs):
        self.tables = kwargs.get("tables", "*")
        self.fetch_size = kwargs["fetch_size"]
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        pass

    def set_logger(self, logger_):
        pass

    def close(self):
        pass

    async def ping(self):
        pass

    def _visible(self):
        return [table for table in self.data if table not in self.hidden]

    async def get_all_table_names(self):
        return self._visible()

    async def get_tables_to_fetch(self, is_filtering=False):
        tables = configured_tables(self.tables)
        if is_wildcard(tables) or is_filtering:
            tables = self._visible()
        for table_name in tables:
            yield table_name

    async def existing_tables(self):
        return set(self.data) if self.sees_every_table else None

    async def cdc_access(self):
        return False, False, False

    async def global_variables(self, names):
        return {name: self.variables[name] for name in names if name in self.variables}

    async def get_last_update_time(self, table):
        return None

    get_table_last_update_time = get_last_update_time

    async def table_columns(self, table):
        if table in self.failing:
            raise self.failing[table]
        if table not in self.data or table in self.hidden:
            return []
        return self.data[table].columns(self.dialect)

    async def cursor_high_water(self, table, column):
        values = [
            row[column.name]
            for row in self.data[table].rows
            if row[column.name] is not None
        ]
        return str(max(values)) if values else None

    async def table_pages(self, table, order_by, where=None, parameters=None):
        names = [column.name for column in order_by]
        column_names = list(self.data[table].column_types)

        async def run(statement, parameters):
            where = statement
            self.statements.append(where)
            rows = sorted(
                (
                    row
                    for row in self.data[table].rows
                    if self._selected(row, order_by, where, parameters)
                ),
                key=lambda row: [row[name] for name in names],
            )[: self.fetch_size]
            self.read_ids += [
                f"{table}_{'_'.join(str(row[name]) for name in self.data[table].key)}"
                for row in rows
            ]
            await real_sleep(0)
            return [*column_names, *names], [
                (
                    *(row[name] for name in column_names),
                    *(str(row[name]) for name in names),
                )
                for row in rows
            ]

        async for page in keyset_pages(
            queries=self.queries,
            run=run,
            select=lambda where: where,
            order_by=order_by,
            fetch_size=self.fetch_size,
            where=where,
            parameters=parameters,
        ):
            yield page

    def _selected(self, row, order_by, where, parameters):
        values = [row[column.name] for column in order_by]
        if where is None:
            return True
        if None in values:
            return False
        if where == self.queries.has_cursor(order_by[0]):
            return True

        position = [
            type(value)(parameters[f"key_{index}"])
            for index, value in enumerate(values)
            if f"key_{index}" in parameters
        ]
        if where == self.queries.after(order_by):
            return values > position

        overlap = re.search(r" - (\d+)$", where)
        overlap = int(overlap[1]) if overlap else 0
        assert where == self.queries.from_cursor(order_by[0], overlap)
        return values[0] >= position[0] - overlap

    async def get_primary_key_column_names(self, table):
        return list(self.data[table].key)

    get_table_primary_key = get_primary_key_column_names

    async def get_column_names_for_query(self, query):
        return self.query_results[query][0]

    async def yield_rows_for_query(self, query):
        for row_ in self.query_results[query][1]:
            if isinstance(row_, Exception):
                raise row_
            yield row_

    async def data_streamer(self, query):
        yield self.query_results[query][0]
        async for row_ in self.yield_rows_for_query(query):
            yield row_


class Sync:
    """The jobs of one connector of a dialect."""

    def __init__(self, dialect, database, connector_index):
        self.dialect = dialect
        self.database = database
        self.connector_index = connector_index

    def configuration(self, **values):
        config = self.dialect.source.get_default_configuration()
        defaults = {
            "host": "127.0.0.1",
            "password": "changeme",
            "fetch_size": 2,
            "cursor_column": "updated_at",
            "cursor_overlap": 0,
            "deconflicted_ids": False,
        }
        for name, value in (defaults | self.dialect.configuration | values).items():
            config[name]["value"] = value
        return config

    def create_job(self, job_type=JobType.FULL, filtering=None, **config):
        connector_settings(
            self.connector_index, self.configuration(**config), filtering
        )
        job_index, sync_job = job_document(
            self.connector_index,
            job_type,
            {
                "id": "1",
                "index_name": INDEX,
                "service_type": self.dialect.name,
                "configuration": self.configuration(**config),
                "filtering": filtering or {},
                "pipeline": {"name": "pipeline"},
            },
        )
        job_index.streaming_sync_running = AsyncMock(return_value=False)
        runner = SyncJobRunner(
            source_klass=self.dialect.source,
            sync_job=sync_job,
            connector=Connector(
                self.connector_index,
                {"_id": "1", "_source": self.connector_index.source},
            ),
            es_config={"host": "http://nowhere.com:9200", "bulk": BULK_OPTIONS},
            service_config={},
        )
        return runner, job_index

    async def run_job(self, **kwargs):
        runner, job_index = self.create_job(**kwargs)
        await runner.execute()
        return job_index

    async def full(self, **kwargs):
        job_index = await self.run_job(**kwargs)
        assert job_index.source["status"] == JobStatus.COMPLETED.value, (
            job_index.source["error"]
        )

    async def incremental(self, **kwargs):
        await self.full(job_type=JobType.INCREMENTAL, **kwargs)

    def id(self, table_name, *key):
        return self.dialect.id_format.format(
            table=table_name, key="_".join(str(value) for value in key)
        )

    def ids(self, table_name, *keys):
        return {self.id(table_name, key) for key in keys}

    def stream(self, table_name):
        return self.dialect.stream_format.format(table=table_name)

    def field(self, table_name, column):
        return self.dialect.field_format.format(table=table_name, column=column)

    def streams(self):
        """The state of every stream as the next sync continues it: a streamed one at the position of the streaming job."""
        stored = streams(self.connector_index)
        states, position = streamed_states(self.connector_index)
        key = "cdc" if self.dialect is MSSQL else "binlog"
        for name in stored:
            if name not in states or not self.streamed(name):
                continue
            state = states[name]
            if state is not None:
                # What a full or incremental sync keeps for the stream stays in the cursor of the connector.
                state = stored[name]["state"] | (
                    {key: state[key]} if key in state else {}
                )
                at = (
                    position.get(name)
                    if position and self.dialect is MSSQL
                    else position
                )
                if at is not None:
                    state = state | {key: at}
            stored[name] = stored[name] | {"state": state}
        return stored

    def streamed(self, name):
        job = streaming_job(self.connector_index) or {}
        return name in (job.get("streams") or {})


@pytest.fixture(autouse=True)
def no_waiting():
    async def _yield(*_, **__):
        await real_sleep(0)

    with patch.object(asyncio, "sleep", _yield):
        yield


@pytest.fixture(autouse=True)
def small_pages():
    with patch("connectors.sources.shared.database.sql_source.CHECKPOINT_ROWS", 2):
        yield


@pytest.fixture
def es():
    fake = FakeElasticsearch()
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch("connectors.sync_job_runner.ESManagementClient", return_value=fake),
    ):
        yield fake


@contextmanager
def connector(dialect):
    database = FakeDatabase(dialect)
    connector_index = FakeIndex(
        {
            "index_name": INDEX,
            "service_type": dialect.name,
            "status": "connected",
            "last_sync_status": "completed",
            "features": {
                "incremental_sync": {"enabled": True},
                "sync_rules": {"basic": {"enabled": True}},
            },
            "sync_cursor": None,
            "scheduling": {"streaming": {"enabled": True}},
        }
    )
    with (
        patch(dialect.client, database.client),
        patch.object(MySqlDataSource, "_remote_validation", AsyncMock()),
    ):
        yield Sync(dialect, database, connector_index)


@pytest.fixture(params=[MYSQL, MSSQL, ORACLE], ids=lambda dialect: dialect.name)
def sync(request):
    with connector(request.param) as sync:
        yield sync


@pytest.fixture
def mysql():
    with connector(MYSQL) as sync:
        yield sync


@pytest.fixture
def database(sync):
    return sync.database


def stale(doc_id):
    """A document of an earlier checkpointed sync whose row is gone."""
    return {doc_id: {"id": doc_id, SNAPSHOT_FIELD: PREVIOUS_SNAPSHOT}}


def cursor(value, pk=None):
    return {"column": "updated_at", "value": value, "pk": pk}


async def test_full_sync_reads_every_table_as_a_stream(es, sync, database):
    database.data = {"a": table(1, 2, 3), "b": table(1)}
    es.seed(stale("gone"))

    await sync.full()

    assert set(es.docs) == sync.ids("a", 1, 2, 3) | sync.ids("b", 1)
    doc = es.docs[sync.id("a", 3)]
    assert doc[sync.field("a", "name")] == "row 3"
    assert doc[STREAM_FIELD] == sync.stream("a")
    assert checkpoint_state(sync.connector_index) == {
        "destination": destination(es),
        "streams": [
            {
                "stream": sync.stream("a"),
                "state": {"pk": ["3"], "cursor": cursor("1")},
                "complete": True,
            },
            {
                "stream": sync.stream("b"),
                "state": {"pk": ["1"], "cursor": cursor("1")},
                "complete": True,
            },
        ],
        "snapshot": None,
    }


async def test_interrupted_full_sync_continues_after_the_last_saved_row(
    es, sync, database
):
    database.data = {"a": table(1, 2, 3, 4), "b": table(1, 2, 3, 4, 5, 6)}
    es.seed(
        {
            doc_id: {
                "id": doc_id,
                STREAM_FIELD: sync.stream(name),
                SNAPSHOT_FIELD: PREVIOUS_SNAPSHOT,
                "name": "old",
            }
            for name, keys in (("a", (1, 9)), ("b", (1, 6, 9)))
            for doc_id in sync.ids(name, *keys)
        }
    )
    es.hold(sync.id("b", 5))

    runner, _ = sync.create_job()
    job = asyncio.create_task(runner.execute())
    await until(
        lambda: (
            (snapshot_streams(sync.connector_index).get(sync.stream("b")) or {}).get(
                "state"
            )
            == {"pk": ["4"], "cursor": cursor("1")}
        )
    )
    await crash(job, sync.connector_index, es)

    assert snapshot_streams(sync.connector_index)[sync.stream("a")]["complete"] is True

    # Row 2 of `b` is deleted while no sync runs, after the interrupted sync read it.
    database.data["b"].rows.pop(1)
    # `a` is complete and is not read again, so its new row has to wait for the next full sync.
    database.data["a"].rows.append(row(5))
    database.read_ids.clear()
    await sync.full()

    assert database.read_ids == ["b_5", "b_6"]
    assert set(es.docs) == sync.ids("a", 1, 2, 3, 4) | sync.ids("b", 1, 2, 3, 4, 5, 6)
    assert es.docs[sync.id("b", 6)][sync.field("b", "name")] == "row 6"
    assert checkpoint_state(sync.connector_index)["snapshot"] is None

    await sync.full()

    assert set(es.docs) == sync.ids("a", 1, 2, 3, 4, 5) | sync.ids("b", 1, 3, 4, 5, 6)


async def test_interrupted_full_sync_continues_inside_a_composite_key(
    es, sync, database
):
    rows = [
        {"area": area, "id": id_, "name": "row", "updated_at": 1}
        for area in ("x", "y")
        for id_ in (1, 2, 3)
    ]
    database.data = {"a": FakeTable(*rows, key=("area", "id"), columns=COMPOSITE)}
    es.hold(sync.id("a", "x", 3))

    runner, _ = sync.create_job()
    job = asyncio.create_task(runner.execute())
    await until(
        lambda: (
            (snapshot_streams(sync.connector_index).get(sync.stream("a")) or {}).get(
                "state"
            )
            == {"pk": ["x", "2"], "cursor": cursor("1")}
        )
    )
    await crash(job, sync.connector_index, es)

    database.read_ids.clear()
    await sync.full()

    assert database.read_ids == ["a_x_3", "a_y_1", "a_y_2", "a_y_3"]
    assert len(es.docs) == 6


async def test_full_sync_fails_and_deletes_nothing_when_a_table_cannot_be_read(
    es, sync, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    await sync.full()

    database.data["a"].rows.pop()
    database.failing = {"b": PERMISSION_DENIED}
    job_index = await sync.run_job()

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "permission denied" in job_index.source["error"]
    assert job_index.source["deleted_document_count"] == 0
    assert set(es.docs) == sync.ids("a", 1, 2) | sync.ids("b", 1, 2)


async def test_full_sync_fails_when_a_configured_table_does_not_exist(
    es, sync, database
):
    database.data = {"a": table(1, 2), "b": table(1)}
    await sync.full(tables="a, b")

    del database.data["b"]
    job_index = await sync.run_job(tables="a, b")

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "'b' does not exist" in job_index.source["error"]
    assert set(es.docs) == sync.ids("a", 1, 2) | sync.ids("b", 1)


async def test_full_sync_deletes_the_documents_of_an_emptied_table(es, sync, database):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    await sync.full()

    database.data["b"].rows.clear()
    await sync.full()

    assert set(es.docs) == sync.ids("a", 1, 2)
    assert sync.streams()[sync.stream("b")] == {
        "stream": sync.stream("b"),
        "state": {"pk": None, "cursor": cursor(None)},
        "complete": True,
    }


async def test_table_that_lost_its_primary_key_keeps_its_documents(es, sync, database):
    database.data = {"a": table(1, 2), "b": table(1, 2), "never": table(1, key=())}
    await sync.full()
    assert sync.stream("never") not in sync.streams()

    database.data["b"] = table(1, 2, 3, key=())
    database.data["a"].rows.pop()
    await sync.full()

    assert set(es.docs) == sync.ids("a", 1) | sync.ids("b", 1, 2)
    assert sync.streams()[sync.stream("b")] == {
        "stream": sync.stream("b"),
        "state": None,
        "complete": False,
    }


async def test_table_the_user_can_no_longer_see_keeps_its_documents(es, sync, database):
    if not sync.dialect.tables_can_be_hidden:
        pytest.skip("the user owns the tables it reads")
    database.data = {"a": table(1, 2), "b": table(1, 2), "c": table(1)}
    await sync.full()

    database.hidden = {"b"}
    del database.data["c"]
    database.data["a"].rows.pop()
    await sync.full()

    assert set(es.docs) == sync.ids("a", 1) | sync.ids("b", 1, 2)
    assert sync.streams()[sync.stream("b")] == {
        "stream": sync.stream("b"),
        "state": None,
        "complete": False,
    }
    assert sync.streams()[sync.stream("c")] == {
        "stream": sync.stream("c"),
        "state": {"retired": True},
        "complete": True,
    }

    database.hidden = set()
    database.data["b"].rows.pop()
    await sync.full()

    assert set(es.docs) == sync.ids("a", 1) | sync.ids("b", 1)
    assert set(sync.streams()) == {sync.stream("a"), sync.stream("b")}


async def test_full_sync_fails_when_it_cannot_tell_a_dropped_table_from_a_hidden_one(
    es, sync, database
):
    if not sync.dialect.tables_can_be_hidden:
        pytest.skip("the user owns the tables it reads")
    database.sees_every_table = False
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    await sync.full()

    database.hidden = {"b"}
    database.data["a"].rows.pop()
    job_index = await sync.run_job()

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "cannot see tables it has no privilege on" in job_index.source["error"]
    assert set(es.docs) == sync.ids("a", 1, 2) | sync.ids("b", 1, 2)

    # Listing the tables says which ones to keep.
    await sync.full(tables="a")

    assert set(es.docs) == sync.ids("a", 1)


async def test_dropped_table_loses_its_documents(es, sync, database):
    database.data = {"a": table(1), "b": table(1)}
    await sync.full()

    del database.data["b"]
    await sync.full()

    assert set(es.docs) == sync.ids("a", 1)

    # Its documents are gone, so the next full sync forgets the stream.
    await sync.full()
    assert set(sync.streams()) == {sync.stream("a")}


async def test_full_sync_with_advanced_rules_reads_every_query_as_a_stream(
    es, sync, database
):
    if not sync.dialect.advanced_rules:
        pytest.skip("no advanced sync rules")
    database.data = {"a": table(1, 2), "b": table(1)}
    await sync.full()

    query = "select * from a where id > 1"
    database.query_results = {query: (["id", "name"], [(2, "two"), (3, "three")])}
    rules = {"advanced_snippet": {"value": [{"tables": ["a"], "query": query}]}}
    await sync.full(filtering=rules)

    assert set(es.docs) == sync.ids("a", 2, 3)
    assert es.docs[sync.id("a", 3)][STREAM_FIELD].startswith("query:")

    database.read_ids.clear()
    await sync.incremental(filtering=rules)

    assert database.read_ids == []
    assert set(es.docs) == sync.ids("a", 2, 3)


QUERY_A = "select * from a"
QUERY_B = "select * from b"
TWO_ROWS = (["id", "name"], [(1, "one"), (2, "two")])


def query_rules(*rules):
    return {"advanced_snippet": {"value": list(rules)}}


@pytest.mark.parametrize(
    "rule, lose_id",
    [
        (
            {"tables": ["a"], "query": QUERY_A, "id_columns": ["id"]},
            lambda database: database.query_results.update(
                {QUERY_A: (["name"], [("one",)])}
            ),
        ),
        (
            {"tables": ["a"], "query": QUERY_A},
            lambda database: database.query_results.update(
                {QUERY_A: (["name"], [("one",)])}
            ),
        ),
        (
            {"tables": ["a"], "query": QUERY_A},
            lambda database: database.data.update({"a": table(1, key=())}),
        ),
    ],
    ids=["id_column_not_in_query", "primary_key_not_in_query", "tables_without_key"],
)
async def test_query_without_its_id_columns_fails_the_sync_and_deletes_nothing(
    es, sync, database, rule, lose_id
):
    if not sync.dialect.advanced_rules:
        pytest.skip("no advanced sync rules")
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    database.query_results = {QUERY_A: TWO_ROWS, QUERY_B: TWO_ROWS}
    rules = query_rules({"tables": ["b"], "query": QUERY_B}, rule)
    await sync.full(filtering=rules)
    assert set(es.docs) == sync.ids("a", 1, 2) | sync.ids("b", 1, 2)

    lose_id(database)
    database.query_results[QUERY_B] = (["id", "name"], [(1, "one")])
    job_index = await sync.run_job(filtering=rules)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert QUERY_A in job_index.source["error"]
    assert "id columns" in job_index.source["error"]
    assert job_index.source["deleted_document_count"] == 0
    assert set(es.docs) == sync.ids("a", 1, 2) | sync.ids("b", 1, 2)

    database.data["a"] = table(1, 2)
    database.query_results[QUERY_A] = (["id", "name"], [(2, "two")])
    await sync.full(filtering=rules)

    assert set(es.docs) == sync.ids("a", 2) | sync.ids("b", 1)


async def test_query_that_returns_no_rows_deletes_the_documents_it_wrote_before(
    es, sync, database
):
    if not sync.dialect.advanced_rules:
        pytest.skip("no advanced sync rules")
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    database.query_results = {QUERY_A: TWO_ROWS, QUERY_B: TWO_ROWS}
    rules = query_rules(
        {"tables": ["a"], "query": QUERY_A, "id_columns": ["id"]},
        {"tables": ["b"], "query": QUERY_B},
    )
    await sync.full(filtering=rules)

    database.query_results[QUERY_A] = (["id", "name"], [])
    await sync.full(filtering=rules)

    assert set(es.docs) == sync.ids("b", 1, 2)


async def test_incremental_sync_keeps_the_documents_of_a_query_without_its_id_columns(
    es, sync, database
):
    if not sync.dialect.advanced_rules:
        pytest.skip("no advanced sync rules")
    database.data = {"a": table(1, 2)}
    database.query_results = {QUERY_A: TWO_ROWS}
    rules = query_rules({"tables": ["a"], "query": QUERY_A, "id_columns": ["id"]})
    await sync.full(filtering=rules)

    database.query_results[QUERY_A] = (["name"], [("one",)])
    await sync.incremental(filtering=rules)

    assert set(es.docs) == sync.ids("a", 1, 2)


async def test_incremental_sync_reads_the_rows_above_the_cursor(es, sync, database):
    database.data = {
        "a": FakeTable(row(1, 10), row(2, 20), row(3, 30)),
        "b": FakeTable(row(1, 10)),
    }
    await sync.full()
    previous = {doc_id: dict(doc) for doc_id, doc in es.docs.items()}

    a = database.data["a"].rows
    a[0].update(name="changed", updated_at=40)
    a.append(row(4, 50))
    database.read_ids.clear()
    await sync.incremental()

    # The row with the highest value of the full sync is read again: rows may share that value.
    assert database.read_ids == ["a_3", "a_1", "a_4", "b_1"]
    assert es.docs[sync.id("a", 1)][sync.field("a", "name")] == "changed"
    assert es.docs[sync.id("a", 4)][STREAM_FIELD] == sync.stream("a")
    assert es.docs[sync.id("a", 2)] == previous[sync.id("a", 2)]
    assert sync.streams()[sync.stream("a")]["state"] == {"cursor": cursor("50", ["4"])}

    database.read_ids.clear()
    await sync.incremental()

    assert database.read_ids == []


async def test_incremental_sync_reads_rows_that_share_a_cursor_value_once(
    es, sync, database
):
    database.data = {"a": FakeTable(row(1, 10))}
    await sync.full()
    await sync.incremental()

    # Five rows with one cursor value do not fit in a page of two.
    database.data["a"].rows += [row(key, 20) for key in (2, 3, 4, 5, 6)]
    database.read_ids.clear()
    await sync.incremental()

    assert database.read_ids == ["a_2", "a_3", "a_4", "a_5", "a_6"]
    assert set(es.docs) == sync.ids("a", 1, 2, 3, 4, 5, 6)
    assert sync.streams()[sync.stream("a")]["state"] == {"cursor": cursor("20", ["6"])}

    # A row committed later with the same value has a higher key or a lower one.
    database.data["a"].rows += [row(7, 20), row(0, 20)]
    database.read_ids.clear()
    await sync.incremental()

    assert database.read_ids == ["a_7"]
    assert sync.id("a", 0) not in es.docs


@pytest.mark.parametrize(
    "late_cursor_value, is_read", [(91, True), (90, True), (89, False)]
)
async def test_incremental_sync_reads_the_overlap_again(
    es, sync, database, late_cursor_value, is_read
):
    database.data = {"a": FakeTable(row(1, 50), row(2, 100))}
    await sync.full(cursor_overlap=10)
    await sync.incremental(cursor_overlap=10)

    # This row was committed after the sync read past its cursor value.
    database.data["a"].rows.append(row(3, late_cursor_value))
    database.read_ids.clear()
    await sync.incremental(cursor_overlap=10)

    assert database.read_ids == (["a_3", "a_2"] if is_read else ["a_2"])
    assert (sync.id("a", 3) in es.docs) == is_read

    await sync.full(cursor_overlap=10)

    assert set(es.docs) == sync.ids("a", 1, 2, 3)


async def test_incremental_sync_deletes_nothing(es, sync, database):
    database.data = {"a": FakeTable(row(1, 10), row(2, 20)), "b": table(1)}
    es.seed(stale("gone"))
    await sync.full()

    database.data["a"].rows.pop(0)
    del database.data["b"]
    database.data["a"].rows.append(row(3, 30))
    es.seed(stale("unrelated"))
    job_index = await sync.run_job(job_type=JobType.INCREMENTAL)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["deleted_document_count"] == 0
    assert set(es.docs) == sync.ids("a", 1, 2, 3) | sync.ids("b", 1) | {"unrelated"}

    await sync.full()

    assert set(es.docs) == sync.ids("a", 2, 3)


async def test_incremental_sync_skips_tables_without_a_cursor_column_or_key(
    es, sync, database
):
    no_cursor = {"id": int, "name": str}
    database.data = {
        "a": FakeTable(row(1, 10)),
        "no_cursor": FakeTable({"id": 1, "name": "one"}, columns=no_cursor),
        "no_key": FakeTable(row(1, 10), key=()),
    }
    await sync.full()

    database.data["a"].rows.append(row(2, 20))
    database.data["no_cursor"].rows.append({"id": 2, "name": "two"})
    database.read_ids.clear()
    await sync.incremental()

    assert database.read_ids == ["a_1", "a_2"]
    assert set(es.docs) == sync.ids("a", 1, 2) | sync.ids("no_cursor", 1)

    await sync.full()

    assert set(es.docs) == sync.ids("a", 1, 2) | sync.ids("no_cursor", 1, 2)


async def test_incremental_sync_uses_the_cursor_column_of_a_table(es, sync, database):
    columns = {"id": int, "name": str, "version": int}
    database.data = {
        "a": FakeTable(row(1, 10)),
        "b": FakeTable({"id": 1, "name": "one", "version": 7}, columns=columns),
    }
    config = {"table_cursor_columns": "B:VERSION"}
    await sync.full(**config)

    database.data["b"].rows.append({"id": 2, "name": "two", "version": 8})
    database.read_ids.clear()
    await sync.incremental(**config)

    assert database.read_ids == ["a_1", "b_1", "b_2"]
    assert sync.streams()[sync.stream("b")]["state"] == {
        "cursor": {"column": "version", "value": "8", "pk": ["2"]}
    }


async def test_incremental_sync_reads_a_table_without_a_position_from_the_start(
    es, sync, database
):
    database.data = {"a": FakeTable(row(1, 10))}
    await sync.full()

    database.data["new"] = FakeTable(row(1, 5), row(2, None), row(3, 6))
    database.read_ids.clear()
    await sync.incremental()

    # A row without a cursor value has no place in the order, the next full sync reads it.
    assert database.read_ids == ["a_1", "new_1", "new_3"]
    assert sync.streams()[sync.stream("new")]["state"] == {"cursor": cursor("6", ["3"])}


@pytest.mark.parametrize(
    "dialect, expected",
    [
        (
            MYSQL,
            "`at` >= CAST(%(key_0)s AS DATETIME(6)) AND (`at` > CAST(%(key_0)s AS DATETIME(6)) OR (`at` = CAST(%(key_0)s AS DATETIME(6)) AND (`tenant` > %(key_1)s OR (`tenant` = %(key_1)s AND (`id` > CAST(%(key_2)s AS SIGNED))))))",
        ),
        (
            MSSQL,
            "[at] >= CONVERT(datetime2(7), :key_0, 126) AND ([at] > CONVERT(datetime2(7), :key_0, 126) OR ([at] = CONVERT(datetime2(7), :key_0, 126) AND ([tenant] > CAST(:key_1 AS nvarchar(50)) OR ([tenant] = CAST(:key_1 AS nvarchar(50)) AND ([id] > CAST(:key_2 AS int))))))",
        ),
        (
            ORACLE,
            '"at" >= TO_TIMESTAMP(:key_0, \'YYYY-MM-DD HH24:MI:SS.FF9\') AND ("at" > TO_TIMESTAMP(:key_0, \'YYYY-MM-DD HH24:MI:SS.FF9\') OR ("at" = TO_TIMESTAMP(:key_0, \'YYYY-MM-DD HH24:MI:SS.FF9\') AND ("tenant" > :key_1 OR ("tenant" = :key_1 AND ("id" > TO_NUMBER(:key_2))))))',
        ),
    ],
    ids=lambda value: getattr(value, "name", ""),
)
def test_condition_for_the_rows_after_a_position(dialect, expected):
    timestamp_type = {
        "mysql": "DATETIME(6)",
        "mssql": "datetime2(7)",
        "oracle": "TIMESTAMP",
    }
    columns = [
        Column("at", timestamp_type[dialect.name], DATETIME, None),
        Column("tenant", dialect.text_type, OTHER, 1),
        Column("id", dialect.int_type, NUMERIC, 2),
    ]

    assert dialect.queries.after(columns) == expected


@pytest.mark.parametrize(
    "dialect, datetime_type, by_time, by_number, by_text",
    [
        (
            MYSQL,
            "DATETIME(6)",
            "`c` >= CAST(%(key_0)s AS DATETIME(6)) - INTERVAL 300 SECOND",
            "`c` >= CAST(%(key_0)s AS SIGNED) - 300",
            "`c` >= %(key_0)s",
        ),
        (
            MSSQL,
            "datetime2(7)",
            "[c] >= DATEADD(second, -300, CONVERT(datetime2(7), :key_0, 126))",
            "[c] >= CAST(:key_0 AS int) - 300",
            "[c] >= CAST(:key_0 AS nvarchar(50))",
        ),
        (
            ORACLE,
            "TIMESTAMP",
            "\"c\" >= TO_TIMESTAMP(:key_0, 'YYYY-MM-DD HH24:MI:SS.FF9') - NUMTODSINTERVAL(300, 'SECOND')",
            '"c" >= TO_NUMBER(:key_0) - 300',
            '"c" >= :key_0',
        ),
    ],
    ids=lambda value: getattr(value, "name", ""),
)
def test_overlap_is_subtracted_in_the_units_of_the_column(
    dialect, datetime_type, by_time, by_number, by_text
):
    queries = dialect.queries

    assert queries.from_cursor(Column("c", datetime_type, DATETIME, None), 300) == (
        by_time
    )
    assert queries.from_cursor(Column("c", dialect.int_type, NUMERIC, None), 300) == (
        by_number
    )
    assert queries.from_cursor(Column("c", dialect.text_type, OTHER, None), 300) == (
        by_text
    )


async def test_keyset_pages_continue_after_the_position_of_the_last_row():
    queries = MSSQLQueries()
    order_by = [Column("id", "int", NUMERIC, 1)]
    pages = [
        (["id", "name", "_sync_position_0"], [(1, "a", "1"), (2, "b", "2")]),
        (["id", "name", "_sync_position_0"], [(3, "c", "3")]),
    ]
    statements = []

    async def run(statement, parameters):
        statements.append((statement, parameters))
        return pages[len(statements) - 1]

    result = [
        page
        async for page in keyset_pages(
            queries, run, lambda where: where, order_by, fetch_size=2
        )
    ]

    assert result == [
        (["id", "name"], [(1, "a", ["1"]), (2, "b", ["2"])]),
        (["id", "name"], [(3, "c", ["3"])]),
    ]
    assert statements == [(None, None), (queries.after(order_by), {"key_0": "2"})]


def select(sync, *selected):
    sync.connector_index.source["selected_streams"] = [
        {"name": sync.stream(table_name), "sync_mode": mode, "cursor_field": cursor_}
        for table_name, mode, cursor_ in selected
    ]


async def test_mysql_discovers_the_tables_with_a_primary_key_as_streams(mysql):
    mysql.database.data = {
        "a": table(1),
        "b": FakeTable(key=(), columns={"name": str}),
        "c": FakeTable(key=("name",), columns={"name": str}),
        "hidden": table(1),
    }
    mysql.database.hidden = {"hidden"}
    source = MySqlDataSource(
        configuration=DataSourceConfiguration(mysql.configuration(cursor_column="id"))
    )

    catalog = await source.discover()

    assert catalog.streams == [
        Stream(
            name="table:a",
            fields=[
                Field("id", "SIGNED"),
                Field("name", ""),
                Field("updated_at", "SIGNED"),
            ],
            primary_key=["id"],
            supported_sync_modes=["full", "incremental"],
            default_cursor_field="id",
        ),
        Stream(
            name="table:c",
            fields=[Field("name", "")],
            primary_key=["name"],
            supported_sync_modes=["full"],
        ),
    ]


async def test_mysql_table_that_is_briefly_unreadable_stays_in_the_published_catalog(
    mysql,
):
    mysql.database.data = {"a": table(1), "b": table(1)}
    connector = Mock()
    connector.id = "1"
    connector.catalog = None
    connector.selected_streams = [
        {"name": "table:a", "sync_mode": "full"},
        {"name": "table:b", "sync_mode": "full"},
    ]
    connector.configuration = DataSourceConfiguration(mysql.configuration())
    connector.index.api.connector_update_catalog = AsyncMock()
    publisher = CatalogPublisher(interval=0)

    async def publish():
        source = MySqlDataSource(configuration=connector.configuration)
        assert await publisher.publish(connector, source)
        connector.catalog = connector.index.api.connector_update_catalog.await_args[0][
            1
        ]
        return {stream["name"]: stream for stream in connector.catalog["streams"]}

    readable = await publish()
    seen_at = connector.catalog["discovered_at"]
    mysql.database.hidden = {"b"}
    hidden = await publish()
    mysql.database.hidden = set()
    restored = await publish()

    assert list(hidden) == ["table:a", "table:b"]
    assert hidden["table:b"] == readable["table:b"] | {
        "unreadable": {
            "reason": NOT_DISCOVERED,
            "last_seen_at": seen_at,
            "missed_discoveries": 1,
        }
    }
    assert restored == readable


def test_cursor_column_is_guessed_from_the_date_and_time_columns():
    def columns(*names, category=DATETIME):
        return [Column(name, None, category, None) for name in names]

    assert guess_cursor_column(columns("created_at", "Updated_At")).name == "Updated_At"
    assert guess_cursor_column(columns("modified", "updated_at")).name == "updated_at"
    assert guess_cursor_column(columns("created", "last_modification")).name == (
        "last_modification"
    )
    assert guess_cursor_column(columns("created_at")) is None
    assert guess_cursor_column(columns("updated_at", category=NUMERIC)) is None


async def test_mysql_syncs_the_selected_streams(es, mysql):
    database = mysql.database
    database.data = {"a": table(1, 2), "b": table(1), "c": table(1)}
    select(mysql, ("a", "incremental", "updated_at"), ("b", "full", None))

    await mysql.full()

    assert set(es.docs) == mysql.ids("a", 1, 2) | mysql.ids("b", 1)
    assert mysql.streams()[mysql.stream("a")]["state"]["cursor"] == cursor("1")
    assert mysql.streams()[mysql.stream("b")]["state"]["cursor"] is None

    database.data["a"].rows.append(row(3, updated_at=5))
    database.data["b"].rows.append(row(2, updated_at=5))
    database.read_ids.clear()
    await mysql.incremental()

    assert "a_3" in database.read_ids
    assert not any(read.startswith("b_") for read in database.read_ids)
    assert set(es.docs) == mysql.ids("a", 1, 2, 3) | mysql.ids("b", 1)


async def test_mysql_selection_replaces_the_configured_tables_and_cursor_column(
    es, mysql
):
    mysql.database.data = {"a": table(1), "b": table(1)}
    select(mysql, ("b", "incremental", "id"))

    await mysql.full(tables=["a"], cursor_column="updated_at")

    assert set(es.docs) == mysql.ids("b", 1)
    assert mysql.streams()[mysql.stream("b")]["state"]["cursor"] == {
        "column": "id",
        "value": "1",
        "pk": None,
    }


async def test_mysql_deletes_the_documents_of_a_deselected_stream(es, mysql):
    database = mysql.database
    database.data = {"a": table(1), "b": table(1)}
    # A user who cannot see every table can still deselect one.
    database.sees_every_table = False
    select(mysql, ("a", "full", None), ("b", "full", None))
    await mysql.full()

    select(mysql, ("a", "full", None))
    await mysql.incremental()

    assert set(es.docs) == mysql.ids("a", 1) | mysql.ids("b", 1)

    await mysql.full()

    assert set(es.docs) == mysql.ids("a", 1)
    assert mysql.streams()[mysql.stream("b")]["state"] == {"retired": True}


@pytest.fixture(params=[MYSQL, MSSQL], ids=lambda dialect: dialect.name)
def selecting(request):
    with connector(request.param) as sync:
        yield sync


@pytest.mark.parametrize("stored", ["absent", None])
async def test_missing_selection_syncs_the_configured_tables(es, selecting, stored):
    database = selecting.database
    database.data = {"a": table(1), "b": table(1), "c": table(1)}
    if stored is None:
        selecting.connector_index.source["selected_streams"] = None

    await selecting.full(tables=["a", "b"])

    assert set(es.docs) == selecting.ids("a", 1) | selecting.ids("b", 1)

    database.data["a"].rows.append(row(2, updated_at=5))
    await selecting.incremental(tables=["a", "b"])

    assert set(es.docs) == selecting.ids("a", 1, 2) | selecting.ids("b", 1)


async def test_empty_selection_selects_no_stream(es, selecting):
    database = selecting.database
    database.data = {"a": table(1), "b": table(1)}
    select(selecting)

    await selecting.full()

    assert database.read_ids == []
    assert es.docs == {}

    await selecting.incremental()

    assert database.read_ids == []
    assert es.docs == {}


async def test_deselecting_every_stream_deletes_their_documents_like_deselecting_one(
    es, selecting
):
    database = selecting.database
    database.data = {"a": table(1), "b": table(1)}
    # A user who cannot see every table can still deselect all of them.
    database.sees_every_table = False
    await selecting.full()

    select(selecting)
    database.data["a"].rows.append(row(2, updated_at=5))
    database.read_ids.clear()
    await selecting.incremental()

    assert database.read_ids == []
    assert set(es.docs) == selecting.ids("a", 1) | selecting.ids("b", 1)

    await selecting.full()

    assert database.read_ids == []
    assert es.docs == {}
    assert {stream["state"]["retired"] for stream in selecting.streams().values()} == {
        True
    }


async def test_empty_selection_keeps_the_documents_of_a_full_sync_that_completed_no_table(
    es, mysql
):
    database = mysql.database
    database.data = {"a": table(1, 2, 3, 4, 5, 6)}
    es.hold(mysql.id("a", 5))
    runner, _ = mysql.create_job()
    job = asyncio.create_task(runner.execute())
    await until(lambda: mysql.stream("a") in snapshot_streams(mysql.connector_index))
    await crash(job, mysql.connector_index, es)

    select(mysql)
    database.read_ids.clear()
    await mysql.full()

    assert database.read_ids == []
    assert set(es.docs) == mysql.ids("a", 1, 2, 3, 4)


async def test_mysql_keeps_the_documents_of_a_selected_table_it_can_no_longer_see(
    es, mysql
):
    database = mysql.database
    database.data = {"a": table(1), "b": table(1)}
    select(mysql, ("a", "full", None), ("b", "full", None))
    await mysql.full()

    database.hidden = {"b"}
    await mysql.full()

    assert set(es.docs) == mysql.ids("a", 1) | mysql.ids("b", 1)

    del database.data["b"]
    await mysql.full()

    assert set(es.docs) == mysql.ids("a", 1)


async def test_mysql_advanced_rules_ignore_the_selection(es, mysql):
    database = mysql.database
    database.data = {"a": table(1), "b": table(1)}
    database.query_results = {"SELECT * FROM a": (["id", "name"], [(1, "row 1")])}
    select(mysql, ("b", "full", None))

    await mysql.full(
        filtering={
            "advanced_snippet": {
                "value": [{"tables": ["a"], "query": "SELECT * FROM a"}]
            },
            "rules": [],
        }
    )

    assert set(es.docs) == mysql.ids("a", 1)


class TyingMySQL:
    """The pool and connection of a MySQL server that returns the rows of a query in
    the opposite order for every other statement, as rows that tie in an ORDER BY
    can be."""

    def __init__(self, rows):
        self.rows = rows
        self.statements = []

    async def acquire(self):
        return self

    def cursor(self, *_):
        return TyingCursor(self)

    def release(self, connection):
        pass

    def close(self):
        pass

    async def wait_closed(self):
        pass

    async def ping(self):
        pass


class TyingCursor:
    description = [("id",), ("category",)]

    def __init__(self, server):
        self.server = server
        self.pending = []

    def __await__(self):
        async def itself():
            return self

        return itself().__await__()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        pass

    async def close(self):
        pass

    async def execute(self, statement, parameters=None):
        if statement.startswith("SELECT TABLE_NAME"):
            self.pending = [("a",)]
        elif "COLUMN_KEY = 'PRI'" in statement:
            self.pending = [("id",)]
        elif "UPDATE_TIME" in statement:
            self.pending = [(None,)]
        elif statement.startswith("SET SESSION") or statement.endswith("LIMIT 0"):
            self.pending = []
        else:
            statements = self.server.statements
            rows = self.server.rows[:: -1 if len(statements) % 2 else 1]
            statements.append(statement)
            page = re.search(r"LIMIT (\d+) OFFSET (\d+)", statement)
            if page:
                limit, offset = int(page[1]), int(page[2])
                rows = rows[offset : offset + limit]
            self.pending = rows

    async def fetchmany(self, size):
        batch, self.pending = self.pending[:size], self.pending[size:]
        return batch

    async def fetchall(self):
        return await self.fetchmany(len(self.pending))

    async def fetchone(self):
        return (await self.fetchmany(1) or [None])[0]


async def test_mysql_rule_query_reads_rows_that_tie_in_its_order_once(es):
    server = TyingMySQL([(1, "a"), (2, "a"), (3, "a"), (4, "a")])
    query = "SELECT id, category FROM a ORDER BY category"
    connector_index = FakeIndex(
        {
            "index_name": INDEX,
            "service_type": MYSQL.name,
            "status": "connected",
            "last_sync_status": "completed",
            "features": {"sync_rules": {"basic": {"enabled": True}}},
            "sync_cursor": None,
        }
    )
    es.seed(stale("gone"))

    with (
        patch("aiomysql.create_pool", AsyncMock(return_value=server)),
        patch.object(MySqlDataSource, "_remote_validation", AsyncMock()),
    ):
        await Sync(MYSQL, None, connector_index).full(
            filtering=query_rules({"tables": ["a"], "query": query})
        )

    assert set(es.docs) == {"a_1", "a_2", "a_3", "a_4"}
    assert server.statements == [query]


def colliding_tables():
    user = FakeTable(
        {"code": "role", "id": 5, "name": "a", "updated_at": 1},
        key=("code", "id"),
        columns={"code": str} | COLUMNS,
    )
    return {"user": user, "user_role": table(5)}


@pytest.mark.parametrize("job_type", [JobType.FULL, JobType.INCREMENTAL])
async def test_sync_fails_before_it_reads_tables_whose_ids_can_collide(
    es, sync, database, job_type
):
    database.data = colliding_tables()
    assert sync.id("user", "role", 5) == sync.id("user_role", 5)

    job_index = await sync.run_job(job_type=job_type)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "table 'user' and table 'user_role'" in job_index.source["error"]
    assert database.read_ids == []
    assert es.docs == {}


async def test_tables_whose_keys_share_no_id_are_synced(es, sync, database):
    database.data = colliding_tables()
    database.data["user"] = FakeTable(
        {"code": 7, "id": 5, "name": "a", "updated_at": 1},
        key=("code", "id"),
        columns={"code": int} | COLUMNS,
    )

    await sync.full()

    assert set(es.docs) == {sync.id("user", 7, 5), sync.id("user_role", 5)}


async def test_columns_are_only_read_for_tables_with_related_names(es, sync, database):
    database.data = {"a": table(1), "b": table(1), "c": table(1), "c_d": table(1)}
    read = []
    table_columns = database.table_columns

    async def _table_columns(table_name):
        read.append(table_name)
        return await table_columns(table_name)

    database.table_columns = _table_columns
    with patch.object(
        sync.dialect.source, "_snapshot_table", side_effect=RuntimeError("stop")
    ):
        job_index = await sync.run_job()

    assert "stop" in job_index.source["error"]
    assert read == ["c", "c_d"]


async def test_queries_whose_ids_can_collide_fail_the_sync(es, sync, database):
    if not sync.dialect.advanced_rules:
        pytest.skip("no advanced rules")
    database.data = {"a": table(1), "b": table(1), "a_b": table(1)}
    database.query_results = {
        "select 1": (["id", "name"], [(1, "one")]),
        "select 2": (["id", "name"], [(1, "two")]),
    }
    rules = [
        {"tables": ["a", "b"], "query": "select 1", "id_columns": ["id"]},
        {"tables": ["a_b"], "query": "select 2"},
    ]
    filtering = {
        "advanced_snippet": {"value": rules},
        "rules": [],
    }

    job_index = await sync.run_job(filtering=filtering)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "the query on a, b and the query on a_b" in job_index.source["error"]
    assert es.docs == {}


RELEASED_IDS = {
    "mysql": {"emp_table_7", "emp_table_west_7", "emp_table_west_8"},
    "mssql": {
        "xe_dbo_emp_table_7",
        "xe_dbo_emp_table_west_7",
        "xe_dbo_emp_table_west_8",
    },
    "oracle": {"xe_emp_table_7_", "xe_emp_table_west_7_", "xe_emp_table_west_8_"},
}
DECONFLICTED_IDS = {
    "mysql": {"emp%5Ftable_7", "emp%5Ftable%5Fwest_7", "emp%5Ftable%5Fwest_8"},
    "mssql": {
        "xe_dbo_emp%5Ftable_7",
        "xe_dbo_emp%5Ftable%5Fwest_7",
        "xe_dbo_emp%5Ftable%5Fwest_8",
    },
    "oracle": {
        "xe_emp%5Ftable_7_",
        "xe_emp%5Ftable%5Fwest_7_",
        "xe_emp%5Ftable%5Fwest_8_",
    },
}
DECONFLICTED_FORMAT = {
    "mysql": "{table}_{key}",
    "mssql": "xe_dbo_{table}_{key}",
    "oracle": "xe_{table}_{key}_",
}
ON = {"deconflicted_ids": True}


def composite(*keys):
    rows = [
        {"area": area, "id": id_, "name": "row", "updated_at": 1} for area, id_ in keys
    ]
    return FakeTable(*rows, key=("area", "id"), columns=COMPOSITE)


def id_tables():
    """`emp_table` with the key 7 and `emp` with a key that reads like that table and key."""
    return {
        "emp_table": table(7),
        "emp": composite(("table", 7)),
        "emp_table_west": table(7, 8),
    }


def deconflicted(sync, table_name, *key):
    return DECONFLICTED_FORMAT[sync.dialect.name].format(
        table=table_name.replace("_", "%5F"),
        key="_".join(str(value) for value in key),
    )


def id_scheme(sync):
    return (sync.connector_index.source["sync_cursor"] or {}).get("deconflicted_ids")


async def test_ids_of_existing_connectors_are_the_released_ones(es, sync, database):
    database.data = {
        "emp_table": table(7),
        "emp_table_west": table(7, 8),
        "site": composite(("north", 7)),
    }

    await sync.full()

    site = {"mysql": "site_north_7", "mssql": "xe_dbo_site_north_7"}.get(
        sync.dialect.name, "xe_site_north_7_"
    )
    assert set(es.docs) == RELEASED_IDS[sync.dialect.name] | {site}
    assert id_scheme(sync) is None
    assert all(
        "deconflicted_ids" not in stream["state"] for stream in sync.streams().values()
    )


async def test_deconflicted_ids_sync_tables_whose_released_ids_collide(
    es, sync, database
):
    database.data = id_tables()

    job_index = await sync.run_job()
    assert "table 'emp' and table 'emp_table'" in job_index.source["error"]
    assert es.docs == {}

    await sync.full(**ON)

    assert set(es.docs) == DECONFLICTED_IDS[sync.dialect.name] | {
        deconflicted(sync, "emp", "table", 7)
    }
    assert id_scheme(sync) is True
    assert all(
        stream["state"]["deconflicted_ids"] is True
        for stream in sync.streams().values()
    )


async def test_incremental_sync_writes_the_deconflicted_ids_of_the_full_sync(
    es, sync, database
):
    database.data = id_tables()
    await sync.full(**ON)
    synced = set(es.docs)

    for fake_table in database.data.values():
        for existing in fake_table.rows:
            existing["updated_at"] = 2
            existing["name"] = "changed"
    database.data["emp"].rows.append(
        {"area": "table_west", "id": 8, "name": "new", "updated_at": 3}
    )
    await sync.incremental(**ON)

    added = deconflicted(sync, "emp", "table%5Fwest", 8)
    assert set(es.docs) == synced | {added}
    assert {
        doc[sync.field(doc["Table" if "Table" in doc else "table"], "name")]
        for doc in es.docs.values()
    } == {"changed", "new"}
    assert id_scheme(sync) is True
    assert all(
        stream["state"]["deconflicted_ids"] is True
        for stream in sync.streams().values()
    )


async def test_deconflicted_ids_sync_queries_whose_released_ids_collide(
    es, sync, database
):
    if not sync.dialect.advanced_rules:
        pytest.skip("no advanced rules")
    database.data = {"a": table(1), "b": table(1), "a_b": table(1)}
    database.query_results = {
        "select 1": (["id", "name"], [(1, "one")]),
        "select 2": (["id", "name"], [(1, "two")]),
    }
    rules = [
        {"tables": ["b", "a"], "query": "select 1", "id_columns": ["id"]},
        {"tables": ["a_b"], "query": "select 2"},
    ]

    await sync.full(filtering={"advanced_snippet": {"value": rules}, "rules": []}, **ON)

    names = "xe_dbo_" if sync.dialect.name == "mssql" else ""
    assert set(es.docs) == {f"{names}a,b_1", f"{names}a%5Fb_1"}


@pytest.mark.parametrize("before, after", [(False, True), (True, False)])
async def test_full_sync_after_the_id_setting_changed_leaves_one_document_per_row(
    es, sync, database, before, after
):
    database.data = {"emp_table": table(7), "emp_table_west": table(7, 8)}
    ids = {False: RELEASED_IDS, True: DECONFLICTED_IDS}

    await sync.full(deconflicted_ids=before)
    assert set(es.docs) == ids[before][sync.dialect.name]

    await sync.full(deconflicted_ids=after)

    assert set(es.docs) == ids[after][sync.dialect.name]
    assert id_scheme(sync) == (after or None)


@pytest.mark.parametrize("before, after", [(False, True), (True, False)])
async def test_incremental_sync_fails_until_a_full_sync_wrote_the_new_ids(
    es, sync, database, before, after
):
    database.data = {"emp_table": table(7)}
    await sync.full(deconflicted_ids=before)
    docs = dict(es.docs)
    cursor_before = sync.connector_index.source["sync_cursor"]
    database.data["emp_table"].rows.append(row(8, updated_at=2))
    database.read_ids.clear()

    job_index = await sync.run_job(job_type=JobType.INCREMENTAL, deconflicted_ids=after)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert (
        f"'Deconflicted document ids' is {'on' if after else 'off'} and no full sync has completed with that setting"
        in job_index.source["error"]
    )
    assert "Run a full sync." in job_index.source["error"]
    assert database.read_ids == []
    assert es.docs == docs
    assert sync.connector_index.source["sync_cursor"] == cursor_before

    await sync.full(deconflicted_ids=after)
    database.data["emp_table"].rows.append(row(9, updated_at=3))
    await sync.incremental(deconflicted_ids=after)

    expected = {False: sync.id, True: lambda *key: deconflicted(sync, *key)}[after]
    assert set(es.docs) == {expected("emp_table", key) for key in (7, 8, 9)}


async def test_first_sync_with_deconflicted_ids_has_to_be_a_full_sync(
    es, sync, database
):
    database.data = {"a": table(1)}
    es.seed({sync.id("a", 1): {"id": sync.id("a", 1)}})

    job_index = await sync.run_job(job_type=JobType.INCREMENTAL, **ON)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "Run a full sync." in job_index.source["error"]
    assert set(es.docs) == {sync.id("a", 1)}


async def test_job_with_a_configuration_from_before_the_id_setting_does_not_sync(
    es, sync, database
):
    database.data = {"emp_table": table(7)}
    runner, job_index = sync.create_job()
    del job_index.source["connector"]["configuration"]["deconflicted_ids"]

    await runner.execute()

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "missing configuration fields: deconflicted_ids" in job_index.source["error"]
    assert es.docs == {}


def test_configuration_from_before_the_id_setting_means_released_ids(sync):
    configuration = sync.configuration()
    del configuration["deconflicted_ids"]

    source = sync.dialect.source(DataSourceConfiguration(configuration))

    assert source.configuration["deconflicted_ids"] is True
    assert source._deconflicted_ids is False


@pytest.mark.parametrize(
    "state, setting, turned",
    [
        ({"pk": ["1"]}, True, "on"),
        ({"pk": ["1"], "deconflicted_ids": True}, False, "off"),
        ({"pk": ["1"], "deconflicted_ids": True}, True, None),
        ({"pk": ["1"]}, False, None),
        ({"retired": True}, True, None),
        (None, True, None),
    ],
)
def test_full_sync_says_when_it_changes_the_ids(sync, state, setting, turned):
    source = sync.dialect.source(
        DataSourceConfiguration(sync.configuration(deconflicted_ids=setting))
    )
    logger = Mock()
    source.set_logger(logger)
    source.set_checkpoints(
        {}, synced_streams={"table:a": Checkpoint("table:a", state, complete=True)}
    )

    source._full_sync_writes_ids()

    if turned is None:
        logger.warning.assert_not_called()
    else:
        assert (
            f"'Deconflicted document ids' was turned {turned} since the last full sync"
            in logger.warning.call_args.args[0]
        )


async def test_interrupted_full_sync_after_the_id_setting_changed_is_continued(
    es, sync, database
):
    database.data = {"emp_table": table(1, 2, 3, 4, 5, 6)}
    await sync.full()
    released = set(es.docs)
    es.hold(deconflicted(sync, "emp_table", 5))

    runner, _ = sync.create_job(**ON)
    job = asyncio.create_task(runner.execute())
    await until(
        lambda: (
            (
                snapshot_streams(sync.connector_index).get(sync.stream("emp_table"))
                or {}
            ).get("state")
            is not None
        )
    )
    await crash(job, sync.connector_index, es)

    assert released < set(es.docs)
    assert id_scheme(sync) is None
    job_index = await sync.run_job(job_type=JobType.INCREMENTAL, **ON)
    assert "Run a full sync." in job_index.source["error"]

    database.read_ids.clear()
    await sync.full(**ON)

    assert "emp_table_1" not in database.read_ids
    assert database.read_ids[-1] == "emp_table_6"
    assert set(es.docs) == {deconflicted(sync, "emp_table", key) for key in range(1, 7)}
    assert id_scheme(sync) is True


async def test_full_and_incremental_sync_hash_an_over_long_deconflicted_id_alike(
    es, sync, database
):
    area = "é" * 300
    database.data = {"emp_table": composite((area, 7), ("short", 8))}
    names = {"mysql": [], "mssql": ["xe", "dbo"], "oracle": ["xe"]}[sync.dialect.name]
    suffix = "_" if sync.dialect.name == "oracle" else ""
    hashed = deconflicted_id(names, ["emp_table"], [area, 7], suffix)
    assert hashed.startswith("hash:") and len(hashed) == 69

    await sync.full(**ON)
    assert set(es.docs) == {hashed, deconflicted(sync, "emp_table", "short", 8)}

    for existing in database.data["emp_table"].rows:
        existing["updated_at"] = 2
        existing["name"] = "changed"
    await sync.incremental(**ON)

    assert set(es.docs) == {hashed, deconflicted(sync, "emp_table", "short", 8)}
    assert es.docs[hashed][sync.field("emp_table", "name")] == "changed"


async def test_sync_warns_about_released_ids_that_depend_on_key_values(
    es, sync, database
):
    database.data = {
        "pair": FakeTable(
            {"area": "a_b", "code": "c", "id": 1, "name": "x", "updated_at": 1},
            {"area": "a", "code": "b_c", "id": 2, "name": "y", "updated_at": 1},
            key=("area", "code"),
            columns={"area": str, "code": str} | COLUMNS,
        ),
        "user": FakeTable(
            {"code": "role_5", "id": 5, "name": "a", "updated_at": 1},
            key=("code",),
            columns={"code": str} | COLUMNS,
        ),
        "user_role": table(5),
        "plain": composite(("north", 1)),
    }
    warned = []
    with patch.object(
        sync.dialect.source,
        "_warn_ambiguous_ids",
        lambda self, names: warned.extend(names),
    ):
        await sync.full()
        assert sorted(warned) == [
            "table 'pair'",
            "table 'user' and table 'user_role'",
        ]
        # Two rows of `pair` share an id, and so do the row of `user` and the row of `user_role`.
        assert len(es.docs) == 3

        warned.clear()
        await sync.full(**ON)

    assert warned == []
    assert len(es.docs) == 5


def test_warning_about_released_ids_is_logged_once_per_sync(sync):
    source = sync.dialect.source(DataSourceConfiguration(sync.configuration()))
    logger = Mock()
    source.set_logger(logger)

    source._warn_ambiguous_ids(["table 'pair'"])
    source._warn_ambiguous_ids(["table 'pair'", "table 'other'"])
    source._warn_ambiguous_ids(["table 'pair'"])

    assert [
        call.args[0].split(" get ")[0] for call in logger.warning.call_args_list
    ] == [
        "Rows of table 'pair'",
        "Rows of table 'other'",
    ]
