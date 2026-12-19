#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs full and incremental sync jobs of the PostgreSQL source through the real job
runner, extractor and sink, against tables and an Elasticsearch index in memory."""

import asyncio
import re
from unittest.mock import patch

import pytest
from connectors_sdk.source import STREAM_FIELD, DataSourceConfiguration
from sqlalchemy.exc import ProgrammingError

from connectors.checkpoints import SNAPSHOT_FIELD
from connectors.es.sink import BULK_RESPONSES, RESULT_ERROR
from connectors.protocol import Connector, JobStatus, JobType
from connectors.sources.postgresql import PostgreSQLDataSource, PostgreSQLQueries
from connectors.sources.postgresql.client import Column, TableSnapshot
from connectors.sources.shared.database.generic_database import (
    configured_tables,
    is_wildcard,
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
    streams,
    until,
)

PERMISSION_DENIED = ProgrammingError(
    statement="SELECT", params=None, orig=Exception("permission denied for table")
)
COLUMNS = {"id": "integer", "name": "text", "updated_at": "integer"}


class FakeTable:
    def __init__(self, *rows, key=("id",), columns=None):
        columns = columns or COLUMNS
        self.rows = list(rows)
        self.columns = [
            Column(
                name,
                type_,
                "S" if type_ == "text" else "N",
                key.index(name) if name in key else None,
            )
            for name, type_ in columns.items()
        ]


def row(id_, updated_at=1, name=None):
    return {"id": id_, "name": name or f"row {id_}", "updated_at": updated_at}


def table(*ids, **kwargs):
    return FakeTable(*(row(id_) for id_ in ids), **kwargs)


TABLE_SNAPSHOT = "table snapshot"


class FakeTableSnapshot(TableSnapshot):
    def __init__(self, database):
        super().__init__(connection=None)
        self.closed = False

    async def close(self):
        self.closed = True


class FakeQueries(PostgreSQLQueries):
    def __init__(self, database):
        self.database = database

    def cursor_ceiling(self, column):
        return None if self.database.ceiling is None else "SELECT ceiling"


class FakeDatabase:
    """Stands in for `PostgreSQLClient` with tables in memory.

    A condition is recognised by comparing it with the ones the queries build, so
    these tests tell that the source asks for the right rows and the tests of the
    queries tell that the SQL says the same.
    """

    def __init__(self):
        self.data = {}
        self.hidden = set()
        # Tables the user sees in information_schema and may not select from.
        self.unreadable = set()
        # What the database takes for now, cursor values above it are in the future.
        self.ceiling = None
        self.failing = {}
        self.query_results = {}
        self.read_ids = []
        self.snapshots = []
        self.queries = FakeQueries(self)
        self.user = "admin"
        self.tables = None
        self.fetch_size = None
        self.network_timeout = 60
        self.table_snapshots = []
        self.high_water_snapshots = []
        # Called before and after a chunk of a table is read, with what happens in the database meanwhile.
        self.before_chunk = None
        self.after_chunk = None
        self.chunks = []

    def client(self, **kwargs):
        self.tables = kwargs["tables"]
        self.fetch_size = kwargs["fetch_size"]
        return self

    def set_logger(self, logger_):
        pass

    async def close(self):
        pass

    async def ping(self):
        pass

    async def table_snapshot(self):
        snapshot = FakeTableSnapshot(self)
        self.table_snapshots.append(snapshot)
        return snapshot

    def forget_columns(self, table):
        pass

    async def get_tables_to_fetch(self, is_filtering=False):
        tables = configured_tables(self.tables)
        if is_wildcard(tables) or is_filtering:
            tables = [table for table in self.data if table not in self.hidden]
        for table_name in tables:
            yield table_name

    async def existing_tables(self):
        return set(self.data)

    async def table_columns(self, table):
        return self.data[table].columns

    async def schema_columns(self):
        return {
            name: table.columns
            for name, table in self.data.items()
            if name not in self.hidden
        }

    async def get_table_primary_key(self, table):
        return [
            column.name
            for column in self.data[table].columns
            if column.key_position is not None
        ]

    async def cursor_high_water(self, table, column, snapshot=None):
        self.high_water_snapshots.append(
            TABLE_SNAPSHOT
            if isinstance(snapshot, TableSnapshot)
            else getattr(snapshot, "name", None)
        )
        values = [
            row[column.name]
            for row in self.data[table].rows
            if row[column.name] is not None
            and (self.ceiling is None or row[column.name] <= self.ceiling)
        ]
        return str(max(values)) if values else None

    async def unreadable_tables(self):
        return set(self.unreadable)

    async def cursor_ceiling(self, column, value):
        if self.ceiling is None or int(value) <= self.ceiling:
            return value
        return str(self.ceiling)

    async def table_pages(
        self, table, order_by, where=None, parameters=None, snapshot=None
    ):
        self.snapshots.append(
            TABLE_SNAPSHOT
            if isinstance(snapshot, TableSnapshot)
            else getattr(snapshot, "name", None)
        )
        if table in self.failing:
            raise self.failing[table]

        names = [column.name for column in order_by]
        while True:
            rows = sorted(
                (
                    row
                    for row in self.data[table].rows
                    if self._selected(row, order_by, where, parameters)
                ),
                key=lambda row: [row[name] for name in names],
            )[: self.fetch_size]
            self.read_ids += [f"{table}_{row['id']}" for row in rows]
            column_names = [column.name for column in self.data[table].columns]
            yield (
                column_names,
                [
                    (
                        *(row[name] for name in column_names),
                        [str(row[name]) for name in names],
                    )
                    for row in rows
                ],
            )
            if len(rows) < self.fetch_size:
                return
            where = self.queries.after(order_by)
            parameters = self.queries.position_parameters(
                [str(rows[-1][name]) for name in names]
            )
            await real_sleep(0)

    async def table_chunk(self, table, key, after=None):
        if self.before_chunk is not None:
            await self.before_chunk(table, after)
        names = [column.name for column in key]
        where = parameters = None
        if after is not None:
            where = self.queries.after(key)
            parameters = self.queries.position_parameters(after)
        rows = sorted(
            (
                dict(row)
                for row in self.data[table].rows
                if self._selected(row, key, where, parameters)
            ),
            key=lambda row: [row[name] for name in names],
        )[: self.fetch_size]
        self.read_ids += [f"{table}_{row['id']}" for row in rows]
        self.chunks.append((table, [row["id"] for row in rows]))
        column_names = [column.name for column in self.data[table].columns]
        chunk = (
            column_names,
            [
                (
                    *(row[name] for name in column_names),
                    [str(row[name]) for name in names],
                )
                for row in rows
            ],
        )
        if self.after_chunk is not None:
            await self.after_chunk(table, rows)
        return chunk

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

    async def data_streamer(self, query):
        columns, rows = self.query_results[query]
        yield columns
        for row in rows:
            if isinstance(row, Exception):
                raise row
            yield row


@pytest.fixture(autouse=True)
def no_waiting():
    async def _yield(*_):
        await real_sleep(0)

    with patch.object(asyncio, "sleep", _yield):
        yield


@pytest.fixture(autouse=True)
def small_pages():
    with patch("connectors.sources.postgresql.datasource.CHECKPOINT_ROWS", 2):
        yield


@pytest.fixture
def es():
    fake = FakeElasticsearch()
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch("connectors.sync_job_runner.ESManagementClient", return_value=fake),
    ):
        yield fake


@pytest.fixture
def database():
    fake = FakeDatabase()
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", fake.client
    ):
        yield fake


@pytest.fixture
def connector_index():
    return FakeIndex(
        {
            "index_name": INDEX,
            "service_type": "postgresql",
            "status": "connected",
            "last_sync_status": "completed",
            "features": {
                "incremental_sync": {"enabled": True},
                "sync_rules": {"basic": {"enabled": True}},
            },
            "sync_cursor": None,
        }
    )


def configuration(**values):
    config = PostgreSQLDataSource.get_default_configuration()
    defaults = {
        "host": "127.0.0.1",
        "port": 5432,
        "username": "admin",
        "password": "changeme",
        "database": "xe",
        "schema": "public",
        "fetch_size": 2,
        "cursor_column": "updated_at",
        "cursor_overlap": 0,
        "deconflicted_ids": False,
    }
    for name, value in (defaults | values).items():
        config[name]["value"] = value
    return config


def create_job(
    connector_index, job_type=JobType.FULL, filtering=None, bulk=None, **config
):
    connector_settings(connector_index, configuration(**config), filtering)
    job_index, sync_job = job_document(
        connector_index,
        job_type,
        {
            "id": "1",
            "index_name": INDEX,
            "service_type": "postgresql",
            "configuration": configuration(**config),
            "filtering": filtering or {},
            "pipeline": {"name": "pipeline"},
        },
    )
    runner = SyncJobRunner(
        source_klass=PostgreSQLDataSource,
        sync_job=sync_job,
        connector=Connector(
            connector_index, {"_id": "1", "_source": connector_index.source}
        ),
        es_config={
            "host": "http://nowhere.com:9200",
            "bulk": BULK_OPTIONS | (bulk or {}),
        },
        service_config={},
    )
    return runner, job_index


async def run_job(connector_index, **kwargs):
    runner, job_index = create_job(connector_index, **kwargs)
    await runner.execute()
    return runner, job_index


async def full_sync(connector_index, **kwargs):
    _, job_index = await run_job(connector_index, **kwargs)
    assert job_index.source["status"] == JobStatus.COMPLETED.value


async def incremental_sync(connector_index, **kwargs):
    _, job_index = await run_job(
        connector_index, job_type=JobType.INCREMENTAL, **kwargs
    )
    assert job_index.source["status"] == JobStatus.COMPLETED.value


def ids(table_name, *keys):
    return {f"xe_public_{table_name}_{key}" for key in keys}


def stream(table_name):
    return f"table:public.{table_name}"


def legacy(doc_id):
    """A document from before the source saved checkpoints."""
    return {doc_id: {"id": doc_id}}


def stale(doc_id):
    """A document of an earlier checkpointed sync whose row is gone."""
    return {doc_id: {"id": doc_id, SNAPSHOT_FIELD: PREVIOUS_SNAPSHOT}}


def advanced_rules(*rules):
    return {"advanced_snippet": {"value": list(rules)}}


def cursor(value, pk=None):
    return {"column": "updated_at", "value": value, "pk": pk}


async def test_full_sync_reads_every_table_as_a_stream(es, connector_index, database):
    database.data = {"a": table(1, 2, 3), "b": table(1)}
    es.seed(stale("gone"))

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2, 3) | ids("b", 1)
    assert es.docs["xe_public_a_3"] == es.docs["xe_public_a_3"] | {
        "public_a_id": 3,
        "public_a_name": "row 3",
        "table": "a",
        STREAM_FIELD: stream("a"),
    }
    assert checkpoint_state(connector_index) == {
        "destination": destination(es),
        "streams": [
            {
                "stream": stream("a"),
                "state": {"pk": ["3"], "cursor": cursor("1")},
                "complete": True,
            },
            {
                "stream": stream("b"),
                "state": {"pk": ["1"], "cursor": cursor("1")},
                "complete": True,
            },
        ],
        "snapshot": None,
    }


async def test_documents_from_before_checkpoints_are_kept(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    es.seed(legacy("xe_public_a_1") | legacy("unmarked"))

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1) | {"unmarked"}
    assert SNAPSHOT_FIELD in es.docs["xe_public_a_1"]


async def test_continued_full_sync_reads_only_the_unfinished_tables_again(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4), "b": table(1, 2, 3, 4, 5, 6)}
    es.seed(
        {
            doc_id: {
                "id": doc_id,
                STREAM_FIELD: stream(doc_id[10]),
                SNAPSHOT_FIELD: PREVIOUS_SNAPSHOT,
                "name": "old",
            }
            for doc_id in ids("a", 1, 9) | ids("b", 1, 6, 9)
        }
    )
    es.hold("xe_public_b_5")

    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(
        lambda: (
            (snapshot_streams(connector_index).get(stream("b")) or {}).get("state")
            == {"pk": ["4"], "cursor": cursor("1")}
        )
    )
    await crash(job, connector_index, es)

    assert snapshot_streams(connector_index)[stream("a")]["complete"] is True
    assert set(es.docs) == ids("a", 1, 2, 3, 4, 9) | ids("b", 1, 2, 3, 4, 6, 9)

    # Row 2 of `b` is deleted while no sync runs, after the interrupted sync read it.
    database.data["b"].rows.pop(1)
    # `a` is complete and is not read again, so its new row has to wait for the next full sync.
    database.data["a"].rows.append(row(5))
    database.read_ids.clear()
    es.bulk_requests.clear()
    await full_sync(connector_index)

    assert database.read_ids == ["b_1", "b_3", "b_4", "b_5", "b_6"]
    assert sorted(es.written_ids()) == sorted(
        ids("b", 1, 3, 4, 5, 6) | ids("a", 9) | ids("b", 9)
    )
    assert set(es.docs) == ids("a", 1, 2, 3, 4) | ids("b", 1, 2, 3, 4, 5, 6)
    assert es.docs["xe_public_b_6"]["public_b_name"] == "row 6"
    assert checkpoint_state(connector_index)["snapshot"] is None

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2, 3, 4, 5) | ids("b", 1, 3, 4, 5, 6)


async def test_continued_full_sync_reads_an_unfinished_table_from_its_start(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2, 3, 4, 5, 6)}
    es.hold("xe_public_b_5")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(
        lambda: (
            (snapshot_streams(connector_index).get(stream("b")) or {}).get("state")
            == {"pk": ["4"], "cursor": cursor("1")}
        )
    )
    await crash(job, connector_index, es)

    # The key of row 6 moves in front of the saved position while no sync runs.
    database.data["b"].rows[-1]["id"] = 0
    database.read_ids.clear()
    await full_sync(connector_index)

    assert database.read_ids == ["b_0", "b_1", "b_2", "b_3", "b_4", "b_5"]
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 0, 1, 2, 3, 4, 5)


async def test_full_sync_starts_over_when_resuming_is_disabled(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4, 5, 6)}
    es.hold("xe_public_a_5")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: stream("a") in snapshot_streams(connector_index))
    await crash(job, connector_index, es)

    database.read_ids.clear()
    await full_sync(connector_index, bulk={"checkpoint": {"resume": False}})

    assert database.read_ids == [f"a_{key}" for key in range(1, 7)]


async def test_full_sync_fails_and_deletes_nothing_when_a_table_cannot_be_read(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    await full_sync(connector_index)

    database.data["a"].rows.pop()
    database.failing = {"b": PERMISSION_DENIED}
    _, job_index = await run_job(connector_index)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "permission denied" in job_index.source["error"]
    assert job_index.source["deleted_document_count"] == 0
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2)


async def test_full_sync_deletes_the_documents_of_an_emptied_table(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    await full_sync(connector_index)

    database.data["b"].rows.clear()
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2)
    assert streams(connector_index)[stream("b")] == {
        "stream": stream("b"),
        "state": {"pk": None, "cursor": cursor(None)},
        "complete": True,
    }


async def test_table_that_never_had_a_primary_key_is_skipped(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2, key=())}
    es.seed(stale("gone"))

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2)
    assert stream("b") not in streams(connector_index)


async def test_table_that_lost_its_primary_key_keeps_its_documents(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2), "c": table(1)}
    await full_sync(connector_index)

    database.data["b"] = table(1, 2, 3, key=())
    database.data["a"].rows.pop()
    del database.data["c"]
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1) | ids("b", 1, 2)
    assert streams(connector_index)[stream("b")] == {
        "stream": stream("b"),
        "state": None,
        "complete": False,
    }

    # The stream is still known to the next sync, which reads the table again once it has a key.
    database.data["b"] = table(2, 3)
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1) | ids("b", 2, 3)


async def test_table_the_user_can_no_longer_see_keeps_its_documents(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2), "never_visible": table(1)}
    database.hidden = {"never_visible"}
    es.seed(stale("gone"))
    await full_sync(connector_index)
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2)

    database.hidden = {"never_visible", "b"}
    database.data["a"].rows.pop()
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1) | ids("b", 1, 2)
    assert streams(connector_index) == {
        stream("a"): {
            "stream": stream("a"),
            "state": {"pk": ["1"], "cursor": cursor("1")},
            "complete": True,
        },
        stream("b"): {"stream": stream("b"), "state": None, "complete": False},
    }

    await incremental_sync(connector_index)
    await full_sync(connector_index)
    assert set(es.docs) == ids("a", 1) | ids("b", 1, 2)

    database.hidden = {"never_visible"}
    database.data["b"].rows.pop()
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1) | ids("b", 1)
    assert streams(connector_index)[stream("b")]["complete"] is True


async def test_table_the_user_may_only_read_some_columns_of_is_skipped(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    await full_sync(connector_index)

    # information_schema still lists the table, and SELECT * fails.
    database.unreadable = {"b"}
    database.failing = {"b": Exception("permission denied for table b")}
    database.data["a"].rows.pop()
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1) | ids("b", 1, 2)
    assert streams(connector_index)[stream("b")] == {
        "stream": stream("b"),
        "state": None,
        "complete": False,
    }


async def test_listed_table_the_user_may_not_read_fails_the_sync(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    database.unreadable = {"b"}
    database.failing = {"b": Exception("permission denied for table b")}

    _, job_index = await run_job(connector_index, tables="a, b")

    assert job_index.source["status"] == JobStatus.ERROR.value


async def test_dropped_table_loses_its_documents_while_another_is_kept(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1), "c": table(1)}
    await full_sync(connector_index)

    database.hidden = {"b"}
    del database.data["c"]
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1) | ids("b", 1)
    assert streams(connector_index)[stream("c")] == {
        "stream": stream("c"),
        "state": {"retired": True},
        "complete": True,
    }

    # Its documents are gone, so the next full sync forgets the stream.
    await full_sync(connector_index)
    assert set(streams(connector_index)) == {stream("a"), stream("b")}


async def test_table_removed_from_the_configuration_loses_its_documents(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1), "c": table(1)}
    await full_sync(connector_index, tables="a, b, c")
    assert set(es.docs) == ids("a", 1) | ids("b", 1) | ids("c", 1)

    await full_sync(connector_index, tables="a")

    assert set(es.docs) == ids("a", 1)


async def test_table_partly_read_before_an_interruption_and_then_hidden_is_not_swept(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2, 3, 4, 5, 6)}
    es.seed(
        {
            doc_id: {
                "id": doc_id,
                STREAM_FIELD: stream(doc_id[10]),
                SNAPSHOT_FIELD: PREVIOUS_SNAPSHOT,
            }
            for doc_id in ids("a", 9) | ids("b", 9)
        }
    )
    es.hold("xe_public_b_5")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: stream("b") in snapshot_streams(connector_index))
    await crash(job, connector_index, es)

    database.hidden = {"b"}
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2, 3, 4, 9)
    assert streams(connector_index)[stream("b")]["complete"] is False


QUERY_A = "select * from a"
QUERY_B = "select * from b"
RULE_A = {"tables": ["a"], "query": QUERY_A}
RULE_B = {"tables": ["b"], "query": QUERY_B}
QUERY_COLUMNS = ["id", "name"]


async def test_full_sync_with_advanced_rules_reads_every_query_as_a_stream(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    await full_sync(connector_index)
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2)

    database.query_results = {
        QUERY_A: (QUERY_COLUMNS, [(1, "one"), (3, "three")]),
        QUERY_B: (QUERY_COLUMNS, [(1, "one")]),
    }
    await full_sync(connector_index, filtering=advanced_rules(RULE_A, RULE_B))

    assert set(es.docs) == ids("a", 1, 3) | ids("b", 1)
    assert streams(connector_index)[stream("a")]["state"] == {"retired": True}

    database.query_results[QUERY_A] = (QUERY_COLUMNS, [(1, "one")])
    await full_sync(connector_index, filtering=advanced_rules(RULE_A, RULE_B))

    assert set(es.docs) == ids("a", 1) | ids("b", 1)
    query_streams = streams(connector_index)
    assert len(query_streams) == 2
    assert all(
        name.startswith("query:") and checkpoint["complete"]
        for name, checkpoint in query_streams.items()
    )
    assert {doc[STREAM_FIELD] for doc in es.docs.values()} == set(query_streams)


async def test_interrupted_full_sync_does_not_run_a_finished_query_again(
    es, connector_index, database
):
    database.data = {"a": table(), "b": table()}
    database.query_results = {
        QUERY_A: (QUERY_COLUMNS, [(key, "a") for key in range(1, 5)]),
        QUERY_B: (QUERY_COLUMNS, [(key, "b") for key in range(1, 5)]),
    }
    filtering = advanced_rules(RULE_A, RULE_B)
    es.hold("xe_public_b_1")
    runner, _ = create_job(connector_index, filtering=filtering)
    job = asyncio.create_task(runner.execute())
    await until(lambda: len(snapshot_streams(connector_index)) == 1)
    await crash(job, connector_index, es)

    del database.query_results[QUERY_A]
    await full_sync(connector_index, filtering=filtering)

    assert set(es.docs) == ids("a", 1, 2, 3, 4) | ids("b", 1, 2, 3, 4)


async def test_query_that_does_not_return_its_id_columns_fails_the_sync_and_deletes_nothing(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    database.query_results = {
        QUERY_A: (QUERY_COLUMNS, [(1, "one"), (2, "two")]),
        QUERY_B: (QUERY_COLUMNS, [(1, "one"), (2, "two")]),
    }
    filtering = advanced_rules(RULE_A, RULE_B)
    await full_sync(connector_index, filtering=filtering)

    database.query_results = {
        QUERY_A: (QUERY_COLUMNS, [(1, "one")]),
        QUERY_B: (["name"], [("one",)]),
    }
    _, job_index = await run_job(connector_index, filtering=filtering)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "does not return its id columns public_b_id" in job_index.source["error"]
    assert job_index.source["deleted_document_count"] == 0
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2)

    database.query_results[QUERY_B] = (QUERY_COLUMNS, [(2, "two")])
    await full_sync(connector_index, filtering=filtering)

    assert set(es.docs) == ids("a", 1) | ids("b", 2)


async def test_query_on_tables_without_a_key_fails_the_sync_and_deletes_nothing(
    es, connector_index, database
):
    database.data = {"a": table(1, 2)}
    database.query_results = {QUERY_A: (QUERY_COLUMNS, [(1, "one"), (2, "two")])}
    filtering = advanced_rules(RULE_A)
    await full_sync(connector_index, filtering=filtering)

    database.data = {"a": table(1, 2, key=())}
    database.query_results = {QUERY_A: (QUERY_COLUMNS, [(1, "one")])}
    _, job_index = await run_job(connector_index, filtering=filtering)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "have no primary key" in job_index.source["error"]
    assert set(es.docs) == ids("a", 1, 2)


async def test_query_that_returns_no_rows_deletes_the_documents_it_wrote_before(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    database.query_results = {
        QUERY_A: (QUERY_COLUMNS, [(1, "one"), (2, "two")]),
        QUERY_B: (QUERY_COLUMNS, [(1, "one"), (2, "two")]),
    }
    filtering = advanced_rules(RULE_A, RULE_B)
    await full_sync(connector_index, filtering=filtering)

    database.query_results[QUERY_B] = (QUERY_COLUMNS, [])
    await full_sync(connector_index, filtering=filtering)

    assert set(es.docs) == ids("a", 1, 2)


async def test_full_sync_of_a_schema_without_tables_deletes_everything(
    es, connector_index, database
):
    database.data = {"a": table(1, 2)}
    await full_sync(connector_index)

    database.data = {}
    await full_sync(connector_index)

    assert es.docs == {}


async def test_full_sync_fails_and_deletes_nothing_when_a_query_fails(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    database.query_results = {
        QUERY_A: (QUERY_COLUMNS, [(1, "one"), (2, "two")]),
        QUERY_B: (QUERY_COLUMNS, [(1, "one"), (2, "two")]),
    }
    filtering = advanced_rules(RULE_A, RULE_B)
    await full_sync(connector_index, filtering=filtering)

    database.query_results = {
        QUERY_A: (QUERY_COLUMNS, [(1, "one")]),
        QUERY_B: (QUERY_COLUMNS, [(1, "one"), PERMISSION_DENIED]),
    }
    _, job_index = await run_job(connector_index, filtering=filtering)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2)


async def test_rows_whose_released_ids_are_equal_share_a_document_and_a_warning(
    es, connector_index, database
):
    columns = {"id": "text", "name": "text"}
    rows = [("7", "plain"), ("1", "2_3"), ("1_2", "3"), ("a_b", "c")]
    database.data = {
        "t": FakeTable(
            *({"id": id_, "name": name} for id_, name in rows),
            key=("id", "name"),
            columns=columns,
        ),
        "plain": table(1),
    }
    warned = []
    with patch.object(
        PostgreSQLDataSource,
        "_warn_ambiguous_ids",
        lambda self, names: warned.append(list(names)),
    ):
        await full_sync(connector_index, cursor_column="")

    assert set(es.docs) == {
        "xe_public_t_7_plain",
        "xe_public_t_1_2_3",
        "xe_public_t_a_b_c",
        "xe_public_plain_1",
    }
    assert warned == [["table 't'"]]

    await full_sync(connector_index, cursor_column="", deconflicted_ids=True)

    assert set(es.docs) == {
        "xe_public_t_7_plain",
        "xe_public_t_1_2%5F3",
        "xe_public_t_1%5F2_3",
        "xe_public_t_a%5Fb_c",
        "xe_public_plain_1",
    }


async def test_rejected_update_keeps_the_previous_copy(es, connector_index, database):
    database.data = {"a": table(1, 2, 3)}
    await full_sync(connector_index)

    database.data["a"].rows[1]["name"] = "rejected"
    database.data["a"].rows.pop()
    es.rejected = ids("a", 2)
    runner, job_index = await run_job(connector_index)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == ids("a", 1, 2)
    assert es.docs["xe_public_a_2"]["public_a_name"] == "row 2"
    stats = runner.sync_orchestrator.ingestion_stats()
    assert stats[f"{BULK_RESPONSES}.{RESULT_ERROR}"] == 1


async def test_incremental_sync_reads_the_rows_above_the_cursor(
    es, connector_index, database
):
    database.data = {
        "a": FakeTable(row(1, 10), row(2, 20), row(3, 30)),
        "b": FakeTable(row(1, 10)),
    }
    await full_sync(connector_index)
    previous = {doc_id: dict(doc) for doc_id, doc in es.docs.items()}

    a = database.data["a"].rows
    a[0].update(name="changed", updated_at=40)
    a.append(row(4, 50))
    database.read_ids.clear()
    es.bulk_requests.clear()
    await incremental_sync(connector_index)

    # The row with the highest value of the full sync is read again: rows may share that value.
    assert database.read_ids == ["a_3", "a_1", "a_4", "b_1"]
    assert es.docs["xe_public_a_1"]["public_a_name"] == "changed"
    assert es.docs["xe_public_a_4"][STREAM_FIELD] == stream("a")
    assert es.docs["xe_public_a_2"] == previous["xe_public_a_2"]
    assert streams(connector_index)[stream("a")]["state"] == {
        "cursor": cursor("50", ["4"])
    }

    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert database.read_ids == []


async def test_full_sync_does_not_save_a_cursor_value_in_the_future(
    es, connector_index, database
):
    database.data = {"a": FakeTable(row(1, 10), row(2, 900))}
    database.ceiling = 30
    await full_sync(connector_index)

    assert streams(connector_index)[stream("a")]["state"]["cursor"] == cursor("10")

    database.data["a"].rows[0].update(name="changed later", updated_at=40)
    database.ceiling = 50
    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert database.read_ids == ["a_1", "a_2"]
    assert es.docs["xe_public_a_1"]["public_a_name"] == "changed later"
    assert streams(connector_index)[stream("a")]["state"] == {"cursor": cursor("40")}


async def test_incremental_sync_does_not_save_a_cursor_value_in_the_future(
    es, connector_index, database
):
    database.data = {"a": FakeTable(row(1, 10), row(2, 20))}
    await full_sync(connector_index)

    a = database.data["a"].rows
    a[0].update(name="from a fast clock", updated_at=900)
    database.ceiling = 30
    await incremental_sync(connector_index)

    assert es.docs["xe_public_a_1"]["public_a_name"] == "from a fast clock"
    assert streams(connector_index)[stream("a")]["state"] == {"cursor": cursor("20")}

    a[1].update(name="changed later", updated_at=40)
    database.ceiling = 50
    database.read_ids.clear()
    await incremental_sync(connector_index)

    # The row from the future is read again until the ceiling has passed it.
    assert database.read_ids == ["a_2", "a_1"]
    assert es.docs["xe_public_a_2"]["public_a_name"] == "changed later"
    assert streams(connector_index)[stream("a")]["state"] == {"cursor": cursor("40")}

    database.ceiling = 1000
    await incremental_sync(connector_index)

    assert streams(connector_index)[stream("a")]["state"] == {
        "cursor": cursor("900", ["1"])
    }


async def test_incremental_sync_saves_no_cursor_value_when_every_row_is_in_the_future(
    es, connector_index, database
):
    database.data = {"a": FakeTable(row(1, 900))}
    database.ceiling = 30
    await full_sync(connector_index)
    database.data["a"].rows.append(row(2, 950))
    await incremental_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2)
    assert streams(connector_index)[stream("a")]["state"]["cursor"] == cursor(None)


async def test_incremental_sync_does_not_save_nan_as_cursor_value(
    es, connector_index, database
):
    database.data = {"a": FakeTable(row(1, 10), row(2, 20))}
    await full_sync(connector_index)

    a = database.data["a"].rows
    a[0].update(name="changed", updated_at=30)
    with patch(
        "connectors.sources.postgresql.datasource.NOT_A_CURSOR_POSITION", ("40",)
    ):
        a[1].update(name="not a number", updated_at=40)
        await incremental_sync(connector_index)

    assert es.docs["xe_public_a_2"]["public_a_name"] == "not a number"
    assert streams(connector_index)[stream("a")]["state"] == {
        "cursor": cursor("30", ["1"])
    }


async def test_incremental_sync_that_reads_only_nan_keeps_the_saved_cursor_value(
    es, connector_index, database
):
    database.data = {"a": FakeTable(row(1, 10), row(2, 20))}
    await full_sync(connector_index)

    with patch(
        "connectors.sources.postgresql.datasource.NOT_A_CURSOR_POSITION", ("40",)
    ):
        database.data["a"].rows[0].update(name="not a number", updated_at=40)
        await incremental_sync(connector_index)
        database.read_ids.clear()
        await incremental_sync(connector_index)

    assert database.read_ids == ["a_1"]
    assert es.docs["xe_public_a_1"]["public_a_name"] == "not a number"
    assert streams(connector_index)[stream("a")]["state"] == {
        "cursor": cursor("20", ["2"])
    }


async def test_incremental_sync_reads_rows_that_share_a_cursor_value_once(
    es, connector_index, database
):
    database.data = {"a": FakeTable(row(1, 10))}
    await full_sync(connector_index)
    await incremental_sync(connector_index)

    # Five rows with one cursor value do not fit in a page of two.
    database.data["a"].rows += [row(key, 20) for key in (2, 3, 4, 5, 6)]
    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert database.read_ids == ["a_2", "a_3", "a_4", "a_5", "a_6"]
    assert set(es.docs) == ids("a", 1, 2, 3, 4, 5, 6)
    assert streams(connector_index)[stream("a")]["state"] == {
        "cursor": cursor("20", ["6"])
    }

    # A row committed later with the same value has a higher key or a lower one.
    database.data["a"].rows += [row(7, 20), row(0, 20)]
    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert database.read_ids == ["a_7"]
    assert "xe_public_a_0" not in es.docs


@pytest.mark.parametrize(
    "late_cursor_value, is_read", [(91, True), (90, True), (89, False)]
)
async def test_incremental_sync_reads_the_overlap_again(
    es, connector_index, database, late_cursor_value, is_read
):
    database.data = {"a": FakeTable(row(1, 50), row(2, 100))}
    await full_sync(connector_index, cursor_overlap=10)
    await incremental_sync(connector_index, cursor_overlap=10)

    # This row was committed after the sync read past its cursor value.
    database.data["a"].rows.append(row(3, late_cursor_value))
    database.read_ids.clear()
    await incremental_sync(connector_index, cursor_overlap=10)

    assert database.read_ids == (["a_3", "a_2"] if is_read else ["a_2"])
    assert ("xe_public_a_3" in es.docs) == is_read

    await full_sync(connector_index, cursor_overlap=10)

    assert set(es.docs) == ids("a", 1, 2, 3)


async def test_incremental_sync_deletes_nothing(es, connector_index, database):
    database.data = {"a": FakeTable(row(1, 10), row(2, 20)), "b": table(1)}
    es.seed(stale("gone"))
    await full_sync(connector_index)

    database.data["a"].rows.pop(0)
    del database.data["b"]
    database.data["a"].rows.append(row(3, 30))
    es.seed(stale("unrelated"))
    _, job_index = await run_job(connector_index, job_type=JobType.INCREMENTAL)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["deleted_document_count"] == 0
    assert set(es.docs) == ids("a", 1, 2, 3) | ids("b", 1) | {"unrelated"}

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 2, 3)


async def test_incremental_sync_skips_tables_without_a_cursor_column_or_key(
    es, connector_index, database
):
    no_cursor = {"id": "integer", "name": "text"}
    database.data = {
        "a": FakeTable(row(1, 10)),
        "no_cursor": FakeTable({"id": 1, "name": "one"}, columns=no_cursor),
        "no_key": FakeTable(row(1, 10), key=()),
    }
    await full_sync(connector_index)

    database.data["a"].rows.append(row(2, 20))
    database.data["no_cursor"].rows.append({"id": 2, "name": "two"})
    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert database.read_ids == ["a_1", "a_2"]
    assert set(es.docs) == ids("a", 1, 2) | ids("no_cursor", 1)

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2) | ids("no_cursor", 1, 2)


async def test_incremental_sync_uses_the_cursor_column_of_a_table(
    es, connector_index, database
):
    columns = {
        "id": "integer",
        "name": "text",
        "updated_at": "integer",
        "seq": "integer",
    }
    database.data = {
        "a": FakeTable(row(1, 10)),
        "b": FakeTable(
            {"id": 1, "name": "one", "updated_at": 99, "seq": 1}, columns=columns
        ),
    }
    config = {"table_cursor_columns": "b:seq"}
    await full_sync(connector_index, **config)
    assert streams(connector_index)[stream("b")]["state"]["cursor"] == {
        "column": "seq",
        "value": "1",
        "pk": None,
    }

    database.data["b"].rows.append({"id": 2, "name": "two", "updated_at": 1, "seq": 2})
    database.read_ids.clear()
    await incremental_sync(connector_index, **config)

    assert database.read_ids == ["a_1", "b_1", "b_2"]
    assert set(es.docs) == ids("a", 1) | ids("b", 1, 2)


async def test_incremental_sync_reads_a_table_without_a_position_from_the_start(
    es, connector_index, database
):
    database.data = {"a": FakeTable(row(1, 10))}
    await full_sync(connector_index, cursor_column="")
    assert streams(connector_index)[stream("a")]["state"]["cursor"] is None

    # `a` got its cursor column after the full sync and `new` did not exist.
    database.data["a"].rows.append(row(2, None))
    database.data["new"] = FakeTable(row(1, 5), row(2, 3), row(3, 4))
    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert database.read_ids == ["a_1", "new_2", "new_3", "new_1"]
    assert set(es.docs) == ids("a", 1) | ids("new", 1, 2, 3)
    assert streams(connector_index)[stream("new")]["state"] == {
        "cursor": cursor("5", ["1"])
    }

    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert database.read_ids == []


async def test_incremental_sync_starts_over_when_the_cursor_column_changes(
    es, connector_index, database
):
    columns = {
        "id": "integer",
        "name": "text",
        "updated_at": "integer",
        "seq": "integer",
    }
    database.data = {
        "a": FakeTable(
            {"id": 1, "name": "one", "updated_at": 10, "seq": 2},
            {"id": 2, "name": "two", "updated_at": 20, "seq": 1},
            columns=columns,
        )
    }
    await full_sync(connector_index)
    await incremental_sync(connector_index)

    database.read_ids.clear()
    await incremental_sync(connector_index, cursor_column="seq")

    assert database.read_ids == ["a_2", "a_1"]
    assert streams(connector_index)[stream("a")]["state"] == {
        "cursor": {"column": "seq", "value": "2", "pk": ["1"]}
    }


async def test_incremental_sync_does_not_run_advanced_rules(
    es, connector_index, database
):
    database.data = {"a": table(1, 2)}
    database.query_results = {QUERY_A: (QUERY_COLUMNS, [(1, "one")])}
    filtering = advanced_rules(RULE_A)
    await full_sync(connector_index, filtering=filtering)
    state = checkpoint_state(connector_index)

    database.query_results = {QUERY_A: (QUERY_COLUMNS, [(1, "one"), (2, "two")])}
    es.bulk_requests.clear()
    await incremental_sync(connector_index, filtering=filtering)

    assert es.bulk_requests == []
    assert checkpoint_state(connector_index) == state


async def test_incremental_sync_during_an_unfinished_full_sync(
    es, connector_index, database
):
    database.data = {"a": FakeTable(*(row(key, key) for key in range(1, 7)))}
    es.hold("xe_public_a_5")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: stream("a") in snapshot_streams(connector_index))
    await crash(job, connector_index, es)
    snapshot_id = checkpoint_state(connector_index)["snapshot"]["id"]

    # Row 1 was read by the interrupted full sync and changes before it is resumed.
    database.data["a"].rows[0].update(name="changed", updated_at=7)
    await incremental_sync(connector_index)

    assert es.docs["xe_public_a_1"]["public_a_name"] == "changed"
    assert es.docs["xe_public_a_1"][SNAPSHOT_FIELD] == snapshot_id

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2, 3, 4, 5, 6)
    assert es.docs["xe_public_a_1"]["public_a_name"] == "changed"


def basic_rules(*rules):
    default = {
        "id": "DEFAULT",
        "policy": "include",
        "field": "_",
        "rule": "regex",
        "value": ".*",
        "order": len(rules),
    }
    return {
        "rules": [*rules, default],
        "advanced_snippet": {"value": {}},
        "validation": {"state": "valid", "errors": []},
    }


async def test_incremental_sync_deletes_a_row_that_stopped_matching_the_basic_rules(
    es, connector_index, database
):
    filtering = basic_rules(
        {
            "id": "1",
            "policy": "exclude",
            "field": "public_a_name",
            "rule": "equals",
            "value": "secret",
            "order": 0,
        }
    )
    database.data = {"a": FakeTable(row(1, 10), row(2, 20, name="secret"))}
    await full_sync(connector_index, filtering=filtering)
    assert set(es.docs) == ids("a", 1)

    database.data["a"].rows[0].update(name="secret", updated_at=30)
    database.data["a"].rows.append(row(3, 40, name="secret"))
    runner, job_index = await run_job(
        connector_index, job_type=JobType.INCREMENTAL, filtering=filtering
    )

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert es.docs == {}
    assert job_index.source["deleted_document_count"] == 1
    assert runner.sync_orchestrator.error_monitor.total_error_count == 0


async def test_full_sync_reads_the_cursor_in_the_snapshot_of_the_table(
    es, connector_index, database
):
    database.data = {"a": table(1, 2)}

    await full_sync(connector_index)

    assert database.high_water_snapshots == [TABLE_SNAPSHOT]


def colliding_tables():
    user = FakeTable(
        {"tenant": "role", "id": 5, "name": "a", "updated_at": 1},
        key=("tenant", "id"),
        columns={"tenant": "text"} | COLUMNS,
    )
    return {"user": user, "user_role": table(5)}


@pytest.mark.parametrize("job_type", [JobType.FULL, JobType.INCREMENTAL])
async def test_sync_fails_before_it_reads_tables_whose_ids_can_collide(
    es, connector_index, database, job_type
):
    database.data = colliding_tables()

    _, job_index = await run_job(connector_index, job_type=job_type)

    assert job_index.source["status"] == JobStatus.ERROR.value
    error = job_index.source["error"]
    assert "table 'user' and table 'user_role'" in error
    assert "'xe_public_user_role_1'" in error
    assert database.read_ids == []
    assert database.table_snapshots == []
    assert es.docs == {}


async def test_tables_whose_keys_share_no_id_are_synced(es, connector_index, database):
    database.data = colliding_tables()
    database.data["user"] = FakeTable(
        {"tenant": 7, "id": 5, "name": "a", "updated_at": 1},
        key=("tenant", "id"),
        columns={"tenant": "integer"} | COLUMNS,
    )

    await full_sync(connector_index)

    assert set(es.docs) == {"xe_public_user_7_5", "xe_public_user_role_5"}


async def test_table_that_is_not_synced_does_not_collide(es, connector_index, database):
    database.data = colliding_tables()

    await full_sync(connector_index, tables="user_role")

    assert set(es.docs) == ids("user_role", 5)


async def test_queries_on_the_same_tables_share_ids(es, connector_index, database):
    database.data = {"a": table(1), "b": table(1)}
    first = {"tables": ["a", "b"], "query": "select 1", "id_columns": ["id"]}
    second = {"tables": ["b", "a"], "query": "select 2", "id_columns": ["id"]}
    database.query_results = {
        "select 1": (QUERY_COLUMNS, [(1, "one")]),
        "select 2": (QUERY_COLUMNS, [(2, "two")]),
    }

    await full_sync(connector_index, filtering=advanced_rules(first, second))

    assert set(es.docs) == {"xe_public_a_b_1", "xe_public_a_b_2"}


async def test_queries_whose_ids_can_collide_fail_the_sync(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1), "a_b": table(1)}
    joined = {"tables": ["a", "b"], "query": "select 1", "id_columns": ["id"]}
    single = {"tables": ["a_b"], "query": "select 2"}
    database.query_results = {
        "select 1": (QUERY_COLUMNS, [(1, "one")]),
        "select 2": (QUERY_COLUMNS, [(1, "two")]),
    }

    _, job_index = await run_job(
        connector_index, filtering=advanced_rules(joined, single)
    )

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "the query on a, b and the query on a_b" in job_index.source["error"]
    assert "'xe_public_a_b_1'" in job_index.source["error"]
    assert es.docs == {}


ON = {"deconflicted_ids": True}


def id_scheme(connector_index):
    return (connector_index.source["sync_cursor"] or {}).get("deconflicted_ids")


def keyed(*keys):
    """A table with the key `(tenant, id)`."""
    rows = [
        {"tenant": tenant, "id": id_, "name": "a", "updated_at": 1}
        for tenant, id_ in keys
    ]
    return FakeTable(*rows, key=("tenant", "id"), columns={"tenant": "text"} | COLUMNS)


async def test_ids_of_existing_connectors_are_the_released_ones(
    es, connector_index, database
):
    database.data = {
        "emp_table": table(7),
        "emp_table_west": table(7, 8),
        "site": keyed(("north", 7)),
    }

    await full_sync(connector_index)

    assert set(es.docs) == {
        "xe_public_emp_table_7",
        "xe_public_emp_table_west_7",
        "xe_public_emp_table_west_8",
        "xe_public_site_north_7",
    }
    assert id_scheme(connector_index) is None
    assert all(
        "deconflicted_ids" not in stream_["state"]
        for stream_ in streams(connector_index).values()
    )


async def test_deconflicted_ids_sync_tables_whose_released_ids_collide(
    es, connector_index, database
):
    database.data = colliding_tables() | {"user_role_x": keyed(("a_b", 1), ("50%,", 2))}

    await full_sync(connector_index, **ON)

    assert set(es.docs) == {
        "xe_public_user_role_5",
        "xe_public_user%5Frole_5",
        "xe_public_user%5Frole%5Fx_a%5Fb_1",
        "xe_public_user%5Frole%5Fx_50%25%2C_2",
    }
    assert es.docs["xe_public_user_role_5"]["table"] == "user"
    assert es.docs["xe_public_user%5Frole_5"]["table"] == "user_role"
    assert id_scheme(connector_index) is True
    assert all(
        stream_["state"]["deconflicted_ids"] is True
        for stream_ in streams(connector_index).values()
    )


async def test_incremental_sync_writes_the_deconflicted_ids_of_the_full_sync(
    es, connector_index, database
):
    database.data = colliding_tables()
    await full_sync(connector_index, **ON)

    for fake_table in database.data.values():
        for existing in fake_table.rows:
            existing["updated_at"] = 2
            existing["name"] = "changed"
    database.data["user"].rows.append(
        {"tenant": "role_x", "id": 6, "name": "new", "updated_at": 3}
    )
    await incremental_sync(connector_index, **ON)

    assert {
        doc_id: doc[f"public_{doc['table']}_name"] for doc_id, doc in es.docs.items()
    } == {
        "xe_public_user_role_5": "changed",
        "xe_public_user%5Frole_5": "changed",
        "xe_public_user_role%5Fx_6": "new",
    }
    assert id_scheme(connector_index) is True
    assert all(
        stream_["state"]["deconflicted_ids"] is True
        for stream_ in streams(connector_index).values()
    )


async def test_deconflicted_ids_sync_queries_whose_released_ids_collide(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1), "a_b": table(1)}
    joined = {"tables": ["b", "a"], "query": "select 1", "id_columns": ["id"]}
    single = {"tables": ["a_b"], "query": "select 2"}
    database.query_results = {
        "select 1": (QUERY_COLUMNS, [(1, "one")]),
        "select 2": (QUERY_COLUMNS, [(1, "two")]),
    }

    await full_sync(connector_index, filtering=advanced_rules(joined, single), **ON)

    assert set(es.docs) == {"xe_public_a,b_1", "xe_public_a%5Fb_1"}


@pytest.mark.parametrize("before, after", [(False, True), (True, False)])
async def test_full_sync_after_the_id_setting_changed_leaves_one_document_per_row(
    es, connector_index, database, before, after
):
    database.data = {"emp_table": table(7, 8), "plain": table(1)}
    ids_ = {
        False: {"xe_public_emp_table_7", "xe_public_emp_table_8", "xe_public_plain_1"},
        True: {
            "xe_public_emp%5Ftable_7",
            "xe_public_emp%5Ftable_8",
            "xe_public_plain_1",
        },
    }

    await full_sync(connector_index, deconflicted_ids=before)
    assert set(es.docs) == ids_[before]

    await full_sync(connector_index, deconflicted_ids=after)

    assert set(es.docs) == ids_[after]
    assert id_scheme(connector_index) == (after or None)


async def test_interrupted_full_sync_starts_over_after_the_id_setting_changed(
    es, connector_index, database
):
    database.data = {"emp_table": table(1, 2, 3, 4, 5, 6)}
    es.hold("xe_public_emp_table_5")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(
        lambda: (
            (snapshot_streams(connector_index).get(stream("emp_table")) or {}).get(
                "state"
            )
            is not None
        )
    )
    await crash(job, connector_index, es)
    database.read_ids.clear()

    await full_sync(connector_index, **ON)

    assert database.read_ids == [f"emp_table_{key}" for key in range(1, 7)]
    assert set(es.docs) == {f"xe_public_emp%5Ftable_{key}" for key in range(1, 7)}


@pytest.mark.parametrize("before, after", [(False, True), (True, False)])
async def test_incremental_sync_fails_until_a_full_sync_wrote_the_new_ids(
    es, connector_index, database, before, after
):
    database.data = {"emp_table": table(7)}
    await full_sync(connector_index, deconflicted_ids=before)
    docs = dict(es.docs)
    cursor_before = connector_index.source["sync_cursor"]
    database.data["emp_table"].rows.append(row(8, updated_at=2))
    database.read_ids.clear()

    _, job_index = await run_job(
        connector_index, job_type=JobType.INCREMENTAL, deconflicted_ids=after
    )

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert (
        f"'Deconflicted document ids' is {'on' if after else 'off'} and no full sync has completed with that setting"
        in job_index.source["error"]
    )
    assert "Run a full sync." in job_index.source["error"]
    assert database.read_ids == []
    assert es.docs == docs
    assert connector_index.source["sync_cursor"] == cursor_before

    await full_sync(connector_index, deconflicted_ids=after)
    database.data["emp_table"].rows.append(row(9, updated_at=3))
    await incremental_sync(connector_index, deconflicted_ids=after)

    table_name = "emp%5Ftable" if after else "emp_table"
    assert set(es.docs) == {f"xe_public_{table_name}_{key}" for key in (7, 8, 9)}


async def test_first_sync_with_deconflicted_ids_has_to_be_a_full_sync(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    es.seed(legacy("xe_public_a_1"))

    _, job_index = await run_job(connector_index, job_type=JobType.INCREMENTAL, **ON)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "Run a full sync." in job_index.source["error"]
    assert set(es.docs) == {"xe_public_a_1"}


def test_configuration_from_before_the_id_setting_means_released_ids(database):
    config = configuration()
    del config["deconflicted_ids"]

    source = PostgreSQLDataSource(DataSourceConfiguration(config))

    assert source.configuration["deconflicted_ids"] is True
    assert source._deconflicted_ids is False
