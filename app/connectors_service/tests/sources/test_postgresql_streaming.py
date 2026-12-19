#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs full and streaming sync jobs of the PostgreSQL source through the real job runner,
extractor and sink, against tables, a replication slot and an Elasticsearch index in memory.

The change stream is made of real pgoutput messages, so the decoder, the change stream
and the slot handling are the real ones too."""

import asyncio
import json
import time
from collections import deque
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.source import (
    STREAM_FIELD,
    DataSourceConfiguration,
    StreamingResyncRequired,
)
from sqlalchemy.exc import DBAPIError, ProgrammingError

from connectors.protocol import JobStatus, JobType
from connectors.sources.postgresql import PostgreSQLDataSource, pgoutput
from connectors.sources.postgresql.cdc import (
    ChangeStream,
    KeyBatch,
    LogicalReplication,
    Position,
    SlotInUseError,
    SlotWatch,
    StreamedTable,
    StreamingSetupError,
    StreamNotSelectedError,
    TableIdentity,
    describe_blockers,
    object_name,
)
from connectors.sources.postgresql.client import (
    Column,
    ExportedSnapshot,
    PostgreSQLClient,
    SnapshotLostError,
    TableSnapshot,
)
from connectors.sources.postgresql.queries import OVERSIZED_COLUMN, PostgreSQLQueries
from connectors.sources.postgresql.replication import (
    Keepalive,
    ReplicationServerError,
    XLogData,
    format_lsn,
    parse_lsn,
)
from connectors.sources.shared.database.generic_database import deconflicted_id
from connectors.sync_job_runner import SYNC_HEALTH
from tests.sources.test_postgresql_checkpointing import (
    COLUMNS,
    TABLE_SNAPSHOT,
    FakeDatabase,
    FakeTable,
    configuration,
    create_job,
    full_sync,
    ids,
    row,
    stream,
    table,
)
from tests.sources.test_postgresql_replication import (
    begin,
    commit,
    delete,
    insert,
    relation,
    truncate,
    update,
)
from tests.test_checkpointing import (
    CLUSTER_UUID,
    INDEX,
    FakeElasticsearch,
    FakeIndex,
    crash,
    real_sleep,
    snapshot_streams,
    streamed_states,
    streaming_job,
    streams,
    take_snapshots,
    until,
)

NAME = object_name("1", CLUSTER_UUID)
OTHER = f"{NAME}_b"
SLOTS = (NAME, OTHER)
QUIET = None
FIRST_LSN = 0x1000
SYSTEM = "7000000000000000001"


class ServerError(Exception):
    def __init__(self, sqlstate, message):
        super().__init__(message)
        self.sqlstate = sqlstate


def denied(statement):
    return ProgrammingError(
        statement, None, ServerError("42501", "permission denied for database xe")
    )


class FakeConnection:
    """Stands in for `ReplicationConnection`. The stream is `database.stream`, `QUIET` in it is a pause."""

    def __init__(self, database):
        self.database = database
        self.closed = False
        self.streaming = False
        self.backend_pid = 4711
        self.queries = []

    async def identify_system(self):
        if self.database.identify_error is not None:
            raise self.database.identify_error
        return self.database.system, self.database.timeline

    async def timeline_history(self, timeline):
        return dict(self.database.history)

    async def query(self, sql):
        database = self.database
        self.queries.append(sql)
        if sql.startswith("SET "):
            return []
        if database.slot_wait is not None:
            await database.slot_wait.wait()
        (name,) = [
            name
            for name in SLOTS
            if sql == f'CREATE_REPLICATION_SLOT "{name}" LOGICAL pgoutput'
        ]
        if database.slot_error is not None:
            raise database.slot_error
        database.current = name
        database.slot = {
            "confirmed_flush_lsn": format_lsn(database.next_lsn),
            "wal_status": "reserved",
            "active_pid": None,
        }
        database.snapshots_exported += 1
        return [
            {
                "consistent_point": format_lsn(database.next_lsn),
                "snapshot_name": f"snapshot-{database.snapshots_exported}",
            }
        ]

    async def start_replication(self, slot, lsn, publication):
        assert publication == NAME
        assert slot in self.database.slots
        self.database.current = slot
        self.database.started_from.append(format_lsn(lsn))
        self.streaming = True

    async def receive(self, wait_seconds=None):
        stream_ = self.database.stream
        await real_sleep(0)
        if not stream_:
            return None
        item = stream_.popleft()
        if isinstance(item, Exception):
            raise item
        return item

    def send_status(self, received, flushed, reply=False):
        self.database.flushed.append(format_lsn(flushed))

    def close(self):
        self.closed = True


class FakeReplicatedDatabase(FakeDatabase):
    """`FakeDatabase` with the catalog, the publication and the replication slot that streaming uses."""

    def __init__(self):
        super().__init__()
        self.database = "xe"
        self.schema = "public"
        self.retry_count = 0
        self.settings = [170002, "logical", False, True, False, "1GB"]
        self.replica_identities = {}
        self.identity_columns = {}
        self.persistence = {}
        self.generated_keys = set()
        self.deferrable_keys = set()
        self.row_filters = []
        self.wal_end = "FF/0"
        self.read_only = False
        self.identity_lookups = 0
        # Oids of a partitioned table and of what is below it, by the oid of the partitioned table.
        self.partitions = {}
        self.oids = {}
        self.publication = None
        # Slots by name. `slot` is the one that was created or read last.
        self.slots = {}
        self.current = NAME
        self.slot_error = None
        self.connect_error = None
        self.next_lsn = FIRST_LSN
        self.snapshots_exported = 0
        self.executed = []
        self.denied_statements = ()
        self.terminated = []
        self.connections = []
        self.stream = deque()
        self.started_from = []
        self.flushed = []
        self.system = SYSTEM
        self.timeline = 1
        self.history = {}
        self.identify_error = None
        # `synchronized_standby_slots`, which PostgreSQL 16 and earlier do not have.
        self.standby_slots = None
        self.wal_sender_timeout = 60000
        self.blockers = []
        self.slot_wait = None
        # The next transaction id, and the ids of the transactions that are open.
        self.next_xid = 700
        self.open_xids = set()
        # Bytes the WAL grows by between two looks at its end.
        self.wal_growth = 0
        # max_slot_wal_keep_size in megabytes.
        self.wal_limit = 1024
        # reltuples by table, the number of rows where it is not set.
        self.analyzed = {}
        self.sizes_error = None

    def client(self, **kwargs):
        self.retry_count = kwargs["retry_count"]
        return super().client(**kwargs)

    def oid(self, table_name):
        return self.oids.setdefault(table_name, 16000 + len(self.oids))

    def key(self, table_name):
        columns = [
            column
            for column in self.data[table_name].columns
            if column.key_position is not None
        ]
        return sorted(columns, key=lambda column: column.key_position)

    async def rows(self, query):
        queries = self.queries
        if query == queries.replication_settings():
            return [tuple(self.settings)]
        identities = {
            name: (
                name,
                self.oid(name),
                self.replica_identities.get(name, "d"),
                [column.name for column in self.key(name)] or None,
                self.identity_columns.get(name),
                self.persistence.get(name, "p"),
                name in self.generated_keys,
                name in self.deferrable_keys,
            )
            for name in self.data
        }
        if query == queries.table_identities(schema=self.schema):
            return list(identities.values())
        if query.startswith(queries.table_identities(schema=self.schema)):
            # The identity of one table, asked for when PostgreSQL describes it.
            self.identity_lookups += 1
            return [
                row
                for row in identities.values()
                if query == queries.table_identities(schema=self.schema, oid=row[1])
            ]
        if query == queries.wal_end():
            end = self.wal_end
            if self.wal_growth:
                self.wal_end = format_lsn(parse_lsn(end) + self.wal_growth)
            return [(end,)]
        if query == queries.snapshot_xmax():
            return [(str(self.next_xid),)]
        if query == queries.snapshot_xmin():
            return [(str(min(self.open_xids, default=self.next_xid)),)]
        if query == queries.transactions_below(xid=self.next_xid):
            return list(self.blockers)
        if query == queries.slot_wal_limit():
            return [(self.wal_limit,)]
        if query == queries.table_sizes(schema=self.schema):
            if self.sizes_error is not None:
                raise self.sizes_error
            return [
                (name, self.analyzed.get(name, len(fake.rows)), 8192 * len(fake.rows))
                for name, fake in self.data.items()
            ]
        if query == queries.synchronized_standby_slots():
            return [(self.standby_slots,)]
        if query == queries.wal_sender_timeout():
            return [(self.wal_sender_timeout,)]
        if query == queries.blocking_transactions(pid=4711):
            return list(self.blockers)
        if query == queries.publication_row_filters(name=NAME):
            return [("public", name) for name in self.row_filters]
        if query.startswith("WITH RECURSIVE tree"):
            return [
                (oid,)
                for root, below in self.partitions.items()
                if query == queries.partitions(oid=root)
                for oid in below
            ]
        if query == queries.publication(name=NAME):
            if self.publication is None:
                return []
            return [(self.publication["all"], self.publication["complete"])]
        if query == queries.publication_operations(name=NAME):
            if self.publication is None:
                return []
            unpublished = self.publication.get("unpublished", ())
            return [
                tuple(
                    self.publication["complete"] and operation not in unpublished
                    for operation in ("insert", "update", "delete", "truncate")
                )
            ]
        if query == queries.publication_tables(name=NAME):
            return sorted(self.publication["tables"])
        for name in SLOTS:
            if query == queries.replication_slot(name=name):
                slot = self.slots.get(name)
                return [] if slot is None else [(json.dumps(slot),)]
            if query == queries.drop_replication_slot(name=name):
                if name not in self.slots:
                    raise ProgrammingError(
                        query, None, ServerError("42704", "slot does not exist")
                    )
                del self.slots[name]
                self.executed.append("drop slot" if name == NAME else "drop other slot")
                return [("",)]
        # The slot or the publication of another connector or cluster.
        if query.startswith(queries.replication_slot(name="")[:-2]):
            return []
        if query.startswith(queries.publication(name="")[:-2]):
            return []
        assert query.startswith("SELECT pg_terminate_backend(")
        readers = [
            slot
            for slot in self.slots.values()
            if query == queries.terminate_backend(pid=slot["active_pid"])
        ]
        if not readers:
            # A backend that reads no slot, such as one that waits to create one.
            self.terminated.append(int(query.split("(")[1].rstrip(")")))
            return [(True,)]
        (slot,) = readers
        self.terminated.append(slot["active_pid"])
        slot["active_pid"] = None
        return [(True,)]

    @property
    def slot(self):
        return self.slots.get(self.current)

    @slot.setter
    def slot(self, value):
        if value is None:
            self.slots.pop(self.current, None)
        else:
            self.slots[self.current] = value

    async def execute(self, statement):
        if self.read_only:
            raise DBAPIError(
                statement,
                None,
                ServerError("25006", "cannot execute in a read-only transaction"),
            )
        if statement.startswith(self.denied_statements or "none"):
            raise denied(statement)
        self.executed.append(statement)
        if statement.startswith("DROP PUBLICATION"):
            self.publication = None
            return
        if self.publication is None:
            self.publication = {"all": False, "complete": True, "tables": set()}
        if "publish =" in statement:
            self.publication["complete"] = True
            self.publication.pop("unpublished", None)
        else:
            names = statement.split(" TABLE ", 1)[1].split(", ")
            self.publication["tables"] = {
                tuple(part.strip('"') for part in name.split(".")) for name in names
            }

    async def replication_connection(self):
        if self.connect_error is not None:
            raise self.connect_error
        connection = FakeConnection(self)
        self.connections.append(connection)
        return connection

    async def rows_by_key(self, table_name, key, keys):
        fake = self.data[table_name]
        names = [column.name for column in fake.columns]
        rows = []
        for values in keys:
            typed = [
                int(value) if column.type == "integer" else value
                for column, value in zip(key, values, strict=True)
            ]
            found = next(
                (
                    row_
                    for row_ in fake.rows
                    if [row_[column.name] for column in key] == typed
                ),
                None,
            )
            rows.append(
                (
                    *typed,
                    *(
                        (found[name] for name in names)
                        if found
                        else [None] * len(names)
                    ),
                )
            )
        return names, rows

    def changes(self, *messages):
        self.stream.extend(messages)

    def relation(self, table_name, name=None, oid=None, schema="public"):
        columns = [column.name for column in self.data[table_name].columns]
        return XLogData(
            0,
            0,
            relation(oid or self.oid(table_name), name or table_name, columns, schema),
        )

    def transaction(self, end_lsn, *changes):
        return [
            XLogData(0, 0, begin()),
            *(XLogData(0, 0, change) for change in changes),
            XLogData(0, end_lsn, commit(end_lsn)),
        ]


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
    fake = FakeReplicatedDatabase()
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
            "features": {"sync_rules": {"basic": {"enabled": True}}},
            "sync_cursor": None,
            "scheduling": {"streaming": {"enabled": True}},
        }
    )


def select(connector_index, streaming=(), full=()):
    connector_index.source["selected_streams"] = [
        {"name": stream(name), "sync_mode": "streaming"} for name in streaming
    ] + [{"name": stream(name), "sync_mode": "full"} for name in full]


def start_streaming(connector_index, **kwargs):
    runner, job_index = create_job(
        connector_index, job_type=JobType.STREAMING, **kwargs
    )
    job_index.content_sync_waiting_or_running = AsyncMock(return_value=False)
    # A failed job is started again by the scheduler.
    job_index.source["status"] = JobStatus.PENDING.value
    return runner, job_index, asyncio.create_task(runner.execute())


async def stop(task):
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def stream_entry(connector_index, table_name):
    job = streaming_job(connector_index) or {}
    return (job.get("streams") or {}).get(stream(table_name)) or {}


def position(connector_index, table_name):
    """Where streaming continues the table: at the position of the job, or where the full sync read it."""
    states, job_position = streamed_states(connector_index)
    state = states.get(stream(table_name))
    if state is None:
        return None
    return (job_position or state).get("lsn")


async def streamed(connector_index, database, lsn):
    """Waits until the position `lsn` is saved and the slot was told so."""
    await until(
        lambda: (
            all(
                position(connector_index, name) == format_lsn(lsn)
                for name in database.publication["tables"]
                and streaming_tables(connector_index)
            )
            and format_lsn(lsn) in database.flushed
        )
    )


def streaming_tables(connector_index):
    return [
        selected["name"].removeprefix("table:public.")
        for selected in connector_index.source["selected_streams"]
        if selected["sync_mode"] == "streaming"
    ]


async def failed_streaming(connector_index):
    _, job_index, task = start_streaming(connector_index)
    await task
    assert job_index.source["status"] == JobStatus.ERROR.value
    return job_index.source["error"]


def source(database, connector_id="1", selected=(), cluster_uuid=CLUSTER_UUID):
    data_source = PostgreSQLDataSource(
        configuration=DataSourceConfiguration(configuration())
    )
    data_source.set_connector_id(connector_id)
    data_source.set_cluster_uuid(cluster_uuid)
    data_source.set_selected_streams(
        [{"name": stream(name), "sync_mode": "streaming"} for name in selected]
    )
    return data_source


async def test_full_sync_reads_in_the_snapshot_of_a_new_slot(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3), "b": table(1)}
    select(connector_index, streaming=["a"], full=["b"])

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2, 3) | ids("b", 1)
    assert database.executed == [f'CREATE PUBLICATION "{NAME}" FOR TABLE "public"."a"']
    assert set(database.snapshots) == {"snapshot-1"}
    assert streams(connector_index)[stream("a")]["state"] == {
        "pk": ["3"],
        "cursor": None,
        "lsn": "0/1000",
        "slot": NAME,
        "system": SYSTEM,
        "timeline": 1,
        "oid": database.oid("a"),
        "key": ["id"],
        "key_types": ["integer"],
    }
    assert streams(connector_index)[stream("b")]["state"] == {
        "pk": ["1"],
        "cursor": None,
    }
    assert database.slot["confirmed_flush_lsn"] == "0/1000"
    # The snapshot exists as long as the connection that exported it.
    assert [connection.closed for connection in database.connections] == [True]


async def test_full_sync_reads_the_cursor_of_an_incremental_table_in_the_snapshot(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1, 2)}
    select(connector_index, streaming=["a"])
    connector_index.source["selected_streams"].append(
        {"name": stream("b"), "sync_mode": "incremental", "cursor_field": "updated_at"}
    )

    await full_sync(connector_index)

    assert database.high_water_snapshots == ["snapshot-1"]
    assert streams(connector_index)[stream("b")]["state"]["cursor"]["value"]


async def test_full_sync_without_streaming_tables_creates_no_slot(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    select(connector_index, full=["a"])

    await full_sync(connector_index)

    assert database.slot is None
    assert database.executed == []
    assert database.snapshots == [TABLE_SNAPSHOT]


async def test_full_sync_skips_a_streaming_table_that_does_not_exist(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    select(connector_index, streaming=["gone"], full=["a"])

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1)
    assert database.slot is None


async def failed_full_sync(connector_index):
    _, job_index = create_job(connector_index)
    runner = _
    await runner.execute()
    assert job_index.source["status"] == JobStatus.ERROR.value
    return job_index.source["error"]


@pytest.mark.parametrize(
    "settings, message",
    [
        ([120009, "logical", False, True, False, None], "PostgreSQL 13 or later"),
        ([170002, "replica", False, True, False, "-1"], "Set wal_level = logical"),
        ([150004, "logical", True, True, False, "-1"], "Connect to the primary"),
        (
            [170002, "logical", False, False, False, "-1"],
            'ALTER ROLE "admin" REPLICATION',
        ),
    ],
)
async def test_full_sync_says_what_the_server_lacks(
    es, connector_index, database, settings, message
):
    database.data = {"a": table(1)}
    database.settings = settings
    select(connector_index, streaming=["a"])

    assert message in await failed_full_sync(connector_index)
    assert database.slot is None
    assert database.executed == []
    assert es.docs == {}


async def test_standby_and_rds_role_can_stream(es, connector_index, database):
    database.data = {"a": table(1)}
    database.settings = [160003, "logical", True, False, True, "-1"]
    select(connector_index, streaming=["a"])

    await full_sync(connector_index)

    assert database.slot is not None


@pytest.mark.parametrize(
    "replica_identity, identity_columns, key, message",
    [
        ("n", None, ("id",), 'ALTER TABLE "public"."a" REPLICA IDENTITY DEFAULT'),
        ("i", ["name"], ("id",), "does not contain the primary key (id)"),
        ("d", None, (), "it has no primary key"),
    ],
)
async def test_full_sync_refuses_a_table_whose_changes_do_not_identify_rows(
    es, connector_index, database, replica_identity, identity_columns, key, message
):
    database.data = {"a": FakeTable(row(1), key=key)}
    database.replica_identities["a"] = replica_identity
    database.identity_columns["a"] = identity_columns
    select(connector_index, streaming=["a"])

    assert message in await failed_full_sync(connector_index)
    # In a publication such a table would refuse updates and deletes.
    assert database.executed == []


async def test_full_sync_refuses_an_unlogged_table(es, connector_index, database):
    database.data = {"a": table(1)}
    database.persistence["a"] = "u"
    select(connector_index, streaming=["a"])

    assert "it is unlogged" in await failed_full_sync(connector_index)
    assert database.executed == []


async def test_full_sync_does_not_publish_a_table_with_a_deferrable_primary_key(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    database.deferrable_keys.add("a")
    select(connector_index, streaming=["a"])

    error = await failed_full_sync(connector_index)

    assert 'ALTER TABLE "public"."a" REPLICA IDENTITY FULL' in error
    # PostgreSQL would refuse updates and deletes of the published table.
    assert database.executed == []


async def test_full_sync_publishes_a_deferrable_primary_key_with_full_identity(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    database.deferrable_keys.add("a")
    database.replica_identities["a"] = "f"
    select(connector_index, streaming=["a"])

    await full_sync(connector_index)

    assert database.slot is not None


async def test_full_sync_refuses_a_generated_primary_key(es, connector_index, database):
    database.data = {"a": table(1)}
    database.generated_keys.add("a")
    select(connector_index, streaming=["a"])

    assert "generated column" in await failed_full_sync(connector_index)
    assert database.executed == []


async def test_catalog_does_not_offer_streaming_for_tables_postgresql_does_not_publish(
    database,
):
    database.data = {"a": table(1), "unlogged": table(1), "generated": table(1)}
    database.persistence["unlogged"] = "u"
    database.generated_keys.add("generated")

    catalog = await source(database).discover()

    assert {
        stream_.name: "streaming" in stream_.supported_sync_modes
        for stream_ in catalog.streams
    } == {stream("a"): True, stream("unlogged"): False, stream("generated"): False}


async def test_full_sync_refuses_a_publication_with_a_row_filter(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    database.publication = {
        "all": False,
        "complete": True,
        "tables": {("public", "a")},
    }
    database.row_filters = ["a"]
    select(connector_index, streaming=["a"])

    assert "has a row filter on a" in await failed_full_sync(connector_index)
    assert database.slot is None


async def test_streaming_refuses_a_publication_with_a_row_filter(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.row_filters = ["a"]

    assert "has a row filter on a" in await failed_streaming(connector_index)
    assert position(connector_index, "a") == "0/1000"


async def test_streaming_fails_when_changes_arrive_as_changes_of_the_partitioned_table(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.partitions[999] = [999, database.oid("a")]
    database.changes(
        database.relation("a", name="parent", oid=999),
        *database.transaction(0x1100, update(999, ("1", "x", "1"))),
    )

    error = await failed_streaming(connector_index)

    assert "SET (publish_via_partition_root = false)" in error
    assert "changes of a as changes of the partitioned table 'public.parent'" in error
    assert position(connector_index, "a") == "0/1000"


async def test_streaming_skips_a_partitioned_table_without_streamed_partitions(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.partitions[999] = [999, 998]
    database.changes(
        database.relation("a", name="parent", oid=999),
        *database.transaction(0x1100, update(999, ("1", "x", "1"))),
    )
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert set(es.docs) == ids("a", 1)


@pytest.mark.parametrize(
    "replica_identity, identity_columns", [("f", None), ("i", ["name", "id"])]
)
async def test_full_sync_accepts_other_identities_that_contain_the_key(
    es, connector_index, database, replica_identity, identity_columns
):
    database.data = {"a": table(1)}
    database.replica_identities["a"] = replica_identity
    database.identity_columns["a"] = identity_columns
    select(connector_index, streaming=["a"])

    await full_sync(connector_index)

    assert database.slot is not None


async def test_full_sync_says_how_to_create_the_publication_it_may_not_create(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    database.denied_statements = "CREATE PUBLICATION"
    select(connector_index, streaming=["a", "b"])

    error = await failed_full_sync(connector_index)

    assert "permission denied for database xe" in error
    assert (
        f'superuser: CREATE PUBLICATION "{NAME}" FOR TABLE "public"."a", "public"."b"'
        in error
    )
    assert database.slot is None


async def test_full_sync_uses_a_publication_someone_else_created(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    database.denied_statements = ("CREATE PUBLICATION", "ALTER PUBLICATION")
    database.publication = {
        "all": False,
        "complete": True,
        "tables": {("public", "a"), ("public", "other"), ("sales", "a")},
    }
    select(connector_index, streaming=["a"])

    await full_sync(connector_index)

    assert database.slot is not None
    assert database.executed == []


async def test_full_sync_fails_when_a_foreign_publication_lacks_a_table(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    database.denied_statements = ("CREATE PUBLICATION", "ALTER PUBLICATION")
    database.publication = {"all": False, "complete": True, "tables": {("public", "a")}}
    select(connector_index, streaming=["a", "b"])

    error = await failed_full_sync(connector_index)

    assert f'ALTER PUBLICATION "{NAME}" SET TABLE "public"."a", "public"."b"' in error


async def test_full_sync_updates_its_publication(es, connector_index, database):
    database.data = {"a": table(1), "b": table(1)}
    database.publication = {
        "all": False,
        "complete": False,
        "tables": {("public", "c")},
    }
    select(connector_index, streaming=["a", "b"])

    await full_sync(connector_index)

    assert database.executed == [
        f"ALTER PUBLICATION \"{NAME}\" SET (publish = 'insert, update, delete, truncate')",
        f'ALTER PUBLICATION "{NAME}" SET TABLE "public"."a", "public"."b"',
    ]


async def test_full_sync_leaves_a_publication_of_all_tables_alone(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    database.publication = {"all": True, "complete": True, "tables": set()}
    select(connector_index, streaming=["a"])

    await full_sync(connector_index)

    assert database.executed == []


async def test_full_sync_creates_the_slot_the_stream_does_not_use(
    es, connector_index, database
):
    database.data = {"a": table(1, 2)}
    select(connector_index, streaming=["a"])
    await full_sync(connector_index)
    database.next_lsn = 0x2000

    await full_sync(connector_index)

    # Until the second full sync completed, the stream could continue from the slot of the first.
    assert set(database.slots) == {NAME, OTHER}
    assert database.slots[NAME]["confirmed_flush_lsn"] == "0/1000"
    assert streams(connector_index)[stream("a")]["state"]["slot"] == OTHER
    assert position(connector_index, "a") == "0/2000"
    assert database.snapshots[-1] == "snapshot-2"

    database.next_lsn = 0x3000
    await full_sync(connector_index)

    assert streams(connector_index)[stream("a")]["state"]["slot"] == NAME
    assert database.slots[NAME]["confirmed_flush_lsn"] == "0/3000"
    assert database.executed.count("drop slot") == 1


async def test_failed_full_sync_leaves_the_slot_of_the_stream_alone(
    es, connector_index, database
):
    database.data = {"a": table(1, 2)}
    await prepared(es, connector_index, database, "a")
    database.next_lsn = 0x2000
    database.failing = {"a": Exception("connection lost")}

    assert "connection lost" in await failed_full_sync(connector_index)

    assert database.slots[NAME]["confirmed_flush_lsn"] == "0/1000"
    assert position(connector_index, "a") == "0/1000"

    database.failing = {}
    database.data["a"].rows[0]["name"] = "changed"
    database.changes(
        database.relation("a"),
        *database.transaction(0x1100, update(database.oid("a"), ("1", "x", "1"))),
    )
    _, job_index, task = start_streaming(connector_index)
    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert es.docs["xe_public_a_1"]["public_a_name"] == "changed"
    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    # What the failed full sync left behind would only retain WAL.
    assert set(database.slots) == {NAME}
    assert database.started_from == ["0/1000"]


async def test_full_sync_does_not_replace_a_slot_someone_still_reads(
    es, connector_index, database
):
    database.data = {"a": table(1, 2)}
    select(connector_index, streaming=["a"])
    database.slots[NAME] = {"active_pid": 4711, "wal_status": "reserved"}

    error = await failed_full_sync(connector_index)

    assert f"Replication slot '{NAME}' is read by backend 4711" in error
    assert database.terminated == []
    assert "drop slot" not in database.executed
    assert database.slots[NAME]["active_pid"] == 4711


async def test_streaming_needs_a_full_sync_when_the_server_lacks_changes_it_read(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    # A standby that was promoted before it had received everything, with the slot synchronized to it.
    database.slot["confirmed_flush_lsn"] = "0/800"
    database.wal_end = "0/900"

    error = await failed_streaming(connector_index)

    assert "0/1000 is after the end of the log of the server (0/900)" in error
    assert position(connector_index, "a") is None


async def test_full_sync_on_a_standby_says_where_to_create_the_publication(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    database.read_only = True
    select(connector_index, streaming=["a"])

    error = await failed_full_sync(connector_index)

    assert (
        f'Run this on the primary: CREATE PUBLICATION "{NAME}" FOR TABLE "public"."a"'
        in error
    )
    assert database.slot is None


async def test_streaming_needs_a_full_sync_when_positions_belong_to_different_slots(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    await prepared(es, connector_index, database, "a", "b")
    take_snapshots(connector_index, PostgreSQLDataSource)
    stream_entry(connector_index, "b")["start_position"]["state"]["slot"] = OTHER

    error = await failed_streaming(connector_index)

    assert "do not belong to one replication slot" in error
    assert position(connector_index, "a") is None
    assert position(connector_index, "b") is None


@pytest.mark.parametrize(
    "error, message",
    [
        (
            ReplicationServerError(
                {"C": "53400", "M": "all replication slots are in use"}
            ),
            "Increase max_replication_slots",
        ),
        (ReplicationServerError({"C": "XX000", "M": "internal"}), "internal"),
    ],
)
async def test_full_sync_says_why_the_slot_could_not_be_created(
    es, connector_index, database, error, message
):
    database.data = {"a": table(1)}
    database.slot_error = error
    select(connector_index, streaming=["a"])

    assert message in await failed_full_sync(connector_index)
    assert [connection.closed for connection in database.connections] == [True]
    assert es.docs == {}


async def test_full_sync_says_when_the_server_has_no_free_replication_connection(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    database.connect_error = ReplicationServerError(
        {"C": "53300", "M": "number of requested standby connections exceeds"}
    )
    select(connector_index, streaming=["a"])

    assert "Increase max_wal_senders" in await failed_full_sync(connector_index)

    database.connect_error = ReplicationServerError({"C": "28P01", "M": "password"})
    assert "password" in await failed_full_sync(connector_index)


async def interrupt_full_sync(es, connector_index, database):
    """Stops a full sync of `a` after its first page of two rows was saved."""
    es.hold("xe_public_a_3")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(
        lambda: (
            (
                (snapshot_streams(connector_index).get(stream("a")) or {}).get("state")
                or {}
            ).get("pk")
            == ["2"]
        )
    )
    await crash(job, connector_index, es)


async def test_interrupted_full_sync_continues_with_its_slot(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4)}
    select(connector_index, streaming=["a"])
    await interrupt_full_sync(es, connector_index, database)
    assert snapshot_streams(connector_index)[stream("a")]["state"]["lsn"] == "0/1000"
    database.read_ids.clear()
    database.snapshots.clear()
    database.next_lsn = 0x2000

    await full_sync(connector_index)

    assert database.read_ids == ["a_3", "a_4"]
    # The snapshot ended with the interrupted job, the slot still starts where it was taken.
    assert database.snapshots == [TABLE_SNAPSHOT]
    assert position(connector_index, "a") == "0/1000"
    assert database.snapshots_exported == 1
    assert set(es.docs) == ids("a", 1, 2, 3, 4)


async def test_continued_full_sync_reads_an_unfinished_table_outside_the_slot_from_its_start(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4), "b": table(1, 2, 3, 4)}
    select(connector_index, streaming=["a"], full=["b"])
    es.hold("xe_public_b_3")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(
        lambda: (
            (
                (snapshot_streams(connector_index).get(stream("b")) or {}).get("state")
                or {}
            ).get("pk")
            == ["2"]
        )
    )
    await crash(job, connector_index, es)
    assert snapshot_streams(connector_index)[stream("a")]["complete"] is True
    # The key of row 4 moves in front of the saved key while no sync runs, and no slot repeats that for `b`.
    database.data["b"].rows[-1]["id"] = 0
    database.read_ids.clear()

    await full_sync(connector_index)

    assert database.read_ids == ["b_0", "b_1", "b_2", "b_3"]
    assert set(es.docs) == ids("a", 1, 2, 3, 4) | ids("b", 0, 1, 2, 3)


@pytest.mark.parametrize(
    "slot",
    [
        None,
        {"confirmed_flush_lsn": "0/1000", "wal_status": "lost"},
        {"confirmed_flush_lsn": "0/1800", "wal_status": "reserved"},
    ],
)
async def test_interrupted_full_sync_starts_its_streamed_tables_over_without_its_slot(
    es, connector_index, database, slot
):
    database.data = {"a": table(1, 2, 3, 4)}
    select(connector_index, streaming=["a"])
    await interrupt_full_sync(es, connector_index, database)
    database.read_ids.clear()
    database.slot = slot
    database.next_lsn = 0x2000

    await full_sync(connector_index)

    # Rows 1 and 2 were read before the new slot starts, so their later changes would be in no slot.
    assert database.read_ids == ["a_1", "a_2", "a_3", "a_4"]
    assert position(connector_index, "a") == "0/2000"
    assert database.snapshots_exported == 2


async def prepared(es, connector_index, database, *tables):
    """A completed full sync of `tables`, all selected for streaming."""
    select(connector_index, streaming=tables)
    await full_sync(connector_index)
    database.read_ids.clear()
    database.executed.clear()


async def test_streaming_writes_the_documents_a_full_sync_writes(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3)}
    await prepared(es, connector_index, database, "a")
    full_sync_doc = dict(es.docs["xe_public_a_1"])

    rows = database.data["a"].rows
    rows[0]["name"] = "changed"
    rows.pop(1)
    rows.append(row(4))
    database.changes(
        database.relation("a"),
        *database.transaction(
            0x1100,
            update(database.oid("a"), ("1", "x", "1")),
            delete(database.oid("a"), "2", None, None),
        ),
        *database.transaction(0x1200, insert(database.oid("a"), "4", "x", "1")),
    )
    cursor_writes = connector_index.cursor_writes()
    runner, job_index, task = start_streaming(connector_index)
    await streamed(connector_index, database, 0x1200)

    assert database.started_from == ["0/1000"]
    assert set(es.docs) == ids("a", 1, 3, 4)
    changed = es.docs["xe_public_a_1"]
    assert changed["public_a_name"] == "changed"
    assert {
        key: value
        for key, value in changed.items()
        if key not in ("public_a_name", "_timestamp", "_sync_snapshot")
    } == {
        key: value
        for key, value in full_sync_doc.items()
        if key not in ("public_a_name", "_timestamp", "_sync_snapshot")
    }
    assert es.docs["xe_public_a_4"][STREAM_FIELD] == stream("a")
    assert job_index.source["position"] == {
        "lsn": "0/1200",
        "timeline": 1,
        "slot": NAME,
    }
    # The stream keeps where the full sync read it, and the full sync its own position on the connector.
    started = {
        "pk": ["3"],
        "cursor": None,
        "lsn": "0/1000",
        "slot": NAME,
        "system": SYSTEM,
        "timeline": 1,
        "oid": database.oid("a"),
        "key": ["id"],
        "key_types": ["integer"],
    }
    assert stream_entry(connector_index, "a")["start_position"]["state"] == started
    assert streams(connector_index)[stream("a")]["state"] == started
    assert connector_index.cursor_writes() == cursor_writes
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value

    await stop(task)
    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert database.connections[-1].closed


async def test_streaming_tells_the_slot_only_about_saved_positions(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    es.hold("xe_public_a_2")
    database.data["a"].rows.append(row(2))
    database.changes(
        database.relation("a"),
        *database.transaction(0x1100, insert(database.oid("a"), "2", "x", "1")),
        Keepalive(0x1150, True),
    )
    _, _, task = start_streaming(connector_index)
    await until(lambda: "xe_public_a_2" in es.written_ids())

    # The server asked for a status while the document was not written yet.
    assert set(database.flushed) == {"0/1000"}
    assert position(connector_index, "a") == "0/1000"

    es._held.pop("xe_public_a_2").set_result(None)
    await streamed(connector_index, database, 0x1150)
    await stop(task)

    assert set(database.flushed) <= {"0/1000", "0/1100", "0/1150"}


async def test_streaming_moves_the_position_when_nothing_changes(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.changes(Keepalive(0x5000, False))
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x5000)
    await stop(task)

    assert es.bulk_requests == [] or set(es.docs) == ids("a", 1)


async def test_streaming_follows_a_changed_primary_key(es, connector_index, database):
    database.data = {"a": table(1, 2)}
    await prepared(es, connector_index, database, "a")
    database.data["a"].rows[0]["id"] = 10
    database.changes(
        database.relation("a"),
        *database.transaction(
            0x1100, update(database.oid("a"), ("10", "x", "1"), old=("1", None, None))
        ),
    )
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert set(es.docs) == ids("a", 2, 10)


async def test_streaming_deletes_the_document_of_a_key_stored_in_another_form(
    es, connector_index, database
):
    database.data = {"a": table(1, 2)}
    await prepared(es, connector_index, database, "a")
    es.docs["xe_public_a_1.0"] = es.docs.pop("xe_public_a_1")
    names = [column.name for column in database.data["a"].columns]
    stored = {"id": "1.00", "name": "row 1", "updated_at": 1}

    async def rows_by_key(table_name, key, keys):
        # Both forms of the key are equal to the one the row has now.
        return names, [(*values, *(stored[name] for name in names)) for values in keys]

    database.rows_by_key = rows_by_key
    database.changes(
        database.relation("a"),
        *database.transaction(
            0x1100,
            update(database.oid("a"), ("1.00", "x", "1"), old=("1.0", None, None)),
        ),
    )
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert set(es.docs) == ids("a", 2, "1.00")


async def test_streaming_reads_the_final_row_of_a_key_that_changed_several_times(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    oid = database.oid("a")
    # Row 2 was inserted and deleted, row 1 was deleted and inserted again.
    database.data["a"].rows[0]["name"] = "again"
    database.changes(
        database.relation("a"),
        *database.transaction(
            0x1100,
            insert(oid, "2", "x", "1"),
            delete(oid, "2", None, None),
            delete(oid, "1", None, None),
            insert(oid, "1", "x", "1"),
        ),
    )
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert set(es.docs) == ids("a", 1)
    assert es.docs["xe_public_a_1"]["public_a_name"] == "again"


async def test_streaming_uses_composite_keys_in_key_order(
    es, connector_index, database
):
    database.data = {
        "a": FakeTable(
            {"id": 1, "tenant": "x_y", "name": "one"},
            {"id": 2, "tenant": "x_y", "name": "two"},
            key=("tenant", "id"),
            columns={"id": "integer", "tenant": "text", "name": "text"},
        )
    }
    await prepared(es, connector_index, database, "a")
    full_sync_ids = set(es.docs)
    database.data["a"].rows.pop(0)
    database.data["a"].rows[0]["name"] = "changed"
    oid = database.oid("a")
    database.changes(
        database.relation("a"),
        *database.transaction(
            0x1100, delete(oid, "1", "x_y", None), update(oid, ("2", "x_y", "changed"))
        ),
    )
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert full_sync_ids == {"xe_public_a_x_y_1", "xe_public_a_x_y_2"}
    assert set(es.docs) == {"xe_public_a_x_y_2"}
    assert es.docs["xe_public_a_x_y_2"]["public_a_name"] == "changed"


async def test_streaming_truncate_deletes_the_documents_of_that_table(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    await prepared(es, connector_index, database, "a", "b")
    database.data["a"].rows[:] = [row(7)]
    oid = database.oid("a")
    database.changes(
        database.relation("a"),
        *database.transaction(
            0x1100,
            insert(oid, "3", "x", "1"),
            truncate(oid, 99),
            insert(oid, "7", "x", "1"),
        ),
    )
    _, job_index, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert set(es.docs) == ids("a", 7) | ids("b", 1, 2)


async def test_streaming_looks_up_one_table_when_postgresql_describes_it(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1), "c": table(1)}
    await prepared(es, connector_index, database, "a", "b", "c")
    database.data["a"].rows[0]["name"] = "changed"
    database.changes(
        database.relation("a"),
        *database.transaction(0x1100, update(database.oid("a"), ("1", "x", "1"))),
    )
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert database.identity_lookups == 1


async def test_streaming_skips_tables_it_does_not_stream(es, connector_index, database):
    database.data = {"a": table(1), "b": table(1)}
    select(connector_index, streaming=["a"], full=["b"])
    await full_sync(connector_index)
    database.data["b"].rows[0]["name"] = "changed"
    database.changes(
        database.relation("b"),
        *database.transaction(
            0x1100,
            update(database.oid("b"), ("1", "x", "1")),
            truncate(database.oid("b")),
        ),
    )
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert es.docs["xe_public_b_1"]["public_b_name"] == "row 1"
    assert "lsn" not in streams(connector_index)[stream("b")]["state"]


async def test_streaming_reads_a_table_no_full_sync_prepared_next_to_the_others(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    await prepared(es, connector_index, database, "a")
    select(connector_index, streaming=["a", "b"])
    database.data["b"].rows[0]["name"] = "changed"
    database.changes(
        database.relation("b"),
        *database.transaction(0x1100, update(database.oid("b"), ("1", "x", "1"))),
    )
    _, _, task = start_streaming(connector_index)

    await until(lambda: position(connector_index, "a") == "0/1100")
    await until(lambda: stream_entry(connector_index, "b").get("snapshot") == "done")
    await stop(task)

    assert set(es.docs) == ids("a", 1) | ids("b", 1)
    assert es.docs["xe_public_b_1"]["public_b_name"] == "changed"


async def test_streaming_hands_on_a_large_transaction_before_it_ends(database):
    database.data = {"a": table(1, 2, 3, 4, 5)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    oid = database.oid("a")
    database.changes(
        database.relation("a"),
        XLogData(0, 0, begin()),
        *(XLogData(0, 0, update(oid, (str(key), "x", "1"))) for key in (1, 2, 3, 4, 5)),
        QUIET,
        XLogData(0, 0x1100, commit(0x1100)),
    )
    events = []

    async for event in change_stream(database, batch_size=2).events():
        events.append(event)
        if isinstance(event, Position):
            break

    assert [
        event.keys if isinstance(event, KeyBatch) else event for event in events
    ] == [[("1",), ("2",)], [("3",), ("4",)], [("5",)], Position(0x1100)]


def change_stream(
    database,
    batch_size=10,
    retry_count=0,
    start=FIRST_LSN,
    network_timeout=60,
    logger_=None,
):
    tables = [
        StreamedTable(
            name,
            stream(name),
            database.oid(name),
            database.key(name),
            {"system": SYSTEM, "timeline": 1},
        )
        for name in database.data
    ]
    return ChangeStream(
        LogicalReplication(database, "1", CLUSTER_UUID, Mock()),
        database,
        tables,
        NAME,
        start,
        batch_size=batch_size,
        retry_count=retry_count,
        logger_=logger_ or Mock(),
        network_timeout=network_timeout,
    )


async def events_until_position(changes, lsn):
    events = []
    async for event in changes.events():
        events.append(event)
        if event == Position(lsn):
            break
    return events


async def test_change_stream_keeps_a_position_inside_a_transaction_back(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    oid = database.oid("a")
    database.changes(
        database.relation("a"),
        XLogData(0, 0, begin()),
        XLogData(0, 0, update(oid, ("1", "x", "1"))),
        Keepalive(0x9000, False),
        QUIET,
        XLogData(0, 0x1100, commit(0x1100)),
        Keepalive(0x1180, False),
    )

    events = await events_until_position(change_stream(database), 0x1180)

    assert [event for event in events if isinstance(event, Position)] == [
        Position(0x1180)
    ]


async def test_change_stream_takes_an_unchanged_key_from_the_old_row(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    oid = database.oid("a")
    database.changes(
        database.relation("a"),
        *database.transaction(
            0x1100,
            update(oid, (pgoutput.UNCHANGED, "x", "1"), old=("1", None, None)),
        ),
    )

    events = await events_until_position(change_stream(database), 0x1100)

    assert events[0].keys == [("1",)]


async def test_change_stream_fails_on_a_change_without_its_key(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    database.changes(
        database.relation("a"),
        *database.transaction(0x1100, delete(database.oid("a"), None, "x", None)),
    )

    with pytest.raises(StreamingSetupError, match="does not contain the primary key"):
        await events_until_position(change_stream(database), 0x1100)


async def test_change_stream_reports_its_status_regularly(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    changes = change_stream(database)
    database.changes(Keepalive(0x1100, False))

    events = changes.events()
    assert await anext(events) == Position(0x1100)
    for _ in range(3):
        await real_sleep(0)
    await events.aclose()

    # The saved position stays where it was, however far the stream was read.
    assert database.flushed and set(database.flushed) == {"0/1000"}
    changes.acknowledge(0x1100)
    assert set(database.flushed) == {"0/1000"}


@pytest.mark.parametrize(
    "failure",
    [
        ConnectionError("PostgreSQL closed the replication connection."),
        ReplicationServerError({"C": "57P01", "M": "terminating connection"}),
        ReplicationServerError({"C": "55006", "M": "replication slot is active"}),
        DBAPIError("SELECT", None, Exception("connection is closed")),
    ],
)
async def test_streaming_connects_again_from_the_last_position(
    es, connector_index, database, failure
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.data["a"].rows.append(row(2))
    oid = database.oid("a")
    database.changes(
        Keepalive(0x1100, False),
        QUIET,
        database.relation("a"),
        XLogData(0, 0, begin()),
        XLogData(0, 0, insert(oid, "2", "x", "1")),
        failure,
        database.relation("a"),
        *database.transaction(0x1200, insert(oid, "2", "x", "1")),
    )
    _, job_index, task = start_streaming(connector_index, retry_count=2)

    await streamed(connector_index, database, 0x1200)
    await stop(task)

    assert database.started_from == ["0/1000", "0/1100"]
    assert database.connections[-2].closed
    assert set(es.docs) == ids("a", 1, 2)


async def test_streaming_fails_when_the_connection_keeps_failing(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.changes(ConnectionError("gone"), ConnectionError("gone again"))

    _, job_index, task = start_streaming(connector_index, retry_count=1)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "gone again" in job_index.source["error"]
    assert position(connector_index, "a") == "0/1000"


async def test_streaming_does_not_retry_other_errors(es, connector_index, database):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.changes(ReplicationServerError({"C": "XX000", "M": "broken"}))

    assert "broken" in await failed_streaming(connector_index)
    assert len(database.started_from) == 1


async def test_streaming_needs_a_full_sync_when_the_publication_is_dropped_while_it_runs(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.changes(
        ReplicationServerError({"C": "42704", "M": 'publication "p" does not exist'})
    )

    error = await failed_streaming(connector_index)

    assert 'publication "p" does not exist. Run a full sync.' in error
    assert position(connector_index, "a") is None
    assert len(database.started_from) == 1


@pytest.mark.parametrize(
    "slot, reason",
    [
        (None, "does not exist"),
        ({"confirmed_flush_lsn": "0/1000", "wal_status": "lost"}, "was invalidated"),
        (
            {
                "confirmed_flush_lsn": "0/1000",
                "wal_status": "reserved",
                "invalidation_reason": "rows_removed",
            },
            "rows_removed",
        ),
        (
            {
                "confirmed_flush_lsn": "0/1000",
                "wal_status": "reserved",
                "conflicting": True,
            },
            "set hot_standby_feedback = on",
        ),
        (
            {"confirmed_flush_lsn": "0/1001", "wal_status": "reserved"},
            "is at 0/1001, after the stored position 0/1000",
        ),
    ],
)
async def test_streaming_needs_a_full_sync_when_the_slot_lost_changes(
    es, connector_index, database, slot, reason
):
    database.data = {"a": table(1), "b": table(1)}
    await prepared(es, connector_index, database, "a", "b")
    database.slot = slot

    error = await failed_streaming(connector_index)

    assert reason in error
    assert "Run a full sync" in error
    assert position(connector_index, "a") is None
    assert position(connector_index, "b") is None
    assert stream_entry(connector_index, "a")["snapshot"] == "pending"
    assert streaming_job(connector_index)["position"] is None
    assert database.started_from == []


async def test_streaming_warns_about_a_slot_that_is_about_to_be_lost(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.slot["wal_status"] = "unreserved"
    database.changes(Keepalive(0x1100, False))
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)


async def test_streaming_needs_a_full_sync_when_the_slot_is_lost_while_it_runs(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")

    class Invalidated(ConnectionError):
        def __init__(self):
            super().__init__("terminating")
            database.slot["wal_status"] = "lost"

    database.changes(Keepalive(0x1100, False), QUIET)
    _, job_index, task = start_streaming(connector_index, retry_count=3)
    await streamed(connector_index, database, 0x1100)
    database.slot["wal_status"] = "lost"
    database.changes(ConnectionError("terminating"))
    await task

    assert "was invalidated" in job_index.source["error"]
    assert position(connector_index, "a") is None


@pytest.mark.parametrize(
    "change, reason",
    [
        (lambda database: database.oids.update(a=555), "dropped and created again"),
        (
            lambda database: database.data.update(
                a=FakeTable(row(1), key=("id", "name"))
            ),
            "primary key of the table changed",
        ),
        (
            lambda database: database.data.update(
                a=FakeTable(row(1), columns=COLUMNS | {"id": "bigint"})
            ),
            "type of a primary key column changed",
        ),
        (lambda database: database.data.pop("a"), "does not exist anymore"),
        (
            lambda database: database.publication["tables"].discard(("public", "a")),
            "does not contain the table anymore",
        ),
    ],
)
async def test_streaming_needs_a_full_sync_when_a_table_is_no_longer_the_one_it_read(
    es, connector_index, database, change, reason
):
    database.data = {"a": table(1), "b": table(1)}
    await prepared(es, connector_index, database, "a", "b")
    change(database)

    error = await failed_streaming(connector_index)

    assert reason in error
    assert stream_entry(connector_index, "a")["snapshot"] == "pending"
    assert stream_entry(connector_index, "a")["start_position"]["state"] is None
    assert position(connector_index, "b") == "0/1000"


@pytest.mark.parametrize(
    "change, reason",
    [
        (lambda database: database.oids.update(a=555), "dropped and created again"),
        (
            lambda database: database.publication["tables"].discard(("public", "a")),
            "does not contain the table anymore",
        ),
    ],
)
async def test_streaming_notices_a_table_that_changed_without_a_change_in_the_log(
    es, connector_index, database, change, reason
):
    database.data = {"a": table(1), "b": table(1)}
    await prepared(es, connector_index, database, "a", "b")
    database.changes(Keepalive(0x1100, False), QUIET)
    with patch("connectors.sources.postgresql.datasource.TABLE_CHECK_SECONDS", 0):
        _, job_index, task = start_streaming(connector_index)
        await streamed(connector_index, database, 0x1100)
        change(database)
        database.changes(Keepalive(0x1200, False), QUIET)
        await task

    assert reason in job_index.source["error"]
    assert stream_entry(connector_index, "a")["snapshot"] == "pending"
    assert position(connector_index, "b") == "0/1100"


PUBLISH_EVERYTHING = (
    f"ALTER PUBLICATION \"{NAME}\" SET (publish = 'insert, update, delete, truncate')"
)


@pytest.mark.parametrize(
    "unpublished, named",
    [
        ({"insert"}, "insert"),
        ({"update"}, "update"),
        ({"delete"}, "delete"),
        ({"truncate"}, "truncate"),
        ({"delete", "truncate"}, "delete, truncate"),
    ],
)
async def test_streaming_needs_a_full_sync_when_the_publication_no_longer_publishes_an_operation(
    es, connector_index, database, unpublished, named
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.publication["unpublished"] = unpublished

    error = await failed_streaming(connector_index)

    assert f"publication '{NAME}' no longer publishes {named}" in error
    assert PUBLISH_EVERYTHING in error
    assert database.started_from == []
    assert position(connector_index, "a") is None


async def test_streaming_notices_a_publication_that_stops_publishing_deletes_while_it_runs(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.changes(Keepalive(0x1100, False), QUIET)
    with patch("connectors.sources.postgresql.datasource.TABLE_CHECK_SECONDS", 0):
        _, job_index, task = start_streaming(connector_index)
        await streamed(connector_index, database, 0x1100)
        database.publication["unpublished"] = {"delete"}
        database.changes(Keepalive(0x1200, False), QUIET)
        await task

    assert "no longer publishes delete" in job_index.source["error"]
    assert PUBLISH_EVERYTHING in job_index.source["error"]
    assert position(connector_index, "a") is None


async def test_full_sync_makes_its_publication_publish_every_operation_again(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.publication["complete"] = False

    await full_sync(connector_index)

    assert PUBLISH_EVERYTHING in database.executed
    assert position(connector_index, "a") is not None


@pytest.mark.parametrize(
    "described, reason",
    [
        (
            lambda database: database.relation("a", name="a_old"),
            "renamed to 'public.a_old'",
        ),
        (
            lambda database: database.relation("a", schema="archive"),
            "renamed to 'archive.a'",
        ),
        (lambda database: database.relation("a", oid=777), "dropped and created again"),
    ],
)
async def test_streaming_needs_a_full_sync_when_a_table_changes_while_it_runs(
    es, connector_index, database, described, reason
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.changes(described(database))

    error = await failed_streaming(connector_index)

    assert reason in error
    assert position(connector_index, "a") is None


@pytest.mark.parametrize(
    "change, reason",
    [
        (lambda database: database.oids.update(a=555), "dropped or renamed"),
        (
            lambda database: database.data.update(
                a=FakeTable(row(1), key=("id", "name"))
            ),
            "primary key of the table changed",
        ),
        (
            lambda database: database.data.update(
                a=FakeTable(row(1), columns=COLUMNS | {"id": "bigint"})
            ),
            "type of a primary key column changed",
        ),
        (
            lambda database: database.data.update(
                a=FakeTable(row(1), columns={"name": "text", "updated_at": "integer"})
            ),
            "primary key of the table changed",
        ),
    ],
)
async def test_streaming_checks_the_table_when_postgresql_describes_it(
    es, connector_index, database, change, reason
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    described = database.relation("a")
    database.changes(Keepalive(0x1100, False), QUIET)
    _, job_index, task = start_streaming(connector_index)
    await streamed(connector_index, database, 0x1100)
    change(database)
    database.changes(described)
    await task

    assert reason in job_index.source["error"]


async def test_streaming_fails_when_a_table_loses_its_replica_identity(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.replica_identities["a"] = "n"

    assert "REPLICA IDENTITY NOTHING" in await failed_streaming(connector_index)
    # The position is kept, streaming continues once the identity is back.
    assert position(connector_index, "a") == "0/1000"

    database.replica_identities["a"] = "d"
    described = database.relation("a")
    database.changes(Keepalive(0x1100, False), QUIET)
    _, job_index, task = start_streaming(connector_index)
    await streamed(connector_index, database, 0x1100)
    database.replica_identities["a"] = "n"
    database.changes(described)
    await task

    assert "REPLICA IDENTITY NOTHING" in job_index.source["error"]


async def test_streaming_follows_changes_of_other_columns(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.data["a"] = FakeTable(
        {"title": "renamed column", "id": 1, "added": 5},
        columns={"title": "text", "id": "integer", "added": "bigint"},
    )
    database.changes(
        database.relation("a"),
        *database.transaction(0x1100, update(database.oid("a"), ("x", "1", "5"))),
    )
    _, _, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    doc = es.docs["xe_public_a_1"]
    assert (doc["public_a_title"], doc["public_a_added"]) == ("renamed column", 5)
    assert "public_a_name" not in doc


async def test_streaming_does_not_start_without_a_selected_table(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    select(connector_index, full=["a"])

    _, job_index, task = start_streaming(connector_index)
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert job_index.source["streams"] == {}
    assert database.started_from == []


async def test_source_refuses_to_stream_without_a_selected_table(database):
    database.data = {"a": table(1)}
    data_source = source(database)

    with pytest.raises(StreamNotSelectedError):
        await anext(data_source.get_docs_streaming())
    await data_source.close()


async def test_streaming_with_an_empty_selection_opens_no_replication_stream(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    select(connector_index)

    started = list(database.started_from)
    _, job_index, task = start_streaming(connector_index)
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert database.started_from == started
    assert position(connector_index, "a") == "0/1000"


async def test_streaming_reads_a_table_itself_that_no_full_sync_prepared(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    select(connector_index, full=["a"])
    await full_sync(connector_index)
    select(connector_index, streaming=["a"])

    # The last full sync read the table, without a slot.
    _, job_index, task = start_streaming(connector_index)
    await until(lambda: stream_entry(connector_index, "a").get("snapshot") == "done")
    await stop(task)

    assert job_index.source["error"] is None
    assert database.started_from == ["0/1000"]
    assert database.chunks == [("a", [1])]


async def test_source_says_which_tables_no_full_sync_prepared(database):
    database.data = {"a": table(1)}
    data_source = source(database, selected=["a"])

    with pytest.raises(StreamingResyncRequired) as error:
        await anext(data_source.get_docs_streaming())
    await data_source.close()

    assert "no full sync has prepared the server for streaming it" in str(error.value)


async def test_streaming_says_what_the_server_lacks(es, connector_index, database):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.settings[1] = "replica"

    assert "wal_level = logical" in await failed_streaming(connector_index)


async def test_streaming_does_not_run_advanced_rules(es, connector_index, database):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    filtering = {
        "advanced_snippet": {"value": [{"tables": ["a"], "query": "SELECT 1"}]},
        "rules": [],
    }
    connector_index.source["features"] = {}
    _, job_index, task = start_streaming(connector_index, filtering=filtering)
    await task

    assert "does not support advanced sync rules" in job_index.source["error"]


async def test_cleanup_drops_the_slot_and_the_publication(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    data_source = source(database)

    await data_source.release_streaming_resources()
    await data_source.release_streaming_resources()

    assert database.slot is None
    assert database.publication is None
    assert database.executed == ["drop slot", f'DROP PUBLICATION IF EXISTS "{NAME}"']


async def test_cleanup_leaves_a_publication_it_may_not_drop(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.denied_statements = "DROP PUBLICATION"

    await source(database).release_streaming_resources()

    assert database.slot is None
    assert database.publication is not None


async def test_cleanup_without_a_connector_id_does_nothing(database):
    await source(database, connector_id=None).release_streaming_resources()

    assert database.executed == []


async def test_dropping_a_slot_that_just_disappeared_is_not_an_error(database):
    replication = LogicalReplication(database, "1", CLUSTER_UUID, Mock())
    database.slot = {"active_pid": None}

    async def _vanished(name):
        slot, database.slot = database.slot, None
        return slot

    with patch.object(replication, "slot", _vanished):
        assert await replication.drop_slot(NAME) is False


async def test_discover_offers_streaming_for_tables_that_can_be_streamed(database):
    database.data = {"a": table(1), "b": table(1), "c": FakeTable(row(1), key=())}
    database.replica_identities["b"] = "n"

    catalog = await source(database).discover()

    assert {
        stream_.name: "streaming" in stream_.supported_sync_modes
        for stream_ in catalog.streams
    } == {stream("a"): True, stream("b"): False}


@pytest.mark.parametrize(
    "change",
    [
        lambda database: database.settings.__setitem__(1, "replica"),
        lambda database: setattr(database, "rows", AsyncMock(side_effect=Exception)),
    ],
)
async def test_discover_does_not_offer_streaming_when_the_server_cannot(
    database, change
):
    database.data = {"a": table(1)}
    change(database)

    catalog = await source(database).discover()

    assert catalog.streams[0].supported_sync_modes == ["full", "incremental"]


async def test_discover_without_a_connector_id_does_not_offer_streaming(database):
    database.data = {"a": table(1)}

    catalog = await source(database, connector_id=None).discover()

    assert "streaming" not in catalog.streams[0].supported_sync_modes


async def test_full_sync_needs_the_connector_id_to_name_the_slot(database):
    database.data = {"a": table(1)}
    data_source = source(database, connector_id=None, selected=["a"])

    with pytest.raises(StreamingSetupError, match="id of the connector"):
        await data_source._streaming_snapshot()


OTHER_CLUSTER_UUID = "h4Lq0ZbXQfSnpmWl1Vb3Dg"


@pytest.mark.parametrize(
    "connector_id, name",
    [
        ("pg-int-demo", "elastic_pg_int_demo_6d99cbeb_5709f243"),
        ("8_MAe6IB80a-Ski6QTLc", "elastic_8_mae6ib80a_ski6qtlc_6d99cbeb_"),
        ("x" * 80, "elastic_" + "x" * 32 + "_6d99cbeb_"),
    ],
)
def test_slot_name_is_a_valid_identifier_that_shows_the_connector_and_the_cluster(
    connector_id, name
):
    assert object_name(connector_id, CLUSTER_UUID).startswith(name)
    # The second slot of the connector has two more characters.
    assert len(object_name(connector_id, CLUSTER_UUID)) <= 61
    assert object_name(connector_id, CLUSTER_UUID) == object_name(
        connector_id, CLUSTER_UUID
    )
    assert object_name(connector_id, CLUSTER_UUID) != object_name(
        connector_id + "2", CLUSTER_UUID
    )
    assert object_name(connector_id, CLUSTER_UUID) != object_name(
        connector_id, OTHER_CLUSTER_UUID
    )


async def test_cleanup_of_another_cluster_leaves_slots_and_publication_alone(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    slots = dict(database.slots)
    database.executed.clear()

    # A restored or staging deployment has the same connector id and another cluster UUID.
    await LogicalReplication(database, "1", OTHER_CLUSTER_UUID, Mock()).release()

    assert database.slots == slots
    assert database.publication is not None
    assert database.executed == []
    assert database.terminated == []


async def test_cleanup_does_not_drop_a_slot_that_is_read(database):
    database.publication = {"all": False, "complete": True, "tables": set()}
    database.slots = {NAME: {"active_pid": 4711}, OTHER: {"active_pid": None}}
    checked, _ = replication(database)

    with pytest.raises(SlotInUseError, match=f"'{NAME}' is read by backend 4711"):
        await checked.release()

    assert set(database.slots) == {NAME}
    assert database.terminated == []
    # The reader needs the publication.
    assert database.publication is not None


async def test_streaming_leaves_the_slot_it_does_not_use_while_someone_reads_it(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.slots[OTHER] = {"active_pid": 815}
    database.changes(Keepalive(0x1100, False))

    _, job_index, task = start_streaming(connector_index)
    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert database.slots[OTHER] == {"active_pid": 815}
    assert 815 not in database.terminated
    assert database.started_from == ["0/1000"]


async def test_slots_named_without_the_cluster_are_left_alone(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    # What this stack created before the names had the cluster in them.
    database.slots["elastic_1_6b86b273"] = {"active_pid": None}

    await source(database).release_streaming_resources()

    assert set(database.slots) == {"elastic_1_6b86b273"}


async def test_streaming_needs_the_cluster_uuid_to_name_the_slot(database):
    database.data = {"a": table(1)}
    data_source = source(database, selected=["a"], cluster_uuid=None)

    with pytest.raises(StreamingSetupError, match="UUID of the Elasticsearch cluster"):
        await data_source._streaming_snapshot()
    with pytest.raises(StreamingSetupError, match="UUID of the Elasticsearch cluster"):
        await data_source._streamed_tables()
    await data_source.release_streaming_resources()
    assert database.executed == []


async def test_full_sync_names_the_slot_after_the_cluster_elasticsearch_reports(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    select(connector_index, streaming=["a"])

    with patch.object(FakeIndex, "cluster_uuid", AsyncMock(return_value=None)):
        error = await failed_full_sync(connector_index)
    assert "UUID of the Elasticsearch cluster" in error
    assert database.slots == {}

    await full_sync(connector_index)
    assert set(database.slots) == {object_name("1", CLUSTER_UUID)}


def test_table_identity_without_a_problem():
    assert TableIdentity("a", 1, "d", ("id",), ()).problem("public") is None


def real_client(**kwargs):
    return PostgreSQLClient(
        host="db",
        port=5432,
        user="admin",
        password="changeme",
        database="xe",
        schema="public",
        tables="*",
        ssl_enabled=False,
        ssl_ca="",
        logger_=Mock(),
        retry_count=1,
        **kwargs,
    )


async def test_client_reads_without_the_snapshot_once_it_is_gone():
    client = real_client()
    snapshot = ExportedSnapshot("snapshot-1")
    lost = SnapshotLostError()
    lost.__cause__ = Exception("invalid snapshot identifier")
    client._page = AsyncMock(side_effect=[lost, (["id"], [(1,)]), (["id"], [(2,)])])

    assert await client._snapshot_page("SELECT", None, snapshot) == (["id"], [(1,)])
    assert await client._snapshot_page("SELECT", None, snapshot) == (["id"], [(2,)])

    assert snapshot.name is None
    assert [call.args for call in client._page.await_args_list] == [
        ("SELECT", None, "snapshot-1"),
        ("SELECT", None),
        ("SELECT", None),
    ]


class FakeEngine:
    def __init__(self, fail_on=None, undecodable=None):
        self.statements = []
        self.options = []
        self.fail_on = fail_on
        self.undecodable = undecodable

    async def connect(self):
        return self

    async def close(self):
        pass

    async def execution_options(self, **options):
        self.options.append(options)

    async def execute(self, statement, parameters=None):
        self.statements.append((str(statement), parameters))
        if self.fail_on and self.fail_on in str(statement):
            raise DBAPIError(
                str(statement), None, Exception("invalid snapshot identifier")
            )
        if self.undecodable and str(statement).startswith(self.undecodable + " "):
            msg = "year 10000 is out of range"
            raise ValueError(msg)
        return Mock(keys=Mock(return_value=["id"]), fetchall=Mock(return_value=[(1,)]))

    async def exec_driver_sql(self, statement):
        self.statements.append((statement, None))


async def test_client_reads_a_page_in_an_exported_snapshot():
    client = real_client()
    client.engine = FakeEngine()

    assert await client._page("SELECT 1", None, "snapshot'1") == (["id"], [(1,)])

    assert client.engine.options == [
        {"isolation_level": "REPEATABLE READ", "postgresql_readonly": True}
    ]
    assert client.engine.statements == [
        ("SET TRANSACTION SNAPSHOT 'snapshot''1'", None),
        ("SELECT 1", {}),
    ]

    client.engine = FakeEngine(fail_on="SET TRANSACTION SNAPSHOT")
    with pytest.raises(SnapshotLostError):
        await client._page("SELECT 1", None, "snapshot-1")


async def test_client_reads_rows_by_their_keys_as_text():
    client = real_client(max_column_size=0)
    client.engine = FakeEngine()
    key = FakeTable(
        key=("tenant", "seq"),
        columns={"seq": "integer", "tenant": "character varying(8)"},
    ).columns
    client.table_columns = AsyncMock(return_value=key)

    columns, rows = await client.rows_by_key("orders", key, [("1", "a"), ("2", "b")])

    ((statement, parameters),) = client.engine.statements
    assert parameters == {"key_0": ["1", "2"], "key_1": ["a", "b"]}
    assert statement == (
        'SELECT k.*, t.* FROM (SELECT CAST(text_0 AS integer) AS "_sync_key_0", '
        'CAST(text_1 AS character varying(8)) AS "_sync_key_1" '
        "FROM unnest(CAST(:key_0 AS text[]), CAST(:key_1 AS text[])) AS u(text_0, text_1)) AS k "
        'LEFT JOIN ONLY "public"."orders" AS t ON t."seq" = k."_sync_key_0" AND t."tenant" = k."_sync_key_1"'
    )
    assert client.engine.options == [{"isolation_level": "AUTOCOMMIT"}]


async def test_client_reads_values_python_cannot_hold_as_null():
    client = real_client(max_column_size=0)
    client.engine = FakeEngine(undecodable="SELECT k.*, t.*")
    columns = [
        Column("id", "integer", "N", 0),
        Column("day", "date", "D", None),
        Column("at", "timestamp(3) with time zone", "D", None),
        Column("name", "text", "S", None),
    ]
    client.table_columns = AsyncMock(return_value=columns)

    await client.rows_by_key("orders", columns[:1], [("1",)])
    await client.rows_by_key("orders", columns[:1], [("2",)])

    statements = [statement for statement, _ in client.engine.statements]
    guarded = (
        "SELECT k.*, t.\"id\", CASE WHEN t.\"day\" BETWEEN DATE '0001-01-01' AND DATE '9999-12-31' "
        'OR NOT isfinite(t."day") THEN t."day" END AS "day", '
        "CASE WHEN t.\"at\" BETWEEN TIMESTAMPTZ '0001-01-01 00:00:00+00' AND TIMESTAMPTZ '9999-12-31 23:59:59.999999+00' "
        'OR NOT isfinite(t."at") THEN t."at" END AS "at", t."name" FROM'
    )
    assert statements[0].startswith("SELECT k.*, t.* FROM")
    # The table is read this way from then on.
    assert [statement[: len(guarded)] for statement in statements[1:]] == [
        guarded,
        guarded,
    ]


def test_queries_keep_the_columns_a_table_is_ordered_by():
    key = Column("at", "time without time zone", "D", 0)
    other = Column("until", "time(3) with time zone", "D", None)
    queries = PostgreSQLQueries()

    assert queries.row_values([key, other], [key], in_range=True) == (
        '"at", CASE WHEN CAST("until" AS time) < TIME \'24\\:00\\:00\' THEN "until" END AS "until"'
    )
    assert queries.row_values([key], [], in_range=True) == (
        'CASE WHEN "at" < TIME \'24\\:00\\:00\' THEN "at" END AS "at"'
    )
    assert queries.row_values([key, other], [key]) is None


async def test_client_runs_statements_and_opens_replication_connections():
    client = real_client()
    client.engine = FakeEngine()

    await client.execute("DROP PUBLICATION x")
    assert await client.rows("SELECT 1") == [(1,)]
    assert [statement for statement, _ in client.engine.statements] == [
        "DROP PUBLICATION x",
        "SELECT 1",
    ]

    with patch(
        "connectors.sources.postgresql.client.ReplicationConnection.connect",
        AsyncMock(return_value="connection"),
    ) as connect:
        assert await client.replication_connection() == "connection"
    connect.assert_awaited_once_with(
        "db",
        5432,
        "admin",
        "changeme",
        "xe",
        ssl_context=None,
        wait_seconds=60,
        network_timeout=60,
    )


async def test_streaming_needs_a_full_sync_when_the_publication_is_gone(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    await prepared(es, connector_index, database, "a", "b")
    database.publication = None

    error = await failed_streaming(connector_index)

    assert "Streams 'table:public.a', 'table:public.b'" in error
    assert "does not contain the table anymore" in error


async def test_change_stream_hands_on_positions_while_changes_keep_coming(database):
    database.data = {"a": table(1, 2)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    oid = database.oid("a")
    database.changes(
        database.relation("a"),
        *database.transaction(0x1100, update(oid, ("1", "x", "1"))),
        *database.transaction(0x1200, update(oid, ("2", "x", "1"))),
    )

    with patch("connectors.sources.postgresql.cdc.BUSY_POSITION_SECONDS", 0):
        events = await events_until_position(change_stream(database), 0x1200)

    assert [
        event.keys if isinstance(event, KeyBatch) else event for event in events
    ] == [[("1",)], Position(0x1100), [("2",)], Position(0x1200)]


async def test_change_stream_closes_a_connection_that_cannot_start(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    refused = ReplicationServerError({"C": "42704", "M": "publication does not exist"})

    with patch.object(FakeConnection, "start_replication", side_effect=refused):
        with pytest.raises(StreamingResyncRequired):
            await events_until_position(change_stream(database), 0x1100)

    assert [connection.closed for connection in database.connections] == [True]


async def test_change_stream_survives_a_status_update_that_cannot_be_sent(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    database.changes(Keepalive(0x1100, True))
    changes = change_stream(database)
    changes.acknowledge(0x1050)

    with patch.object(FakeConnection, "send_status", side_effect=OSError("closed")):
        events = await events_until_position(changes, 0x1100)

    assert events == [Position(0x1100)]


async def test_ending_a_reader_waits_for_it_to_go(database):
    replication = LogicalReplication(database, "1", CLUSTER_UUID, Mock())
    database.slot = {"active_pid": 4711}
    seen = []

    async def _slot(name):
        seen.append(database.slot and dict(database.slot))
        if len(seen) == 3:
            database.slot["active_pid"] = None
        return database.slot

    async def _terminate(query):
        return [(True,)]

    with patch.object(replication, "slot", _slot):
        with patch.object(database, "rows", side_effect=_terminate) as rows:
            await replication.end_reader(NAME)

    assert len(seen) == 3
    assert rows.await_count == 1


@pytest.mark.parametrize(
    "statement, action",
    [
        (
            "drop slot",
            lambda replication: replication.drop_slot(NAME),
        ),
        (
            "DROP PUBLICATION",
            lambda replication: replication.release(),
        ),
        (
            "CREATE PUBLICATION",
            lambda replication: replication.ensure_publication(["a"]),
        ),
    ],
)
async def test_unexpected_errors_of_the_server_are_passed_on(
    database, statement, action
):
    database.data = {"a": table(1)}
    failure = ProgrammingError(statement, None, ServerError("XX000", "internal error"))
    replication = LogicalReplication(database, "1", CLUSTER_UUID, Mock())
    if statement == "drop slot":
        database.slot = {"active_pid": None}
        target = patch.object(
            database, "rows", AsyncMock(side_effect=[[("{}",)], failure])
        )
    else:
        database.publication = (
            {"all": False, "complete": True, "tables": set()}
            if statement.startswith("DROP")
            else None
        )
        target = patch.object(database, "execute", AsyncMock(side_effect=failure))

    with target, pytest.raises(ProgrammingError, match="internal error"):
        await action(replication)


async def test_full_sync_warns_when_an_unread_slot_can_fill_the_disk(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    database.settings[5] = "-1"
    select(connector_index, streaming=["a"])
    data_source = source(database, selected=["a"])
    data_source.set_logger(Mock())

    streaming = await data_source._streaming_snapshot()
    streaming.close()
    assert "max_slot_wal_keep_size is not set" in str(
        data_source._logger.warning.call_args
    )

    data_source.set_logger(Mock())
    await data_source.discover()
    data_source._logger.warning.assert_not_called()


async def test_change_stream_tells_how_far_the_server_was_read(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    changes = change_stream(database)
    database.changes(Keepalive(0x1100, False, 1_700_000_000.5))

    events = changes.events()
    caught_up = await anext(events)
    await events.aclose()

    assert caught_up == Position(0x1100)
    assert caught_up.source_time == 1_700_000_000.5


async def test_change_stream_is_caught_up_when_the_server_sent_everything(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    changes = change_stream(database)
    database.changes(Keepalive(0x1100, False, 1_700_000_000.5))

    events = changes.events()
    position = await anext(events)
    await events.aclose()

    assert position == Position(0x1100)
    assert position.caught_up
    assert position.source_time == 1_700_000_000.5


async def test_change_stream_is_not_caught_up_by_silence_after_a_commit(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    oid = database.oid("a")
    changes = change_stream(database)
    database.changes(
        database.relation("a"),
        *database.transaction(0x1100, update(oid, ("1", "x", "1"))),
        QUIET,
        Keepalive(0x1200, False),
    )

    events = await events_until_position(changes, 0x1200)

    # The server has not said that it sent everything until its keepalive.
    positions = [event for event in events if isinstance(event, Position)]
    assert positions == [Position(0x1100), Position(0x1200)]
    assert [position.caught_up for position in positions] == [False, True]


async def test_streaming_reports_no_lag_while_the_server_has_nothing_to_send(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.changes(Keepalive(0x1100, False, time.time() - 5))
    _, job_index, task = start_streaming(connector_index)

    await streamed(connector_index, database, 0x1100)
    await until(lambda: job_index.source.get(SYNC_HEALTH, {}).get("caught_up"))

    assert job_index.source[SYNC_HEALTH]["lag_seconds"] == 0
    await stop(task)


async def test_change_stream_is_not_caught_up_while_the_server_holds_back_wal(
    database,
):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    database.wal_end = "0/5000"
    database.standby_slots = "standby_slot"
    logger_ = Mock()
    changes = change_stream(database, logger_=logger_)
    database.changes(
        Keepalive(0x1100, False, 1_700_000_000.5),
        QUIET,
        Keepalive(0x1100, False, 1_700_000_030.5),
    )

    stalled = None
    with (
        patch("connectors.sources.postgresql.cdc.SENDER_STALL_SECONDS", 0),
        patch("connectors.sources.postgresql.cdc.IDLE_POSITION_SECONDS", 0),
    ):
        events = changes.events()
        for _ in range(20):
            event = await anext(events)
            if not event.caught_up:
                stalled = event
                break
        await events.aclose()

    # The server has WAL after what its sender reached and the sender did not move.
    assert stalled == Position(0x1100)
    assert stalled.source_time == 1_700_000_000.5
    (warning,) = [call.args[0] for call in logger_.warning.call_args_list]
    assert "0/1100" in warning
    assert "0/5000" in warning
    assert "synchronized_standby_slots is 'standby_slot'" in warning


async def test_change_stream_is_caught_up_when_the_sender_moves_on(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    database.wal_end = "0/5000"
    logger_ = Mock()
    changes = change_stream(database, logger_=logger_)
    database.changes(
        Keepalive(0x1100, False, 1_700_000_000.5),
        QUIET,
        Keepalive(0x1200, False, 1_700_000_030.5),
    )

    with patch("connectors.sources.postgresql.cdc.SENDER_STALL_SECONDS", 0):
        events = await events_until_position(changes, 0x1200)

    assert all(event.caught_up for event in events if isinstance(event, Position))
    assert events[-1].source_time == 1_700_000_030.5
    logger_.warning.assert_not_called()


def test_commit_message_has_its_commit_time():
    decoded = pgoutput.decode(commit(0x1100))
    assert decoded.end_lsn == 0x1100
    assert decoded.timestamp == pgoutput.POSTGRES_EPOCH


async def test_change_stream_asks_the_server_for_its_clock(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    changes = change_stream(database)
    changes._connection = Mock()

    changes._send_status(reply=True)

    assert changes._connection.send_status.call_args.args[2] is True


def collide_with(database, connector_index):
    """Adds a table whose ids can equal those of the streamed table `user`."""
    database.data["user_role"] = table(5)
    select(connector_index, streaming=["user"], full=["user_role"])


def user_table():
    return FakeTable(
        {"tenant": "role", "id": 5, "name": "a", "updated_at": 1},
        key=("tenant", "id"),
        columns={"tenant": "text"} | COLUMNS,
    )


async def test_full_sync_creates_no_slot_when_ids_can_collide(
    es, connector_index, database
):
    database.data = {"user": user_table()}
    collide_with(database, connector_index)

    error = await failed_full_sync(connector_index)

    assert "table 'user' and table 'user_role'" in error
    assert database.slots == {}
    assert database.executed == []
    assert database.connections == []
    assert es.docs == {}


async def test_streaming_does_not_start_when_ids_can_collide(
    es, connector_index, database
):
    database.data = {"user": user_table()}
    await prepared(es, connector_index, database, "user")
    collide_with(database, connector_index)
    lsn = position(connector_index, "user")

    error = await failed_streaming(connector_index)

    assert "table 'user' and table 'user_role'" in error
    assert database.started_from == []
    assert position(connector_index, "user") == lsn


def replication(database, **kwargs):
    logger = Mock()
    return LogicalReplication(database, "1", CLUSTER_UUID, logger, **kwargs), logger


SYNCED_SLOT = {"failover": True, "synced": True}


@pytest.mark.parametrize(
    "timeline, history, lsn, slot, standby_slots, problem, current",
    [
        pytest.param(1, {}, 0x1000, {}, None, None, 1, id="same-timeline"),
        pytest.param(
            2,
            {1: 0x1000},
            0x1000,
            {},
            None,
            "is no failover slot",
            2,
            id="left-at-the-position-before-17",
        ),
        pytest.param(
            3,
            {1: 0x2000, 2: 0x3000},
            0x1000,
            {"failover": False, "synced": False},
            "standby_1",
            "is no failover slot",
            3,
            id="left-later-without-a-failover-slot",
        ),
        pytest.param(
            2,
            {1: 0x2000},
            0x1000,
            {"failover": True, "synced": False},
            "standby_1",
            "was not synchronized from the old primary",
            2,
            id="failover-slot-that-was-not-synchronized",
        ),
        pytest.param(
            2,
            {1: 0x2000},
            0x1000,
            SYNCED_SLOT,
            "",
            "synchronized_standby_slots is empty",
            2,
            id="primary-does-not-wait-for-its-standby",
        ),
        pytest.param(
            2,
            {1: 0x1000},
            0x1000,
            SYNCED_SLOT,
            "standby_1",
            None,
            2,
            id="synchronized-failover-slot-left-at-the-position",
        ),
        pytest.param(
            3,
            {1: 0x2000, 2: 0x3000},
            0x1000,
            SYNCED_SLOT,
            "standby_1",
            None,
            3,
            id="synchronized-failover-slot-left-later",
        ),
        pytest.param(
            2,
            {1: 0xFFF},
            0x1000,
            SYNCED_SLOT,
            "standby_1",
            "left timeline 1 at 0/FFF",
            2,
            id="left-earlier",
        ),
        pytest.param(
            3,
            {2: 0x5000},
            0x1000,
            SYNCED_SLOT,
            "standby_1",
            "does not continue timeline 1",
            3,
            id="other-past",
        ),
    ],
)
async def test_timeline_problem(
    database, timeline, history, lsn, slot, standby_slots, problem, current
):
    database.timeline = timeline
    database.history = history
    database.slot = slot
    database.standby_slots = standby_slots
    checked, _ = replication(database)

    found = await checked.timeline_problem(
        FakeConnection(database), NAME, SYSTEM, 1, lsn
    )

    assert found[1] == current
    if problem is None:
        assert found[0] is None
    else:
        assert problem in found[0]


async def test_timeline_problem_of_another_cluster(database):
    database.system = "7000000000000000002"
    checked, _ = replication(database)

    problem, _ = await checked.timeline_problem(
        FakeConnection(database), NAME, SYSTEM, 1, 0x1000
    )

    assert "database cluster 7000000000000000002" in problem
    assert SYSTEM in problem


async def test_server_that_does_not_identify_itself_can_not_be_streamed_from(database):
    database.identify_error = ReplicationServerError({"C": "0A000", "M": "no"})
    checked, _ = replication(database)

    with pytest.raises(StreamingSetupError, match="does not tell which cluster"):
        await checked.timeline_problem(
            FakeConnection(database), NAME, SYSTEM, 1, 0x1000
        )


async def test_lost_connection_while_the_server_identifies_itself_is_retried(database):
    database.identify_error = ReplicationServerError({"C": "57P01", "M": "shutdown"})
    checked, _ = replication(database)

    with pytest.raises(ReplicationServerError):
        await checked.timeline_problem(
            FakeConnection(database), NAME, SYSTEM, 1, 0x1000
        )


async def test_full_sync_fails_on_a_server_that_does_not_identify_itself(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    database.identify_error = ReplicationServerError({"C": "0A000", "M": "no"})
    select(connector_index, streaming=["a"])

    assert "does not tell which cluster" in await failed_full_sync(connector_index)
    assert database.slots == {}


async def test_streaming_continues_on_a_new_timeline_with_a_synchronized_failover_slot(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.timeline = 2
    database.history = {1: 0x1000}
    database.slot |= SYNCED_SLOT
    database.standby_slots = "standby_1"
    database.changes(Keepalive(0x1100, False))

    _, job_index, task = start_streaming(connector_index)
    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert streaming_job(connector_index)["position"]["timeline"] == 2
    assert database.started_from == ["0/1000"]


async def test_streaming_needs_a_full_sync_on_a_new_timeline_that_has_its_position(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    database.timeline = 2
    database.history = {1: 0x1000}

    error = await failed_streaming(connector_index)

    assert "left timeline 1 at 0/1000" in error
    assert "is no failover slot" in error
    assert "Run a full sync" in error
    assert database.started_from == []
    assert position(connector_index, "a") is None


@pytest.mark.parametrize(
    "change, reason",
    [
        (
            lambda database: (
                setattr(database, "timeline", 2),
                setattr(database, "history", {1: 0xFFF}),
            ),
            "left timeline 1 at 0/FFF, before the stored position 0/1000",
        ),
        (
            lambda database: setattr(database, "system", "7000000000000000002"),
            "database cluster 7000000000000000002",
        ),
    ],
)
async def test_streaming_needs_a_full_sync_on_a_server_without_its_history(
    es, connector_index, database, change, reason
):
    database.data = {"a": table(1)}
    await prepared(es, connector_index, database, "a")
    change(database)
    # The new primary has written past the stored position.
    database.wal_end = "FF/0"

    error = await failed_streaming(connector_index)

    assert reason in error
    assert "Run a full sync" in error
    assert database.started_from == []
    assert position(connector_index, "a") is None


async def test_interrupted_full_sync_starts_over_on_another_timeline(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4)}
    select(connector_index, streaming=["a"])
    await interrupt_full_sync(es, connector_index, database)
    database.read_ids.clear()
    database.timeline = 2
    database.history = {1: 0x500}
    database.next_lsn = 0x2000

    await full_sync(connector_index)

    assert database.read_ids == ["a_1", "a_2", "a_3", "a_4"]
    assert database.snapshots_exported == 2
    state = streams(connector_index)[stream("a")]["state"]
    assert (state["lsn"], state["timeline"]) == ("0/2000", 2)


async def test_change_stream_ends_a_connection_that_stays_silent(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    database.wal_sender_timeout = 0
    changes = change_stream(database, network_timeout=6)

    with pytest.raises(ConnectionError, match="sent nothing for 6 seconds"):
        async for _ in changes.events():
            pass

    assert [connection.closed for connection in database.connections] == [True]


async def test_change_stream_does_not_count_silence_across_messages(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    database.wal_sender_timeout = 0
    changes = change_stream(database, network_timeout=6)
    database.changes(QUIET, QUIET, Keepalive(0x1100, False), QUIET, QUIET)

    assert Position(0x1100) in await events_until_position(changes, 0x1100)


@pytest.mark.parametrize(
    "network_timeout, wal_sender_timeout, limit",
    [(60, 30000, 60), (60, 300000, 300), (60, 0, 60), (0, 300000, 0)],
)
async def test_silence_limit_follows_the_timeout_of_the_server(
    database, network_timeout, wal_sender_timeout, limit
):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    database.wal_sender_timeout = wal_sender_timeout
    changes = change_stream(database, network_timeout=network_timeout)

    await changes._open()
    changes.close()

    assert changes._silence_limit == limit


BLOCKERS = [
    ("backend", "77", "app", "psql", "idle in transaction", 512),
    ("prepared", "gid-1", "batch", None, None, 7200),
]


@pytest.fixture
def short_slot_waits():
    with (
        patch("connectors.sources.postgresql.cdc.SLOT_WAIT_POLL_SECONDS", 0.01),
        patch("connectors.sources.postgresql.cdc.SLOT_WAIT_NOTICE_SECONDS", 0.02),
        patch("connectors.sources.postgresql.cdc.SLOT_WAIT_REPEAT_SECONDS", 0.02),
    ):
        yield


async def test_slot_that_waits_too_long_names_the_open_transactions(
    database, short_slot_waits
):
    database.slot_wait = asyncio.Event()
    database.blockers = BLOCKERS
    created, logger = replication(database, slot_creation_timeout=0.1)

    with pytest.raises(StreamingSetupError) as error:
        await created.create_slot(NAME)

    message = str(error.value)
    assert f"did not create replication slot '{NAME}' within 0.1 seconds" in message
    assert (
        "backend 77 of user 'app' (application 'psql'), idle in transaction, open for 512 seconds"
        in message
    )
    assert (
        "prepared transaction 'gid-1' of user 'batch', open for 7200 seconds" in message
    )
    warnings = [str(call) for call in logger.warning.call_args_list]
    assert len(warnings) >= 2
    assert all("backend 77 of user 'app'" in warning for warning in warnings)
    assert [connection.closed for connection in database.connections] == [True]
    assert database.slots == {}
    assert database.terminated == [4711]


async def test_slot_is_created_once_the_open_transactions_ended(
    database, short_slot_waits
):
    database.slot_wait = asyncio.Event()
    database.blockers = BLOCKERS[:1]
    created, logger = replication(database, slot_creation_timeout=5)
    asyncio.get_running_loop().call_later(0.06, database.slot_wait.set)

    connection, lsn, snapshot, system, timeline = await created.create_slot(NAME)

    assert (lsn, snapshot, system, timeline) == (FIRST_LSN, "snapshot-1", SYSTEM, 1)
    assert connection.queries == [
        "SET idle_in_transaction_session_timeout = 0",
        f'CREATE_REPLICATION_SLOT "{NAME}" LOGICAL pgoutput',
    ]
    assert not connection.closed
    assert "fails after 5 seconds" in str(logger.warning.call_args)


async def test_slot_wait_without_visible_transactions(database, short_slot_waits):
    database.slot_wait = asyncio.Event()
    database.rows = AsyncMock(side_effect=[[], Exception("down"), Exception("down")])
    created, logger = replication(database, slot_creation_timeout=0.05)

    with pytest.raises(StreamingSetupError, match="pg_prepared_xacts"):
        await created.create_slot(NAME)


def test_blockers_of_other_users_are_described_without_state_and_age():
    assert describe_blockers([("backend", "9", "app", "", None, None)]) == (
        "backend 9 of user 'app'"
    )
    assert describe_blockers([]) == ""


def sized_client(**kwargs):
    client = real_client(**kwargs)
    client.table_columns = AsyncMock()
    return client


BODY = Column("body", "text", "S", None)
PAGE_KEY = Column("id", "integer", "N", 0)


async def test_client_reads_the_columns_again_when_a_statement_no_longer_fits():
    client = sized_client()
    renamed = Column("text", "text", "S", None)
    client.table_columns.side_effect = [[PAGE_KEY, BODY], [PAGE_KEY, renamed]]
    gone = ProgrammingError("SELECT", None, Exception("column body does not exist"))
    read = AsyncMock(
        side_effect=[(["id", "body"], [(1, "a")]), gone, (["id", "text"], [(1, "a")])]
    )

    await client._rows_of("orders", [PAGE_KEY], read)
    assert await client._rows_of("orders", [PAGE_KEY], read) == (
        ["id", "text"],
        [(1, "a")],
    )

    assert client.table_columns.await_count == 2
    assert '"text"' in read.await_args.args[0]


async def test_client_does_not_repeat_a_statement_that_fails_with_fresh_columns():
    client = sized_client()
    client.table_columns.return_value = [PAGE_KEY, BODY]
    read = AsyncMock(side_effect=denied("SELECT"))

    with pytest.raises(ProgrammingError):
        await client._rows_of("orders", [PAGE_KEY], read)

    assert read.await_count == 1


async def test_client_forgets_the_columns_of_a_table_that_changed():
    client = sized_client()
    client.table_columns.return_value = [PAGE_KEY, BODY]
    read = AsyncMock(return_value=(["id", "body"], [(1, "a")]))

    await client._rows_of("orders", [PAGE_KEY], read)
    await client._rows_of("orders", [PAGE_KEY], read)
    assert client.table_columns.await_count == 1

    client.forget_columns("orders")
    client.forget_columns("unknown")
    await client._rows_of("orders", [PAGE_KEY], read)
    assert client.table_columns.await_count == 2


async def test_client_takes_out_and_logs_the_values_above_the_size_limit():
    client = sized_client(max_column_size=1000)
    client.table_columns.return_value = [PAGE_KEY, BODY]
    names = ["id", "body", OVERSIZED_COLUMN, "_sync_position"]
    rows = [(1, "a", [], ["1"]), (2, "cut", ["body"], ["2"]), (3, None, None, ["3"])]
    read = AsyncMock(return_value=(names, rows))

    assert await client._rows_of("orders", [PAGE_KEY], read) == (
        ["id", "body", "_sync_position"],
        [(1, "a", ["1"]), (2, "cut", ["2"]), (3, None, ["3"])],
    )

    (warning,) = [str(call) for call in client._logger.warning.call_args_list]
    assert (
        "Table 'orders', row {'id': 2}: body above the limit of 1000 bytes" in warning
    )


async def test_client_logs_the_first_rows_above_the_size_limit_and_counts_the_rest():
    client = sized_client(max_column_size=1000)
    for key in range(2000):
        client._log_oversized("orders", {"id": key}, ["body"])

    warnings = [str(call) for call in client._logger.warning.call_args_list]
    assert len(warnings) == 12
    assert "row {'id': 9}" in warnings[9]
    assert "1000 rows with a value above the limit" in warnings[10]
    assert "2000 rows" in warnings[11]


async def test_client_reads_a_table_without_a_snapshot_it_cannot_open():
    client = real_client()
    client.engine = Mock(connect=AsyncMock(side_effect=OSError("down")))

    assert await client.table_snapshot() is None
    assert "reading it without one" in str(client._logger.warning.call_args)

    connection = AsyncMock()
    connection.execute.side_effect = OSError("reset")
    client.engine = Mock(connect=AsyncMock(return_value=connection))

    assert await client.table_snapshot() is None
    connection.close.assert_awaited_once()


async def test_client_opens_a_snapshot_that_may_stay_idle():
    client = real_client()
    connection = AsyncMock()
    client.engine = Mock(connect=AsyncMock(return_value=connection))

    snapshot = await client.table_snapshot()

    assert snapshot.connection is connection
    connection.execution_options.assert_awaited_once_with(
        isolation_level="REPEATABLE READ", postgresql_readonly=True
    )
    assert [str(call.args[0]) for call in connection.execute.await_args_list] == [
        "SET LOCAL idle_in_transaction_session_timeout = 0",
        "SELECT 1+1",
    ]
    await snapshot.close()
    await snapshot.close()
    connection.close.assert_awaited_once()


def snapshot_connection(outcome):
    connection = AsyncMock()
    connection.execute = AsyncMock(side_effect=[outcome])
    return connection


async def test_client_reads_a_page_in_the_snapshot_of_its_table():
    client = real_client()
    client._page = AsyncMock()
    result = Mock(keys=Mock(return_value=["id"]), fetchall=Mock(return_value=[(1,)]))
    snapshot = TableSnapshot(snapshot_connection(result))

    assert await client._snapshot_page("SELECT 1", {"key_0": "1"}, snapshot) == (
        ["id"],
        [(1,)],
    )
    client._page.assert_not_awaited()


async def test_client_reads_on_without_a_table_snapshot_that_is_gone():
    client = real_client()
    client._page = AsyncMock(return_value=(["id"], [(2,)]))
    connection = snapshot_connection(OSError("connection reset"))
    snapshot = TableSnapshot(connection)

    assert await client._snapshot_page("SELECT 1", None, snapshot) == (["id"], [(2,)])
    assert await client._snapshot_page("SELECT 1", None, snapshot) == (["id"], [(2,)])

    assert snapshot.connection is None
    connection.close.assert_awaited_once()
    assert connection.execute.await_count == 1
    client._logger.warning.assert_called_once()
    assert "reading the rest of the table as it is now" in str(
        client._logger.warning.call_args
    )


async def test_client_ends_a_table_snapshot_whose_statement_failed():
    client = real_client()
    client._page = AsyncMock()
    connection = snapshot_connection(denied("SELECT"))
    snapshot = TableSnapshot(connection)

    with pytest.raises(ProgrammingError):
        await client._snapshot_page("SELECT 1", None, snapshot)

    assert snapshot.connection is None
    connection.close.assert_awaited_once()
    client._page.assert_not_awaited()


async def test_client_keeps_a_table_snapshot_after_a_value_it_cannot_decode():
    client = real_client()
    connection = snapshot_connection(ValueError("year 10000 is out of range"))
    snapshot = TableSnapshot(connection)

    with pytest.raises(ValueError):
        await client._snapshot_page("SELECT 1", None, snapshot)

    assert snapshot.connection is connection


def test_queries_cut_text_and_leave_out_other_values_above_the_limit():
    queries = PostgreSQLQueries()
    columns = [
        PAGE_KEY,
        BODY,
        Column("title", "character varying", "S", None),
        Column("raw", "bytea", "U", None),
        Column("doc", "jsonb", "U", None),
        Column("tags", "text[]", "A", None),
        Column("ref", "uuid", "U", None),
        Column("day", "date", "D", None),
        Column("amount", "numeric(10,2)", "N", None),
        Column("mood", "mood", "E", None),
    ]
    stored = 'pg_column_size("{0}")'
    large = (
        "(" + stored + " > 1000 OR (" + stored + " > 10 "
        'AND octet_length(CAST("{0}" AS text)) > 1000))'
    )

    assert queries.row_values(columns, [PAGE_KEY], limit=1000) == ", ".join(
        [
            '"id"',
            'CASE WHEN octet_length("body") > 1000 THEN left(CAST("body" AS text), 1000) ELSE "body" END AS "body"',
            'CASE WHEN octet_length("title") > 1000 THEN left(CAST("title" AS text), 1000) ELSE "title" END AS "title"',
            'CASE WHEN octet_length("raw") > 1000 THEN NULL ELSE "raw" END AS "raw"',
            f'CASE WHEN {large.format("doc")} THEN NULL ELSE "doc" END AS "doc"',
            f'CASE WHEN {large.format("tags")} THEN NULL ELSE "tags" END AS "tags"',
            '"ref"',
            '"day"',
            '"amount"',
            '"mood"',
            (
                "array_remove(ARRAY["
                "CASE WHEN octet_length(\"body\") > 1000 THEN 'body' END, "
                "CASE WHEN octet_length(\"title\") > 1000 THEN 'title' END, "
                "CASE WHEN octet_length(\"raw\") > 1000 THEN 'raw' END, "
                f"CASE WHEN {large.format('doc')} THEN 'doc' END, "
                f"CASE WHEN {large.format('tags')} THEN 'tags' END"
                f'], NULL) AS "{OVERSIZED_COLUMN}"'
            ),
        ]
    )


def test_queries_select_every_column_as_it_is_without_a_limit():
    queries = PostgreSQLQueries()

    assert queries.row_values([PAGE_KEY, BODY], [PAGE_KEY], limit=0) is None
    assert queries.row_values([PAGE_KEY, BODY], [PAGE_KEY, BODY], limit=1000) is None
    assert queries.row_values([PAGE_KEY], [], limit=1000) is None


def test_queries_limit_the_values_of_a_joined_table():
    queries = PostgreSQLQueries()
    odd = Column("it's: big", "text", "S", None)

    assert queries.row_values([PAGE_KEY, odd], [PAGE_KEY], alias="t", limit=5) == (
        't."id", CASE WHEN octet_length(t."it\'s\\: big") > 5 '
        'THEN left(CAST(t."it\'s\\: big" AS text), 5) ELSE t."it\'s\\: big" END AS "it\'s\\: big", '
        "array_remove(ARRAY[CASE WHEN octet_length(t.\"it's\\: big\") > 5 THEN 'it''s\\: big' END], NULL) "
        f'AS "{OVERSIZED_COLUMN}"'
    )


async def test_client_limits_the_values_of_pages_and_of_rows_read_by_key():
    client = real_client(max_column_size=1000)
    client.engine = FakeEngine()
    client.table_columns = AsyncMock(return_value=[PAGE_KEY, BODY])
    select = client.queries.row_values([PAGE_KEY, BODY], [PAGE_KEY], limit=1000)
    joined = client.queries.row_values(
        [PAGE_KEY, BODY], [PAGE_KEY], alias="t", limit=1000
    )

    async for _ in client.table_pages("orders", [PAGE_KEY]):
        pass
    await client.rows_by_key("orders", [PAGE_KEY], [("1",)])

    page, by_key = [statement for statement, _ in client.engine.statements]
    assert page.startswith(f"SELECT {select}, ARRAY[")
    assert by_key.startswith(f"SELECT k.*, {joined} FROM (SELECT")


def test_client_bounds_statements_and_connecting():
    assert real_client()._get_connect_args() == {
        "server_settings": {"DateStyle": "ISO, MDY"},
        "command_timeout": 300,
        "timeout": 60,
    }
    assert real_client(query_timeout=0, network_timeout=0)._get_connect_args() == {
        "server_settings": {"DateStyle": "ISO, MDY"}
    }


async def test_reader_of_another_user_is_named_when_it_can_not_be_ended(database):
    database.slots[NAME] = {"confirmed_flush_lsn": "0/1000", "active_pid": 815}
    rows = database.rows

    async def _rows(query):
        if query == database.queries.terminate_backend(pid=815):
            raise denied(query)
        return await rows(query)

    database.rows = _rows
    dropped, _ = replication(database)

    with pytest.raises(StreamingSetupError) as error:
        await dropped.end_reader(NAME)

    assert "read by backend 815 of another user" in str(error.value)
    assert "SELECT pg_terminate_backend(815)" in str(error.value)
    assert NAME in database.slots


async def test_client_says_what_did_not_answer_when_the_driver_times_out():
    client = real_client()
    client.retry_count = 1
    client.engine = Mock(connect=Mock(side_effect=asyncio.TimeoutError()))

    with pytest.raises(TimeoutError, match="did not answer.*within 300 seconds"):
        await client.rows("SELECT 1")
    with pytest.raises(TimeoutError, match="PostgreSQL on .* did not answer"):
        await client.get_cursor("SELECT 1")


def test_row_values_leave_short_character_columns_alone():
    queries = PostgreSQLQueries()
    key = Column("id", "integer", "N", 0)
    short = Column("code", "character varying(10)", "S", None)
    long = Column("body", "character varying(600000)", "S", None)

    assert queries.row_values([key, short], [key], limit=1024 * 1024) is None
    assert 'left(CAST("body" AS text), 1048576)' in queries.row_values(
        [key, long], [key], limit=1024 * 1024
    )


async def test_stream_that_starts_ends_the_worker_that_still_reads_its_slot(database):
    database.data = {"a": table(1)}
    database.slot = {
        "confirmed_flush_lsn": "0/1000",
        "wal_status": "reserved",
        "active_pid": 815,
    }
    changes = change_stream(database)

    await changes._open()
    changes.close()

    assert database.terminated == [815]


async def test_stream_that_reconnects_only_ends_its_own_lost_connection(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    changes = change_stream(database)
    await changes._open()
    changes.close()
    own = changes._backend_pid

    database.slot["active_pid"] = 815
    await changes._open()
    changes.close()
    assert database.terminated == []

    database.slot["active_pid"] = own
    await changes._open()
    changes.close()
    assert database.terminated == [own]


def test_stream_connects_again_after_a_recovery_conflict(database):
    database.data = {"a": table(1)}
    changes = change_stream(database)
    conflict = ReplicationServerError(
        {"C": "40001", "M": "canceling statement due to conflict with recovery"}
    )

    assert changes._retryable(conflict)
    assert not changes._retryable(ReplicationServerError({"C": "42601", "M": "syntax"}))


async def test_full_sync_that_lost_its_slot_deletes_what_it_wrote_for_rows_that_are_gone(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4)}
    select(connector_index, streaming=["a"])
    await interrupt_full_sync(es, connector_index, database)
    assert "xe_public_a_1" in es.docs
    # The delete is in no slot: the slot of the interrupted sync is gone, the next one starts after it.
    database.data["a"].rows.pop(0)
    database.slot = None
    database.next_lsn = 0x2000

    await full_sync(connector_index)

    assert set(es.docs) == {"xe_public_a_2", "xe_public_a_3", "xe_public_a_4"}
    assert position(connector_index, "a") == "0/2000"


async def test_reader_that_does_not_end_is_asked_again(database):
    replication = LogicalReplication(database, "1", CLUSTER_UUID, Mock())
    database.slot = {"active_pid": 4711}
    asked = []

    async def _rows(query):
        if query.startswith("SELECT pg_terminate_backend("):
            asked.append(query)
            if len(asked) == 2:
                database.slot["active_pid"] = None
            return [(True,)]
        return [(json.dumps(database.slot),)]

    with (
        patch.object(database, "rows", side_effect=_rows),
        patch("connectors.sources.postgresql.cdc.SLOT_TERMINATE_AGAIN", 0.05),
    ):
        await replication.end_reader(NAME)

    assert len(asked) == 2


async def test_client_repeats_a_statement_when_the_table_changed_after_its_columns_were_read():
    client = sized_client()
    renamed = Column("text", "text", "S", None)
    client.table_columns.side_effect = [[PAGE_KEY, BODY], [PAGE_KEY, renamed]]
    gone = ProgrammingError("SELECT", None, Exception("column body does not exist"))
    read = AsyncMock(side_effect=[gone, (["id", "text"], [(1, "a")])])

    assert await client._rows_of("orders", [PAGE_KEY], read) == (
        ["id", "text"],
        [(1, "a")],
    )
    assert read.await_count == 2


async def test_client_gives_up_on_a_table_that_keeps_changing():
    client = sized_client()
    client.table_columns.side_effect = [
        [PAGE_KEY, Column(f"c{n}", "text", "S", None)] for n in range(10)
    ]
    read = AsyncMock(side_effect=denied("SELECT"))

    with pytest.raises(ProgrammingError):
        await client._rows_of("orders", [PAGE_KEY], read)

    assert read.await_count == 4


async def test_streaming_writes_the_deconflicted_ids_of_a_full_sync(
    es, connector_index, database
):
    database.data = {"user": user_table(), "user_role": table(5, 6)}
    select(connector_index, streaming=["user", "user_role"])
    await full_sync(connector_index, deconflicted_ids=True)
    assert set(es.docs) == {
        "xe_public_user_role_5",
        "xe_public_user%5Frole_5",
        "xe_public_user%5Frole_6",
    }
    full_sync_doc = dict(es.docs["xe_public_user%5Frole_6"])

    database.data["user"].rows[0]["name"] = "changed"
    database.data["user"].rows.append(
        {"tenant": "role", "id": 6, "name": "b", "updated_at": 1}
    )
    database.data["user_role"].rows.pop(0)
    database.data["user_role"].rows[0]["name"] = "changed"
    user, user_role = database.oid("user"), database.oid("user_role")
    database.changes(
        database.relation("user"),
        database.relation("user_role"),
        *database.transaction(
            0x1100,
            update(user, ("role", "5", "changed", "1")),
            insert(user, "role", "6", "b", "1"),
            delete(user_role, "5", None, None),
            update(user_role, ("6", "changed", "1")),
        ),
    )
    _, _, task = start_streaming(connector_index, deconflicted_ids=True)

    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert {doc_id: doc["table"] for doc_id, doc in es.docs.items()} == {
        "xe_public_user_role_5": "user",
        "xe_public_user_role_6": "user",
        "xe_public_user%5Frole_6": "user_role",
    }
    assert es.docs["xe_public_user_role_5"]["public_user_name"] == "changed"
    changed = es.docs["xe_public_user%5Frole_6"]
    assert changed["public_user_role_name"] == "changed"
    ignored = ("public_user_role_name", "_timestamp", "_sync_snapshot")
    assert {key: value for key, value in changed.items() if key not in ignored} == {
        key: value for key, value in full_sync_doc.items() if key not in ignored
    }
    assert all(
        stream_["state"]["deconflicted_ids"] is True
        for stream_ in streams(connector_index).values()
    )


@pytest.mark.parametrize("before, after", [(False, True), (True, False)])
async def test_streaming_needs_a_full_sync_after_the_id_setting_changed(
    es, connector_index, database, before, after
):
    database.data = {"emp_table": table(1, 2), "plain": table(1)}
    select(connector_index, streaming=["emp_table"], full=["plain"])
    await full_sync(connector_index, deconflicted_ids=before)
    docs = dict(es.docs)
    oid = database.oid("emp_table")
    database.data["emp_table"].rows.append(row(3))
    database.changes(
        database.relation("emp_table"),
        *database.transaction(0x1100, insert(oid, "3", "x", "1")),
    )

    _, job_index, task = start_streaming(connector_index, deconflicted_ids=after)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert (
        "Stream 'table:public.emp_table' can't continue from the stored position: "
        f"'Deconflicted document ids' was turned {'on' if after else 'off'} and the documents have the ids from before. Run a full sync."
    ) in job_index.source["error"]
    assert position(connector_index, "emp_table") is None
    assert streams(connector_index)[stream("plain")]["state"] is not None
    assert database.started_from == []
    assert es.docs == docs

    await full_sync(connector_index, deconflicted_ids=after)

    table_name = "emp%5Ftable" if after else "emp_table"
    assert set(es.docs) == {
        f"xe_public_{table_name}_1",
        f"xe_public_{table_name}_2",
        f"xe_public_{table_name}_3",
        "xe_public_plain_1",
    }
    state = streams(connector_index)[stream("emp_table")]["state"]
    assert len(database.connections) == 2
    assert state.get("deconflicted_ids", False) is after

    database.data["emp_table"].rows.pop(0)
    lsn = int(state["lsn"].split("/")[1], 16) + 0x100
    database.stream.clear()
    database.changes(
        database.relation("emp_table"),
        *database.transaction(lsn, delete(oid, "1", None, None)),
    )
    _, _, task = start_streaming(connector_index, deconflicted_ids=after)
    await streamed(connector_index, database, lsn)
    await stop(task)

    assert set(es.docs) == {
        f"xe_public_{table_name}_2",
        f"xe_public_{table_name}_3",
        "xe_public_plain_1",
    }


async def test_streaming_hashes_an_over_long_deconflicted_id_as_the_full_sync_does(
    es, connector_index, database
):
    def item(tenant, name="a"):
        return {"tenant": tenant, "id": 5, "name": name, "updated_at": 1}

    long_tenant, other_tenant = "é" * 300, "€" * 200
    database.data = {
        "user": FakeTable(
            item(long_tenant),
            item(other_tenant),
            key=("tenant", "id"),
            columns={"tenant": "text"} | COLUMNS,
        )
    }
    select(connector_index, streaming=["user"])
    await full_sync(connector_index, deconflicted_ids=True)
    updated, deleted = (
        deconflicted_id(["xe", "public"], ["user"], [tenant, 5])
        for tenant in (long_tenant, other_tenant)
    )
    assert set(es.docs) == {updated, deleted}
    assert updated.startswith("hash:") and deleted.startswith("hash:")

    rows = database.data["user"].rows
    rows[0]["name"] = "changed"
    rows.pop(1)
    oid = database.oid("user")
    database.changes(
        database.relation("user"),
        *database.transaction(
            0x1100,
            update(oid, (long_tenant, "5", "changed", "1")),
            delete(oid, other_tenant, "5", None, None),
        ),
    )
    _, _, task = start_streaming(connector_index, deconflicted_ids=True)
    await streamed(connector_index, database, 0x1100)
    await stop(task)

    assert set(es.docs) == {updated}
    assert es.docs[updated]["public_user_name"] == "changed"


async def test_streaming_keeps_the_position_of_a_table_the_user_may_not_read(
    es, connector_index, database
):
    """A table whose SELECT is taken away for a while is still the table the position belongs to."""
    database.data = {"a": table(1), "b": table(1)}
    await prepared(es, connector_index, database, "a", "b")
    database.hidden.add("a")

    error = await failed_streaming(connector_index)

    assert "may not read table 'a'" in error
    assert "full sync" not in error
    entry = stream_entry(connector_index, "a")
    assert entry.get("snapshot") != "pending"
    assert (entry.get("start_position") or {"state": True})["state"] is not None
    assert position(connector_index, "a") == "0/1000"
    assert position(connector_index, "b") == "0/1000"


def change_slot_after(database, rows_read, **changes):
    """Changes the slot of the full sync once it read that many rows."""
    original = database.rows

    async def rows(query):
        if len(database.read_ids) >= rows_read and database.slot is not None:
            database.slot.update(changes)
        return await original(query)

    database.rows = rows


@pytest.fixture
def frequent_slot_checks():
    with patch("connectors.sources.postgresql.cdc.SLOT_CHECK_SECONDS", 0):
        yield


async def test_full_sync_stops_as_soon_as_its_slot_is_lost(
    es, connector_index, database, frequent_slot_checks
):
    database.data = {"a": table(*range(1, 21))}
    database.wal_limit = 64
    select(connector_index, streaming=["a"])
    change_slot_after(database, 4, wal_status="lost", invalidation_reason="wal_removed")

    error = await failed_full_sync(connector_index)

    assert f"Replication slot '{NAME}' was invalidated (wal_removed)" in error
    assert "It stops after" in error and "rows in" in error
    assert "max_slot_wal_keep_size, which is 64.0 MB" in error
    assert "Raise max_slot_wal_keep_size for the time of the first full sync" in error
    assert len(database.read_ids) < 20
    assert streaming_job(connector_index) is None


async def test_full_sync_reads_on_while_its_slot_is_fine(
    es, connector_index, database, frequent_slot_checks
):
    database.data = {"a": table(*range(1, 9))}
    select(connector_index, streaming=["a"])

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", *range(1, 9))


async def test_full_sync_stops_when_its_slot_was_dropped(
    es, connector_index, database, frequent_slot_checks
):
    database.data = {"a": table(*range(1, 21))}
    select(connector_index, streaming=["a"])
    original = database.rows

    async def rows(query):
        if len(database.read_ids) >= 4:
            database.slots.clear()
        return await original(query)

    database.rows = rows

    error = await failed_full_sync(connector_index)

    assert f"Replication slot '{NAME}' was dropped while the full sync read" in error
    assert len(database.read_ids) < 20


async def test_full_sync_names_the_standby_setting_when_a_conflict_ended_its_slot(
    es, connector_index, database, frequent_slot_checks
):
    database.data = {"a": table(*range(1, 21))}
    select(connector_index, streaming=["a"])
    change_slot_after(database, 4, conflicting=True)

    error = await failed_full_sync(connector_index)

    assert "hot_standby_feedback = on" in error
    assert "max_slot_wal_keep_size" not in error


async def read_with_watch(database, data_source):
    """Reads a full sync of the source and returns the health issues it named after every row."""
    issues = []
    async for _ in data_source.get_docs():
        issues.append(data_source.health_issues())
    return issues


def logged(mock):
    return [str(call.args[0]) for call in mock.call_args_list]


async def test_full_sync_warns_once_when_its_slot_runs_out_of_wal(
    database, frequent_slot_checks
):
    database.data = {"a": table(*range(1, 13))}
    database.wal_limit = 64
    database.wal_growth = 16 * 1024 * 1024
    data_source = source(database, selected=["a"])
    data_source.set_logger(Mock())
    change_slot_after(database, 4, safe_wal_size=1024 * 1024)

    issues = await read_with_watch(database, data_source)

    warnings = [
        text for text in logged(data_source._logger.warning) if "WAL left" in text
    ]
    assert len(warnings) == 1
    assert "has 1.0 MB of WAL left before PostgreSQL invalidates it" in warnings[0]
    assert "which is 64.0 MB" in warnings[0]
    assert issues[0] == [] and issues[-1] == ["replication_slot_at_risk"]
    assert data_source.health_issues() == []


async def test_full_sync_warns_about_an_unreserved_slot_and_says_when_it_recovered(
    database, frequent_slot_checks
):
    database.data = {"a": table(*range(1, 13))}
    data_source = source(database, selected=["a"])
    data_source.set_logger(Mock())
    original = database.rows

    async def rows(query):
        if database.slot is not None:
            read = len(database.read_ids)
            database.slot["wal_status"] = "unreserved" if 4 <= read < 8 else "reserved"
        return await original(query)

    database.rows = rows

    await read_with_watch(database, data_source)

    warnings = [
        text
        for text in logged(data_source._logger.warning)
        if "invalidates it at its next checkpoint" in text
    ]
    assert len(warnings) == 1
    assert [
        text for text in logged(data_source._logger.info) if "no longer at risk" in text
    ] == [f"Replication slot '{NAME}' of this full sync is no longer at risk"]


async def estimate(database, tables=("a",)):
    logger_ = Mock()
    replication = LogicalReplication(database, "1", CLUSTER_UUID, logger_)
    await SlotWatch(replication, NAME, logger_).estimate(list(tables))
    return logger_


async def test_full_sync_warns_at_the_start_when_the_server_keeps_less_wal_than_the_read_takes(
    database,
):
    database.data = {"a": table(1)}
    database.analyzed = {"a": 100_000_000}
    database.wal_limit = 64
    database.wal_growth = 1024 * 1024

    logger_ = await estimate(database)

    (warning,) = logged(logger_.warning)
    assert "The handover of this full sync to streaming is at risk" in warning
    assert "1 tables with about 100000000 rows" in warning
    assert "9 hours 15 minutes at the assumed 3000 rows a second" in warning
    assert "max_slot_wal_keep_size = 64.0 MB" in warning


async def test_full_sync_says_at_the_start_that_the_wal_it_keeps_is_enough(database):
    database.data = {"a": table(1, 2, 3)}
    database.wal_growth = 1024

    logger_ = await estimate(database)

    logger_.warning.assert_not_called()
    (info,) = logged(logger_.info)
    assert "max_slot_wal_keep_size = 1.0 GB" in info and "enough for" in info


async def test_full_sync_says_once_that_an_unlimited_slot_fills_the_disk(database):
    database.data = {"a": table(1)}
    database.analyzed = {"a": -1}
    database.wal_limit = -1
    database.wal_growth = 1024 * 1024

    logger_ = await estimate(database)

    logger_.warning.assert_not_called()
    (info,) = logged(logger_.info)
    assert "max_slot_wal_keep_size is not limited" in info
    assert "which the disk of the server has to hold" in info
    # A table that was never analyzed is estimated from its size.
    assert f"about {8192 // 150} rows" in info


async def test_full_sync_reads_when_the_estimate_fails(es, connector_index, database):
    database.data = {"a": table(1, 2)}
    database.sizes_error = RuntimeError("no statistics")
    select(connector_index, streaming=["a"])

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2)


async def test_health_of_a_full_sync_names_a_slot_at_risk(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    select(connector_index, streaming=["a"])
    runner, _ = create_job(connector_index)
    data_source = source(database, selected=["a"])
    runner.data_provider = data_source
    assert runner._sync_health()["issues"] == []

    data_source._slot_watch = Mock(
        issues=Mock(return_value=["replication_slot_at_risk"])
    )

    health = runner._sync_health()
    assert health["issues"] == ["replication_slot_at_risk"]
    assert health["status"] == "degraded"
