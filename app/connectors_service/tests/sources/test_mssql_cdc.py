#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs streaming, full and incremental sync jobs of the Microsoft SQL Server source
through the real job runner, extractor and sink, against tables, change tables and
an Elasticsearch index in memory.

The fake database keeps change tables the way the capture job of SQL Server writes
them and answers the statements of `MSSQLQueries.cdc_changes`, so the paging of the
real client runs too.
"""

import asyncio
import copy
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.catalog import (
    SYNC_MODE_FULL,
    SYNC_MODE_INCREMENTAL,
    SYNC_MODE_STREAMING,
)
from connectors_sdk.source import STREAM_FIELD
from sqlalchemy.exc import ProgrammingError

from connectors.catalog import NOT_DISCOVERED, CatalogPublisher
from connectors.checkpoints import CHECKPOINT_KEY
from connectors.protocol import JobStatus, JobType
from connectors.sources.mssql import MSSQLClient, MSSQLDataSource, MSSQLQueries
from connectors.sources.mssql.cdc import (
    CaptureInstance,
    ChangeRow,
    InvalidCdcPositionError,
    Position,
    decrement_lsn,
    increment_lsn,
    instance_to_read,
    lsn_text,
    parse_lsn,
    table_instances,
)
from connectors.streaming_state import (
    pending_stream,
    start_position,
    stream_definition,
)
from connectors.sync_job_runner import SyncJobRunner
from tests.sources.support import create_source
from tests.sources.test_sql_checkpointing import (
    MSSQL,
    FakeDatabase,
    FakeTable,
    Sync,
    row,
    table,
)
from tests.test_checkpointing import (
    INDEX,
    INDEX_UUID,
    FakeElasticsearch,
    FakeIndex,
    crash,
    real_sleep,
    snapshot_streams,
    streaming_job,
    take_snapshots,
    until,
)
from tests.test_streaming import kill

DELETE, INSERT, UPDATE_OLD, UPDATE_NEW = 1, 2, 3, 4
MISSING_CHANGE_TABLE = ProgrammingError(
    statement="SELECT", params=None, orig=Exception("Invalid object name")
)
CHANGES_AFTER_TRANSACTION = re.compile(
    r"\[__\$start_lsn\] > (0x\w+) AND \[__\$start_lsn\] <= (0x\w+)$"
)
CHANGES_IN_TRANSACTION = re.compile(
    r"\[__\$start_lsn\] = (0x\w+) AND \[__\$command_id\] >= (\d+) "
    r"AND \(\[__\$command_id\] > \2 OR \[__\$seqval\] > (0x\w+) "
    r"OR \(\[__\$seqval\] = \3 AND \[__\$operation\] > (\d)\)\)$"
)
CHANGES = re.compile(
    r"SELECT TOP \((\d+)\) \[__\$start_lsn\], \[__\$command_id\], \[__\$seqval\], \[__\$operation\](.*) "
    r"FROM \[cdc\]\.\[(.+)_CT\] WHERE (.+) "
    r"ORDER BY \[__\$start_lsn\], \[__\$command_id\], \[__\$seqval\], \[__\$operation\]$"
)


def lsn(number):
    return number.to_bytes(10, "big")


def position(number, **row_):
    return Position(lsn(number), ChangeRow(**row_) if row_ else None).to_state()


@dataclass
class FakeCaptureInstance:
    name: str
    start_lsn: bytes
    columns: list
    changes: list = field(default_factory=list)


class FakeCdcDatabase(FakeDatabase):
    """A database with change data capture.

    `insert`, `update` and `delete` change a table and are captured for every
    capture instance of it, each in its own transaction unless `transaction` is open.
    """

    def __init__(self):
        super().__init__(MSSQL)
        self.cdc_enabled = True
        self.cdc_readable = True
        self.sees_capture_job = True
        self.capture_job_runs = True
        self.seconds_since_scan = 1
        # Seconds since the capture job last ended a scan, and since it last ended one that found nothing.
        self.scans = (1.0, 1.0)
        self.instances = {}
        self.modified = {}
        self.log_lsn = 100
        self.max_lsn = None
        self.max_lsn_reads = 0
        self.change_statements = []
        self.read_changes = []
        self.before_change_page = None
        self.after_change_page = None
        self._transaction = None

    cdc_change_pages = MSSQLClient.cdc_change_pages

    def enable_cdc(self, table_name, name=None, columns=None):
        self.log_lsn += 1
        instance = FakeCaptureInstance(
            name or f"dbo_{table_name}",
            lsn(self.log_lsn),
            columns or list(self.data[table_name].column_types),
        )
        self.instances.setdefault(table_name, []).append(instance)
        self._captured()
        return instance

    def disable_cdc(self, table_name, name=None):
        self.instances[table_name] = [
            instance
            for instance in self.instances[table_name]
            if name is not None and instance.name != name
        ]

    def add_column(self, table_name, name):
        fake_table = self.data[table_name]
        fake_table.column_types = fake_table.column_types | {name: str}
        for existing in fake_table.rows:
            existing[name] = None
        self.modified[table_name] = self.modified.get(table_name, 0) + 1

    def cleanup(self, table_name, low_water_mark):
        for instance in self.instances[table_name]:
            instance.start_lsn = lsn(low_water_mark)
            instance.changes = [
                change
                for change in instance.changes
                if change[0] >= lsn(low_water_mark)
            ]

    def capture(self):
        self.max_lsn = lsn(self.log_lsn)

    def _captured(self):
        if self.capture_job_runs:
            self.capture()

    @contextmanager
    def transaction(self):
        self._transaction = []
        yield
        changes, self._transaction = self._transaction, None
        self._commit(changes)

    def _change(self, *changes):
        if self._transaction is not None:
            self._transaction.extend(changes)
        else:
            self._commit(changes)

    def _commit(self, changes):
        self.log_lsn += 1
        for command_id, (table_name, seqval, operation, values) in enumerate(
            changes, start=1
        ):
            if operation == UPDATE_NEW:
                command_id -= 1
            for instance in self.instances.get(table_name, []):
                instance.changes.append(
                    (
                        lsn(self.log_lsn),
                        command_id,
                        lsn(seqval if seqval is not None else command_id),
                        operation,
                        [values.get(column) for column in instance.columns],
                    )
                )
        self._captured()

    def _find(self, table_name, key):
        fake_table = self.data[table_name]
        key = key if isinstance(key, tuple) else (key,)
        return next(
            existing
            for existing in fake_table.rows
            if tuple(existing[name] for name in fake_table.key) == key
        )

    def insert(self, table_name, new):
        self.data[table_name].rows.append(new)
        self._change((table_name, None, INSERT, dict(new)))

    def delete(self, table_name, key):
        old = self._find(table_name, key)
        self.data[table_name].rows.remove(old)
        self._change((table_name, None, DELETE, dict(old)))

    def update(self, table_name, key, in_place=False, **values):
        """SQL Server logs an update of a key column as a delete and an insert, `in_place` logs it as an update."""
        existing = self._find(table_name, key)
        old = dict(existing)
        existing.update(values)
        if set(values) & set(self.data[table_name].key) and not in_place:
            self._change(
                (table_name, 1, DELETE, old), (table_name, 1, INSERT, dict(existing))
            )
        else:
            self._change(
                (table_name, None, UPDATE_OLD, old),
                (table_name, None, UPDATE_NEW, dict(existing)),
            )

    def shift_keys(self, table_name, *keys):
        """`UPDATE ... SET id = id + 1` on a heap: every delete is logged before the inserts, a row keeps one sequence value."""
        rows_ = [self._find(table_name, key) for key in keys]
        deletes = [
            (table_name, seqval, DELETE, dict(existing))
            for seqval, existing in enumerate(rows_, start=1)
        ]
        for existing in rows_:
            existing["id"] += 1
        inserts = [
            (table_name, seqval, INSERT, dict(existing))
            for seqval, existing in enumerate(rows_, start=1)
        ]
        self._change(*deletes, *inserts)

    async def cdc_access(self):
        return self.cdc_enabled, self.cdc_readable, self.sees_capture_job

    async def capture_instances(self):
        return {
            table_name: [
                CaptureInstance(
                    instance.name, instance.start_lsn, self.modified.get(table_name)
                )
                for instance in instances
            ]
            for table_name, instances in self.instances.items()
            if instances and table_name not in self.hidden
        }

    def _instance(self, name):
        return next(
            (
                instance
                for instances in self.instances.values()
                for instance in instances
                if instance.name == name
            ),
            None,
        )

    async def captured_columns(self, capture_instance):
        return list(self._instance(capture_instance).columns)

    async def capture_instance_start_lsn(self, capture_instance):
        instance = self._instance(capture_instance)
        return None if instance is None else instance.start_lsn

    async def cdc_max_lsn(self):
        self.max_lsn_reads += 1
        if self.max_lsn is None:
            return None, None, None
        return self.max_lsn, datetime(2026, 1, 2, 3, 4, 5), 1.5

    async def seconds_since_capture_scan(self):
        return self.seconds_since_scan

    async def capture_scans(self):
        return self.scans

    async def _page(self, query, parameters=None):
        limit, columns, name, where = CHANGES.match(query).groups()
        if self.before_change_page is not None:
            self.before_change_page()
        instance = self._instance(name)
        if instance is None:
            raise MISSING_CHANGE_TABLE
        columns = re.findall(r"\[(\w+)\]", columns)
        self.change_statements.append((name, where))

        after = CHANGES_AFTER_TRANSACTION.match(where)
        if after:
            from_lsn, to_lsn = (parse_lsn(text) for text in after.groups())
            selected = [
                change for change in instance.changes if from_lsn < change[0] <= to_lsn
            ]
        else:
            in_lsn, command_id, seqval, operation = CHANGES_IN_TRANSACTION.match(
                where
            ).groups()
            last = (int(command_id), parse_lsn(seqval), int(operation))
            selected = [
                change
                for change in instance.changes
                if change[0] == parse_lsn(in_lsn) and change[1:4] > last
            ]

        rows_ = [
            (
                *change[:4],
                *(change[4][instance.columns.index(column)] for column in columns),
            )
            for change in sorted(selected, key=lambda change: change[:4])[: int(limit)]
        ]
        self.read_changes += [
            (name, int.from_bytes(row_[0], "big"), row_[1]) for row_ in rows_
        ]
        if self.after_change_page is not None:
            self.after_change_page()
        await real_sleep(0)
        return None, rows_


class CdcSync(Sync):
    def start(self, **config):
        """Starts a streaming job, which runs until it fails or the test stops it."""
        runner, job_index = self.create_job(job_type=JobType.STREAMING, **config)
        job_index.content_sync_waiting_or_running = AsyncMock(return_value=False)
        # A failed job is started again by the scheduler.
        job_index.source["status"] = JobStatus.PENDING.value
        return job_index, asyncio.create_task(runner.execute())

    async def failed(self, **config):
        job_index, task = self.start(**config)
        await task
        assert job_index.source["status"] == JobStatus.ERROR.value
        return job_index.source["error"]

    def state(self, table_name):
        return self.streams()[self.stream(table_name)]["state"]

    def position(self, table_name):
        return (self.state(table_name) or {}).get("cdc")

    def lsn(self, table_name):
        return int(self.position(table_name)["lsn"], 16)

    def caught_up(self, *table_names):
        """Whether the saved positions are at the end of the last transaction."""
        return all(
            (self.position(table_name) or {}).get("lsn")
            == lsn_text(lsn(self.database.log_lsn))
            and "command_id" not in self.position(table_name)
            for table_name in table_names
        )

    def snapshot_taken(self, table_name):
        """Leaves the streaming job as a full sync does that read the table."""
        self.create_job(job_type=JobType.STREAMING)
        name = self.stream(table_name)
        state = {"cdc": position(1)}
        self.connector_index.source["sync_cursor"] = {
            "checkpoint": {
                "destination": f"{INDEX}/{INDEX_UUID}",
                "streams": [{"stream": name, "state": state, "complete": True}],
                "completed_snapshot": "a full sync",
                "snapshot": None,
            }
        }
        streaming_job(self.connector_index)["streams"][name] = pending_stream(
            stream_definition(name)
        ) | {
            "snapshot": "done",
            "start_position": start_position(
                "a full sync", state, f"{INDEX}/{INDEX_UUID}"
            ),
        }

    def store_position(self, table_name, cdc):
        job = take_snapshots(self.connector_index, MSSQLDataSource)
        job["position"] = (job["position"] or {}) | {self.stream(table_name): cdc}

    def select(self, **modes):
        self.connector_index.source["selected_streams"] = [
            {"name": self.stream(table_name), "sync_mode": mode}
            for table_name, mode in modes.items()
        ]

    def expected(self, *table_names):
        """The documents a full sync writes for the rows the tables have now."""
        return {
            self.id(table_name, *(existing[name] for name in fake_table.key)): {
                self.field(table_name, column): value
                for column, value in existing.items()
                if value is not None
            }
            for table_name in table_names or self.database.data
            for fake_table in [self.database.data[table_name]]
            for existing in fake_table.rows
        }


def indexed(es):
    """The column values of every document, without the columns that are null."""
    return {
        doc_id: {
            name: value
            for name, value in doc.items()
            if name.startswith("dbo_") and value is not None
        }
        for doc_id, doc in es.docs.items()
    }


async def stop(task):
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


@pytest.fixture(autouse=True)
def no_waiting():
    async def _yield(*_, **__):
        await real_sleep(0)

    with patch.object(asyncio, "sleep", _yield):
        yield


@pytest.fixture(autouse=True)
def small_pages():
    with (
        patch("connectors.sources.shared.database.sql_source.CHECKPOINT_ROWS", 2),
        patch("connectors.sources.mssql.datasource.CDC_PAGE_ROWS", 2),
    ):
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
    return FakeCdcDatabase()


@pytest.fixture
def sync(database):
    connector_index = FakeIndex(
        {
            "index_name": INDEX,
            "service_type": "mssql",
            "status": "connected",
            "last_sync_status": "completed",
            "features": {
                "incremental_sync": {"enabled": True},
                "streaming_sync": {"enabled": True},
                "sync_rules": {"basic": {"enabled": True}},
            },
            "sync_cursor": None,
            "scheduling": {"streaming": {"enabled": True}},
        }
    )
    with patch(MSSQL.client, database.client):
        yield CdcSync(MSSQL, database, connector_index)


@pytest.fixture
def orders(database):
    """A table with change data capture."""
    database.data["orders"] = table(1, 2, 3)
    database.enable_cdc("orders")
    return "orders"


async def test_full_sync_stores_the_last_captured_lsn_with_every_captured_table(
    es, sync, database, orders
):
    database.data["plain"] = table(1)
    database.insert("orders", row(4))
    captured = database.log_lsn

    await sync.full()

    assert sync.state("orders") == {
        "pk": ["4"],
        "cursor": {"column": "updated_at", "value": "1", "pk": None},
        "cdc": position(captured),
    }
    # A sync that continues this one after an interruption finds the position with whatever table was saved.
    assert sync.state("plain")["cdc"] == position(captured)


async def test_full_sync_takes_the_position_before_it_reads_the_table(
    es, sync, database, orders
):
    started_at = database.log_lsn
    read_ids = database.read_ids

    class ChangesWhileReading(list):
        def __iadd__(self, ids):
            if not self:
                database.insert("orders", row(9))
            return super().__iadd__(ids)

    database.read_ids = ChangesWhileReading(read_ids)

    await sync.full()

    assert sync.position("orders") == position(started_at)


async def test_full_sync_stores_no_position_without_access_to_change_data_capture(
    es, sync, database, orders
):
    database.cdc_readable = False

    await sync.full()

    assert sync.state("orders") == {
        "pk": ["3"],
        "cursor": {"column": "updated_at", "value": "1", "pk": None},
    }


async def test_full_sync_starts_at_the_capture_instance_while_nothing_is_captured(
    es, sync, database
):
    database.capture_job_runs = False
    database.data["orders"] = table(1)
    instance = database.enable_cdc("orders")
    assert database.max_lsn is None

    await sync.full()

    assert (
        sync.position("orders")
        == Position(decrement_lsn(instance.start_lsn)).to_state()
    )

    database.insert("orders", row(2))
    database.capture()
    _, task = sync.start()
    await until(lambda: indexed(es) == sync.expected())
    await stop(task)


async def test_full_sync_starts_at_a_capture_instance_the_capture_job_has_not_reached(
    es, sync, database
):
    database.data = {"old": table(1), "orders": table(1)}
    database.enable_cdc("old")
    database.capture_job_runs = False
    instance = database.enable_cdc("orders")
    assert database.max_lsn < instance.start_lsn

    await sync.full()

    assert (
        sync.position("orders")
        == Position(decrement_lsn(instance.start_lsn)).to_state()
    )
    assert sync.position("old") == Position(database.max_lsn).to_state()


async def test_interrupted_full_sync_keeps_the_position_it_started_with(
    es, sync, database, orders
):
    database.data["orders"] = table(1, 2, 3, 4, 5, 6)
    started_at = database.log_lsn
    es.hold(sync.id("orders", 5))

    runner, _ = sync.create_job()
    job = asyncio.create_task(runner.execute())
    await until(
        lambda: (
            (snapshot_streams(sync.connector_index).get(sync.stream("orders")) or {})
            .get("state", {})
            .get("pk")
            == ["4"]
        )
    )
    await crash(job, sync.connector_index, es)

    database.update("orders", 1, name="changed after it was read")
    await sync.full()

    assert sync.position("orders") == position(started_at)

    _, task = sync.start()
    await until(lambda: indexed(es) == sync.expected())
    await stop(task)


async def crash_before_the_checkpoint_of(sync, es, table_name):
    """Runs a full sync until the documents of the first rows of a table are written, and kills it with the checkpoints of the tables before it saved."""
    save = SyncJobRunner._save_cursor
    reached = asyncio.Event()

    async def save_until_the_table(self, cursor):
        if reached.is_set():
            msg = "Elasticsearch is gone"
            raise ConnectionError(msg)
        snapshot = (cursor or {}).get(CHECKPOINT_KEY, {}).get("snapshot") or {}
        streams = snapshot.get("streams", [])
        if any(stream["stream"] == sync.stream(table_name) for stream in streams):
            # The state of the save before this one, which the checkpoint interval skipped.
            earlier = copy.deepcopy(cursor)
            earlier[CHECKPOINT_KEY]["snapshot"]["streams"] = [
                stream
                for stream in streams
                if stream["stream"] != sync.stream(table_name)
            ]
            await save(self, earlier)
            reached.set()
            await asyncio.Event().wait()
        await save(self, cursor)

    with patch.object(SyncJobRunner, "_save_cursor", save_until_the_table):
        runner, _ = sync.create_job()
        job = asyncio.create_task(runner.execute())
        await until(reached.is_set)
        await crash(job, sync.connector_index, es)
    assert sync.stream(table_name) not in snapshot_streams(sync.connector_index)
    assert sync.id(table_name, 1) in es.docs


async def test_continued_full_sync_keeps_the_position_for_a_table_without_a_checkpoint(
    es, sync, database, orders
):
    database.data["parcels"] = table(1, 2)
    database.enable_cdc("parcels")
    started_at = database.log_lsn
    await crash_before_the_checkpoint_of(sync, es, "parcels")
    assert snapshot_streams(sync.connector_index)[sync.stream("orders")]["complete"]

    # The row is gone when the next sync reads the table, and its document has the id of the snapshot that sync continues.
    database.delete("parcels", 1)
    await sync.full()

    assert sync.position("parcels") == position(started_at)
    _, task = sync.start()
    await until(lambda: indexed(es) == sync.expected())
    await stop(task)
    assert sync.id("parcels", 1) not in es.docs


async def test_continued_full_sync_keeps_the_position_of_a_table_without_a_capture_instance(
    es, sync, database
):
    database.data["plain"] = table(1, 2)
    database.data["parcels"] = table(1, 2)
    database.enable_cdc("parcels")
    started_at = database.log_lsn
    await crash_before_the_checkpoint_of(sync, es, "parcels")
    assert snapshot_streams(sync.connector_index)[sync.stream("plain")]["complete"]

    database.delete("parcels", 1)
    await sync.full()

    assert sync.position("plain") == position(started_at)
    assert sync.position("parcels") == position(started_at)
    _, task = sync.start(tables=["parcels"])
    await until(lambda: sync.id("parcels", 1) not in es.docs)
    await stop(task)


async def test_continued_full_sync_takes_no_position_when_the_first_attempt_stored_none(
    es, sync, database, orders
):
    database.data["parcels"] = table(1, 2)
    database.enable_cdc("parcels")
    database.cdc_readable = False
    await crash_before_the_checkpoint_of(sync, es, "parcels")

    database.cdc_readable = True
    database.delete("parcels", 1)
    await sync.full()

    # Nothing covers the rows the first attempt read, so the stream needs a full sync that starts anew.
    assert sync.position("parcels") is None
    assert "Run a full sync" in await sync.failed()


async def test_streaming_applies_inserts_updates_and_deletes(
    es, sync, database, orders
):
    await sync.full()
    database.insert("orders", row(4))
    database.update("orders", 2, name="changed")
    database.delete("orders", 1)
    database.delete("orders", 4)
    database.insert("orders", row(5))

    job_index, task = sync.start()
    await until(lambda: sync.caught_up("orders"))

    assert indexed(es) == sync.expected()
    assert set(es.docs) == sync.ids("orders", 2, 3, 5)
    assert es.docs[sync.id("orders", 2)][STREAM_FIELD] == sync.stream("orders")
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert sync.state("orders") == {
        "pk": ["3"],
        "cursor": {"column": "updated_at", "value": "1", "pk": None},
        "cdc": position(database.log_lsn) | {"committed_at": "2026-01-02T03:04:05Z"},
    }

    database.update("orders", 3, name="changed later")
    await until(lambda: indexed(es) == sync.expected())
    await stop(task)

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert sync.lsn("orders") == database.log_lsn


async def test_streaming_repeats_the_changes_made_during_the_full_sync(
    es, sync, database, orders
):
    await sync.full()
    started_at = sync.position("orders")
    database.insert("orders", row(4))
    database.delete("orders", 2)
    # A full sync that read the table while these changes were made has the new row and still has the deleted one.
    await sync.full()
    es.seed({sync.id("orders", 2): {"id": sync.id("orders", 2)}})
    sync.store_position("orders", started_at)

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert set(es.docs) == sync.ids("orders", 1, 3, 4)


async def test_streaming_moves_a_document_when_the_primary_key_changes(
    es, sync, database, orders
):
    await sync.full()
    database.update("orders", 2, id=20, name="moved")

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert set(es.docs) == sync.ids("orders", 1, 3, 20)
    assert indexed(es) == sync.expected()


async def test_streaming_moves_a_document_when_an_update_changes_the_key_in_place(
    es, sync, database, orders
):
    await sync.full()
    database.update("orders", 2, in_place=True, id=20)

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert set(es.docs) == sync.ids("orders", 1, 3, 20)


async def test_streaming_applies_a_statement_that_shifts_keys_in_command_order(
    es, sync, database, orders
):
    """In sequence value order the insert of key 2 would come before the delete of the old key 2."""
    await sync.full()
    database.shift_keys("orders", 1, 2, 3)

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert set(es.docs) == sync.ids("orders", 2, 3, 4)
    assert indexed(es) == sync.expected()


async def test_streaming_reads_every_table_and_moves_idle_tables_along(
    es, sync, database, orders
):
    database.data["customers"] = FakeTable(
        {"area": "a_b", "id": 1, "name": "one", "updated_at": 1},
        key=("area", "id"),
        columns={"area": str, "id": int, "name": str, "updated_at": int},
    )
    database.data["idle"] = table(1)
    database.enable_cdc("customers")
    database.enable_cdc("idle")
    await sync.full()
    database.insert(
        "customers", {"area": "a_b", "id": 2, "name": "two", "updated_at": 1}
    )
    database.update("customers", ("a_b", 1), name="changed")
    database.delete("orders", 3)

    _, task = sync.start()
    await until(lambda: sync.caught_up("idle", "orders", "customers"))
    await stop(task)

    assert set(es.docs) == sync.ids("orders", 1, 2) | sync.ids("idle", 1) | {
        "xe_dbo_customers_a_b_1",
        "xe_dbo_customers_a_b_2",
    }
    streamed = indexed(es)
    # A full sync writes the same documents under the same ids.
    await sync.full()
    assert indexed(es) == streamed


async def test_streaming_reads_the_selected_streams_only(es, sync, database, orders):
    database.data |= {"plain": table(1), "captured": table(1)}
    database.enable_cdc("captured")
    sync.select(
        orders=SYNC_MODE_STREAMING, plain=SYNC_MODE_FULL, captured=SYNC_MODE_INCREMENTAL
    )
    await sync.full()
    database.insert("orders", row(4))
    database.insert("captured", row(2))

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert set(es.docs) == sync.ids("orders", 1, 2, 3, 4) | sync.ids(
        "plain", 1
    ) | sync.ids("captured", 1)
    assert {name for name, _ in database.change_statements} == {"dbo_orders"}


async def test_streaming_needs_a_stream_selected_for_it(es, sync, database, orders):
    sync.select(orders=SYNC_MODE_FULL)
    await sync.full()

    job_index, task = sync.start()
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert job_index.source["streams"] == {}
    assert database.read_changes == []


async def test_streaming_with_an_empty_selection_reads_no_change_table(
    es, sync, database, orders
):
    await sync.full()
    position = sync.position("orders")
    sync.select()
    database.insert("orders", row(4))

    job_index, task = sync.start()
    await until(lambda: task.done() or database.change_statements)
    await stop(task)

    assert database.change_statements == []
    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert sync.position("orders") == position
    assert set(es.docs) == sync.ids("orders", 1, 2, 3)


async def test_streaming_without_a_selection_needs_every_table_captured(
    es, sync, database, orders
):
    database.data |= {"plain": table(1), "o'brien": table(1)}
    await sync.full()
    before = sync.streams()

    error = await sync.failed()

    assert (
        "Change data capture is not enabled for 'plain', \"o'brien\" in schema 'dbo'"
        in error
    )
    assert (
        "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'plain', @role_name = NULL;"
        in error
    )
    assert "@source_name = N'o''brien'" in error
    assert sync.streams() == before
    assert database.change_statements == []


async def test_streaming_skips_tables_without_a_primary_key(es, sync, database, orders):
    database.data["keyless"] = table(1, key=())
    await sync.full()
    database.insert("orders", row(4))

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert set(es.docs) == sync.ids("orders", 1, 2, 3, 4)


@pytest.mark.parametrize(
    "setting, expected",
    [
        (
            "cdc_enabled",
            "Change data capture is not enabled for database 'xe'. Enable it with: EXEC sys.sp_cdc_enable_db",
        ),
        (
            "cdc_readable",
            "User 'admin' may not read the change tables of database 'xe'. Allow it with: GRANT SELECT ON SCHEMA::cdc TO [admin]",
        ),
    ],
)
async def test_streaming_says_how_to_set_up_change_data_capture(
    es, sync, database, orders, setting, expected
):
    await sync.full()
    setattr(database, setting, False)

    assert expected in await sync.failed()


async def test_streaming_needs_a_position_from_a_full_sync(es, sync, database):
    database.data["orders"] = table(1)
    await sync.full()
    database.enable_cdc("orders")

    error = await sync.failed()

    assert (
        "no full sync stored a change data capture position for the table. Run a full sync."
        in error
    )
    assert sync.state("orders") is None


async def test_streaming_fails_when_the_cleanup_job_removed_changes_it_has_not_read(
    es, sync, database, orders
):
    await sync.full()
    saved = sync.lsn("orders")
    database.insert("orders", row(4))
    database.insert("orders", row(5))
    database.cleanup("orders", database.log_lsn)

    error = await sync.failed()

    assert (
        f"the changes after LSN {lsn_text(lsn(saved))} are not in the change table anymore, "
        f"it starts at LSN {lsn_text(lsn(database.log_lsn))}"
    ) in error
    assert "Run a full sync." in error
    assert sync.state("orders") is None
    assert set(es.docs) == sync.ids("orders", 1, 2, 3)

    await sync.full()
    database.delete("orders", 1)
    _, task = sync.start()
    await until(lambda: indexed(es) == sync.expected())
    await stop(task)


async def test_streaming_continues_at_the_first_lsn_the_cleanup_job_kept(
    es, sync, database, orders
):
    await sync.full()
    database.insert("orders", row(4))
    database.cleanup("orders", database.log_lsn)

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert indexed(es) == sync.expected()


async def test_streaming_fails_when_the_cleanup_job_runs_into_the_changes_it_reads(
    es, sync, database, orders
):
    await sync.full()
    for id_ in (4, 5, 6):
        database.insert("orders", row(id_))
    database.after_change_page = lambda: database.cleanup("orders", database.log_lsn)

    error = await sync.failed()

    assert "the cleanup job removed changes after LSN" in error
    # The position of a page is not saved before the start of the change table was checked.
    assert sync.state("orders") is None


async def test_streaming_does_not_start_when_change_data_capture_was_disabled_for_a_table(
    es, sync, database, orders
):
    await sync.full()
    stored = sync.state("orders")
    database.disable_cdc("orders")

    error = await sync.failed()

    assert "Change data capture is not enabled for 'orders'" in error
    assert sync.state("orders") == stored


async def test_streaming_fails_when_change_data_capture_is_disabled_for_a_table_it_reads(
    es, sync, database, orders
):
    database.data["other"] = table(1)
    database.enable_cdc("other")
    await sync.full()
    job_index, task = sync.start()
    database.insert("orders", row(4))
    await until(lambda: sync.caught_up("orders", "other"))

    database.disable_cdc("orders")
    database.insert("other", row(2))
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert (
        "change data capture is not enabled for the table anymore"
        in job_index.source["error"]
    )
    assert sync.state("orders") is None
    assert sync.position("other") is not None


async def test_streaming_keeps_the_position_of_a_table_the_user_may_not_read(
    es, sync, database, orders
):
    """A table whose SELECT is taken away for a while still has its capture instance, so nothing was lost."""
    database.data["other"] = table(1)
    database.enable_cdc("other")
    await sync.full()
    job_index, task = sync.start()
    database.insert("orders", row(4))
    await until(lambda: sync.caught_up("orders", "other"))
    stored = sync.position("orders")

    database.hidden = {"orders"}
    database.insert("orders", row(5))
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    error = job_index.source["error"]
    assert "User 'admin' may not read table 'orders'" in error
    assert "full sync" not in error
    assert sync.position("orders") == stored
    assert sync.position("other") is not None

    database.hidden = set()
    _, task = sync.start()
    await until(lambda: sync.caught_up("orders", "other"))
    await stop(task)

    assert indexed(es) == sync.expected()


async def test_streaming_keeps_the_position_when_the_table_becomes_unreadable_while_it_is_read(
    es, sync, database, orders
):
    await sync.full()
    stored = sync.position("orders")
    database.insert("orders", row(4))

    def revoke():
        database.hidden = {"orders"}
        raise MISSING_CHANGE_TABLE

    database.before_change_page = revoke

    error = await sync.failed()

    assert "User 'admin' may not read table 'orders'" in error
    assert sync.position("orders") == stored


# Two streaming runs with a held write take longer than the limit of the suite when coverage is measured.
@pytest.mark.fail_slow(5)
async def test_crash_between_the_tables_of_one_transaction_loses_no_change(
    es, sync, database, orders
):
    """The position of the job has the place of every table, so one that is ahead does not move the others."""
    database.data["invoices"] = table(1)
    database.enable_cdc("invoices")
    await sync.full()
    with database.transaction():
        for id_ in (4, 5, 6):
            database.insert("orders", row(id_))
        for id_ in (2, 3, 4):
            database.insert("invoices", row(id_))
    # Elasticsearch never answers for the first change of the second table.
    es.hold(sync.id("invoices", 2))
    _, task = sync.start()
    await until(lambda: sync.lsn("orders") == database.log_lsn)
    for _ in range(200):
        await real_sleep(0)

    saved = dict(streaming_job(sync.connector_index)["position"])
    assert int(saved[sync.stream("invoices")]["lsn"], 16) < database.log_lsn
    await kill(task, sync.connector_index)
    es.fail_held()
    assert sync.id("invoices", 2) not in es.docs

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders", "invoices"))
    await stop(task)

    assert indexed(es) == sync.expected()


async def test_streaming_saves_positions_inside_a_large_transaction(
    es, sync, database, orders
):
    await sync.full()
    with database.transaction():
        for id_ in range(4, 10):
            database.insert("orders", row(id_))
        database.update("orders", 1, name="changed")
    _, task = sync.start()
    await until(
        lambda: (
            sync.lsn("orders") == database.log_lsn
            and "command_id" not in sync.position("orders")
        )
    )
    await stop(task)

    inside = [
        place
        for write in sync.connector_index.jobs.writes
        for place in ((write.get("doc") or {}).get("position") or {}).values()
        if "command_id" in place
    ]
    assert (
        position(database.log_lsn, command_id=2, seqval=lsn(2), operation=INSERT)
        in inside
    )
    assert indexed(es) == sync.expected()


async def test_streaming_continues_inside_a_transaction(es, sync, database, orders):
    await sync.full()
    with database.transaction():
        for id_ in range(4, 9):
            database.insert("orders", row(id_))
        database.update("orders", 8, name="changed")
    database.insert("orders", row(9))
    transaction = database.log_lsn - 1
    sync.store_position(
        "orders", position(transaction, command_id=3, seqval=lsn(3), operation=INSERT)
    )

    _, task = sync.start()
    await until(
        lambda: (
            sync.lsn("orders") == database.log_lsn
            and "command_id" not in sync.position("orders")
        )
    )
    await stop(task)

    assert database.read_changes == [
        ("dbo_orders", transaction, 4),
        ("dbo_orders", transaction, 5),
        ("dbo_orders", transaction, 6),
        ("dbo_orders", transaction, 6),
        ("dbo_orders", transaction + 1, 1),
    ]
    assert set(es.docs) == sync.ids("orders", 1, 2, 3, 7, 8, 9)
    assert es.docs[sync.id("orders", 8)][sync.field("orders", "name")] == "changed"


async def test_streaming_does_not_save_a_position_between_the_two_rows_of_an_update(
    es, sync, database, orders
):
    await sync.full()
    with database.transaction():
        database.insert("orders", row(4))
        database.update("orders", 1, in_place=True, id=10)
        database.insert("orders", row(5))

    _, task = sync.start()
    await until(
        lambda: (
            sync.lsn("orders") == database.log_lsn
            and "command_id" not in sync.position("orders")
        )
    )
    await stop(task)

    # The first page ends with the old values of the update, which are needed to delete the document of the old key.
    assert set(es.docs) == sync.ids("orders", 2, 3, 4, 5, 10)


async def test_streaming_indexes_a_column_the_capture_instance_lacks_as_null(
    es, sync, database, orders
):
    await sync.full()
    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))

    database.add_column("orders", "note")
    database.update("orders", 1, name="changed", note="not captured")
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    doc = es.docs[sync.id("orders", 1)]
    assert doc[sync.field("orders", "name")] == "changed"
    assert doc[sync.field("orders", "note")] is None


async def test_streaming_switches_to_a_new_capture_instance_at_its_start(
    es, sync, database, orders
):
    await sync.full()
    database.capture_job_runs = False
    database.update("orders", 1, name="before the column")
    database.add_column("orders", "note")
    database.update("orders", 2, name="before the instance", note="lost")
    database.enable_cdc("orders", "dbo_orders_v2")
    database.update("orders", 3, note="captured")
    database.insert("orders", row(4) | {"note": "new"})
    database.capture()

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert [name for name, _, _ in database.read_changes] == [
        "dbo_orders",
        "dbo_orders",
        "dbo_orders",
        "dbo_orders",
        "dbo_orders_v2",
        "dbo_orders_v2",
        "dbo_orders_v2",
    ]
    notes = {
        doc_id: doc.get(sync.field("orders", "note")) for doc_id, doc in es.docs.items()
    }
    assert notes == {
        sync.id("orders", 1): None,
        sync.id("orders", 2): None,
        sync.id("orders", 3): "captured",
        sync.id("orders", 4): "new",
    }


async def test_streaming_continues_when_the_old_capture_instance_is_dropped(
    es, sync, database, orders
):
    await sync.full()
    _, task = sync.start()
    database.insert("orders", row(4))
    await until(lambda: sync.caught_up("orders"))

    database.add_column("orders", "note")
    database.enable_cdc("orders", "dbo_orders_v2")
    database.update("orders", 1, note="first")
    await until(lambda: sync.caught_up("orders"))
    database.disable_cdc("orders", "dbo_orders")
    database.update("orders", 2, note="second")
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert indexed(es) == sync.expected()
    assert {name for name, _, _ in database.read_changes[-2:]} == {"dbo_orders_v2"}


async def test_streaming_fails_when_the_only_capture_instance_with_its_changes_is_dropped(
    es, sync, database, orders
):
    await sync.full()
    database.capture_job_runs = False
    database.update("orders", 1, name="only in the old instance")
    database.enable_cdc("orders", "dbo_orders_v2")
    database.disable_cdc("orders", "dbo_orders")
    database.capture()

    error = await sync.failed()

    assert "are not in the change table anymore" in error
    assert sync.state("orders") is None


async def test_streaming_fails_when_the_capture_instance_it_reads_is_dropped_too_early(
    es, sync, database, orders
):
    await sync.full()
    database.capture_job_runs = False
    database.update("orders", 1, name="only in the old instance")
    database.enable_cdc("orders", "dbo_orders_v2")
    database.capture()
    database.before_change_page = lambda: database.disable_cdc("orders", "dbo_orders")

    error = await sync.failed()

    assert database.change_statements == []
    assert "are not in the change table anymore" in error


async def test_streaming_fails_when_a_change_table_cannot_be_read(
    es, sync, database, orders
):
    await sync.full()
    stored = sync.state("orders")
    database.insert("orders", row(4))

    def fail():
        raise MISSING_CHANGE_TABLE

    database.before_change_page = fail

    error = await sync.failed()

    assert "Invalid object name" in error
    assert sync.state("orders") == stored


async def test_streaming_fails_when_a_table_loses_its_primary_key(
    es, sync, database, orders
):
    await sync.full()
    database.capture_job_runs = False
    database.insert("orders", row(4))
    job_index, task = sync.start()
    await until(lambda: database.max_lsn_reads > 2)

    database.data["orders"].key = ()
    database.capture()
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert (
        "Table 'orders' can't be streamed, it does not exist anymore or has no primary key"
        in job_index.source["error"]
    )
    assert sync.position("orders") is not None


async def test_streaming_refuses_a_selected_table_without_a_primary_key(
    es, sync, database
):
    database.data["keyless"] = table(1, key=())
    database.enable_cdc("keyless")
    sync.select(keyless=SYNC_MODE_STREAMING)
    sync.snapshot_taken("keyless")

    error = await sync.failed()

    assert "Table 'keyless' is selected for streaming but has no primary key" in error


async def test_streaming_needs_a_table_with_a_primary_key(es, sync, database):
    database.data["keyless"] = table(1, key=())
    database.enable_cdc("keyless")
    sync.snapshot_taken("keyless")

    assert "has no table with a primary key to stream" in await sync.failed()


async def test_streaming_needs_a_full_sync_when_the_stored_position_is_unreadable(
    es, sync, database, orders
):
    await sync.full()
    sync.store_position("orders", {"lsn": "1; DROP TABLE orders"})

    error = await sync.failed()

    assert (
        "'1; DROP TABLE orders' is not a log sequence number. Run a full sync." in error
    )
    assert database.change_statements == []


async def test_streaming_runs_without_permission_to_see_the_capture_job(
    es, sync, database, orders
):
    await sync.full()
    database.sees_capture_job = False
    database.seconds_since_capture_scan = AsyncMock()
    database.insert("orders", row(4))

    _, task = sync.start()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    database.seconds_since_capture_scan.assert_not_called()
    assert set(es.docs) == sync.ids("orders", 1, 2, 3, 4)


def test_change_data_capture_queries():
    queries = MSSQLQueries()

    assert "HAS_PERMS_BY_NAME(N'cdc', 'SCHEMA', 'SELECT')" in queries.cdc_access()
    assert "sys.fn_cdc_get_max_lsn()" in queries.cdc_max_lsn()
    assert "sys.fn_cdc_map_lsn_to_time" in queries.cdc_max_lsn()
    assert "sys.dm_cdc_log_scan_sessions" in queries.seconds_since_capture_scan()
    assert "empty_scan_count > 0" in queries.capture_scans()
    assert "session_id > 0" in queries.capture_scans()


async def test_streaming_fails_when_a_capture_instance_lacks_the_primary_key(
    es, sync, database
):
    database.data["orders"] = table(1)
    database.enable_cdc("orders", columns=["name", "updated_at"])
    await sync.full()
    database.update("orders", 1, name="changed")

    error = await sync.failed()

    assert (
        "Capture instance 'dbo_orders' of table 'orders' does not capture the primary key"
        in error
    )
    assert sync.position("orders") is not None


async def test_streaming_keeps_running_while_the_capture_job_does_not(
    es, sync, database, orders
):
    await sync.full()
    database.capture_job_runs = False
    database.seconds_since_scan = None
    database.insert("orders", row(4))
    checked = []
    database.seconds_since_capture_scan = AsyncMock(
        side_effect=lambda: checked.append(True)
    )

    job_index, task = sync.start()
    await until(lambda: checked)
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert set(es.docs) == sync.ids("orders", 1, 2, 3)

    database.capture()
    await until(lambda: sync.caught_up("orders"))
    await stop(task)

    assert set(es.docs) == sync.ids("orders", 1, 2, 3, 4)


@pytest.mark.parametrize(
    "seconds, sees_capture_job, expected",
    [
        (None, True, "has not scanned the transaction log since the server started"),
        (301, True, "has not scanned the transaction log for 301 seconds"),
        (300, True, None),
        (None, False, None),
    ],
)
async def test_capture_job_check(seconds, sees_capture_job, expected):
    async with create_source(MSSQLDataSource, database="xe", schema="dbo") as source:
        source._sees_capture_job = sees_capture_job
        source.mssql_client.seconds_since_capture_scan = AsyncMock(return_value=seconds)
        source._logger = Mock()

        await source._check_capture_job()

        if expected is None:
            source._logger.warning.assert_not_called()
        else:
            (message,), _ = source._logger.warning.call_args
            assert expected in message
            assert "EXEC sys.sp_cdc_start_job" in message


async def test_streaming_polls_at_the_configured_interval_and_checkpoints_in_between(
    es, sync, database, orders
):
    await sync.full()
    reads = database.max_lsn_reads
    checkpoints = 0
    make_position = MSSQLDataSource._cdc_position

    def count(self):
        nonlocal checkpoints
        checkpoints += 1
        return make_position(self)

    with patch.object(MSSQLDataSource, "_cdc_position", count):
        _, task = sync.start(cdc_poll_interval=10)
        await until(lambda: checkpoints >= 20)
        await stop(task)

    # A checkpoint every 2 seconds and a poll every 10, the job can stop between a poll and its checkpoint.
    polls = database.max_lsn_reads - reads
    assert polls in (-(-checkpoints // 5), checkpoints // 5 + 1)


async def test_streaming_refuses_advanced_sync_rules(es, sync, database, orders):
    await sync.full()
    runner, job_index = sync.create_job(
        job_type=JobType.STREAMING,
        filtering={
            "advanced_snippet": {
                "value": [{"tables": ["orders"], "query": "SELECT * FROM orders"}]
            }
        },
    )
    job_index.content_sync_waiting_or_running = AsyncMock(return_value=False)
    database.query_results["SELECT * FROM orders"] = (["id"], [])

    await runner.execute()

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert (
        "Streaming sync does not support advanced sync rules"
        in job_index.source["error"]
    )


async def test_incremental_sync_keeps_the_position_of_the_stream(
    es, sync, database, orders
):
    await sync.full()
    stored = sync.position("orders")
    database.data["orders"].rows.append(row(4, updated_at=2))

    await sync.incremental()

    assert sync.state("orders") == {
        "cursor": {"column": "updated_at", "value": "2", "pk": ["4"]},
        "cdc": stored,
    }


async def test_incremental_sync_skips_a_stream_selected_for_streaming(
    es, sync, database, orders
):
    sync.select(orders=SYNC_MODE_STREAMING)
    await sync.full()
    stored = sync.state("orders")
    database.data["orders"].rows.append(row(4, updated_at=2))

    await sync.incremental()

    assert sync.state("orders") == stored
    assert set(es.docs) == sync.ids("orders", 1, 2, 3)


async def test_full_sync_reads_the_selected_tables(es, sync, database, orders):
    database.data["other"] = table(1)
    sync.select(orders=SYNC_MODE_STREAMING)

    await sync.full()

    assert set(es.docs) == sync.ids("orders", 1, 2, 3)

    sync.select(other=SYNC_MODE_FULL)
    await sync.full()

    assert set(es.docs) == sync.ids("other", 1)


async def test_discover_offers_streaming_for_tables_with_a_capture_instance(
    database, orders
):
    database.data |= {"plain": table(1), "keyless": table(1, key=())}
    with patch(MSSQL.client, database.client):
        async with create_source(
            MSSQLDataSource, database="xe", schema="dbo"
        ) as source:
            catalog = await source.discover()

    assert {
        stream.name: (stream.primary_key, stream.supported_sync_modes)
        for stream in catalog.streams
    } == {
        "table:dbo.orders": (["id"], ["full", "incremental", "streaming"]),
        "table:dbo.plain": (["id"], ["full", "incremental"]),
    }


async def test_discover_offers_no_streaming_without_access_to_change_data_capture(
    database, orders
):
    database.cdc_readable = False
    with patch(MSSQL.client, database.client):
        async with create_source(
            MSSQLDataSource, database="xe", schema="dbo"
        ) as source:
            catalog = await source.discover()

    assert [stream.supported_sync_modes for stream in catalog.streams] == [
        ["full", "incremental"]
    ]


async def test_table_that_is_briefly_unreadable_stays_in_the_published_catalog(
    database, orders
):
    database.data["plain"] = table(1)
    connector = Mock()
    connector.id = "1"
    connector.catalog = None
    connector.selected_streams = [
        {"name": "table:dbo.orders", "sync_mode": "streaming"},
        {"name": "table:dbo.plain", "sync_mode": "full"},
    ]
    connector.index.api.connector_update_catalog = AsyncMock()
    publisher = CatalogPublisher(interval=0)

    async def publish():
        with patch(MSSQL.client, database.client):
            async with create_source(
                MSSQLDataSource, database="xe", schema="dbo"
            ) as source:
                connector.configuration = source.configuration
                assert await publisher.publish(connector, source)
        connector.catalog = connector.index.api.connector_update_catalog.await_args[0][
            1
        ]
        return {stream["name"]: stream for stream in connector.catalog["streams"]}

    readable = await publish()
    seen_at = connector.catalog["discovered_at"]
    database.hidden = {"orders"}
    hidden = await publish()
    database.hidden = set()
    restored = await publish()

    assert hidden["table:dbo.orders"] == readable["table:dbo.orders"] | {
        "unreadable": {
            "reason": NOT_DISCOVERED,
            "last_seen_at": seen_at,
            "missed_discoveries": 1,
        }
    }
    assert "unreadable" not in hidden["table:dbo.plain"]
    assert restored == readable


def test_position_is_stored_as_text():
    whole = Position(lsn(0x2B00000C680006))
    inside = Position(lsn(300), ChangeRow(7, lsn(298), UPDATE_NEW))

    assert whole.to_state() == {"lsn": "0x0000002B00000C680006"}
    assert inside.to_state() == {
        "lsn": "0x0000000000000000012C",
        "command_id": 7,
        "seqval": "0x0000000000000000012A",
        "operation": 4,
    }
    assert Position.from_state(whole.to_state()) == whole
    assert Position.from_state(inside.to_state()) == inside
    assert whole.next_lsn == lsn(0x2B00000C680007)
    assert inside.next_lsn == lsn(300)


@pytest.mark.parametrize(
    "state",
    [
        None,
        {},
        {"lsn": 12},
        {"lsn": "0x12"},
        {"lsn": "0000002B00000C680006"},
        {"lsn": "0x0000002B00000C68000G"},
        {"lsn": "0x0000002B00000C680006; DROP TABLE orders"},
        {"lsn": "0x0000002B00000C680006", "command_id": 1},
        {
            "lsn": "0x0000002B00000C680006",
            "command_id": "x",
            "seqval": "0x0000002B00000C680006",
            "operation": 1,
        },
    ],
)
def test_position_that_is_not_one_is_refused(state):
    with pytest.raises(InvalidCdcPositionError):
        Position.from_state(state)


def test_lsn_arithmetic_carries():
    assert increment_lsn(bytes.fromhex("0000002b00000c68ffff")) == bytes.fromhex(
        "0000002b00000c690000"
    )
    assert decrement_lsn(bytes.fromhex("0000002b00000c680000")) == bytes.fromhex(
        "0000002b00000c67ffff"
    )
    assert decrement_lsn(lsn(0)) == lsn(0)


@pytest.mark.parametrize(
    "starts, at, expected",
    [
        # One instance that has the changes after the position.
        ([10], 9, ("i0", None)),
        ([10], 50, ("i0", None)),
        # The position is older than the change table.
        ([10], 8, (None, None)),
        # A newer instance takes over once the position reaches its start.
        ([10, 30], 20, ("i0", 29)),
        ([10, 30], 29, ("i1", None)),
        ([10, 30], 40, ("i1", None)),
        # The cleanup job moved the start of the older instance above the newer one.
        ([35, 30], 32, ("i1", None)),
        ([35, 30], 20, (None, None)),
        ([], 20, (None, None)),
    ],
)
def test_capture_instance_to_read(starts, at, expected):
    instances = [
        CaptureInstance(f"i{index}", lsn(start)) for index, start in enumerate(starts)
    ]

    instance, limit = instance_to_read(instances, Position(lsn(at)))

    assert (
        instance.name if instance else None,
        int.from_bytes(limit, "big") if limit else None,
    ) == expected


def test_capture_instance_is_usable_from_the_transaction_a_position_is_inside():
    instances = [CaptureInstance("i0", lsn(10))]

    instance, _ = instance_to_read(
        instances, Position(lsn(10), ChangeRow(1, lsn(1), 2))
    )

    assert instance.name == "i0"


def test_capture_instances_are_found_for_a_table_name_in_another_case():
    orders, lower = (
        [CaptureInstance("dbo_Orders", lsn(1))],
        [CaptureInstance("dbo_orders", lsn(2))],
    )

    assert table_instances({"Orders": orders}, "orders") == orders
    assert table_instances({"Orders": orders, "orders": lower}, "orders") == lower
    assert table_instances({"Orders": orders, "orders": lower}, "ORDERS") == []
    assert table_instances({"Orders": orders}, "customers") == []


def test_changes_query_reads_a_page_in_the_order_of_the_change_table():
    queries = MSSQLQueries()
    order = "ORDER BY [__$start_lsn], [__$command_id], [__$seqval], [__$operation]"
    select = "SELECT TOP (500) [__$start_lsn], [__$command_id], [__$seqval], [__$operation], [id], [na]]me] FROM [cdc].[dbo_or]]ders_CT]"

    assert queries.cdc_changes(
        "dbo_or]ders", ["id", "na]me"], 500, Position(lsn(16)), lsn(255)
    ) == (
        f"{select} WHERE [__$start_lsn] > 0x00000000000000000010 "
        f"AND [__$start_lsn] <= 0x000000000000000000FF {order}"
    )
    assert queries.cdc_changes(
        "dbo_or]ders",
        ["id", "na]me"],
        500,
        Position(lsn(16), ChangeRow(7, lsn(5), 3)),
        lsn(255),
    ) == (
        f"{select} WHERE [__$start_lsn] = 0x00000000000000000010 AND [__$command_id] >= 7 "
        "AND ([__$command_id] > 7 OR [__$seqval] > 0x00000000000000000005 "
        f"OR ([__$seqval] = 0x00000000000000000005 AND [__$operation] > 3)) {order}"
    )


def test_capture_instance_queries_quote_their_text():
    queries = MSSQLQueries()

    assert "s.name = N'o''brien'" in queries.capture_instances("o'brien")
    assert "ct.capture_instance = N'o''brien'" in queries.captured_columns("o'brien")
    assert queries.capture_instance_start_lsn("o'brien").endswith("N'o''brien'")


def mssql_client(pages):
    client = MSSQLClient(
        host="localhost",
        port=1433,
        user="admin",
        password="changeme",
        database="xe",
        tables="*",
        schema="dbo",
        ssl_enabled=False,
        ssl_ca="",
        validate_host=False,
        logger_=Mock(),
    )
    client._page = AsyncMock(side_effect=[(None, page) for page in pages])
    return client


def change(lsn_, command_id, operation=INSERT, *values):
    return (
        bytearray(lsn(lsn_)),
        command_id,
        bytearray(lsn(command_id)),
        operation,
        *values,
    )


async def test_client_reads_change_pages_until_the_change_table_is_exhausted():
    client = mssql_client(
        [
            [change(5, 1, INSERT, "a"), change(6, 1, INSERT, "b")],
            [change(6, 2, INSERT, "c")],
            [change(7, 1, INSERT, "d")],
        ]
    )

    pages = [
        page
        async for page in client.cdc_change_pages(
            "i", ["v"], Position(lsn(4)), lsn(9), 2
        )
    ]

    assert pages == [
        [(lsn(5), 1, lsn(1), INSERT, "a"), (lsn(6), 1, lsn(1), INSERT, "b")],
        [(lsn(6), 2, lsn(2), INSERT, "c")],
        [(lsn(7), 1, lsn(1), INSERT, "d")],
    ]
    queries = client.queries
    assert [call.args[0] for call in client._page.call_args_list] == [
        queries.cdc_changes("i", ["v"], 2, Position(lsn(4)), lsn(9)),
        # The first page ended inside transaction 6, whose rows are read to their end first.
        queries.cdc_changes(
            "i", ["v"], 2, Position(lsn(6), ChangeRow(1, lsn(1), INSERT)), lsn(9)
        ),
        queries.cdc_changes("i", ["v"], 2, Position(lsn(6)), lsn(9)),
    ]


async def test_client_stops_after_a_short_page_of_whole_transactions():
    client = mssql_client([[change(5, 1)]])

    pages = [
        page
        async for page in client.cdc_change_pages("i", [], Position(lsn(4)), lsn(9), 2)
    ]

    assert len(pages) == 1
    assert client._page.call_count == 1


async def test_client_refuses_change_rows_without_a_command_id():
    client = mssql_client([[(bytearray(lsn(5)), None, bytearray(lsn(1)), INSERT, "a")]])

    with pytest.raises(ValueError, match="rows without a command id"):
        async for _ in client.cdc_change_pages("i", ["v"], Position(lsn(4)), lsn(9), 2):
            pass


async def test_client_groups_capture_instances_by_table():
    modified = datetime(2026, 1, 1)
    client = mssql_client(
        [
            [
                ("orders", "dbo_orders", bytearray(lsn(5)), modified),
                ("orders", "dbo_orders_v2", bytearray(lsn(9)), modified),
                ("other", "dbo_other", bytearray(lsn(7)), None),
            ]
        ]
    )

    assert await client.capture_instances() == {
        "orders": [
            CaptureInstance("dbo_orders", lsn(5), modified),
            CaptureInstance("dbo_orders_v2", lsn(9), modified),
        ],
        "other": [CaptureInstance("dbo_other", lsn(7), None)],
    }


@pytest.mark.parametrize(
    "result, expected",
    [
        ((None, None, None), (None, None, None)),
        (
            (bytearray(lsn(5)), datetime(2026, 1, 1), 2),
            (lsn(5), datetime(2026, 1, 1), 2.0),
        ),
        ((bytearray(lsn(5)), None, None), (lsn(5), None, None)),
    ],
)
async def test_client_reads_the_last_captured_lsn(result, expected):
    client = mssql_client([[result]])

    assert await client.cdc_max_lsn() == expected


async def test_client_reads_access_to_change_data_capture():
    client = mssql_client(
        [[(True, 1, 0)], [("id",), ("name",)], [], [(bytearray(lsn(5)),)], [(42,)]]
    )

    assert await client.cdc_access() == (True, True, False)
    assert await client.captured_columns("dbo_orders") == ["id", "name"]
    assert await client.capture_instance_start_lsn("dbo_orders") is None
    assert await client.capture_instance_start_lsn("dbo_orders") == lsn(5)
    assert await client.seconds_since_capture_scan() == 42


@pytest.mark.parametrize(
    "result, expected",
    [
        ((1500, 6250), (1.5, 6.25)),
        ((2000, None), (2.0, None)),
        ((None, None), (None, None)),
    ],
)
async def test_client_reads_the_scans_of_the_capture_job(result, expected):
    client = mssql_client([[result]])

    assert await client.capture_scans() == expected


async def test_streaming_checkpoints_of_a_table_that_is_caught_up_have_the_server_time(
    es, sync, database, orders
):
    await sync.full()
    database.insert("orders", row(4))
    checkpoints = []
    make_position = MSSQLDataSource._cdc_position

    def collect(self):
        checkpoints.append(make_position(self))
        return checkpoints[-1]

    with patch.object(MSSQLDataSource, "_cdc_position", collect):
        _, task = sync.start()
        await until(lambda: any(c.source_time is not None for c in checkpoints))
        await stop(task)

    # The clock of the server when the capture job last found nothing to capture, one second before the poll.
    assert {c.source_time for c in checkpoints if c.source_time is not None} == {
        datetime(2026, 1, 2, 3, 4, 5, 500000, tzinfo=timezone.utc)
    }


async def collected_checkpoints(sync, done):
    checkpoints = []
    make_position = MSSQLDataSource._cdc_position

    def collect(self):
        checkpoints.append(make_position(self))
        return checkpoints[-1]

    with patch.object(MSSQLDataSource, "_cdc_position", collect):
        _, task = sync.start()
        await until(lambda: done(checkpoints))
        await stop(task)
    return checkpoints


async def test_streaming_is_not_caught_up_while_the_capture_job_does_not_scan(
    es, sync, database, orders
):
    await sync.full()
    database.insert("orders", row(4))
    # The job was stopped 45 seconds ago, rows written since then are in no change table.
    database.scans = (45.0, 45.0)

    checkpoints = await collected_checkpoints(
        sync, lambda found: any(c.source_time is not None for c in found)
    )

    assert "xe_dbo_orders_4" in es.docs
    assert not any(c.caught_up for c in checkpoints)
    # The last captured transaction was committed after that scan, which the fake server allows.
    assert {c.source_time for c in checkpoints if c.source_time is not None} == {
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    }


async def test_capture_job_that_stopped_dates_the_stream_at_its_last_empty_scan():
    committed_at = datetime(2026, 1, 2, 3, 0, 0, tzinfo=timezone.utc)
    async with create_source(MSSQLDataSource, database="xe", schema="dbo") as source:
        source._sees_capture_job = True
        source.mssql_client.capture_scans = AsyncMock(return_value=(45.0, 45.0))

        # The clock of the server is 03:05:00, the capture job last found the log empty at 03:04:15.
        assert await source._captured_until(committed_at, 300) == (
            datetime(2026, 1, 2, 3, 4, 15, tzinfo=timezone.utc),
            False,
        )

        source.mssql_client.capture_scans = AsyncMock(return_value=(3.0, 3.0))
        assert await source._captured_until(committed_at, 300) == (
            datetime(2026, 1, 2, 3, 4, 57, tzinfo=timezone.utc),
            True,
        )


async def test_streaming_is_not_caught_up_after_a_scan_that_captured_transactions(
    es, sync, database, orders
):
    await sync.full()
    database.insert("orders", row(4))
    # The last scan ended a second ago with transactions, the log was last found empty 8 seconds ago.
    database.scans = (1.0, 8.0)

    checkpoints = await collected_checkpoints(
        sync, lambda found: any(c.source_time is not None for c in found)
    )

    assert not any(c.caught_up for c in checkpoints)
    # The last captured transaction was committed after the log was last found empty.
    assert {c.source_time for c in checkpoints if c.source_time is not None} == {
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    }


async def test_streaming_is_not_caught_up_before_the_first_scan_since_the_server_started(
    es, sync, database, orders
):
    await sync.full()
    database.scans = (None, None)

    checkpoints = await collected_checkpoints(
        sync, lambda found: any(c.source_time is not None for c in found)
    )

    assert not any(c.caught_up for c in checkpoints)
    assert {c.source_time for c in checkpoints if c.source_time is not None} == {
        datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    }


async def test_streaming_takes_the_change_tables_for_complete_without_permission_to_see_the_capture_job(
    es, sync, database, orders
):
    await sync.full()
    database.sees_capture_job = False
    database.capture_scans = AsyncMock()

    checkpoints = await collected_checkpoints(
        sync, lambda found: any(c.caught_up for c in found)
    )

    database.capture_scans.assert_not_called()
    assert {c.source_time for c in checkpoints if c.source_time is not None} == {
        datetime(2026, 1, 2, 3, 4, 6, 500000, tzinfo=timezone.utc)
    }


async def test_streaming_is_caught_up_when_every_table_is_at_the_last_captured_lsn(
    es, sync, database, orders
):
    await sync.full()
    database.insert("orders", row(4))
    checkpoints = []
    make_position = MSSQLDataSource._cdc_position

    def collect(self):
        checkpoints.append(make_position(self))
        return checkpoints[-1]

    with patch.object(MSSQLDataSource, "_cdc_position", collect):
        _, task = sync.start()
        await until(lambda: any(c.caught_up for c in checkpoints))
        await stop(task)

    assert "xe_dbo_orders_4" in es.docs
    assert all(c.source_time is not None for c in checkpoints if c.caught_up)


@pytest.fixture
def order_items(database):
    database.data["order_items"] = table(1, 2, 3)
    database.enable_cdc("order_items")
    return "order_items"


async def test_streaming_writes_the_deconflicted_ids_of_a_full_sync(
    es, sync, database, order_items
):
    await sync.full(deconflicted_ids=True)
    assert set(es.docs) == {
        "xe_dbo_order%5Fitems_1",
        "xe_dbo_order%5Fitems_2",
        "xe_dbo_order%5Fitems_3",
    }
    database.insert("order_items", row(4))
    database.update("order_items", 2, name="changed")
    database.delete("order_items", 1)
    database.update("order_items", 3, in_place=True, id=30)

    _, task = sync.start(deconflicted_ids=True)
    await until(lambda: sync.caught_up("order_items"))
    await stop(task)

    assert set(es.docs) == {
        "xe_dbo_order%5Fitems_2",
        "xe_dbo_order%5Fitems_4",
        "xe_dbo_order%5Fitems_30",
    }
    assert indexed(es) == {
        doc_id.replace("order_items", "order%5Fitems"): doc
        for doc_id, doc in sync.expected().items()
    }
    assert sync.state("order_items")["deconflicted_ids"] is True


@pytest.mark.parametrize("before, after", [(False, True), (True, False)])
async def test_streaming_needs_a_full_sync_after_the_id_setting_changed(
    es, sync, database, order_items, before, after
):
    await sync.full(deconflicted_ids=before)
    docs = dict(es.docs)
    database.insert("order_items", row(4))

    error = await sync.failed(deconflicted_ids=after)

    assert (
        "Stream 'table:dbo.order_items' can't continue from the stored position: "
        f"'Deconflicted document ids' was turned {'on' if after else 'off'} and the documents have the ids from before. Run a full sync."
    ) in error
    assert sync.state("order_items") is None
    assert es.docs == docs

    await sync.full(deconflicted_ids=after)
    database.insert("order_items", row(5))
    _, task = sync.start(deconflicted_ids=after)
    await until(lambda: sync.caught_up("order_items"))
    await stop(task)

    table_name = "order%5Fitems" if after else "order_items"
    assert set(es.docs) == {f"xe_dbo_{table_name}_{key}" for key in (1, 2, 3, 4, 5)}


async def test_streaming_needs_a_full_sync_after_the_index_was_created_again(
    es, sync, database, orders
):
    await sync.full()
    assert sync.position("orders") is not None
    es.replace_index(INDEX)
    database.insert("orders", row(4))

    error = await sync.failed()

    assert "the index search-fake is not the one the last full sync wrote to" in error
    assert "Run a full sync." in error
    job = streaming_job(sync.connector_index)
    assert job["position"] is None
    assert job["streams"][sync.stream("orders")]["snapshot"] == "pending"
    assert es.docs == {}

    await sync.full()
    database.insert("orders", row(5))
    _, task = sync.start()
    await until(lambda: sync.id("orders", 5) in es.docs)
    await stop(task)

    assert streaming_job(sync.connector_index)["position"] is not None
