#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The streaming job of the PostgreSQL source takes the snapshot of a table itself, in chunks, between the changes it applies.

Runs the real job runner, extractor, sink, change stream and decoder against tables,
a replication slot and an Elasticsearch index in memory, see test_postgresql_streaming."""

from unittest.mock import AsyncMock, patch

import pytest
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    DataSourceConfiguration,
    StreamingResyncRequired,
)

from connectors.checkpoints import NO_SNAPSHOT, SNAPSHOT_FIELD
from connectors.protocol import Connector, JobStatus, JobType
from connectors.sources.postgresql import PostgreSQLDataSource
from connectors.sources.postgresql.cdc import Idle, Position
from connectors.sources.postgresql.queries import PostgreSQLQueries
from connectors.sources.postgresql.replication import Keepalive
from connectors.streaming_state import own_snapshot_of, plan_refresh
from tests.sources import test_postgresql_streaming as streaming
from tests.sources.test_postgresql_checkpointing import (
    FakeTable,
    configuration,
    create_job,
    full_sync,
    ids,
    row,
    stream,
    table,
)
from tests.sources.test_postgresql_replication import delete, insert, truncate, update
from tests.sources.test_postgresql_streaming import (
    NAME,
    OTHER,
    SYSTEM,
    FakeEngine,
    change_stream,
    position,
    real_client,
    select,
    start_streaming,
    stop,
    stream_entry,
)
from tests.test_checkpointing import (
    CLUSTER_UUID,
    FakeCheckpointingSource,
    crash,
    streaming_job,
    take_snapshots,
    until,
)

es = streaming.es
database = streaming.database
connector_index = streaming.connector_index
no_waiting = streaming.no_waiting
small_pages = streaming.small_pages


@pytest.fixture(autouse=True)
def one_chunk_a_turn():
    """The snapshot reads one chunk of two rows, then the stream has its turn."""
    with patch("connectors.sources.postgresql.datasource.SNAPSHOT_SLICE_SECONDS", 0):
        yield


def done(connector_index, *tables):
    return lambda: all(
        stream_entry(connector_index, name).get("snapshot") == "done" for name in tables
    )


def own(connector_index, table_name):
    return own_snapshot_of(stream_entry(connector_index, table_name))


def names(es, table_name):
    return {
        doc["public_a_id" if table_name == "a" else f"public_{table_name}_id"]: doc[
            f"public_{table_name}_name"
        ]
        for doc in es.docs.values()
        if doc[STREAM_FIELD] == stream(table_name)
    }


def change(database, lsn, *changes):
    """Commits changes in the database's log, the rows have to be changed by the test."""
    for table_name in database.data:
        if table_name not in database.described:
            database.described.add(table_name)
            database.changes(database.relation(table_name))
    database.changes(*database.transaction(lsn, *changes))


@pytest.fixture(autouse=True)
def described(database):
    database.described = set()


async def test_streaming_job_takes_the_first_snapshot_itself(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4, 5)}
    select(connector_index, streaming=["a"])
    _, job_index, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))

    assert set(es.docs) == ids("a", 1, 2, 3, 4, 5)
    # The publication exists before the slot, which starts where no change of the table is missed.
    assert database.executed == [f'CREATE PUBLICATION "{NAME}" FOR TABLE "public"."a"']
    assert database.slot["confirmed_flush_lsn"] == "0/1000"
    assert database.started_from == ["0/1000"]
    assert database.chunks == [("a", [1, 2]), ("a", [3, 4]), ("a", [5])]
    entry = stream_entry(connector_index, "a")
    assert entry["start_position"]["state"] == {
        "lsn": "0/1000",
        "slot": NAME,
        "system": SYSTEM,
        "timeline": 1,
        "oid": database.oid("a"),
        "key": ["id"],
        "key_types": ["integer"],
        "pk": ["5"],
    }
    assert "own_snapshot" not in entry["start_position"]
    assert entry["status"] == "in_progress"
    # The connection that created the slot is not kept.
    assert database.connections[0].closed

    database.data["a"].rows[0]["name"] = "changed"
    change(database, 0x1100, update(database.oid("a"), ("1", "x", "1")))
    await until(lambda: position(connector_index, "a") == "0/1100")
    await stop(task)

    assert es.docs["xe_public_a_1"]["public_a_name"] == "changed"
    assert job_index.source["status"] == JobStatus.SUSPENDED.value


async def test_a_chunk_does_not_overwrite_a_change_made_after_it_was_read(
    es, connector_index, database
):
    """The naive order: read the next chunk ahead, apply changes meanwhile, then write the chunk."""
    database.data = {"a": table(1, 2, 3, 4, 5, 6)}
    select(connector_index, streaming=["a"])

    async def changed_after(table_name, rows):
        if [row_["id"] for row_ in rows] == [3, 4]:
            database.data["a"].rows[2]["name"] = "changed"
            change(database, 0x1100, update(database.oid("a"), ("3", "x", "1")))

    database.after_chunk = changed_after
    _, _, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))
    await until(lambda: position(connector_index, "a") == "0/1100")
    await stop(task)

    assert names(es, "a")[3] == "changed"


async def test_a_chunk_does_not_bring_back_a_row_deleted_after_it_was_read(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4, 5, 6)}
    select(connector_index, streaming=["a"])

    async def deleted_after(table_name, rows):
        if [row_["id"] for row_ in rows] == [3, 4]:
            database.data["a"].rows.pop(3)
            change(database, 0x1100, delete(database.oid("a"), "4", None, None))

    database.after_chunk = deleted_after
    _, _, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))
    await until(lambda: position(connector_index, "a") == "0/1100")
    await stop(task)

    assert set(es.docs) == ids("a", 1, 2, 3, 5, 6)


async def test_a_change_from_before_its_chunk_that_arrives_after_it_finds_the_same_row(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4)}
    select(connector_index, streaming=["a"])

    async def changed_before(table_name, after):
        if after == ["2"]:
            database.data["a"].rows[2]["name"] = "changed"
            database.data["a"].rows.pop(3)

    async def arrives_after(table_name, rows):
        if [row_["id"] for row_ in rows] == [3]:
            change(
                database,
                0x1100,
                update(database.oid("a"), ("3", "x", "1")),
                delete(database.oid("a"), "4", None, None),
            )

    database.before_chunk = changed_before
    database.after_chunk = arrives_after
    _, _, task = start_streaming(connector_index)

    await until(lambda: position(connector_index, "a") == "0/1100")
    await until(done(connector_index, "a"))
    await stop(task)

    assert names(es, "a") == {1: "row 1", 2: "row 2", 3: "changed"}


@pytest.mark.parametrize(
    "old, new",
    [(5, 0), (1, 9)],
    ids=["into a chunk that was read", "into a chunk that is not read yet"],
)
async def test_a_key_change_during_the_snapshot_moves_the_document(
    es, connector_index, database, old, new
):
    database.data = {"a": table(1, 2, 3, 4, 5, 6)}
    select(connector_index, streaming=["a"])

    async def moved(table_name, rows):
        if [row_["id"] for row_ in rows] == [3, 4]:
            moving = next(r for r in database.data["a"].rows if r["id"] == old)
            moving["id"] = new
            moving["name"] = "moved"
            change(
                database,
                0x1100,
                update(
                    database.oid("a"),
                    (str(new), "x", "1"),
                    old=(str(old), None, None),
                ),
            )

    database.after_chunk = moved
    _, _, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))
    await until(lambda: position(connector_index, "a") == "0/1100")
    await stop(task)

    expected = {key: f"row {key}" for key in range(1, 7) if key != old} | {new: "moved"}
    assert names(es, "a") == expected
    assert set(es.docs) == ids("a", *expected)


async def test_a_transaction_that_commits_after_a_chunk_was_read_arrives_behind_it(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4)}
    select(connector_index, streaming=["a"])
    held = {"id": 2, "name": "held", "updated_at": 1}

    async def commits_later(table_name, rows):
        if [row_["id"] for row_ in rows] == [4]:
            # The chunk of key 2 was read while the transaction was open and did not see its row.
            database.data["a"].rows.append(held)
            change(database, 0x1100, insert(database.oid("a"), "2", "x", "1"))

    database.data["a"].rows.pop(1)
    database.after_chunk = commits_later
    _, _, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))
    await until(lambda: position(connector_index, "a") == "0/1100")
    await stop(task)

    assert names(es, "a") == {1: "row 1", 2: "held", 3: "row 3", 4: "row 4"}


async def prepared_stream(es, connector_index, database, *tables):
    """A streaming job that read `tables` and streams them, stopped."""
    select(connector_index, streaming=tables)
    _, _, task = start_streaming(connector_index)
    await until(done(connector_index, *tables))
    await stop(task)
    database.chunks.clear()
    database.executed.clear()


async def test_a_table_that_is_added_waits_for_the_transactions_that_were_open(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1, 2, 3)}
    await prepared_stream(es, connector_index, database, "a")
    select(connector_index, streaming=["a", "b"])
    database.open_xids = {690}
    database.data["a"].rows[0]["name"] = "changed"
    change(database, 0x1100, update(database.oid("a"), ("1", "x", "1")))
    _, _, task = start_streaming(connector_index)

    # The stream of the table that was read before runs while the new one waits.
    await until(lambda: position(connector_index, "a") == "0/1100")
    assert names(es, "a") == {1: "changed"}
    assert database.chunks == []
    assert database.executed == [
        f'ALTER PUBLICATION "{NAME}" SET TABLE "public"."a", "public"."b"'
    ]
    assert stream_entry(connector_index, "b")["snapshot"] == "pending"

    database.open_xids = {705}
    with patch("connectors.sources.postgresql.cdc.SLOT_WAIT_POLL_SECONDS", 0):
        await until(done(connector_index, "b"))
    await stop(task)

    assert names(es, "b") == {1: "row 1", 2: "row 2", 3: "row 3"}
    assert stream_entry(connector_index, "b")["start_position"]["state"]["slot"] == NAME
    # One slot and one reader for both tables.
    assert set(database.slots) == {NAME}


async def test_snapshot_of_an_added_table_fails_when_transactions_stay_open(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1, 2, 3)}
    await prepared_stream(es, connector_index, database, "a")
    select(connector_index, streaming=["a", "b"])
    database.open_xids = {690}
    database.blockers = [
        ("backend", "4242", "app", "batch-job", "idle in transaction", 90)
    ]
    monotonic = iter(range(0, 100000, 20))

    with (
        patch("connectors.sources.postgresql.cdc.SLOT_WAIT_POLL_SECONDS", 0),
        patch(
            "connectors.sources.postgresql.cdc.time.monotonic",
            lambda: next(monotonic),
        ),
    ):
        _, job_index, task = start_streaming(connector_index, slot_creation_timeout=120)
        await task

    error = job_index.source["error"]
    assert "The snapshot of b could not start within 120 seconds" in error
    assert "backend 4242 of user 'app' (application 'batch-job')" in error
    assert database.chunks == []
    assert own(connector_index, "b")["state"] is None


async def test_snapshot_progresses_in_a_database_nobody_writes_to(
    es, connector_index, database
):
    database.data = {"a": table(*range(1, 12))}
    select(connector_index, streaming=["a"])
    _, _, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))
    await stop(task)

    # No message of the server was needed between the chunks.
    assert len(database.chunks) == 6
    assert set(es.docs) == ids("a", *range(1, 12))


async def test_killed_job_continues_the_snapshot_after_the_last_saved_chunk(
    es, connector_index, database
):
    database.data = {"a": table(*range(1, 9))}
    select(connector_index, streaming=["a"])
    _, _, task = start_streaming(connector_index)
    await until(
        lambda: (
            (own(connector_index, "a") or {}).get("state", {})
            and own(connector_index, "a")["state"].get("pk") == ["4"]
        )
    )
    marker = own(connector_index, "a")["marker"]
    await crash(task, connector_index, es)
    database.chunks.clear()
    database.executed.clear()

    _, _, task = start_streaming(connector_index)
    await until(done(connector_index, "a"))
    await stop(task)

    assert database.chunks[0][1][0] >= 5
    assert set(es.docs) == ids("a", *range(1, 9))
    # The slot and the publication of the first job are used, and its marker.
    assert database.executed == []
    assert database.started_from == ["0/1000", "0/1000"]
    assert {doc[SNAPSHOT_FIELD] for doc in es.docs.values()} == {marker}


async def test_chunk_that_was_read_and_not_written_is_read_again(
    es, connector_index, database
):
    database.data = {"a": table(*range(1, 7))}
    select(connector_index, streaming=["a"])
    es.hold("xe_public_a_3")

    async def server_moves_on(table_name, rows):
        if [row_["id"] for row_ in rows] == [3, 4]:
            database.changes(Keepalive(0x1100, False))

    database.after_chunk = server_moves_on
    _, _, task = start_streaming(connector_index)
    await until(lambda: ("a", [5, 6]) in database.chunks)
    await until(lambda: "xe_public_a_3" in es.written_ids())

    # Neither the key of the chunk nor a position behind it is saved while its rows are not written.
    assert own(connector_index, "a")["state"]["pk"] in (None, ["2"])
    assert position(connector_index, "a") in (None, "0/1000")
    assert (streaming_job(connector_index)["position"] or {}).get("lsn") != "0/1100"
    assert set(database.flushed) <= {"0/1000"}

    await crash(task, connector_index, es)
    database.chunks.clear()
    database.after_chunk = None
    _, _, task = start_streaming(connector_index)
    await until(done(connector_index, "a"))
    await stop(task)

    assert database.chunks[0][1][0] <= 3
    assert set(es.docs) == ids("a", *range(1, 7))


async def test_documents_of_a_table_under_snapshot_carry_its_marker(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1, 2, 3, 4)}
    await prepared_stream(es, connector_index, database, "a")
    select(connector_index, streaming=["a", "b"])

    async def both_change(table_name, rows):
        if [row_["id"] for row_ in rows] == [1, 2]:
            database.data["a"].rows[0]["name"] = "changed"
            database.data["b"].rows[3]["name"] = "changed"
            change(
                database,
                0x1100,
                update(database.oid("a"), ("1", "x", "1")),
                update(database.oid("b"), ("4", "x", "1")),
            )

    database.after_chunk = both_change
    _, _, task = start_streaming(connector_index)
    await until(lambda: own(connector_index, "b") is not None)
    marker = own(connector_index, "b")["marker"]
    await until(done(connector_index, "b"))
    await until(lambda: position(connector_index, "a") == "0/1100")
    await stop(task)

    assert {
        doc[SNAPSHOT_FIELD]
        for doc in es.docs.values()
        if doc[STREAM_FIELD] == stream("b")
    } == {marker}
    assert es.docs["xe_public_a_1"]["public_a_name"] == "changed"
    assert es.docs["xe_public_a_1"][SNAPSHOT_FIELD] == NO_SNAPSHOT
    assert names(es, "b")[4] == "changed"


def old_doc(table_name, key, marker="earlier full sync"):
    doc_id = f"xe_public_{table_name}_{key}"
    doc = {
        "id": doc_id,
        STREAM_FIELD: stream(table_name),
        f"public_{table_name}_id": key,
    }
    doc[f"public_{table_name}_name"] = "old"
    if marker is not None:
        doc[SNAPSHOT_FIELD] = marker
    return {doc_id: doc}


async def test_end_of_the_snapshot_deletes_documents_of_rows_that_are_gone(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3), "b": table(1)}
    es.seed(
        old_doc("a", 2)
        | old_doc("a", 7)
        | old_doc("a", 8, NO_SNAPSHOT)
        | old_doc("a", 9, None)
        | old_doc("b", 5)
    )
    select(connector_index, streaming=["a"])
    _, _, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))
    await stop(task)

    # A document without a marker stays, as in a full sync, and so does every document of another stream.
    assert set(es.docs) == ids("a", 1, 2, 3, 9) | ids("b", 5)
    assert names(es, "a")[2] == "row 2"


async def test_end_of_the_snapshot_keeps_what_another_job_wrote_meanwhile(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4)}
    es.seed(old_doc("a", 7))
    select(connector_index, streaming=["a"])

    async def full_sync_writes(table_name, rows):
        if [row_["id"] for row_ in rows] == [3, 4]:
            es.docs.update(old_doc("a", 8, "a full sync in between"))

    database.after_chunk = full_sync_writes
    _, _, task = start_streaming(connector_index)
    await until(done(connector_index, "a"))
    await stop(task)

    assert set(es.docs) == ids("a", 1, 2, 3, 4, 8)


async def test_end_of_the_snapshot_deletes_nothing_after_a_rejected_document(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3)}
    es.seed(old_doc("a", 2) | old_doc("a", 7))
    es.rejected = {"xe_public_a_2"}
    select(connector_index, streaming=["a"])
    _, job_index, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))
    await stop(task)

    # The copy of row 2 from before is the only one, and it can't be told from the document of a row that is gone.
    assert set(es.docs) == ids("a", 1, 2, 3, 7)
    assert job_index.source["rejected_document_count"] == 1


async def test_rejection_during_the_snapshot_is_remembered_across_jobs(
    es, connector_index, database
):
    database.data = {"a": table(*range(1, 9))}
    es.seed(old_doc("a", 1) | old_doc("a", 77))
    es.rejected = {"xe_public_a_1"}
    select(connector_index, streaming=["a"])
    _, _, task = start_streaming(connector_index)
    await until(
        lambda: (
            ((own(connector_index, "a") or {}).get("state") or {}).get("pk") == ["4"]
        )
    )
    assert own(connector_index, "a")["rejected"] is True
    await crash(task, connector_index, es)

    es.rejected = set()
    _, _, task = start_streaming(connector_index)
    await until(done(connector_index, "a"))
    await stop(task)

    assert "xe_public_a_77" in es.docs and "xe_public_a_1" in es.docs


async def test_a_table_is_added_while_another_one_streams(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(*range(1, 9))}
    await prepared_stream(es, connector_index, database, "a")
    select(connector_index, streaming=["a", "b"])
    lsns = iter(range(0x1100, 0x2000, 0x100))
    applied_during = []

    async def a_changes(table_name, rows):
        # A change of the streamed table after every chunk of the new one.
        lsn = next(lsns)
        database.data["a"].rows[0]["name"] = f"at {lsn:x}"
        change(database, lsn, update(database.oid("a"), ("1", "x", "1")))
        applied_during.append(names(es, "a").get(1))

    database.after_chunk = a_changes
    _, _, task = start_streaming(connector_index)
    await until(done(connector_index, "b"))
    await until(lambda: names(es, "a")[1] == database.data["a"].rows[0]["name"])
    await stop(task)

    assert names(es, "b") == {key: f"row {key}" for key in range(1, 9)}
    # The changes of the first table were applied between the chunks, not after the snapshot.
    assert len(set(applied_during)) >= 3
    assert database.started_from[-1] == "0/1000"


async def test_streaming_turned_on_after_a_full_sync_reads_the_table_in_place(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4)}
    select(connector_index, full=["a"])
    await full_sync(connector_index)
    full_sync_marker = es.docs["xe_public_a_1"][SNAPSHOT_FIELD]
    # Rows change and go while nothing streams the table.
    database.data["a"].rows[0]["name"] = "changed"
    database.data["a"].rows.pop(3)
    database.data["a"].rows.pop(2)
    select(connector_index, streaming=["a"])

    _, job_index, task = start_streaming(connector_index)
    await until(lambda: own(connector_index, "a") is not None)
    assert own(connector_index, "a")["sweep"] == [full_sync_marker]
    await until(done(connector_index, "a"))
    await stop(task)

    assert job_index.source["error"] is None
    assert names(es, "a") == {1: "changed", 2: "row 2"}
    assert set(database.slots) == {NAME}


async def test_a_stream_waits_for_an_unfinished_full_sync(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1, 2)}
    await prepared_stream(es, connector_index, database, "a")
    select(connector_index, streaming=["a", "b"])
    job = streaming_job(connector_index)
    job["streams"][stream("b")] = {
        "definition": None,
        "snapshot": "pending",
        "start_position": {
            "snapshot": None,
            "state": None,
            "destination": None,
            "own_snapshot": {"marker": "m", "sweep": [], "state": {"pk": ["1"]}},
        },
    }
    connector_index.source["sync_cursor"] = {
        "checkpoint": {"snapshot": {"id": "unfinished"}, "streams": []}
    }

    refresh_job = take_snapshots(connector_index, PostgreSQLDataSource)

    # Its sweep would delete what a snapshot of the streaming job wrote, and the changes that pass meanwhile are not applied.
    assert own_snapshot_of(refresh_job["streams"][stream("b")]) is None
    assert refresh_job["streams"][stream("b")]["snapshot"] == "pending"


def test_only_a_source_that_snapshots_starts_a_job_without_a_snapshot(connector_index):
    select(connector_index, streaming=["a"])
    runner, _ = create_job(connector_index, job_type=JobType.STREAMING)
    job, connector = runner.sync_job, runner.connector

    assert plan_refresh(job, connector, PostgreSQLDataSource).startable()
    assert not plan_refresh(job, connector, FakeCheckpointingSource).startable()

    connector_index.source["sync_cursor"] = {
        "checkpoint": {"snapshot": {"id": "unfinished"}, "streams": []}
    }
    assert not plan_refresh(job, connector, PostgreSQLDataSource).startable()


def test_job_whose_configuration_points_elsewhere_is_not_started_for_a_snapshot(
    connector_index,
):
    """A host that is wrong for a while must not cost the position: the scheduler applies the change once the new host answers."""
    select(connector_index, streaming=["a"])
    create_job(connector_index, job_type=JobType.STREAMING)
    streaming_job(connector_index)["position"] = {"lsn": "0/1000", "slot": NAME}
    runner, _ = create_job(connector_index, job_type=JobType.STREAMING)
    job, connector = runner.sync_job, runner.connector
    assert plan_refresh(job, connector, PostgreSQLDataSource).startable()

    connector_index.source["configuration"]["host"]["value"] = "192.0.2.1"
    connector = Connector(
        connector_index, {"_id": "1", "_source": connector_index.source}
    )
    refresh = plan_refresh(job, connector, PostgreSQLDataSource)

    assert refresh.invalidated
    assert not refresh.startable()


async def test_a_full_sync_that_completes_replaces_a_snapshot_in_progress(
    es, connector_index, database
):
    database.data = {"a": table(*range(1, 9))}
    select(connector_index, streaming=["a"])
    _, _, task = start_streaming(connector_index)
    await until(lambda: (own(connector_index, "a") or {}).get("state"))
    await stop(task)
    assert own(connector_index, "a") is not None
    assert streaming_job(connector_index)["position"]["slot"] == NAME

    await full_sync(connector_index)
    job = take_snapshots(connector_index, PostgreSQLDataSource)

    entry = job["streams"][stream("a")]
    assert entry["snapshot"] == "done"
    assert own_snapshot_of(entry) is None
    assert entry["start_position"]["state"]["slot"] == OTHER
    assert job["position"] is None


async def test_lost_slot_during_the_snapshot_starts_it_over_with_a_new_slot(
    es, connector_index, database
):
    database.data = {"a": table(*range(1, 9))}
    select(connector_index, streaming=["a"])
    _, _, task = start_streaming(connector_index)
    await until(lambda: (own(connector_index, "a") or {}).get("state"))
    first = own(connector_index, "a")["marker"]
    await stop(task)
    database.slot["wal_status"] = "lost"
    database.chunks.clear()

    _, job_index, task = start_streaming(connector_index)
    await task
    assert "was invalidated" in job_index.source["error"]
    assert own(connector_index, "a") is None
    assert stream_entry(connector_index, "a")["snapshot"] == "pending"
    assert streaming_job(connector_index)["position"] is None

    database.next_lsn = 0x3000
    _, _, task = start_streaming(connector_index)
    await until(done(connector_index, "a"))
    await stop(task)

    assert database.chunks[0] == ("a", [1, 2])
    assert database.slot["wal_status"] == "reserved"
    assert database.started_from[-1] == "0/3000"
    # The documents of the first attempt are told from the ones of the second by their marker.
    assert {doc[SNAPSHOT_FIELD] for doc in es.docs.values()} != {first}
    assert set(es.docs) == ids("a", *range(1, 9))


async def test_table_that_changed_during_its_snapshot_is_read_again(
    es, connector_index, database
):
    database.data = {"a": table(*range(1, 9))}
    select(connector_index, streaming=["a"])
    _, _, task = start_streaming(connector_index)
    await until(lambda: (own(connector_index, "a") or {}).get("state"))
    await stop(task)
    database.oids["a"] = 555

    _, job_index, task = start_streaming(connector_index)
    await task

    assert "dropped and created again" in job_index.source["error"]
    assert own(connector_index, "a") is None


async def test_truncate_during_the_snapshot(es, connector_index, database):
    database.data = {"a": table(1, 2, 3, 4, 5, 6)}
    select(connector_index, streaming=["a"])

    async def truncated(table_name, rows):
        if [row_["id"] for row_ in rows] == [3, 4]:
            database.data["a"].rows[:] = [row(9)]
            change(
                database,
                0x1100,
                truncate(database.oid("a")),
                insert(database.oid("a"), "9", "x", "1"),
            )

    database.after_chunk = truncated
    _, _, task = start_streaming(connector_index)
    await until(done(connector_index, "a"))
    await until(lambda: position(connector_index, "a") == "0/1100")
    await stop(task)

    assert set(es.docs) == ids("a", 9)


async def test_empty_table_is_done_at_once(es, connector_index, database):
    database.data = {"a": table()}
    select(connector_index, streaming=["a"])
    _, _, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))
    await stop(task)

    assert es.docs == {}
    assert stream_entry(connector_index, "a")["start_position"]["state"]["pk"] is None


async def test_selected_table_that_does_not_exist_is_skipped(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    select(connector_index, streaming=["a", "gone"])
    _, _, task = start_streaming(connector_index)

    await until(done(connector_index, "a"))
    await stop(task)

    assert set(es.docs) == ids("a", 1)
    assert stream_entry(connector_index, "gone")["snapshot"] == "pending"


async def test_snapshot_refuses_a_table_that_can_not_be_streamed(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    database.replica_identities["a"] = "n"
    select(connector_index, streaming=["a"])
    _, job_index, task = start_streaming(connector_index)
    await task

    assert "REPLICA IDENTITY NOTHING" in job_index.source["error"]
    assert database.executed == []
    assert database.slots == {}


async def test_changes_get_their_turn_while_they_keep_coming(database):
    """A position does not start the next rows of the snapshot before the stream had its time."""
    database.data = {"a": table(1, 2, 3, 4, 5, 6)}
    data_source = PostgreSQLDataSource(
        configuration=DataSourceConfiguration(configuration())
    )
    data_source.set_connector_id("1")
    data_source.set_cluster_uuid(CLUSTER_UUID)
    data_source.set_selected_streams([{"name": stream("a"), "sync_mode": "streaming"}])
    data_source.set_checkpoints({stream("a"): Checkpoint(stream("a"), None)})
    for lsn in range(0x1100, 0x1600, 0x100):
        database.changes(Keepalive(lsn, False))

    seen = []
    with (
        patch("connectors.sources.postgresql.datasource.STREAM_SLICE_SECONDS", 3600),
        patch("connectors.sources.postgresql.cdc.IDLE_POSITION_SECONDS", 0),
    ):
        async for item in data_source.get_docs_streaming():
            seen.append(item)
            if isinstance(item, Checkpoint) and item.complete:
                break

    kinds = [
        "chunk" if isinstance(item, tuple) else type(item).__name__ for item in seen
    ]
    first_row = kinds.index("chunk")
    # The keepalives that were waiting are handed on as one position before the first row is read.
    assert "StreamPosition" in kinds[:first_row]
    assert kinds.count("chunk") == 6


async def test_change_stream_says_when_the_server_has_nothing_only_when_asked(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    changes = change_stream(database)
    database.changes(Keepalive(0x1100, False))

    events = changes.events()
    assert isinstance(await anext(events), Position)
    changes.idle_events = True
    assert isinstance(await anext(events), Idle)
    await events.aclose()


async def test_change_stream_counts_the_time_its_reader_was_away_as_silence(database):
    database.data = {"a": table(1)}
    database.slot = {"confirmed_flush_lsn": "0/1000", "wal_status": "reserved"}
    changes = change_stream(database, network_timeout=30)
    changes.idle_events = True
    database.wal_sender_timeout = 30000
    clock = [0.0]
    idle = 0

    with (
        patch("connectors.sources.postgresql.cdc.time.monotonic", lambda: clock[0]),
        pytest.raises(ConnectionError, match="PostgreSQL sent nothing"),
    ):
        async for event in changes.events():
            if isinstance(event, Idle):
                # Rows of a snapshot are read for a while, and no message is waiting afterwards.
                idle += 1
                clock[0] += 20

    assert idle == 2


async def test_client_reads_a_chunk_after_a_key_without_a_transaction():
    client = real_client(max_column_size=0, fetch_size=3)
    client.engine = FakeEngine()
    key = FakeTable(key=("id",), columns={"id": "integer", "name": "text"}).columns[:1]
    client.table_columns = AsyncMock(return_value=key)

    await client.table_chunk("a", key, ["3"])
    await client.table_chunk("a", key)

    (after, parameters), (first, _) = client.engine.statements
    assert parameters == {"key_0": "3"}
    assert after == (
        'SELECT *, ARRAY[CAST("id" AS text)] AS "_sync_position" FROM ONLY "public"."a" '
        'WHERE ("id") > (CAST(CAST(:key_0 AS text) AS integer)) ORDER BY "id" LIMIT 3'
    )
    assert " WHERE " not in first
    # No transaction stays open between two chunks.
    assert client.engine.options == [{"isolation_level": "AUTOCOMMIT"}] * 2


def test_queries_for_the_transactions_a_new_table_waits_for():
    queries = PostgreSQLQueries()
    assert "pg_snapshot_xmax(pg_current_snapshot())" in queries.snapshot_xmax()
    assert "pg_snapshot_xmin(pg_current_snapshot())" in queries.snapshot_xmin()
    # A user without pg_read_all_stats sees the locks of every transaction, and not its id in pg_stat_activity.
    listed = queries.transactions_below(xid=2**32 + 700)
    assert "FROM pg_locks l JOIN pg_stat_activity a" in listed
    assert "l.locktype = 'transactionid'" in listed and "pg_prepared_xacts" in listed
    assert listed.count("AS bigint) < 700") == 2


def test_postgresql_starts_only_streams_a_full_sync_prepared():
    assert PostgreSQLDataSource.can_stream_from({"lsn": "0/1", "slot": NAME})
    assert not PostgreSQLDataSource.can_stream_from({"pk": ["1"], "cursor": None})
    assert not PostgreSQLDataSource.can_stream_from(None)


async def test_source_still_asks_for_a_full_sync_for_a_stream_it_was_not_given(
    database,
):
    database.data = {"a": FakeTable(row(1))}
    data_source = PostgreSQLDataSource(
        configuration=DataSourceConfiguration(configuration())
    )
    data_source.set_connector_id("1")
    data_source.set_cluster_uuid(CLUSTER_UUID)
    data_source.set_selected_streams([{"name": stream("a"), "sync_mode": "streaming"}])
    data_source.set_checkpoints({})

    with pytest.raises(StreamingResyncRequired, match="no full sync has prepared"):
        await anext(data_source.get_docs_streaming())
