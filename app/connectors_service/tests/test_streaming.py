#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs the streaming job of a connector through the real job runner, orchestrator,
extractor and sink against an in-memory Elasticsearch, with both ways of storing the job."""

import asyncio
import copy
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.source import (
    STREAM_FIELD,
    StreamingResyncRequired,
    StreamPosition,
    StreamTruncated,
)
from elasticsearch import ApiError

from connectors.checkpoints import NO_SNAPSHOT, SNAPSHOT_FIELD
from connectors.es.index import DocumentNotFoundError
from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.protocol import JobStatus, JobType
from connectors.streaming_state import (
    MAX_COUNTER,
    MAX_EVENTS,
    SNAPSHOT_DONE,
    SNAPSHOT_PENDING,
    parse_time,
    pending_stream,
    start_position,
    stream_definition,
    streaming_job_id,
)
from connectors.sync_job_runner import SyncJobStartError
from tests.fake_sources import FakeCheckpointingSource
from tests.test_checkpointing import (
    INDEX,
    INDEX_UUID,
    OTHER_INDEX,
    FakeElasticsearch,
    FakeIndex,
    create_job,
    destination,
    jobs_of,
    previously_synced,
    real_sleep,
    run_job,
    settle,
    streaming_job,
    until,
)

STREAM = "t"
TRUNCATE = "truncate"
STREAMING = [{"name": STREAM, "sync_mode": "streaming"}]


class FakeStreamingSource(FakeCheckpointingSource):
    """Replays `changes` from the saved offset, then idles with a position per poll until `fails_with` is raised.

    The operation `TRUNCATE` in `changes` reports the stream as emptied.
    """

    service_type = "fake_streaming"
    streaming_sync_enabled = True
    position_safe_fields = ("batch_size",)

    fails_with = None
    hangs = False
    started_from = []
    saved = []
    saving_fails = False
    released = []
    source_time = None
    caught_up = False

    async def position_saved(self, position):
        self.saved.append(position)
        if self.saving_fails:
            msg = "can't tell the backend"
            raise ConnectionError(msg)

    async def release_streaming_resources(self):
        self.released.append((self.connector_id, self.configuration.get("collection")))

    async def get_docs_streaming(self, filtering=None):
        checkpoint = self.checkpoint(STREAM)
        if checkpoint is None or checkpoint.state is None:
            raise StreamingResyncRequired(STREAM, "no position")
        state = self.streaming_position() or checkpoint.state
        offset = state.get("offset", 0)
        self.started_from.append(offset)

        while True:
            for key, operation, row in self.changes[offset:]:
                if operation == TRUNCATE:
                    yield StreamTruncated(STREAM)
                else:
                    yield self._doc(STREAM, key, row), None, operation
                offset += 1
            yield StreamPosition(
                {"offset": offset},
                source_time=self.source_time,
                caught_up=self.caught_up,
            )
            if self.fails_with is not None:
                raise self.fails_with
            while self.hangs:
                await real_sleep(0)
            await real_sleep(0)


@pytest.fixture(autouse=True)
def no_waiting():
    async def _yield(*_):
        await real_sleep(0)

    with patch.object(asyncio, "sleep", _yield):
        yield


@pytest.fixture(name="es")
def fake_elasticsearch():
    fake = FakeElasticsearch()
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch("connectors.sync_job_runner.ESManagementClient", return_value=fake),
    ):
        yield fake


@pytest.fixture(name="connector_index", params=["bridge", "api"])
def fake_connector_index(request):
    index = FakeIndex(
        {
            "index_name": INDEX,
            "service_type": FakeStreamingSource.service_type,
            "status": "connected",
            "last_sync_status": "completed",
            "features": {},
            "sync_cursor": None,
            "configuration": {},
            "pipeline": {"name": "pipeline"},
            "scheduling": {"streaming": {"enabled": True}},
        }
    )
    jobs_of(index).api = request.param == "api"
    return index


@pytest.fixture(name="source")
def fake_source(monkeypatch):
    for attribute, value in (
        ("tables", {}),
        ("changes", []),
        ("fails_with", None),
        ("hangs", False),
        ("started_from", []),
        ("saved", []),
        ("saving_fails", False),
        ("released", []),
        ("source_time", None),
        ("caught_up", False),
    ):
        monkeypatch.setattr(FakeStreamingSource, attribute, value)
    return FakeStreamingSource


def start(connector_index, content_sync_waiting=False, **service_config):
    runner, job_index = create_job(
        connector_index, job_type=JobType.STREAMING, source_klass=FakeStreamingSource
    )
    runner.service_config = service_config
    job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=content_sync_waiting
    )
    return runner, job_index, asyncio.create_task(runner.execute())


SNAPSHOT = "the last full sync"


def stored_position(
    connector_index,
    offset,
    streams=(STREAM,),
    position=None,
    destination=f"{INDEX}/{INDEX_UUID}",
):
    """Leaves the connector and its streaming job as after a full sync that read the streams at `offset` and wrote to `destination`, and a claim that took its snapshots."""
    jobs = jobs_of(connector_index)
    job = streaming_job(connector_index)
    if job is None:
        job = jobs.put(streaming_job_id("1"), jobs.new_job("1"))
    selected = {
        stream["name"]: stream
        for stream in connector_index.source.get("selected_streams") or []
    }
    connector_index.source["sync_cursor"] = {
        "checkpoint": {
            "destination": destination,
            "streams": [
                {"stream": name, "state": {"offset": offset}, "complete": True}
                for name in streams
            ],
            "completed_snapshot": SNAPSHOT,
            "snapshot": None,
        }
    }
    job["streams"] = {
        name: pending_stream(
            stream_definition(name, None, selected.get(name, {}).get("cursor_field"))
        )
        | {
            "snapshot": SNAPSHOT_DONE,
            "start_position": start_position(SNAPSHOT, {"offset": offset}, destination),
        }
        for name in streams
    }
    job["position"] = position
    return job


def bridge_only(connector_index, what):
    """Skips a test of something the connector API does not store for a streaming job."""
    if jobs_of(connector_index).api:
        pytest.skip(f"the connector API does not store {what}")


def position(connector_index):
    return streaming_job(connector_index)["position"]


def offset(connector_index):
    return (position(connector_index) or {}).get("offset")


def events(connector_index):
    bridge_only(connector_index, "events")
    return [
        (event["from"], event["to"], event["reason"])
        for event in streaming_job(connector_index)["events"]
    ]


def changed_by_another_process(connector_index, **fields):
    doc = jobs_of(connector_index).docs[streaming_job_id("1")]
    doc["_source"].update(fields)
    doc["_seq_no"] += 1


def lease_runs_out(connector_index):
    jobs_of(connector_index).now = datetime.now(timezone.utc) + timedelta(hours=1)


async def stop(task):
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def kill(task, connector_index):
    """Ends a worker like a dying process does: the job document stays as it was."""
    doc = jobs_of(connector_index).docs[streaming_job_id("1")]
    persisted = copy.deepcopy(doc["_source"])
    await stop(task)
    doc["_source"].clear()
    doc["_source"].update(persisted)
    doc["_seq_no"] += 1


def freeze(runner):
    """Holds back everything the worker writes to its job until the returned event is set."""
    thawed = asyncio.Event()
    write = runner.sync_job.write

    async def frozen(**kwargs):
        await thawed.wait()
        return await write(**kwargs)

    runner.sync_job.write = frozen
    return thawed


async def test_streaming_applies_changes_without_sweeping(es, connector_index, source):
    es.seed(previously_synced(STREAM, 1, 2, 3))
    stored_position(connector_index, 0)
    source.changes = [
        (4, OP_INDEX, {"title": "new"}),
        (2, OP_INDEX, {"title": "changed"}),
        (1, OP_DELETE, {}),
        (9, OP_DELETE, {}),
    ]
    runner, job_index, task = start(connector_index)

    await until(lambda: position(connector_index) == {"offset": 4})
    assert {doc_id: doc["title"] for doc_id, doc in es.docs.items()} == {
        "t-2": "changed",
        "t-3": "old",
        "t-4": "new",
    }
    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.IN_PROGRESS.value
    assert job["checkpointed_at"]
    assert connector_index.source["last_sync_status"] == JobStatus.COMPLETED.value
    # Deleting a document that is not there is not an error.
    assert runner.sync_orchestrator.error_monitor.total_error_count == 0
    await until(lambda: job["streams"][STREAM]["indexed_document_count"] == 2)
    assert job["streams"][STREAM]["deleted_document_count"] == 2
    assert job["streams"][STREAM]["start_position"]["state"] == {"offset": 0}

    await stop(task)
    assert job["status"] == JobStatus.SUSPENDED.value
    assert job["streams"][STREAM]["status"] == "suspended"
    assert set(es.docs) == {"t-2", "t-3", "t-4"}
    assert events(connector_index)[-1] == (
        "in_progress",
        "suspended",
        "the service is shutting down",
    )


def unfinished_full_sync(connector_index, destination=f"{INDEX}/{INDEX_UUID}"):
    """Leaves the cursor as after a full sync that was interrupted."""
    connector_index.source["sync_cursor"]["checkpoint"] |= {
        "destination": destination,
        "snapshot": {
            "id": "unfinished",
            "fingerprint": "f",
            "streams": [],
            "unwritten_ids": [],
            "sweepable": True,
            "written": True,
        },
    }


async def test_streaming_stamps_documents_while_a_full_sync_is_unfinished(
    es, connector_index, source
):
    es.seed(previously_synced(STREAM, 1, 2))
    stored_position(connector_index, 0)
    unfinished_full_sync(connector_index)
    source.changes = [(1, OP_INDEX, {"title": "changed"})]
    runner, job_index, task = start(connector_index)

    await until(lambda: position(connector_index) == {"offset": 1})

    # Without the stamp the full sync that continues would delete the document when it ends.
    assert es.docs["t-1"][SNAPSHOT_FIELD] == "unfinished"
    await stop(task)


async def test_streaming_does_not_stamp_the_id_of_a_full_sync_of_another_index(
    es, connector_index, source
):
    es.seed(previously_synced(STREAM, 1, 2))
    stored_position(connector_index, 0)
    unfinished_full_sync(connector_index, destination="another/index")
    connector_index.source["sync_cursor"]["checkpoint"]["destination"] = "another/index"
    source.changes = [(1, OP_INDEX, {"title": "changed"})]
    runner, job_index, task = start(connector_index)

    await until(lambda: es.docs["t-1"].get("title") == "changed")

    assert es.docs["t-1"][SNAPSHOT_FIELD] == NO_SNAPSHOT
    await stop(task)


async def test_streaming_does_not_write_the_connector_document(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    cursor = copy.deepcopy(connector_index.source["sync_cursor"])
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, _, task = start(connector_index)

    await until(lambda: position(connector_index) == {"offset": 1})
    await stop(task)

    assert connector_index.updates == []
    assert connector_index.source["sync_cursor"] == cursor
    assert "write_epoch" not in connector_index.source


async def test_streaming_starts_where_the_full_sync_read_and_resumes_from_its_position(
    es, connector_index, source
):
    stored_position(connector_index, 1)
    source.changes = [
        (1, OP_INDEX, {"title": "before the snapshot"}),
        (2, OP_INDEX, {"title": "after the snapshot"}),
    ]
    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 2})
    await stop(task)

    source.changes.append((3, OP_INDEX, {"title": "while it was down"}))
    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 3})
    await stop(task)

    assert source.started_from == [1, 2]
    assert set(es.docs) == {"t-2", "t-3"}
    job = streaming_job(connector_index)
    assert job["streams"][STREAM]["start_position"]["state"] == {"offset": 1}
    assert job["generation"] == 1


async def test_streaming_makes_way_for_a_waiting_content_sync(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, job_index, task = start(connector_index)
    await until(lambda: "t-1" in es.docs)

    job_index.content_sync_waiting_or_running.return_value = True
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert position(connector_index) == {"offset": 1}
    assert events(connector_index)[-1][2] == "a content sync is waiting"


async def test_streaming_does_not_start_while_a_content_sync_waits(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, job_index, task = start(connector_index, content_sync_waiting=True)
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert source.started_from == []
    assert es.docs == {}


async def test_streaming_that_needs_a_resync_fails_and_asks_for_a_new_snapshot(
    es, connector_index, source
):
    stored_position(connector_index, 0, position={"offset": 0})
    source.fails_with = StreamingResyncRequired(STREAM, "history lost")
    _, job_index, task = start(connector_index)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.ERROR.value
    assert "history lost" in job["error"]
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    assert job["streams"][STREAM]["start_position"] == start_position(SNAPSHOT)
    assert job["streams"][STREAM]["status"] == "error"
    assert job["restart"]["count"] == 1
    assert "history lost" in job["restart"]["last_error"]


async def test_resync_of_some_streams_keeps_the_position_for_the_others(
    es, connector_index, source
):
    stored_position(
        connector_index, 0, streams=(STREAM, "u", "kept"), position={"offset": 0}
    )
    source.fails_with = StreamingResyncRequired([STREAM, "u"], "the slot is gone")
    _, _, task = start(connector_index)
    await task

    job = streaming_job(connector_index)
    assert "Streams 't', 'u' can't continue" in job["error"]
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    assert job["streams"]["u"]["snapshot"] == SNAPSHOT_PENDING
    assert job["streams"]["kept"]["snapshot"] == SNAPSHOT_DONE
    assert job["streams"]["kept"]["start_position"]["state"] == {"offset": 0}
    assert job["position"] == {"offset": 0}


async def test_streaming_needs_a_source_that_supports_it(es, connector_index):
    stored_position(connector_index, 0)
    runner, job_index = create_job(connector_index, job_type=JobType.STREAMING)
    job_index.content_sync_waiting_or_running = AsyncMock(return_value=False)
    await runner.execute()

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "does not support streaming sync" in job_index.source["error"]


async def test_full_sync_waits_for_a_running_streaming_sync(connector_index, source):
    runner, job_index = create_job(connector_index, source_klass=FakeStreamingSource)
    job_index.streaming_sync_running = AsyncMock(return_value=True)

    with pytest.raises(SyncJobStartError):
        await runner.execute()

    assert job_index.source["status"] == JobStatus.PENDING.value
    assert STREAM_FIELD not in connector_index.source


def streaming_runs(connector_index):
    """What a full sync asks Elasticsearch before it starts: whether a worker holds the lease of the streaming job."""
    job = streaming_job(connector_index)
    return (
        job["status"] in ("in_progress", "canceling")
        and parse_time(job["lease_expires_at"]) > jobs_of(connector_index).clock()
    )


async def test_full_sync_and_streaming_of_two_services_never_write_at_the_same_time(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "streamed"})]
    source.tables = {STREAM: {1: {"title": "read by the full sync"}}}
    _, streaming_index, streaming = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})

    # Another service picks up a full sync while the first one streams.
    full, full_index = create_job(connector_index, source_klass=FakeStreamingSource)
    full_index.streaming_sync_running = AsyncMock(
        side_effect=lambda *_: streaming_runs(connector_index)
    )
    with pytest.raises(SyncJobStartError):
        await full.execute()
    assert full_index.source["status"] == JobStatus.PENDING.value
    assert es.docs["t-1"]["title"] == "streamed"

    # The waiting full sync makes the streaming job stop at its position.
    streaming_index.content_sync_waiting_or_running.return_value = True
    await streaming
    assert streaming_job(connector_index)["status"] == JobStatus.SUSPENDED.value

    full, full_index = create_job(connector_index, source_klass=FakeStreamingSource)
    full_index.streaming_sync_running = AsyncMock(
        side_effect=lambda *_: streaming_runs(connector_index)
    )
    writes = len(es.bulk_requests)

    async def streaming_tries_to_start():
        # The other service finds the suspended streaming job while the full sync writes.
        es.before_bulk = None
        _, _, task = start(connector_index, content_sync_waiting=True)
        await task

    es.before_bulk = streaming_tries_to_start
    await full.execute()

    assert full_index.source["status"] == JobStatus.COMPLETED.value
    assert len(es.bulk_requests) > writes
    assert source.started_from == [0]
    assert streaming_job(connector_index)["status"] == JobStatus.SUSPENDED.value
    assert es.docs["t-1"]["title"] == "read by the full sync"

    # Streaming replays from where the full sync read, with a higher version than the full sync wrote.
    _, _, streaming = start(connector_index)
    await until(lambda: source.started_from == [0, 0])
    await until(lambda: position(connector_index) == {"offset": 1})
    await stop(streaming)
    assert es.docs["t-1"]["title"] == "streamed"


async def test_streaming_takes_the_snapshots_of_a_full_sync_when_it_is_claimed(
    es, connector_index, source
):
    stored_position(connector_index, 5, position={"offset": 9})
    job = streaming_job(connector_index)
    job.update(indexed_document_count=40)
    before = copy.deepcopy(job)
    source.tables = {STREAM: {1: {"title": "one"}}, "u": {}}
    writes = len(jobs_of(connector_index).writes)

    await run_job(connector_index, source_klass=FakeStreamingSource)

    # The full sync leaves its snapshots in the cursor of the connector and the streaming job alone.
    checkpoint = connector_index.source["sync_cursor"]["checkpoint"]
    assert checkpoint["completed_snapshot"] not in (None, SNAPSHOT)
    assert job == before
    assert len(jobs_of(connector_index).writes) == writes

    _, _, task = start(connector_index)
    await until(lambda: source.started_from == [0])
    await stop(task)

    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert job["streams"][STREAM]["start_position"] == {
        "snapshot": checkpoint["completed_snapshot"],
        "state": {"key": 1},
        "destination": f"{INDEX}/{INDEX_UUID}",
    }
    assert job["streams"]["u"]["start_position"]["state"] == {"key": 0}
    bridge_only(connector_index, "the generation and the counters at a claim")
    assert job["generation"] == 2
    assert job["indexed_document_count"] == 0
    assert (
        "a full sync took the snapshots of 2 streams" in events(connector_index)[-2][2]
    )


async def test_snapshots_of_a_full_sync_are_taken_once(es, connector_index, source):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})
    await stop(task)

    _, _, task = start(connector_index)
    await until(lambda: source.started_from == [0, 1])
    await stop(task)

    assert position(connector_index) == {"offset": 1}


async def test_full_sync_seeds_only_the_streams_selected_for_streaming(
    es, connector_index, source
):
    connector_index.source["selected_streams"] = [
        *STREAMING,
        {"name": "u", "sync_mode": "full"},
        {"name": "missing", "sync_mode": "streaming"},
    ]
    source.tables = {STREAM: {1: {"title": "one"}}, "u": {1: {"title": "one"}}}

    await run_job(connector_index, source_klass=FakeStreamingSource)
    _, _, task = start(connector_index)
    await until(lambda: source.started_from == [0])
    await stop(task)

    streams = streaming_job(connector_index)["streams"]
    assert set(streams) == {STREAM, "missing"}
    assert streams[STREAM]["snapshot"] == SNAPSHOT_DONE
    assert streams["missing"]["snapshot"] == SNAPSHOT_PENDING


async def test_full_sync_prepares_selected_streams_before_streaming_is_turned_on(
    es, connector_index, source
):
    connector_index.source["scheduling"] = {"streaming": {"enabled": False}}
    connector_index.source["selected_streams"] = list(STREAMING)
    source.tables = {STREAM: {1: {"title": "one"}}}

    await run_job(connector_index, source_klass=FakeStreamingSource)

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.PENDING.value
    assert job["streams"] == {}

    # Streaming is turned on later: the first claim finds the snapshots of that full sync.
    connector_index.source["scheduling"] = {"streaming": {"enabled": True}}
    _, _, task = start(connector_index)
    await until(lambda: source.started_from == [0])
    await stop(task)
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE


async def test_full_sync_of_a_connector_that_does_not_stream_creates_no_streaming_job(
    es, connector_index, source
):
    connector_index.source["scheduling"] = {"streaming": {"enabled": False}}
    source.tables = {STREAM: {1: {"title": "one"}}}

    await run_job(connector_index, source_klass=FakeStreamingSource)

    assert streaming_job(connector_index) is None


async def test_streaming_tells_the_source_which_position_is_saved(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, _, task = start(connector_index)

    await until(lambda: source.saved)

    assert source.saved == [{"offset": 1}]
    assert position(connector_index) == {"offset": 1}
    await stop(task)


async def test_streaming_does_not_tell_the_source_about_a_position_it_could_not_save(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    es.hold("t-1")
    _, _, task = start(connector_index)

    await until(lambda: "t-1" in es.written_ids())
    await settle()

    assert source.saved == []
    assert position(connector_index) is None
    await stop(task)


async def test_streaming_continues_when_the_source_fails_on_a_saved_position(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.saving_fails = True
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, job_index, task = start(connector_index)

    await until(lambda: source.saved)
    source.changes.append((2, OP_INDEX, {"title": "newer"}))
    await until(lambda: len(source.saved) == 2)

    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert set(es.docs) == {"t-1", "t-2"}
    await stop(task)


async def test_streaming_deletes_the_documents_of_a_truncated_stream(
    es, connector_index, source
):
    es.seed(previously_synced(STREAM, 1, 2) | previously_synced("other", 1))
    stored_position(connector_index, 0)
    source.changes = [
        (3, OP_INDEX, {"title": "before"}),
        (0, TRUNCATE, {}),
        (4, OP_INDEX, {"title": "after"}),
    ]
    _, _, task = start(connector_index)

    await until(lambda: position(connector_index) == {"offset": 3})
    await stop(task)

    assert set(es.docs) == {"t-4", "other-1"}
    assert (
        streaming_job(connector_index)["streams"][STREAM]["indexed_document_count"] == 2
    )


async def test_selected_stream_joins_without_moving_the_position(
    es, connector_index, source
):
    connector_index.source["selected_streams"] = list(STREAMING)
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, job_index, task = start(connector_index)
    await until(lambda: "t-1" in es.docs)

    connector_index.source["selected_streams"] = [
        *STREAMING,
        {"name": "u", "sync_mode": "streaming"},
    ]
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.SUSPENDED.value
    assert job["position"] == {"offset": 1}
    assert events(connector_index)[-1][2] == "u selected"
    assert source.released == []

    _, _, task = start(connector_index)
    await until(lambda: job["status"] == JobStatus.IN_PROGRESS.value)
    await until(lambda: source.started_from == [0, 1])
    await stop(task)

    assert job["generation"] == 2
    assert job["streams"]["u"]["snapshot"] == SNAPSHOT_PENDING
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert (
        job["connector"]["selected_streams"]
        == (connector_index.source["selected_streams"])
    )
    assert job["position"] == {"offset": 1}


async def test_source_is_only_given_the_streams_whose_snapshot_is_done(
    es, connector_index, source
):
    connector_index.source["selected_streams"] = [
        *STREAMING,
        {"name": "u", "sync_mode": "streaming"},
        {"name": "f", "sync_mode": "full"},
    ]
    stored_position(connector_index, 0)
    runner, _, task = start(connector_index)
    job = streaming_job(connector_index)
    await until(lambda: source.started_from == [0])

    assert set(runner.data_provider.selected_streams()) == {STREAM, "f"}
    assert job["streams"]["u"]["snapshot"] == SNAPSHOT_PENDING
    assert job["streams"]["u"]["status"] == "pending"
    assert job["streams"][STREAM]["status"] == "in_progress"
    await stop(task)
    assert job["streams"][STREAM]["status"] == "suspended"


async def test_stream_whose_definition_changed_waits_for_a_new_snapshot(
    es, connector_index, source
):
    connector_index.source["selected_streams"] = [
        *STREAMING,
        {"name": "u", "sync_mode": "streaming"},
    ]
    job = stored_position(
        connector_index, 0, streams=(STREAM, "u"), position={"offset": 3}
    )
    # The catalog listed the stream with the key `id` when it got its snapshot.
    job["streams"]["u"]["definition"] = stream_definition("u", ["id"])
    connector_index.source["catalog"] = {
        "streams": [{"name": "u", "primary_key": ["id", "tenant"]}]
    }

    _, _, task = start(connector_index)
    await until(lambda: source.started_from == [3])
    await stop(task)

    job = streaming_job(connector_index)
    assert job["streams"]["u"]["snapshot"] == SNAPSHOT_PENDING
    assert job["streams"]["u"]["start_position"] == start_position(SNAPSHOT)
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert job["position"] == {"offset": 3}
    assert "u changed" in events(connector_index)[0][2]


async def test_stream_that_is_no_longer_selected_is_removed(
    es, connector_index, source
):
    connector_index.source["selected_streams"] = list(STREAMING)
    stored_position(connector_index, 0, streams=(STREAM, "u"), position={"offset": 3})

    _, _, task = start(connector_index)
    await until(lambda: source.started_from == [3])
    await stop(task)

    assert set(streaming_job(connector_index)["streams"]) == {STREAM}
    assert position(connector_index) == {"offset": 3}


async def test_changed_selection_suspends_a_source_that_reaches_no_position(
    es, connector_index, source
):
    connector_index.source["selected_streams"] = list(STREAMING)
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    source.hangs = True
    _, job_index, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})

    connector_index.source["selected_streams"] = [
        *STREAMING,
        {"name": "u", "sync_mode": "streaming"},
    ]
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert position(connector_index) == {"offset": 1}


def remove_document(connector_index):
    connector_index.fetch_response_by_id = AsyncMock(side_effect=DocumentNotFoundError)


def mark_as_deleted(connector_index):
    connector_index.source["deleted"] = True


@pytest.mark.parametrize("delete", [remove_document, mark_as_deleted])
async def test_deleted_connector_releases_what_streaming_left_on_the_backend(
    es, connector_index, source, delete
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, job_index, task = start(connector_index)
    await until(lambda: "t-1" in es.docs)

    delete(connector_index)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "Connector is not found" in job_index.source["error"]
    assert source.released == [("1", None)]


async def test_deleted_connector_is_not_held_up_by_a_failing_release(
    es, connector_index, source, monkeypatch
):
    monkeypatch.setattr(
        source, "release_streaming_resources", AsyncMock(side_effect=ConnectionError)
    )
    stored_position(connector_index, 0)
    _, job_index, task = start(connector_index)
    await until(lambda: job_index.source["status"] == JobStatus.IN_PROGRESS.value)

    connector_index.fetch_response_by_id = AsyncMock(side_effect=DocumentNotFoundError)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value


async def test_streaming_job_whose_worker_holds_the_lease_is_left_alone(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, _, first = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})
    job = streaming_job(connector_index)
    owner, epoch = job["worker_id"], job["write_epoch"]

    _, _, second = start(connector_index)
    await second

    assert (job["worker_id"], job["write_epoch"]) == (owner, epoch)
    assert job["status"] == JobStatus.IN_PROGRESS.value
    assert source.started_from == [0]
    await stop(first)


async def test_streaming_job_that_changed_since_it_was_read_is_not_claimed(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    runner, job_index = create_job(
        connector_index, job_type=JobType.STREAMING, source_klass=FakeStreamingSource
    )
    changed_by_another_process(connector_index, worker_hostname="another")

    await runner.execute()

    assert job_index.source["status"] == JobStatus.PENDING.value
    assert source.started_from == []


async def test_runner_tells_a_claim_that_failed_from_one_that_another_worker_won(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    jobs = jobs_of(connector_index)

    async def _refuse(*_):
        msg = "bad request"
        raise ApiError(msg, Mock(status=400), {})

    jobs.before_write = _refuse
    failed, job_index = create_job(
        connector_index, job_type=JobType.STREAMING, source_klass=FakeStreamingSource
    )
    await failed.execute()
    assert failed.streaming_claim is False
    assert job_index.source["status"] == JobStatus.PENDING.value

    jobs.before_write = None
    lost, _ = create_job(
        connector_index, job_type=JobType.STREAMING, source_klass=FakeStreamingSource
    )
    changed_by_another_process(connector_index, worker_hostname="another")
    await lost.execute()
    assert lost.streaming_claim is None

    claimed, _, task = start(connector_index)
    await until(lambda: source.started_from == [0])
    assert claimed.streaming_claim is True
    await stop(task)


async def test_streaming_stops_without_touching_a_job_that_was_taken_over(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, job_index, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})

    changed_by_another_process(
        connector_index, worker_id="the worker that took over", position={"offset": 7}
    )
    writes = len(jobs_of(connector_index).writes)
    source.changes.append((2, OP_INDEX, {"title": "two"}))
    await task

    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert jobs_of(connector_index).writes[writes:] == []
    assert position(connector_index) == {"offset": 7}


async def test_worker_whose_lease_ran_out_is_replaced_and_saves_nothing_more(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    first_runner, _, first = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})
    job = streaming_job(connector_index)
    first_worker, first_epoch = job["worker_id"], job["write_epoch"]

    thawed = freeze(first_runner)
    # The first worker reads on and has a newer position to save when it comes back.
    source.changes.append((2, OP_INDEX, {"title": "two"}))
    await until(lambda: first_runner._acknowledged_position() == {"offset": 2})
    lease_runs_out(connector_index)
    source.hangs = True
    _, _, second = start(connector_index)
    await until(lambda: job["worker_id"] != first_worker)
    taken_over_at = copy.deepcopy(job["position"])
    writes = len(jobs_of(connector_index).writes)
    thawed.set()
    await first

    assert job["status"] == JobStatus.IN_PROGRESS.value
    assert job["write_epoch"] > first_epoch
    assert job["generation"] == 1
    assert taken_over_at == {"offset": 1}
    assert first_runner._fence.lost
    assert events(connector_index)[-1][2].endswith(
        f"took it over from {first_worker}, which stopped reporting"
    )
    assert source.started_from == [0, 1]
    source.hangs = False
    await until(lambda: position(connector_index) == {"offset": 2})
    # Every write since the takeover came from the second worker.
    assert all(
        (write.get("doc") or {}).get("worker_id") in (None, job["worker_id"])
        for write in jobs_of(connector_index).writes[writes:]
    )
    await stop(second)


async def test_streaming_job_that_was_deleted_stops_its_worker(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})

    del jobs_of(connector_index).docs[streaming_job_id("1")]
    await task

    assert streaming_job(connector_index) is None


async def test_streaming_fails_when_a_bulk_request_fails_while_no_changes_arrive(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    es.hold("t-1")
    _, job_index, task = start(connector_index)
    await until(lambda: es.bulk_requests)

    # Only positions follow the failed request.
    es.fail_held()
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.ERROR.value
    assert "Elasticsearch is gone" in job["error"]
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert job["restart"]["count"] == 1
    delay = parse_time(job["restart"]["next_attempt_at"]) - datetime.now(timezone.utc)
    assert 10 < delay.total_seconds() <= 15


async def test_failures_in_a_row_wait_longer_until_the_job_ran_for_a_while(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.fails_with = ConnectionError("the source is down")
    job = streaming_job(connector_index)
    for failures in (1, 2, 3):
        job["status"] = "pending"
        _, _, task = start(connector_index)
        await task
        assert job["restart"]["count"] == failures
    delay = parse_time(job["restart"]["next_attempt_at"]) - datetime.now(timezone.utc)
    assert 55 < delay.total_seconds() <= 60

    source.fails_with = None
    job["status"] = "pending"
    with patch("connectors.sync_job_runner.RESTART_RESET_AFTER", 0):
        _, _, task = start(connector_index)
        await until(lambda: job["restart"]["count"] == 0)
    await stop(task)

    assert job["restart"]["next_attempt_at"] is None
    assert "the source is down" in job["restart"]["last_error"]


PIPELINE_CHANGE = {"pipeline": {"name": "another"}}
RULES_CHANGE = {
    "filtering": [
        {
            "domain": "DEFAULT",
            "active": {
                "rules": [{"id": "new rule"}],
                "advanced_snippet": {"value": {}},
            },
        }
    ]
}


@pytest.mark.parametrize(
    "change, reason",
    [
        (
            {"configuration": {"batch_size": {"value": 5}}},
            "the configuration changed",
        ),
        (PIPELINE_CHANGE, "the pipeline changed"),
        (RULES_CHANGE, "the sync rules changed"),
    ],
)
async def test_changed_settings_restart_the_reader_at_its_position(
    es, connector_index, source, change, reason
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, job_index, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})

    connector_index.source.update(change)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.SUSPENDED.value
    assert events(connector_index)[-1] == ("in_progress", "suspended", reason)

    _, _, task = start(connector_index)
    await until(lambda: source.started_from == [0, 1])
    await stop(task)

    assert job["generation"] == 2
    assert job["position"] == {"offset": 1}
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert source.released == []
    for key, value in change.items():
        if key != "filtering":
            assert job["connector"][key] == job["connector"][key] | value


async def test_configuration_that_points_at_other_data_asks_for_new_snapshots(
    es, connector_index, source
):
    connector_index.source["configuration"] = {"collection": {"value": "one"}}
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, job_index, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})

    connector_index.source["configuration"] = {"collection": {"value": "another"}}
    await task
    assert position(connector_index) == {"offset": 1}

    _, _, task = start(connector_index)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.SUSPENDED.value
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    assert job["connector"]["configuration"] == {"collection": {"value": "another"}}
    assert job["generation"] == 2
    # What the source held belongs to the configuration the position was read with.
    assert source.released == [("1", "one")]
    assert source.started_from == [0]


async def test_streaming_goes_on_when_only_the_dates_of_a_rule_are_formatted_differently(
    es, connector_index, source
):
    def rule(date):
        return {
            "id": "DEFAULT",
            "policy": "include",
            "field": "_",
            "rule": "regex",
            "value": ".*",
            "order": 0,
            "created_at": date,
            "updated_at": date,
        }

    connector_index.source["filtering"] = [
        {"domain": "DEFAULT", "active": {"rules": [rule("2024-01-01T00:00:00Z")]}}
    ]
    job = stored_position(connector_index, 0)
    job["connector"]["filtering"] = {"rules": [rule("2024-01-01T00:00:00.000Z")]}
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, job_index, task = start(connector_index)

    await until(lambda: position(connector_index) == {"offset": 1})
    assert job["status"] == JobStatus.IN_PROGRESS.value
    assert job["generation"] == 1
    await stop(task)


async def test_streaming_makes_way_when_its_source_reaches_no_position(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    source.hangs = True
    _, job_index, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})

    with patch("connectors.sync_job_runner.STREAMING_STOP_TIMEOUT", 0):
        job_index.content_sync_waiting_or_running.return_value = True
        await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert position(connector_index) == {"offset": 1}


async def test_canceled_streaming_sync_turns_streaming_off_and_keeps_its_position(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, _, task = start(connector_index, streaming_pause_retention=3600)
    await until(lambda: position(connector_index) == {"offset": 1})

    changed_by_another_process(connector_index, status="canceling")
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.CANCELED.value
    assert job["position"] == {"offset": 1}
    assert connector_index.source["scheduling"]["streaming"]["enabled"] is False
    kept_for = parse_time(job["release_at"]) - datetime.now(timezone.utc)
    assert 3500 < kept_for.total_seconds() <= 3600
    assert events(connector_index)[-1] == (
        "canceling",
        "canceled",
        "canceled by the user",
    )
    assert source.released == []


async def test_canceled_streaming_sync_whose_worker_is_gone_is_ended_by_the_next_one(
    es, connector_index, source
):
    stored_position(connector_index, 0, position={"offset": 4})
    job = streaming_job(connector_index)
    job.update(
        status="canceling",
        worker_id="gone",
        lease_expires_at="2020-01-01T00:00:00+00:00",
    )

    _, _, task = start(connector_index)
    await task

    assert job["status"] == JobStatus.CANCELED.value
    assert job["position"] == {"offset": 4}
    assert job["release_at"]
    assert connector_index.source["scheduling"]["streaming"]["enabled"] is False
    assert source.started_from == []


async def test_canceled_streaming_sync_is_left_to_a_worker_whose_lease_runs(
    es, connector_index, source
):
    stored_position(connector_index, 0, position={"offset": 4})
    job = streaming_job(connector_index)
    job.update(
        status="canceling",
        worker_id="alive",
        lease_expires_at="2999-01-01T00:00:00+00:00",
    )

    _, _, task = start(connector_index)
    await task

    assert job["status"] == JobStatus.CANCELING.value
    assert job["worker_id"] == "alive"
    assert source.started_from == []


@pytest.mark.parametrize(
    "change, reason",
    [
        (
            {"scheduling": {"streaming": {"enabled": False}}},
            "streaming was turned off",
        ),
        (
            {"selected_streams": [{"name": STREAM, "sync_mode": "full"}]},
            "no stream is selected for streaming anymore",
        ),
    ],
)
async def test_streaming_that_is_turned_off_ends_as_canceled(
    es, connector_index, source, change, reason
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})

    connector_index.source.update(change)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.CANCELED.value
    assert job["position"] == {"offset": 1}
    assert job["release_at"]
    assert events(connector_index)[-1] == ("in_progress", "canceled", reason)


async def test_counters_continue_in_a_generation_and_start_over_in_the_next(
    es, connector_index, source
):
    bridge_only(connector_index, "the counters of the job")
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"}), (2, OP_INDEX, {"title": "two"})]
    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 2})
    await stop(task)
    job = streaming_job(connector_index)
    assert job["indexed_document_count"] == 2
    assert job["streams"][STREAM]["indexed_document_count"] == 2

    source.changes.append((3, OP_INDEX, {"title": "three"}))
    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 3})
    await stop(task)
    assert job["indexed_document_count"] == 3
    assert job["streams"][STREAM]["indexed_document_count"] == 3

    connector_index.source.update(PIPELINE_CHANGE)
    source.changes.append((4, OP_INDEX, {"title": "four"}))
    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 4})
    await stop(task)
    assert job["generation"] == 2
    assert job["indexed_document_count"] == 1
    assert job["streams"][STREAM]["indexed_document_count"] == 1


async def test_counters_stop_at_the_highest_value_their_fields_hold(
    es, connector_index, source
):
    bridge_only(connector_index, "the counters of the job")
    job = stored_position(connector_index, 0)
    job.update(
        indexed_document_count=MAX_COUNTER - 1,
        indexed_document_volume=MAX_COUNTER,
        deleted_document_count=5,
    )
    job["streams"][STREAM]["indexed_document_count"] = MAX_COUNTER - 1
    source.changes = [(key, OP_INDEX, {"title": "new"}) for key in range(1, 4)]
    runner, _, task = start(connector_index)
    warnings = []
    runner.sync_job.logger.warning = lambda message, *_, **__: warnings.append(message)

    await until(lambda: position(connector_index) == {"offset": 3})
    await stop(task)

    assert job["indexed_document_count"] == MAX_COUNTER
    assert job["indexed_document_volume"] == MAX_COUNTER
    assert job["deleted_document_count"] == 5
    assert job["streams"][STREAM]["indexed_document_count"] == MAX_COUNTER
    assert len([warning for warning in warnings if "passed" in warning]) == 1
    assert all(
        not isinstance(value, int) or value <= MAX_COUNTER
        for value in (*job.values(), *job["streams"][STREAM].values())
    )


async def test_write_epoch_only_goes_up(es, connector_index, source):
    connector_index.source["write_epoch_counter"] = 10
    stored_position(connector_index, 0)
    job = streaming_job(connector_index)
    epochs = []

    async def run():
        worker = job.get("worker_id")
        _, _, task = start(connector_index)
        await until(lambda: job.get("worker_id") != worker)
        epochs.append(job["write_epoch"])
        return task

    await stop(await run())
    await stop(await run())
    # A worker that died.
    await kill(await run(), connector_index)
    lease_runs_out(connector_index)
    await stop(await run())
    # A new generation.
    connector_index.source.update(PIPELINE_CHANGE)
    await stop(await run())
    # A full sync of the connector reserved a higher epoch meanwhile.
    connector_index.source["write_epoch_counter"] = 40
    await stop(await run())

    assert epochs == [11, 13, 15, 17, 19, 41]
    assert job["write_epoch"] == 41


async def test_history_keeps_the_last_status_changes(es, connector_index, source):
    bridge_only(connector_index, "events")
    stored_position(connector_index, 0)
    job = streaming_job(connector_index)
    for _ in range(MAX_EVENTS):
        _, _, task = start(connector_index)
        await until(lambda: job["status"] == JobStatus.IN_PROGRESS.value)
        await stop(task)

    assert len(job["events"]) == MAX_EVENTS
    assert {event["to"] for event in job["events"]} == {"in_progress", "suspended"}
    assert all(event["at"] and event["generation"] == 1 for event in job["events"])


async def test_streaming_without_a_snapshot_waits_for_a_full_sync(
    es, connector_index, source
):
    create_job(connector_index, JobType.STREAMING, FakeStreamingSource)
    _, _, task = start(connector_index)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.SUSPENDED.value
    assert source.started_from == []
    assert "a full sync takes them" in events(connector_index)[-1][2]


def _another_index(es, connector_index):
    es.replace_index(OTHER_INDEX)
    connector_index.source["index_name"] = OTHER_INDEX
    return OTHER_INDEX


def _recreated_index(es, connector_index):
    es.replace_index(INDEX)
    return INDEX


def _deleted_index(es, connector_index):
    es.replace_index(INDEX)
    es.indices = {}
    return INDEX


def _repointed_alias(es, connector_index):
    es.replace_index("backing-2")
    es.aliases = {INDEX: "backing-2"}
    return INDEX


@pytest.mark.parametrize(
    "change",
    [_another_index, _recreated_index, _deleted_index, _repointed_alias],
    ids=["another index", "recreated index", "deleted index", "repointed alias"],
)
async def test_streaming_does_not_continue_on_a_changed_index(
    es, connector_index, source, change
):
    es.seed(previously_synced(STREAM, 1))
    stored_position(connector_index, 1, position={"offset": 1})
    cursor = copy.deepcopy(connector_index.source["sync_cursor"])
    source.changes = [
        (1, OP_INDEX, {"title": "before the position"}),
        (2, OP_INDEX, {"title": "after the position"}),
    ]

    index_name = change(es, connector_index)
    _, _, task = start(connector_index)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.ERROR.value
    assert f"the index {index_name} is not the one" in job["error"]
    assert "Run a full sync" in job["error"]
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    assert job["streams"][STREAM]["start_position"] == start_position(SNAPSHOT)
    assert job["restart"]["count"] == 1
    assert source.started_from == []
    assert es.docs == {}
    assert connector_index.source["sync_cursor"] == cursor

    # Without a full sync on the index nothing is streamed, and the job does not fail again.
    _, _, task = start(connector_index)
    await task
    assert job["status"] == JobStatus.SUSPENDED.value
    assert job["restart"]["count"] == 1
    assert source.started_from == []

    source.tables = {STREAM: {1: {"title": "row"}}}
    await run_job(
        connector_index, source_klass=FakeStreamingSource, index_name=index_name
    )
    assert set(es.docs) == {"t-1"}

    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 2})
    await stop(task)

    assert source.started_from == [0]
    assert es.docs["t-2"]["title"] == "after the position"
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert job["streams"][STREAM]["start_position"]["destination"] == destination(
        es, index_name
    )


async def test_streaming_drops_the_position_of_another_index_before_it_asks_its_source(
    es, connector_index, source
):
    stored_position(connector_index, 1, position={"offset": 1})
    es.replace_index(INDEX)

    with patch.object(
        FakeStreamingSource, "ping", AsyncMock(side_effect=ConnectionError("down"))
    ) as ping:
        _, _, task = start(connector_index)
        await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.ERROR.value
    assert "Run a full sync" in job["error"]
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    ping.assert_not_awaited()


async def test_streaming_fails_on_a_changed_index_that_an_incremental_sync_wrote_first(
    es, connector_index, source
):
    stored_position(connector_index, 1, position={"offset": 1})
    es.replace_index(INDEX)
    source.tables = {STREAM: {1: {"title": "row"}}}
    await run_job(
        connector_index, job_type=JobType.INCREMENTAL, source_klass=FakeStreamingSource
    )
    checkpoint = connector_index.source["sync_cursor"]["checkpoint"]
    assert checkpoint["destination"] == destination(es)
    assert "completed_snapshot" not in checkpoint

    _, _, task = start(connector_index)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.ERROR.value
    assert "Run a full sync" in job["error"]
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    assert source.started_from == []

    _, _, task = start(connector_index)
    await task
    assert job["status"] == JobStatus.SUSPENDED.value
    assert source.started_from == []


def without_uuids(es, connector_index):
    """An Elasticsearch that names no UUID for the index, as Serverless does."""
    es.get_index_uuids = AsyncMock(
        side_effect=lambda index: None if index in es.indices else {}
    )
    connector_index.client.count = AsyncMock(
        side_effect=lambda **_: {"count": len(es.docs)}
    )


async def test_streaming_continues_on_an_index_without_a_uuid(
    es, connector_index, source
):
    without_uuids(es, connector_index)
    source.tables = {STREAM: {1: {"title": "row"}}}
    source.changes = [(1, OP_INDEX, {}), (2, OP_INDEX, {"title": "streamed"})]
    await run_job(connector_index, source_klass=FakeStreamingSource)
    checkpoint = connector_index.source["sync_cursor"]["checkpoint"]
    assert checkpoint["destination"] == INDEX
    assert checkpoint["destination_documents"] == 1

    for _ in range(2):
        _, _, task = start(connector_index)
        await until(lambda: position(connector_index) == {"offset": 2})
        await stop(task)

    job = streaming_job(connector_index)
    assert job.get("error") is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert job["streams"][STREAM]["start_position"]["destination"] == INDEX
    assert es.docs["t-2"]["title"] == "streamed"


async def test_streaming_does_not_continue_on_an_emptied_index_without_a_uuid(
    es, connector_index, source
):
    without_uuids(es, connector_index)
    source.tables = {STREAM: {1: {"title": "row"}}}
    await run_job(connector_index, source_klass=FakeStreamingSource)
    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 0})
    await stop(task)

    es.docs.clear()
    _, _, task = start(connector_index)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.ERROR.value
    assert f"the index {INDEX} is empty" in job["error"]
    assert "Run a full sync" in job["error"]
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING


async def test_streaming_continues_on_an_index_without_a_uuid_that_the_full_sync_left_empty(
    es, connector_index, source
):
    without_uuids(es, connector_index)
    source.tables = {STREAM: {}}
    source.changes = [(1, OP_INDEX, {"title": "streamed"})]
    await run_job(connector_index, source_klass=FakeStreamingSource)
    checkpoint = connector_index.source["sync_cursor"]["checkpoint"]
    assert checkpoint["destination_documents"] == 0
    assert es.docs == {}

    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 1})
    await stop(task)

    assert streaming_job(connector_index).get("error") is None
    assert es.docs["t-1"]["title"] == "streamed"


async def test_streaming_does_not_continue_under_another_name_without_a_uuid(
    es, connector_index, source
):
    without_uuids(es, connector_index)
    stored_position(connector_index, 1, position={"offset": 1}, destination=INDEX)

    index_name = _another_index(es, connector_index)
    _, _, task = start(connector_index)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.ERROR.value
    assert f"the index {index_name} is not the one" in job["error"]
    assert source.started_from == []


async def test_streaming_continues_from_a_destination_that_was_stored_without_a_name(
    es, connector_index, source
):
    without_uuids(es, connector_index)
    es.seed(previously_synced(STREAM, 1))
    stored_position(connector_index, 1, position={"offset": 1}, destination=None)
    source.changes = [(1, OP_INDEX, {}), (2, OP_INDEX, {})]

    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 2})
    await stop(task)

    assert source.started_from == [1]
    assert streaming_job(connector_index).get("error") is None


async def test_streaming_does_not_continue_without_a_stored_destination_on_an_index_with_a_uuid(
    es, connector_index, source
):
    stored_position(connector_index, 1, position={"offset": 1}, destination=None)

    _, _, task = start(connector_index)
    await task

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.ERROR.value
    assert "Run a full sync" in job["error"]
    assert source.started_from == []


async def test_streaming_continues_on_an_alias_that_was_not_repointed(
    es, connector_index, source
):
    es.indices = {"backing-1": "uuid-of-backing-1"}
    es.aliases = {INDEX: "backing-1"}
    stored_position(
        connector_index, 1, position={"offset": 1}, destination=destination(es)
    )
    source.changes = [(1, OP_INDEX, {}), (2, OP_INDEX, {})]

    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 2})
    await stop(task)

    assert source.started_from == [1]
    assert (
        streaming_job(connector_index)["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    )


async def test_streaming_continues_on_an_index_that_did_not_change(
    es, connector_index, source
):
    stored_position(connector_index, 1, position={"offset": 1})
    source.changes = [(1, OP_INDEX, {}), (2, OP_INDEX, {})]

    _, _, task = start(connector_index)
    await until(lambda: position(connector_index) == {"offset": 2})
    await stop(task)
    _, _, task = start(connector_index)
    await until(lambda: len(source.started_from) == 2)
    await stop(task)

    assert source.started_from == [1, 2]
    assert streaming_job(connector_index)["status"] == JobStatus.SUSPENDED.value
