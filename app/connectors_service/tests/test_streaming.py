#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs streaming sync jobs through the real job runner, orchestrator, extractor
and sink against an in-memory Elasticsearch."""

import asyncio
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    StreamingResyncRequired,
    StreamTruncated,
)
from elasticsearch import ApiError, ConflictError

from connectors.es.index import DocumentNotFoundError
from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.protocol import Connector, JobStatus, JobType
from connectors.services.job_scheduling import JobSchedulingService
from connectors.sync_job_runner import SyncJobStartError
from tests.fake_sources import FakeCheckpointingSource
from tests.test_checkpointing import (
    INDEX,
    INDEX_UUID,
    OTHER_INDEX,
    FakeElasticsearch,
    FakeIndex,
    checkpoint_state,
    create_job,
    destination,
    previously_synced,
    real_sleep,
    run_job,
    settle,
    streams,
    until,
)

STREAM = "t"
TRUNCATE = "truncate"


class FakeStreamingSource(FakeCheckpointingSource):
    """Replays `changes` from the stored offset, then idles with a checkpoint per poll until `fails_with` is raised.

    The operation `TRUNCATE` in `changes` reports the stream as emptied.
    """

    service_type = "fake_streaming"
    streaming_sync_enabled = True

    fails_with = None
    hangs = False
    started_from = []
    saved = []
    saving_fails = False
    released = []
    source_time = None

    async def checkpoints_saved(self, checkpoints):
        self.saved.append({c.stream: c.state for c in checkpoints})
        if self.saving_fails:
            msg = "can't tell the backend"
            raise ConnectionError(msg)

    async def release_streaming_resources(self):
        self.released.append(self.connector_id)

    async def get_docs_streaming(self, filtering=None):
        checkpoint = self.checkpoint(STREAM)
        if checkpoint is None or checkpoint.state is None:
            raise StreamingResyncRequired(STREAM, "no position")
        offset = checkpoint.state.get("offset", 0)
        self.started_from.append(offset)

        while True:
            for key, operation, row in self.changes[offset:]:
                if operation == TRUNCATE:
                    yield StreamTruncated(STREAM)
                else:
                    yield self._doc(STREAM, key, row), None, operation
                offset += 1
            yield Checkpoint(
                STREAM,
                {"offset": offset},
                complete=True,
                source_time=self.source_time,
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


@pytest.fixture(name="connector_index")
def fake_connector_index():
    return FakeIndex(
        {
            "index_name": INDEX,
            "service_type": FakeStreamingSource.service_type,
            "status": "connected",
            "last_sync_status": "completed",
            "features": {},
            "sync_cursor": None,
            "configuration": {},
            "pipeline": {"name": "pipeline"},
        }
    )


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
    ):
        monkeypatch.setattr(FakeStreamingSource, attribute, value)
    return FakeStreamingSource


def start(
    connector_index,
    content_sync_waiting=False,
    earlier_streaming_sync=False,
    index_name=INDEX,
):
    runner, job_index = create_job(
        connector_index,
        job_type=JobType.STREAMING,
        source_klass=FakeStreamingSource,
        index_name=index_name,
    )
    job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=content_sync_waiting
    )
    job_index.earlier_streaming_sync_exists = AsyncMock(
        return_value=earlier_streaming_sync
    )
    job_index.api = Mock(connector_sync_job_checkpoint=AsyncMock())
    return runner, job_index, asyncio.create_task(runner.execute())


def stored_position(connector_index, offset):
    connector_index.source["sync_cursor"] = {
        "checkpoint": {
            "destination": f"{INDEX}/{INDEX_UUID}",
            "streams": [
                {"stream": STREAM, "state": {"offset": offset}, "complete": True}
            ],
            "snapshot": None,
        }
    }


def reported(job_index):
    return [
        call.kwargs["checkpoint"]
        for call in job_index.api.connector_sync_job_checkpoint.call_args_list
    ]


async def stop(task):
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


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

    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 4})
    assert {doc_id: doc["title"] for doc_id, doc in es.docs.items()} == {
        "t-2": "changed",
        "t-3": "old",
        "t-4": "new",
    }
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert connector_index.source["last_sync_status"] == JobStatus.COMPLETED.value
    # Deleting a document that is not there is not an error.
    assert runner.sync_orchestrator.error_monitor.total_error_count == 0
    assert reported(job_index)[-1] == {
        "stream": STREAM,
        "status": "in_progress",
        "cursor": {"offset": 4},
        "indexed_document_count": 2,
        "deleted_document_count": 2,
        "rejected_document_count": 0,
    }

    await stop(task)
    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert reported(job_index)[-1]["status"] == "suspended"
    assert set(es.docs) == {"t-2", "t-3", "t-4"}


async def test_streaming_resumes_from_the_saved_position(es, connector_index, source):
    stored_position(connector_index, 1)
    source.changes = [
        (1, OP_INDEX, {"title": "before the position"}),
        (2, OP_INDEX, {"title": "after the position"}),
    ]
    _, job_index, task = start(connector_index)
    job_index.source["streams"] = {STREAM: {"indexed_document_count": 10}}

    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 2})
    await stop(task)

    assert source.started_from == [1]
    assert set(es.docs) == {"t-2"}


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
    assert streams(connector_index)[STREAM]["state"] == {"offset": 1}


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


async def test_streaming_stops_without_saving_when_its_position_was_moved(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, job_index, task = start(connector_index)
    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 1})

    # A full sync that ran at the same time ends with the position it started at.
    stored_position(connector_index, 0)
    source.changes.append((2, OP_INDEX, {"title": "newer"}))
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert streams(connector_index)[STREAM]["state"] == {"offset": 0}


async def test_streaming_that_needs_a_resync_fails_and_clears_its_position(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.fails_with = StreamingResyncRequired(STREAM, "history lost")
    _, job_index, task = start(connector_index)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "history lost" in job_index.source["error"]
    assert streams(connector_index)[STREAM]["state"] is None
    assert reported(job_index)[-1]["status"] == "error"
    assert "cursor" not in reported(job_index)[-1]


async def test_streaming_needs_a_source_that_supports_it(es, connector_index):
    runner, job_index = create_job(connector_index, job_type=JobType.STREAMING)
    job_index.content_sync_waiting_or_running = AsyncMock(return_value=False)
    await runner.execute()

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "does not support streaming sync" in job_index.source["error"]


async def test_stream_state_stays_on_the_connector_without_the_checkpoint_endpoint(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    runner, job_index, task = start(connector_index)
    job_index.api.connector_sync_job_checkpoint.side_effect = ApiError(
        "no handler found for uri", Mock(status=400), {}
    )

    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 1})
    await stop(task)

    assert job_index.api.connector_sync_job_checkpoint.call_count == 1
    assert job_index.source["status"] == JobStatus.SUSPENDED.value


async def test_full_sync_waits_for_a_running_streaming_sync(connector_index, source):
    runner, job_index = create_job(connector_index, source_klass=FakeStreamingSource)
    job_index.streaming_sync_running = AsyncMock(return_value=True)

    with pytest.raises(SyncJobStartError):
        await runner.execute()

    assert job_index.source["status"] == JobStatus.PENDING.value
    assert STREAM_FIELD not in connector_index.source


async def test_streaming_tells_the_source_which_positions_are_saved(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, _, task = start(connector_index)

    await until(lambda: source.saved)

    assert source.saved == [{STREAM: {"offset": 1}}]
    assert streams(connector_index)[STREAM]["state"] == {"offset": 1}
    await stop(task)


async def test_streaming_does_not_tell_the_source_about_positions_it_could_not_save(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    es.hold("t-1")
    _, _, task = start(connector_index)

    await until(lambda: "t-1" in es.written_ids())
    await settle()

    assert source.saved == []
    assert streams(connector_index)[STREAM]["state"] == {"offset": 0}
    await stop(task)


async def test_streaming_continues_when_the_source_fails_on_saved_positions(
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
    runner, job_index, task = start(connector_index)

    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 3})
    await stop(task)

    assert set(es.docs) == {"t-4", "other-1"}
    assert reported(job_index)[-1]["indexed_document_count"] == 2


async def test_streaming_stops_to_continue_with_a_changed_selection(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    _, job_index, task = start(connector_index)
    await until(lambda: "t-1" in es.docs)

    connector_index.source["selected_streams"] = [
        {"name": STREAM, "sync_mode": "streaming"}
    ]
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert streams(connector_index)[STREAM]["state"] == {"offset": 1}
    assert source.released == []


async def test_changed_selection_suspends_a_source_that_reaches_no_checkpoint(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "new"})]
    source.hangs = True
    _, job_index, task = start(connector_index)
    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 1})

    connector_index.source["selected_streams"] = [
        {"name": STREAM, "sync_mode": "streaming"}
    ]
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert streams(connector_index)[STREAM]["state"] == {"offset": 1}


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
    assert source.released == ["1"]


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


async def test_resync_of_several_streams_clears_all_their_positions(
    es, connector_index, source
):
    connector_index.source["sync_cursor"] = {
        "checkpoint": {
            "destination": f"{INDEX}/{INDEX_UUID}",
            "streams": [
                {"stream": name, "state": {"offset": 0}, "complete": True}
                for name in (STREAM, "u", "kept")
            ],
            "snapshot": None,
        }
    }
    source.fails_with = StreamingResyncRequired([STREAM, "u"], "the slot is gone")
    _, job_index, task = start(connector_index)
    await task

    assert "Streams 't', 'u' can't continue" in job_index.source["error"]
    assert streams(connector_index)[STREAM]["state"] is None
    assert streams(connector_index)["u"]["state"] is None
    assert streams(connector_index)["kept"]["state"] == {"offset": 0}


async def test_streaming_job_that_another_worker_claimed_is_left_alone(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    runner, job_index = create_job(
        connector_index, job_type=JobType.STREAMING, source_klass=FakeStreamingSource
    )
    conflict = ConflictError("version conflict", Mock(status=409), {})
    job_index.update_by_script = AsyncMock(side_effect=conflict)

    await runner.execute()

    job_index.update_by_script.assert_awaited_once()
    assert job_index.update_by_script.await_args.kwargs["if_seq_no"] is None
    assert job_index.source["status"] == JobStatus.PENDING.value
    assert source.started_from == []


async def test_second_streaming_job_of_a_connector_is_canceled(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    _, job_index, task = start(connector_index, earlier_streaming_sync=True)

    await task

    assert job_index.source["status"] == JobStatus.CANCELED.value
    assert source.started_from == []


async def test_streaming_stops_without_touching_a_job_that_was_taken_over(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, job_index, task = start(connector_index)
    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 1})

    job_index.source["worker_id"] = "the worker that took over"
    stored_position(connector_index, 7)
    updates = len(job_index.updates)
    await task

    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert job_index.updates[updates:] == []
    assert streams(connector_index)[STREAM]["state"] == {"offset": 7}


async def test_streaming_fails_when_a_bulk_request_fails_while_no_changes_arrive(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    es.hold("t-1")
    _, job_index, task = start(connector_index)
    await until(lambda: es.bulk_requests)

    # Only checkpoints follow the failed request.
    es.fail_held()
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "Elasticsearch is gone" in job_index.source["error"]
    assert streams(connector_index)[STREAM]["state"] == {"offset": 0}


@pytest.mark.parametrize(
    "change",
    [
        {"configuration": {"collection": {"value": "another"}}},
        {"pipeline": {"name": "another"}},
        {
            "filtering": [
                {
                    "domain": "DEFAULT",
                    "active": {
                        "rules": [{"id": "new rule"}],
                        "advanced_snippet": {"value": {}},
                    },
                }
            ]
        },
    ],
)
async def test_streaming_ends_when_the_settings_of_the_connector_change(
    es, connector_index, source, change
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    _, job_index, task = start(connector_index)
    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 1})

    connector_index.source.update(change)
    await task

    assert job_index.source["status"] == JobStatus.CANCELED.value
    assert streams(connector_index)[STREAM]["state"] == {"offset": 1}


async def test_streaming_job_with_outdated_settings_does_not_start(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    connector_index.source["configuration"] = {"collection": {"value": "another"}}
    _, job_index, task = start(connector_index)

    await task

    assert job_index.source["status"] == JobStatus.CANCELED.value
    assert source.started_from == []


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

    stored_position(connector_index, 0)
    connector_index.source["filtering"] = [
        {"domain": "DEFAULT", "active": {"rules": [rule("2024-01-01T00:00:00Z")]}}
    ]
    runner, job_index = create_job(
        connector_index,
        job_type=JobType.STREAMING,
        source_klass=FakeStreamingSource,
        filtering={"rules": [rule("2024-01-01T00:00:00.000Z")]},
    )
    job_index.content_sync_waiting_or_running = AsyncMock(return_value=False)
    job_index.api = Mock(connector_sync_job_checkpoint=AsyncMock())
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    task = asyncio.create_task(runner.execute())

    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 1})
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    await stop(task)


async def test_streaming_makes_way_when_its_source_reaches_no_checkpoint(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = [(1, OP_INDEX, {"title": "one"})]
    source.hangs = True
    _, job_index, task = start(connector_index)
    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 1})

    with patch("connectors.sync_job_runner.STREAMING_STOP_TIMEOUT", 0):
        job_index.content_sync_waiting_or_running.return_value = True
        await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert streams(connector_index)[STREAM]["state"] == {"offset": 1}


async def scheduler_creates_a_streaming_sync(connector_index):
    connector = Connector(
        connector_index, {"_id": "1", "_source": dict(connector_index.source)}
    )
    connector.streaming_sync_scheduling["enabled"] = True
    sync_job_index = Mock(
        streaming_sync_exists=AsyncMock(return_value=False),
        content_sync_waiting_or_running=AsyncMock(return_value=False),
        recent_streaming_failures=AsyncMock(return_value=[]),
        create=AsyncMock(),
    )
    await JobSchedulingService._keep_streaming_sync_alive(
        Mock(sync_job_index=sync_job_index), connector
    )
    return sync_job_index.create.await_count == 1


def _another_index(es):
    es.replace_index(OTHER_INDEX)
    return OTHER_INDEX


def _recreated_index(es):
    es.replace_index(INDEX)
    return INDEX


def _deleted_index(es):
    es.replace_index(INDEX)
    es.indices = {}
    return INDEX


@pytest.mark.parametrize(
    "change",
    [_another_index, _recreated_index, _deleted_index],
    ids=["another index", "recreated index", "deleted index"],
)
async def test_streaming_does_not_continue_on_a_changed_index(
    es, connector_index, source, change
):
    es.seed(previously_synced(STREAM, 1))
    stored_position(connector_index, 1)
    source.changes = [
        (1, OP_INDEX, {"title": "before the position"}),
        (2, OP_INDEX, {"title": "after the position"}),
    ]
    assert await scheduler_creates_a_streaming_sync(connector_index)

    index_name = change(es)
    runner, job_index, task = start(connector_index, index_name=index_name)
    await task

    assert runner.checkpoints.invalidated
    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "Run a full sync" in job_index.source["error"]
    assert source.started_from == []
    assert es.docs == {}
    assert checkpoint_state(connector_index) == {
        "destination": destination(es, index_name),
        "streams": [{"stream": STREAM, "state": None, "complete": False}],
        "snapshot": None,
    }
    assert reported(job_index)[-1]["status"] == "error"
    assert "cursor" not in reported(job_index)[-1]
    assert not await scheduler_creates_a_streaming_sync(connector_index)

    source.tables = {STREAM: {1: {"title": "row"}}}
    await run_job(
        connector_index, source_klass=FakeStreamingSource, index_name=index_name
    )
    assert set(es.docs) == {"t-1"}
    assert await scheduler_creates_a_streaming_sync(connector_index)

    _, job_index, task = start(connector_index, index_name=index_name)
    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 2})
    await stop(task)

    assert source.started_from == [0]
    assert es.docs["t-2"]["title"] == "after the position"
    assert checkpoint_state(connector_index)["destination"] == destination(
        es, index_name
    )


async def test_streaming_that_stops_before_its_source_fails_drops_the_position_of_another_index(
    es, connector_index, source
):
    stored_position(connector_index, 1)
    es.replace_index(INDEX)
    source.fails_with = None

    with patch.object(
        FakeStreamingSource, "ping", AsyncMock(side_effect=ConnectionError("down"))
    ):
        _, job_index, task = start(connector_index)
        await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert checkpoint_state(connector_index) == {
        "destination": destination(es),
        "streams": [],
        "snapshot": None,
    }
    assert not await scheduler_creates_a_streaming_sync(connector_index)


async def test_streaming_continues_on_an_alias_that_was_not_repointed(
    es, connector_index, source
):
    es.indices = {"backing-1": "uuid-of-backing-1"}
    es.aliases = {INDEX: "backing-1"}
    stored_position(connector_index, 1)
    connector_index.source["sync_cursor"]["checkpoint"]["destination"] = destination(es)
    source.changes = [(1, OP_INDEX, {}), (2, OP_INDEX, {})]

    runner, _, task = start(connector_index)
    await until(lambda: streams(connector_index)[STREAM]["state"] == {"offset": 2})
    await stop(task)

    assert not runner.checkpoints.invalidated
    assert source.started_from == [1]
