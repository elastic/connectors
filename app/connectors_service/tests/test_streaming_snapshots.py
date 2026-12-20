#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A streaming job whose source takes the snapshot of a pending stream itself: what the framework
stores, stamps and deletes. Every test runs on both stores of the streaming job."""

import asyncio
from unittest.mock import AsyncMock

import pytest
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    StreamingResyncRequired,
    StreamPosition,
)

from connectors.checkpoints import NO_SNAPSHOT, SNAPSHOT_FIELD
from connectors.es.sink import OP_INDEX
from connectors.protocol import JobStatus, JobType
from connectors.streaming_state import own_snapshot_of
from tests import test_streaming
from tests.test_checkpointing import (
    INDEX,
    INDEX_UUID,
    PREVIOUS_SNAPSHOT,
    create_job,
    previously_synced,
    real_sleep,
    streaming_job,
    until,
)
from tests.test_streaming import STREAM, STREAMING, FakeStreamingSource, kill, stop

es = test_streaming.fake_elasticsearch
connector_index = test_streaming.fake_connector_index
no_waiting = test_streaming.no_waiting


class FakeSnapshottingSource(FakeStreamingSource):
    """Reads the rows of every pending stream, one checkpoint per row, then idles with positions."""

    streaming_snapshot_enabled = True
    rows = {}
    # The number of rows after which it stops reading and idles.
    pauses_after = None
    given = []

    async def get_docs_streaming(self, filtering=None):
        read = 0
        for stream, keys in self.rows.items():
            checkpoint = self.checkpoint(stream)
            if checkpoint is None or checkpoint.complete:
                continue
            self.given.append(checkpoint.state)
            start = (checkpoint.state or {}).get("row", 0)
            for number, key in enumerate(keys[start:], start + 1):
                if read == self.pauses_after:
                    break
                yield self._doc(stream, key, {"title": "row"}), None, OP_INDEX
                yield Checkpoint(stream, {"row": number})
                read += 1
            else:
                yield Checkpoint(stream, {"offset": 0}, complete=True)
        while True:
            yield StreamPosition({"offset": 0})
            if self.fails_with is not None:
                raise self.fails_with
            await real_sleep(0)


@pytest.fixture(name="source")
def snapshotting_source(monkeypatch):
    for attribute, value in (
        ("rows", {}),
        ("pauses_after", None),
        ("given", []),
        ("fails_with", None),
        ("saved", []),
        ("tables", {}),
        ("changes", []),
    ):
        monkeypatch.setattr(FakeSnapshottingSource, attribute, value)
    return FakeSnapshottingSource


def start(connector_index, source_klass=FakeSnapshottingSource):
    connector_index.source["selected_streams"] = list(STREAMING)
    runner, job_index = create_job(
        connector_index, job_type=JobType.STREAMING, source_klass=source_klass
    )
    job_index.content_sync_waiting_or_running = AsyncMock(return_value=False)
    job_index.source["status"] = JobStatus.PENDING.value
    return runner, job_index, asyncio.create_task(runner.execute())


def entry(connector_index):
    return ((streaming_job(connector_index) or {}).get("streams") or {}).get(
        STREAM
    ) or {}


def progress(connector_index):
    return own_snapshot_of(entry(connector_index)) or {}


async def test_job_starts_without_a_full_sync_and_reads_the_stream_itself(
    es, connector_index, source
):
    es.seed(previously_synced(STREAM, 2, 9) | previously_synced("other", 1))
    es.seed({"t-unmarked": {"id": "t-unmarked", STREAM_FIELD: STREAM}})
    source.rows = {STREAM: [1, 2, 3]}
    _, job_index, task = start(connector_index)

    await until(lambda: entry(connector_index).get("snapshot") == "done")
    await stop(task)

    # What was in the index before and was not written since is gone, except what has no marker.
    assert set(es.docs) == {"t-1", "t-2", "t-3", "t-unmarked", "other-1"}
    markers = {es.docs[doc_id][SNAPSHOT_FIELD] for doc_id in ("t-1", "t-2", "t-3")}
    assert len(markers) == 1 and not markers & {PREVIOUS_SNAPSHOT, NO_SNAPSHOT}
    assert entry(connector_index)["start_position"] == {
        "snapshot": None,
        "state": {"offset": 0},
        "destination": f"{INDEX}/{INDEX_UUID}",
    }
    assert source.given == [None]


async def test_progress_of_a_snapshot_is_stored_and_given_to_the_next_job(
    es, connector_index, source
):
    es.seed(previously_synced(STREAM, 9))
    source.rows = {STREAM: [1, 2, 3, 4]}
    source.pauses_after = 2
    _, _, task = start(connector_index)
    await until(lambda: progress(connector_index).get("state") == {"row": 2})
    first = progress(connector_index)
    assert first["sweep"] == [PREVIOUS_SNAPSHOT] and first["rejected"] is False
    assert entry(connector_index)["snapshot"] == "pending"
    assert entry(connector_index)["status"] == "in_progress"
    await kill(task, connector_index)

    source.pauses_after = None
    _, _, task = start(connector_index)
    await until(lambda: entry(connector_index).get("snapshot") == "done")
    await stop(task)

    assert source.given == [None, {"row": 2}]
    assert {doc[SNAPSHOT_FIELD] for doc in es.docs.values()} == {first["marker"]}
    assert set(es.docs) == {"t-1", "t-2", "t-3", "t-4"}


async def test_stream_that_needs_a_resync_loses_the_progress_of_its_snapshot(
    es, connector_index, source
):
    source.rows = {STREAM: [1, 2, 3, 4]}
    source.pauses_after = 2
    source.fails_with = StreamingResyncRequired(STREAM, "the table is another one")
    _, job_index, task = start(connector_index)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert entry(connector_index)["snapshot"] == "pending"
    assert progress(connector_index) == {}
    assert streaming_job(connector_index)["position"] is None


async def test_no_snapshot_is_taken_while_a_full_sync_is_unfinished(
    es, connector_index, source
):
    source.rows = {STREAM: [1, 2]}
    connector_index.source["sync_cursor"] = {
        "checkpoint": {
            "destination": f"{INDEX}/{INDEX_UUID}",
            "streams": [],
            "snapshot": {
                "id": "unfinished",
                "fingerprint": "f",
                "streams": [{"stream": STREAM, "state": {"pk": 1}, "complete": False}],
                "unwritten_ids": [],
                "sweepable": True,
                "written": True,
            },
        }
    }
    _, job_index, task = start(connector_index)
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert "a full sync takes them" in job_index.source["events"][-1]["reason"]
    assert source.given == []
    assert es.docs == {}


async def test_source_that_takes_no_snapshots_waits_for_a_full_sync(
    es, connector_index, source
):
    _, job_index, task = start(connector_index, source_klass=FakeStreamingSource)
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert "a full sync takes them" in job_index.source["events"][-1]["reason"]
    assert entry(connector_index)["snapshot"] == "pending"
