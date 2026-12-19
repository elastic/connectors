#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""What the scheduler does with the streaming job of a connector, with both ways of storing the job."""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from connectors.es.index import DocumentNotFoundError
from connectors.protocol import Connector, JobStatus
from connectors.services.job_scheduling import JobSchedulingService
from connectors.streaming_state import (
    SNAPSHOT_DONE,
    SNAPSHOT_PENDING,
    parse_time,
    start_position,
    streaming_job_id,
)
from tests.test_checkpointing import INDEX, FakeIndex, jobs_of, streaming_job
from tests.test_streaming import (
    SNAPSHOT,
    STREAM,
    STREAMING,
    FakeStreamingSource,
    bridge_only,
    events,
    stored_position,
)


@pytest.fixture(name="connector_index", params=["bridge", "api"])
def fake_connector_index(request):
    index = FakeIndex(
        {
            "index_name": INDEX,
            "service_type": FakeStreamingSource.service_type,
            "status": "connected",
            "configuration": {"collection": {"value": "one"}},
            "pipeline": {"name": "pipeline"},
            "scheduling": {"streaming": {"enabled": True}},
            "selected_streams": list(STREAMING),
        }
    )
    jobs_of(index).api = request.param == "api"
    return index


@pytest.fixture(name="source")
def fake_source(monkeypatch):
    monkeypatch.setattr(FakeStreamingSource, "released", [])
    return FakeStreamingSource


def scheduler(connector_index, content_sync=False, **service_config):
    """A scheduler as a service process has it after it started."""
    service = JobSchedulingService.__new__(JobSchedulingService)
    service.service_config = service_config
    service._streaming_released = set()
    service._streaming_release_failed = set()
    service.sync_job_index = FakeIndex({}, jobs_of(connector_index))
    service.sync_job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=content_sync
    )
    return service


async def schedule(connector_index, service=None, **kwargs):
    service = service or scheduler(connector_index, **kwargs)
    connector = Connector(
        connector_index, {"_id": "1", "_source": connector_index.source}
    )
    await service._manage_streaming_sync(connector, FakeStreamingSource)
    return service


def ago(seconds):
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()


def turn_off(connector_index):
    connector_index.source["scheduling"] = {"streaming": {"enabled": False}}


def turn_on(connector_index):
    connector_index.source["scheduling"] = {"streaming": {"enabled": True}}


async def test_streaming_job_is_created_once_with_a_fixed_id(connector_index, source):
    await schedule(connector_index)
    await schedule(connector_index)

    jobs = jobs_of(connector_index)
    assert list(jobs.docs) == ["1-streaming"]
    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.PENDING.value
    assert job["job_type"] == "streaming"
    assert job["position"] is None
    assert job["connector"]["id"] == "1"
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    # Nothing on the backend belongs to a job that is new.
    assert source.released == [("1", "one")]


async def test_waiting_job_says_why_the_source_can_not_stream(connector_index, source):
    service = scheduler(connector_index)
    connector = Connector(
        connector_index, {"_id": "1", "_source": connector_index.source}
    )

    await service._manage_streaming_sync(connector, source, "a setting is off")
    await service._manage_streaming_sync(connector, source, "a setting is off")

    job = streaming_job(connector_index)
    assert job["status"] == JobStatus.PENDING.value
    assert job["error"] == "a setting is off"
    if not jobs_of(connector_index).api:
        reasons = [reason for _, _, reason in events(connector_index)]
        assert reasons.count("a setting is off") == 1

    await service._manage_streaming_sync(connector, source, None)

    bridge_only(connector_index, "that the reason is removed while the job waits")
    assert streaming_job(connector_index)["error"] is None


async def test_scheduler_gives_a_job_no_worker_claimed_no_write_epoch(
    connector_index, source
):
    """The first claim looks up what a deleted job wrote to the index only for a job without an epoch."""
    service = await schedule(connector_index)
    turn_off(connector_index)
    await schedule(connector_index, service)
    turn_on(connector_index)
    await schedule(connector_index, service)

    job = streaming_job(connector_index)
    assert job["worker_id"] == "scheduler"
    assert not job.get("write_epoch")


async def test_scheduler_ends_the_claim_of_a_worker_with_a_higher_write_epoch(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job.update(
        status="in_progress", worker_id="w", write_epoch=5, lease_expires_at=ago(5)
    )
    turn_off(connector_index)

    await schedule(connector_index)

    assert job["status"] == JobStatus.CANCELED.value
    assert (job["worker_id"], job["write_epoch"]) == ("scheduler", 7)


async def test_two_schedulers_create_one_streaming_job(connector_index, source):
    await asyncio.gather(*(schedule(connector_index) for _ in range(5)))

    assert list(jobs_of(connector_index).docs) == ["1-streaming"]
    assert streaming_job(connector_index)["generation"] <= 2
    assert len(source.released) == 1


async def test_new_streaming_job_leaves_the_backend_to_a_running_content_sync(
    connector_index, source
):
    await schedule(connector_index, content_sync=True)

    assert streaming_job(connector_index) is not None
    assert source.released == []


@pytest.mark.parametrize(
    "change",
    [
        {"scheduling": {"streaming": {"enabled": False}}},
        {"selected_streams": [{"name": STREAM, "sync_mode": "full"}]},
    ],
)
async def test_streaming_job_is_not_created_while_streaming_is_off(
    connector_index, source, change
):
    connector_index.source.update(change)
    service = await schedule(connector_index)
    await schedule(connector_index, service)

    assert streaming_job(connector_index) is None
    # Once per service process.
    assert source.released == [("1", "one")]


async def test_deleted_streaming_job_is_created_again_without_a_position(
    connector_index, source
):
    stored_position(connector_index, 0, position={"offset": 7})
    service = await schedule(connector_index)
    assert source.released == []

    del jobs_of(connector_index).docs[streaming_job_id("1")]
    await schedule(connector_index, service)

    job = streaming_job(connector_index)
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    assert job["status"] == JobStatus.PENDING.value
    # What the source held for the lost position is released, the next full sync starts over.
    assert source.released == [("1", "one")]


async def test_release_for_a_deleted_streaming_job_is_tried_again_after_it_failed(
    connector_index, source, monkeypatch
):
    stored_position(connector_index, 0, position={"offset": 7})
    service = await schedule(connector_index)
    del jobs_of(connector_index).docs[streaming_job_id("1")]
    release = source.release_streaming_resources
    # The worker of the deleted job still reads from the backend when the job is created again.
    monkeypatch.setattr(
        source, "release_streaming_resources", AsyncMock(side_effect=RuntimeError)
    )
    await schedule(connector_index, service)
    assert source.released == []

    monkeypatch.setattr(source, "release_streaming_resources", release)
    await schedule(connector_index, service)
    await schedule(connector_index, service)

    assert source.released == [("1", "one")]


async def test_failed_release_is_not_tried_again_once_a_full_sync_prepared_the_streams(
    connector_index, source, monkeypatch
):
    stored_position(connector_index, 0, position={"offset": 7})
    service = await schedule(connector_index)
    del jobs_of(connector_index).docs[streaming_job_id("1")]
    release = source.release_streaming_resources
    monkeypatch.setattr(
        source, "release_streaming_resources", AsyncMock(side_effect=RuntimeError)
    )
    await schedule(connector_index, service)

    monkeypatch.setattr(source, "release_streaming_resources", release)
    # What the backend holds now belongs to the snapshots of that full sync.
    stored_position(connector_index, 1, position=None)
    await schedule(connector_index, service)

    assert source.released == []


async def test_failed_streaming_job_starts_again_when_its_delay_has_passed(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job.update(
        status="error",
        error="the source is down",
        indexed_document_count=12,
        restart={"count": 3, "next_attempt_at": ago(-30), "last_error": "x"},
    )

    await schedule(connector_index)
    assert job["status"] == JobStatus.ERROR.value

    # The delay is on the document, so a scheduler that started later waits for the same moment.
    job["restart"]["next_attempt_at"] = ago(1)
    await schedule(connector_index)

    assert job["status"] == JobStatus.PENDING.value
    assert job["generation"] == 2
    assert job["position"] == {"offset": 7}
    assert job["restart"]["count"] == 3
    bridge_only(connector_index, "the counters of the job")
    assert job["indexed_document_count"] == 0
    assert events(connector_index)[-1] == (
        "error",
        "pending",
        "attempt 4 after the last failure",
    )


async def test_failed_streaming_job_without_a_snapshot_waits_for_a_full_sync(
    connector_index, source
):
    job = stored_position(connector_index, 0)
    job["streams"][STREAM].update(
        snapshot=SNAPSHOT_PENDING, start_position=start_position(SNAPSHOT)
    )
    job.update(status="error", restart={"count": 1, "next_attempt_at": ago(60)})

    await schedule(connector_index)

    assert job["status"] == JobStatus.ERROR.value


async def test_running_streaming_job_is_left_to_its_worker(connector_index, source):
    job = stored_position(connector_index, 0)
    job.update(status="in_progress", worker_id="w", lease_expires_at=ago(-30))
    turn_off(connector_index)
    writes = len(jobs_of(connector_index).writes)

    await schedule(connector_index)

    assert job["status"] == JobStatus.IN_PROGRESS.value
    assert len(jobs_of(connector_index).writes) == writes


async def test_job_whose_worker_died_is_ended_when_streaming_is_off(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job.update(status="in_progress", worker_id="w", lease_expires_at=ago(-30))
    turn_off(connector_index)

    # The lease still runs on the clock of Elasticsearch.
    await schedule(connector_index)
    assert job["status"] == JobStatus.IN_PROGRESS.value

    job["lease_expires_at"] = ago(5)
    await schedule(connector_index)
    assert job["status"] == JobStatus.CANCELED.value
    assert job["position"] == {"offset": 7}
    assert job["release_at"]


async def test_job_whose_worker_died_is_left_to_the_next_worker_while_streaming_is_on(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job.update(status="in_progress", worker_id="w", lease_expires_at=ago(5))
    writes = len(jobs_of(connector_index).writes)

    await schedule(connector_index)

    assert job["status"] == JobStatus.IN_PROGRESS.value
    assert len(jobs_of(connector_index).writes) == writes


@pytest.mark.parametrize("status", ["pending", "suspended", "error"])
async def test_turning_streaming_off_pauses_the_job_until_a_deadline(
    connector_index, source, status
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job["status"] = status
    turn_off(connector_index)

    await schedule(connector_index, streaming_pause_retention=600)

    assert job["status"] == JobStatus.CANCELED.value
    assert job["position"] == {"offset": 7}
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    kept_for = parse_time(job["release_at"]) - datetime.now(timezone.utc)
    assert 590 < kept_for.total_seconds() <= 600
    assert events(connector_index)[-1] == (
        status,
        "canceled",
        "streaming was turned off",
    )
    assert source.released == []


async def test_connector_can_set_how_long_a_paused_job_is_kept(connector_index, source):
    stored_position(connector_index, 0, position={"offset": 7})
    connector_index.source["scheduling"] = {
        "streaming": {"enabled": False, "pause_retention": 60}
    }

    await schedule(connector_index, streaming_pause_retention=600)

    job = streaming_job(connector_index)
    kept_for = parse_time(job["release_at"]) - datetime.now(timezone.utc)
    assert 50 < kept_for.total_seconds() <= 60


async def test_paused_job_stays_paused_through_changes_and_service_restarts(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job.update(status="canceled", release_at=ago(-600))
    turn_off(connector_index)

    connector_index.source["pipeline"] = {"name": "another"}
    connector_index.source["selected_streams"] = [
        *STREAMING,
        {"name": "u", "sync_mode": "streaming"},
    ]
    await schedule(connector_index)
    await schedule(connector_index)

    assert job["status"] == JobStatus.CANCELED.value
    assert job["position"] == {"offset": 7}
    assert job["streams"]["u"]["snapshot"] == SNAPSHOT_PENDING
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert source.released == []
    bridge_only(connector_index, "the copy of the connector while streaming is off")
    assert job["generation"] == 2
    assert job["connector"]["pipeline"]["name"] == "another"


async def test_turning_streaming_on_again_resumes_from_the_position(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job.update(status="canceled", release_at=ago(-600))

    await schedule(connector_index)

    assert job["status"] == JobStatus.PENDING.value
    assert job["generation"] == 2
    assert job.get("release_at") is None
    assert job["position"] == {"offset": 7}
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert events(connector_index)[-1] == (
        "canceled",
        "pending",
        "streaming was turned on",
    )
    assert source.released == []


async def test_paused_job_is_released_when_its_deadline_has_passed(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job.update(status="canceled", release_at=ago(1))
    turn_off(connector_index)

    # No service ran when the deadline passed: the first pass of the next one does it.
    await schedule(connector_index)

    assert job["status"] == JobStatus.CANCELED.value
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    assert job["streams"][STREAM]["start_position"] == start_position(SNAPSHOT)
    bridge_only(connector_index, "that a job which stays off was released")
    assert job["release_at"] is None
    assert source.released == [("1", "one")]
    assert "not turned on again in time" in events(connector_index)[-1][2]

    await schedule(connector_index)
    assert source.released == [("1", "one")]

    turn_on(connector_index)
    await schedule(connector_index)
    assert job["status"] == JobStatus.PENDING.value
    assert job["position"] is None


async def test_release_of_a_paused_job_waits_for_a_content_sync(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job.update(status="canceled", release_at=ago(1))
    turn_off(connector_index)

    await schedule(connector_index, content_sync=True)

    assert job["position"] == {"offset": 7}
    assert source.released == []


async def test_failed_release_of_a_paused_job_is_tried_again(
    connector_index, source, monkeypatch
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job.update(status="canceled", release_at=ago(1))
    turn_off(connector_index)
    monkeypatch.setattr(
        source, "release_streaming_resources", AsyncMock(side_effect=ConnectionError)
    )

    await schedule(connector_index)
    assert job["position"] is None
    assert job["release_at"] is not None

    monkeypatch.undo()
    monkeypatch.setattr(FakeStreamingSource, "released", [])
    await schedule(connector_index)
    bridge_only(connector_index, "that a job which stays off was released")
    assert job["release_at"] is None
    assert FakeStreamingSource.released == [("1", "one")]


async def test_job_without_a_stream_to_resume_is_released_at_once(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job["status"] = "suspended"
    connector_index.source["selected_streams"] = [{"name": STREAM, "sync_mode": "full"}]

    await schedule(connector_index, streaming_pause_retention=600)

    assert job["status"] == JobStatus.CANCELED.value
    assert job["streams"] == {}
    assert job["position"] is None
    bridge_only(connector_index, "that a job which stays off was released")
    assert job["release_at"] is None
    assert source.released == [("1", "one")]

    await schedule(connector_index)
    assert source.released == [("1", "one")]


async def test_configuration_change_of_a_stopped_job_releases_what_the_old_one_held(
    connector_index, source
):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job["status"] = "suspended"
    connector_index.source["configuration"] = {"collection": {"value": "another"}}

    await schedule(connector_index)

    assert job["status"] == JobStatus.SUSPENDED.value
    assert job["position"] is None
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_PENDING
    assert job["connector"]["configuration"] == {"collection": {"value": "another"}}
    assert job["generation"] == 2
    assert source.released == [("1", "one")]


async def test_configuration_change_that_keeps_the_position(connector_index, source):
    job = stored_position(connector_index, 0, position={"offset": 7})
    job["status"] = "suspended"
    connector_index.source["configuration"] = {
        "collection": {"value": "one"},
        "batch_size": {"value": 10},
    }

    await schedule(connector_index)

    assert job["position"] == {"offset": 7}
    assert job["streams"][STREAM]["snapshot"] == SNAPSHOT_DONE
    assert job["generation"] == 2
    assert source.released == []


async def test_scheduling_a_connector_remembers_its_streaming_settings(connector_index):
    connector = Connector(
        connector_index, {"_id": "1", "_source": connector_index.source}
    )
    connector.prepare = AsyncMock(side_effect=DocumentNotFoundError())
    service = scheduler(connector_index)
    service.first_run = False
    service.running = True
    service.connectors = {}
    service.config = {"sources": {}}
    service._streaming_settings = {}

    await service._schedule(connector)

    selected = sorted(
        (stream["name"], stream.get("cursor_field") or "")
        for stream in STREAMING
        if stream["sync_mode"] == "streaming"
    )
    assert service._streaming_settings == {"1": (True, selected)}
