#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The streaming job document: both stores, the writes of its owner, and what is derived from the connector."""

import asyncio
import copy
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock

import pytest
from elasticsearch import ApiError, BadRequestError, ConflictError

from connectors.fencing import StaleWorkerError
from connectors.protocol import Connector
from connectors.protocol.connectors import StreamingJobLostError
from connectors.protocol.streaming_store import (
    WRITE_SCRIPT,
    ApiStreamingJobStore,
    BridgeStreamingJobStore,
    StreamingJobMissingError,
    streaming_job_store,
)
from connectors.rejections import (
    MAX_RECORDED,
    REJECTED_DOCUMENT_COUNT,
    REJECTED_DOCUMENTS,
    RejectedDocuments,
)
from connectors.streaming_state import (
    MAX_COUNTER,
    MAX_EVENTS,
    SNAPSHOT_DONE,
    SNAPSHOT_PENDING,
    after,
    connector_snapshot,
    event,
    next_write_epoch,
    parse_time,
    plan_refresh,
    restart_delay,
    saturate,
    start_position,
    stream_definition,
    wanted_definitions,
)
from tests.test_checkpointing import INDEX, FakeIndex, FakeJobsServer, _NoRetries
from tests.test_streaming import FakeStreamingSource

DESTINATION = f"{INDEX}/uuid"

JOB_ID = "1-streaming"
LEASE = 60


def jobs_server(request):
    server = FakeJobsServer(api=request.param == "api")
    server.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {"collection": {"value": "one"}},
        "pipeline": {"name": "pipeline"},
        "selected_streams": [{"name": "t", "sync_mode": "streaming"}],
    }
    return server


@pytest.fixture(name="jobs", params=["bridge", "api"])
def jobs_fixture(request):
    return jobs_server(request)


def connector(jobs):
    return Connector(Mock(), {"_id": "1", "_source": jobs.connectors["1"]})


async def create(jobs):
    job, _ = await FakeIndex({}, jobs).create_streaming_job(connector(jobs))
    return job


async def read(jobs):
    return await FakeIndex({}, jobs).streaming_job("1")


async def claimed(jobs, worker_id="A"):
    """The job and the claim of the worker that holds it."""
    job = await create(jobs) if JOB_ID not in jobs.docs else await read(jobs)
    write_epoch = await job.take(
        worker_id, doc={"status": "in_progress"}, lease_timeout=LEASE, claim=True
    )
    assert write_epoch is not None
    return job, (worker_id, write_epoch)


def stored(jobs):
    return jobs.docs[JOB_ID]["_source"]


def written_by_another_process(jobs, **fields):
    jobs.docs[JOB_ID]["_source"].update(fields)
    jobs.docs[JOB_ID]["_seq_no"] += 1


def lease_runs_out(jobs):
    jobs.now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(
        seconds=LEASE + 1
    )


async def test_job_is_created_once_and_read_by_its_fixed_id(jobs):
    index = FakeIndex({}, jobs)

    results = await asyncio.gather(
        *(index.create_streaming_job(connector(jobs)) for _ in range(6))
    )

    assert [created for _, created in results].count(True) == 1
    assert list(jobs.docs) == [JOB_ID]
    assert {job.id for job, _ in results} == {JOB_ID}
    job = results[0][0]
    assert (job.status.value, job.position, job.streams) == ("pending", None, {})
    assert job.generation == 1
    assert job.connector_id == "1"
    assert job.configuration["collection"] == "one"
    assert await index.streaming_job("2") is None
    assert [job.id async for job in index.streaming_jobs(["1", "2"])] == [JOB_ID]


async def test_claims_get_odd_write_epochs_that_only_go_up(jobs):
    job, first = await claimed(jobs, "A")
    await job.owner_write(first, doc={"status": "suspended"})
    _, second = await claimed(jobs, "B")
    # The connector API refuses another worker while the lease runs, also for a write that is not a claim.
    lease_runs_out(jobs)
    job = await read(jobs)
    # A content sync of the connector reserved a higher epoch on the connector document.
    third = await job.take("C", floor=40, doc={"status": "in_progress"})

    assert (first, second, third) == (("A", 1), ("B", 3), 41)
    assert (stored(jobs)["worker_id"], stored(jobs)["write_epoch"]) == ("C", 41)


async def test_of_two_workers_that_take_a_job_one_gets_it(jobs):
    await create(jobs)
    first, second = await read(jobs), await read(jobs)

    assert await first.take("A", doc={"status": "in_progress"}) == 1
    with pytest.raises(ConflictError):
        await second.take("B", doc={"status": "in_progress"})

    assert stored(jobs)["worker_id"] == "A"


async def test_write_applies_only_to_the_document_that_was_read(jobs):
    job, owner = await claimed(jobs)
    written_by_another_process(jobs, note="something")

    with pytest.raises(ConflictError):
        await job.write(doc={"position": {"lsn": 99}}, owner=owner)

    assert stored(jobs)["position"] is None


async def test_job_is_not_taken_with_an_epoch_that_is_not_higher(jobs):
    await claimed(jobs, "A")
    written_by_another_process(jobs, worker_id="B", write_epoch=5)
    taker = await read(jobs)

    lease_runs_out(jobs)
    assert not await taker.write(doc={"worker_id": "C", "write_epoch": 5})
    assert await taker.take("C") == 7

    assert (stored(jobs)["worker_id"], stored(jobs)["write_epoch"]) == ("C", 7)


async def test_writes_of_one_worker_follow_each_other_without_reading(jobs):
    job, owner = await claimed(jobs)
    requests = len(jobs.requests)

    for lsn in range(5):
        await job.owner_write(owner, doc={"position": {"lsn": lsn}}, lease_timeout=30)

    assert stored(jobs)["position"] == {"lsn": 4}
    assert job.position == {"lsn": 4}
    assert job.get("lease_expires_at") == stored(jobs)["lease_expires_at"]
    # Only the writes, no read in between.
    assert len(jobs.requests) - requests == (5 if jobs.api else 0)


async def test_write_merges_stream_entries(jobs):
    job, owner = await claimed(jobs)

    await job.owner_write(
        owner,
        streams={
            "a": {"snapshot": "done", "start_position": start_position("s", {"p": 1})},
            "b": {"snapshot": "pending"},
        },
    )
    await job.owner_write(
        owner, streams={"a": {"indexed_document_count": 3}, "b": None}
    )

    assert stored(jobs)["streams"] == {
        "a": {
            "snapshot": "done",
            "start_position": start_position("s", {"p": 1}),
            "indexed_document_count": 3,
        }
    }
    assert job.streams == stored(jobs)["streams"]


async def test_write_keeps_the_last_events(jobs):
    job, owner = await claimed(jobs)

    for number in range(MAX_EVENTS + 5):
        await job.owner_write(
            owner, event=event(1, "pending", "in_progress", f"claim {number}")
        )

    reasons = [entry["reason"] for entry in stored(jobs)["events"]]
    assert reasons == [f"claim {number}" for number in range(5, MAX_EVENTS + 5)]
    assert all(entry["at"] for entry in stored(jobs)["events"])


async def test_claim_waits_until_the_lease_ran_out(jobs):
    await claimed(jobs, "A")
    taker = await read(jobs)

    assert (
        await taker.take(
            "B", doc={"status": "in_progress"}, lease_timeout=LEASE, claim=True
        )
        is None
    )
    assert stored(jobs)["worker_id"] == "A"

    lease_runs_out(jobs)
    assert await taker.take(
        "B", doc={"status": "in_progress"}, lease_timeout=LEASE, claim=True
    )
    assert stored(jobs)["worker_id"] == "B"
    expires = datetime.fromisoformat(stored(jobs)["lease_expires_at"])
    assert expires == jobs.now + timedelta(seconds=LEASE)


async def test_lease_runs_on_the_clock_of_elasticsearch(jobs):
    await claimed(jobs, "A")
    taker = await read(jobs)
    taker._source["lease_expires_at"] = "2020-01-01T00:00:00+00:00"
    taker._lease_expired = None

    # Elasticsearch compares the lease with its own clock.
    assert taker.lease_expired()
    assert await taker.take("B", lease_timeout=LEASE, claim=True) is None
    assert stored(jobs)["worker_id"] == "A"


@pytest.mark.parametrize("ahead", [timedelta(hours=1), -timedelta(hours=1)])
async def test_lease_of_the_api_does_not_follow_the_clock_of_the_host(ahead):
    """Elasticsearch sets the end of the lease, says whether it has passed and refuses a claim before that."""
    jobs = FakeJobsServer(api=True)
    jobs.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {},
    }
    job = await create(jobs)
    host_now = datetime.now(timezone.utc)
    jobs.now = (host_now + ahead).replace(microsecond=0)

    assert await job.take(
        "A", doc={"status": "in_progress"}, lease_timeout=LEASE, claim=True
    )

    expires = jobs.now + timedelta(seconds=LEASE)
    assert parse_time(stored(jobs)["lease_expires_at"]) == expires
    assert parse_time(job.get("lease_expires_at")) == expires
    assert "lease_expires_at" not in jobs.requests[-1][2]
    assert jobs.requests[-1][2]["lease_duration"] == f"{LEASE * 1000}ms"

    taker = await read(jobs)
    assert not taker.lease_expired()
    assert await taker.take("B", lease_timeout=LEASE, claim=True) is None
    assert stored(jobs)["worker_id"] == "A"

    jobs.now += timedelta(seconds=LEASE)
    taker = await read(jobs)
    assert taker.lease_expired()
    assert await taker.take("B", lease_timeout=LEASE, claim=True)
    assert stored(jobs)["worker_id"] == "B"


async def test_claim_that_is_refused_leaves_the_job_as_it_was(jobs):
    """The claim of a worker also brings the copy of the connector up to date, which must not reach a job another worker runs."""
    await claimed(jobs, "A")
    before = copy.deepcopy(stored(jobs))
    taker = await read(jobs)

    assert (
        await taker.take(
            "B",
            doc={
                "status": "in_progress",
                "generation": 2,
                "connector": {"id": "1", "index_name": "other"},
            },
            lease_timeout=LEASE,
            claim=True,
        )
        is None
    )

    assert stored(jobs) == before

    lease_runs_out(jobs)
    assert await taker.take(
        "B",
        doc={
            "status": "in_progress",
            "generation": 2,
            "connector": connector_snapshot(connector(jobs)),
        },
        lease_timeout=LEASE,
        claim=True,
    )
    assert stored(jobs)["worker_id"] == "B"
    assert stored(jobs)["generation"] == 2
    assert taker.generation == 2


async def test_job_that_is_not_running_is_claimed_while_its_lease_runs(jobs):
    job, owner = await claimed(jobs, "A")
    await job.owner_write(owner, doc={"status": "suspended"})

    taker = await read(jobs)
    assert await taker.take(
        "B", doc={"status": "in_progress"}, lease_timeout=LEASE, claim=True
    )


async def test_worker_that_lost_the_lease_cannot_save_a_position(jobs):
    """It was frozen for longer than its lease, another worker claimed the job, and it comes back with a position to save."""
    stale, first = await claimed(jobs, "A")
    await stale.owner_write(first, doc={"position": {"lsn": 10}})
    lease_runs_out(jobs)
    taker, second = await claimed(jobs, "B")
    await taker.owner_write(second, doc={"position": {"lsn": 12}})

    with pytest.raises(StaleWorkerError):
        await stale.owner_write(first, doc={"position": {"lsn": 11}})
    with pytest.raises(StaleWorkerError):
        await stale.owner_write(first, doc={"status": "suspended"})

    assert stored(jobs)["position"] == {"lsn": 12}
    assert stored(jobs)["status"] == "in_progress"
    assert stored(jobs)["worker_id"] == "B"
    assert second[1] > first[1]


async def test_owner_writes_on_after_another_process_wrote_the_document(jobs):
    job, owner = await claimed(jobs)
    # For example the cancel API, which leaves the worker and its epoch alone.
    written_by_another_process(jobs, status="canceling")

    await job.owner_write(owner, doc={"position": {"lsn": 5}})

    assert stored(jobs)["position"] == {"lsn": 5}
    assert stored(jobs)["status"] == "canceling"


@pytest.mark.parametrize("status", ["suspended", "error", "canceled", "pending"])
async def test_owner_does_not_write_a_job_that_another_process_ended(jobs, status):
    job, owner = await claimed(jobs)
    written_by_another_process(jobs, status=status)

    with pytest.raises(StaleWorkerError):
        await job.owner_write(owner, doc={"position": {"lsn": 5}})

    assert stored(jobs)["position"] is None


async def test_check_is_made_on_the_copy_the_write_is_sent_with(jobs):
    """Two tasks of one worker write at the same time: the second must not go out with what the first one read after the takeover."""
    job, owner = await claimed(jobs)
    written_by_another_process(jobs, worker_id="B", write_epoch=3)

    results = await asyncio.gather(
        job.owner_write(owner, doc={"sync_health": {}}),
        job.owner_write(owner, doc={"position": {"lsn": 5}}),
        return_exceptions=True,
    )

    assert all(isinstance(result, StaleWorkerError) for result in results)
    assert stored(jobs)["position"] is None


async def test_write_of_an_owner_names_the_worker_and_the_epoch_of_its_claim(jobs):
    """Elasticsearch applies the write only to a document that names this claim."""
    job, owner = await claimed(jobs)
    # Another worker took the job and the copy in memory was not read again.
    jobs.docs[JOB_ID]["_source"].update(worker_id="B", write_epoch=5)

    with pytest.raises((StaleWorkerError, ConflictError)):
        await job.write(doc={"position": {"lsn": 5}}, owner=owner)

    assert stored(jobs)["position"] is None


async def test_owner_can_raise_its_epoch_for_the_next_claim(jobs):
    job, owner = await claimed(jobs)

    await job.owner_write(owner, doc={"status": "error", "write_epoch": 40})
    # The scheduler starts a job that failed again, a worker only claims one that waits.
    written_by_another_process(jobs, status="pending")
    taker = await read(jobs)

    assert await taker.take("B", doc={"status": "in_progress"}) == 41


async def test_deleted_job_tells_its_worker(jobs):
    job, owner = await claimed(jobs)
    del jobs.docs[JOB_ID]

    with pytest.raises(StreamingJobLostError):
        await job.owner_write(owner, doc={"position": {"lsn": 5}})

    assert JOB_ID not in jobs.docs
    assert await read(jobs) is None


async def test_api_store_uses_the_endpoints_of_the_streaming_job():
    jobs = FakeJobsServer(api=True)
    jobs.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {},
        "scheduling": {"streaming": {"enabled": True}},
    }
    jobs.now = datetime(2026, 12, 16, 10, tzinfo=timezone.utc)
    job = await create(jobs)
    claim = event(1, "pending", "in_progress", "claimed")

    epoch = await job.take(
        "A",
        doc={
            "status": "in_progress",
            "generation": 1,
            "started_at": "2026-12-16T10:00:00+00:00",
            "worker_hostname": "host",
            "lease_timeout": LEASE,
        },
        event=claim,
        lease_timeout=LEASE,
        claim=True,
    )
    await job.owner_write(
        ("A", epoch),
        doc={
            "position": {"lsn": 1},
            "indexed_document_count": 2,
            "indexed_document_volume": 20,
            "deleted_document_count": 0,
            "rejected_document_count": 0,
            "rejected_documents": [],
        },
        streams={"t": {"indexed_document_count": 2, "status": "in_progress"}},
    )
    await job.owner_write(
        ("A", epoch),
        doc={
            "status": "error",
            "error": "failed",
            "restart": {"count": 1},
            "completed_at": "2026-12-16T10:00:30+00:00",
        },
    )
    scheduler = await read(jobs)
    await scheduler.take(
        "scheduler", doc={"status": "pending", "generation": 2, "release_at": None}
    )

    assert jobs.requests == [
        ("PUT", "/_connector/1/_streaming_job", None),
        ("GET", "/_connector/_sync_job/1-streaming", None),
        (
            "PUT",
            "/_connector/_sync_job/1-streaming/_checkpoint",
            {
                "worker_id": "A",
                "write_epoch": 1,
                "status": "in_progress",
                "worker_hostname": "host",
                "started_at": "2026-12-16T10:00:00+00:00",
                "event": claim,
                "lease_duration": "60000ms",
                "if_seq_no": 0,
                "if_primary_term": 1,
            },
        ),
        (
            "PUT",
            "/_connector/_sync_job/1-streaming/_checkpoint",
            {
                "worker_id": "A",
                "write_epoch": 1,
                "position": {"lsn": 1},
                "indexed_document_count": 2,
                "deleted_document_count": 0,
                "indexed_document_volume": 20,
                "rejected_document_count": 0,
                "rejected_documents": [],
                "streams": {
                    "t": {"indexed_document_count": 2, "status": "in_progress"}
                },
                "if_seq_no": 1,
                "if_primary_term": 1,
            },
        ),
        (
            "PUT",
            "/_connector/_sync_job/1-streaming/_checkpoint",
            {
                "worker_id": "A",
                "write_epoch": 1,
                "status": "error",
                "error": "failed",
                "restart": {"count": 1},
                "completed_at": "2026-12-16T10:00:30+00:00",
                "if_seq_no": 2,
                "if_primary_term": 1,
            },
        ),
        ("GET", "/_connector/_sync_job/1-streaming", None),
        ("POST", "/_connector/1/_streaming_job/_restart", None),
        (
            "PUT",
            "/_connector/_sync_job/1-streaming/_checkpoint",
            {
                "worker_id": "scheduler",
                "write_epoch": 3,
                "release_at": None,
                "if_seq_no": 4,
                "if_primary_term": 1,
            },
        ),
    ]
    assert stored(jobs)["status"] == "pending"
    assert stored(jobs)["generation"] == 2
    assert "error" not in stored(jobs)
    assert stored(jobs)["lease_expires_at"] == "2026-12-16T10:01:00.000Z"
    assert stored(jobs)["lease_timeout"] == LEASE
    assert stored(jobs)["events"] == [claim | {"at": "2026-12-16T10:00:00.000Z"}]
    assert stored(jobs)["indexed_document_volume"] == 20


async def test_api_store_sends_a_null_for_the_fields_the_checkpoint_endpoint_clears():
    jobs = FakeJobsServer(api=True)
    jobs.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {},
        "scheduling": {"streaming": {"enabled": True}},
    }
    job = await create(jobs)
    epoch = await job.take(
        "A",
        doc={
            "status": "in_progress",
            "position": {"lsn": 1},
            "release_at": "2026-12-17T10:00:00+00:00",
        },
    )
    assert stored(jobs)["release_at"]
    assert stored(jobs)["checkpointed_at"]

    await job.owner_write(
        ("A", epoch),
        doc={
            "position": None,
            "checkpointed_at": None,
            "status": "in_progress",
            "error": None,
            "release_at": None,
            "restart": None,
            "total_document_count": None,
        },
        streams={"t": {"status": "in_progress", "error": None}, "gone": None},
    )

    assert jobs.requests[-1] == (
        "PUT",
        "/_connector/_sync_job/1-streaming/_checkpoint",
        {
            "worker_id": "A",
            "write_epoch": 1,
            "position": None,
            "checkpointed_at": None,
            "status": "in_progress",
            "error": None,
            "release_at": None,
            "streams": {"t": {"status": "in_progress", "error": None}, "gone": None},
            "if_seq_no": 1,
            "if_primary_term": 1,
        },
    )
    for name in ("position", "checkpointed_at", "error", "release_at"):
        assert stored(jobs)[name] is None


async def test_error_and_release_time_are_removed_while_the_status_stays(jobs):
    job = await create(jobs)
    assert await job.manage(
        "scheduler",
        doc={"error": "the source can't stream", "release_at": after(60)},
    )
    assert stored(jobs)["error"] == "the source can't stream"
    assert stored(jobs)["release_at"]

    assert await job.manage("scheduler", doc={"error": None})
    assert stored(jobs).get("error") is None
    assert stored(jobs)["release_at"]
    assert stored(jobs)["status"] == "pending"

    assert await job.manage("scheduler", doc={"release_at": None})
    assert stored(jobs).get("release_at") is None
    assert (await read(jobs)).release_at is None


def rejections(count):
    rejected = RejectedDocuments(Mock())
    for number in range(count):
        rejected.add(
            # The longest id Elasticsearch takes, and a reason that is cut to its limit.
            f"{number:0512d}",
            "index",
            "t",
            {
                "type": "document_parsing_exception",
                "reason": "\u00e9" * 2000,
                "caused_by": {"reason": "bad value"},
            },
            status=400,
        )
    return rejected


async def test_position_is_saved_with_the_record_of_the_documents_it_skips(jobs):
    job, owner = await claimed(jobs)
    rejected = rejections(MAX_RECORDED + 20)
    requests = len(jobs.requests)

    await job.owner_write(
        owner, doc={"position": {"lsn": 7}} | rejected.to_doc(), lease_timeout=LEASE
    )

    assert stored(jobs)["position"] == {"lsn": 7}
    assert stored(jobs)[REJECTED_DOCUMENT_COUNT] == MAX_RECORDED + 20
    assert stored(jobs)[REJECTED_DOCUMENTS] == rejected.to_doc()[REJECTED_DOCUMENTS]
    assert len(stored(jobs)[REJECTED_DOCUMENTS]) == MAX_RECORDED
    if jobs.api:
        # One request, so Elasticsearch stores the position and the record or neither.
        (request,) = jobs.requests[requests:]
        assert request[2]["position"] == {"lsn": 7}
        assert request[2][REJECTED_DOCUMENT_COUNT] == MAX_RECORDED + 20
        assert len(request[2][REJECTED_DOCUMENTS]) == MAX_RECORDED

    # A worker that starts after a restart of the service continues the record.
    restarted = RejectedDocuments(Mock(), stored=(await read(jobs))._source)
    assert restarted.count == MAX_RECORDED + 20
    assert restarted.to_doc() == rejected.to_doc()


async def test_worker_that_lost_the_job_saves_no_record_of_rejected_documents(jobs):
    stale, first = await claimed(jobs, "A")
    lease_runs_out(jobs)
    await claimed(jobs, "B")

    with pytest.raises(StaleWorkerError):
        await stale.owner_write(
            first, doc={"position": {"lsn": 7}} | rejections(1).to_doc()
        )

    assert stored(jobs)["position"] is None
    assert not stored(jobs).get(REJECTED_DOCUMENT_COUNT)
    assert not stored(jobs).get(REJECTED_DOCUMENTS)


async def test_new_generation_starts_the_record_of_rejected_documents_again(jobs):
    job, owner = await claimed(jobs)
    await job.owner_write(owner, doc=rejections(3).to_doc())

    await job.owner_write(
        owner, doc={REJECTED_DOCUMENT_COUNT: 0, REJECTED_DOCUMENTS: []}
    )

    assert stored(jobs)[REJECTED_DOCUMENT_COUNT] == 0
    assert stored(jobs)[REJECTED_DOCUMENTS] == []


async def test_api_store_keeps_expected_answers_from_the_retries():
    """The retries log a warning for every error they see, and a job that does not exist is read at every poll."""
    jobs = FakeJobsServer(api=True)
    jobs.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {},
    }
    index = FakeIndex({}, jobs)
    seen = []

    class Retries:
        async def execute_with_retry(self, func):
            try:
                return await func()
            except Exception as e:
                seen.append(e)
                raise

    index._retrier = Retries()
    store = await index.streaming_store()

    assert await store.fetch(JOB_ID) is None
    await store.create(connector(jobs))
    claim = {"doc": {"worker_id": "A", "write_epoch": 1, "status": "in_progress"}}
    assert (await store.write(JOB_ID, None, None, claim | {"lease": 60000}))["applied"]
    refused = {"doc": {"worker_id": "B", "write_epoch": 3}, "claim": True}
    assert not (await store.write(JOB_ID, None, None, refused))["applied"]
    with pytest.raises(ConflictError):
        await store.write(
            JOB_ID, 99, 1, {"owner": {"worker_id": "A", "write_epoch": 1}}
        )
    del jobs.docs[JOB_ID]
    with pytest.raises(StreamingJobMissingError):
        await store.write(JOB_ID, None, None, claim)

    assert seen == []


async def test_api_store_tells_a_refused_worker_from_a_document_that_changed():
    jobs = FakeJobsServer(api=True)
    jobs.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {},
    }
    job, owner = await claimed(jobs, "A")
    store = await FakeIndex({}, jobs).streaming_store()

    refused = await store.write(
        JOB_ID,
        None,
        None,
        {"doc": {"worker_id": "B", "write_epoch": 5, "status": "in_progress"}},
    )
    assert refused["applied"] is False

    with pytest.raises(ConflictError):
        await store.write(
            JOB_ID, 99, 1, {"owner": {"worker_id": "A", "write_epoch": 1}}
        )


@pytest.mark.parametrize(
    "body, message",
    [
        ({"lease_expires_at": "2026-12-16T10:01:00+00:00"}, "unknown"),
        ({"lease_duration": "25h"}, "lease_duration"),
        ({"lease_duration": "86400001ms"}, "lease_duration"),
        ({"status": None}, "cannot be null"),
        ({"total_document_count": None}, "cannot be null"),
        ({"rejected_documents": [{"id": "1"}] * 101}, "at most [100]"),
        ({"rejected_documents": [{"reason": "x" * 8192}]}, "at most [8192]"),
        ({"event": {"reason": "x" * 8192}}, "at most [8192]"),
        ({"status": "completed"}, "Invalid transition"),
    ],
)
async def test_endpoints_refuse_what_elasticsearch_refuses(body, message):
    jobs = FakeJobsServer(api=True)
    jobs.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {},
    }
    await create(jobs)

    with pytest.raises(ApiError) as refused:
        await jobs.perform_request(
            "PUT",
            f"/_connector/_sync_job/{JOB_ID}/_checkpoint",
            body={"worker_id": "A", "write_epoch": 1} | body,
        )

    assert refused.value.status_code == 400
    assert message in str(refused.value)
    assert "worker_id" not in jobs.docs[JOB_ID]["_source"]


async def test_api_store_refreshes_the_copy_of_the_connector_while_streaming_is_off():
    jobs = FakeJobsServer(api=True)
    jobs.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {},
        "scheduling": {"streaming": {"enabled": False}},
    }
    job = await create(jobs)
    assert await job.manage(
        "scheduler",
        doc={"status": "canceled", "release_at": after(60)},
    )

    jobs.connectors["1"]["pipeline"] = {"name": "another"}
    scheduler = await read(jobs)
    refresh = plan_refresh(scheduler, connector(jobs), FakeStreamingSource)
    assert refresh.doc["connector"]["pipeline"]["name"] == "another"
    assert await scheduler.manage("scheduler", doc=refresh.doc)

    assert stored(jobs)["status"] == "canceled"
    assert stored(jobs)["release_at"]
    assert stored(jobs)["connector"]["pipeline"]["name"] == "another"
    assert stored(jobs)["generation"] == 2
    # The job has the settings of its connector now, so the next pass of the scheduler writes nothing.
    again = await read(jobs)
    assert not plan_refresh(again, connector(jobs), FakeStreamingSource).changed


async def test_api_store_asks_for_pending_when_the_restart_left_the_status():
    """Streaming was turned off after the scheduler read the connector: the restart keeps the status, the checkpoint moves it."""
    jobs = FakeJobsServer(api=True)
    jobs.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {},
        "scheduling": {"streaming": {"enabled": False}},
    }
    job = await create(jobs)
    assert await job.manage("scheduler", doc={"status": "canceled"})

    assert await job.manage("scheduler", doc={"status": "pending"})

    assert stored(jobs)["status"] == "pending"
    assert jobs.requests[-1][2]["status"] == "pending"


async def test_bridge_store_writes_with_a_conditional_scripted_update():
    index = Mock()
    index.update_by_script = AsyncMock(
        return_value={
            "result": "updated",
            "_seq_no": 8,
            "_primary_term": 2,
            "get": {"_source": {"last_seen": "now", "lease_expires_at": "later"}},
        }
    )

    result = await BridgeStreamingJobStore(index).write(
        JOB_ID, 7, 2, {"doc": {"position": 1}, "lease": 60000}
    )

    assert result == {
        "applied": True,
        "_seq_no": 8,
        "_primary_term": 2,
        "last_seen": "now",
        "lease_expires_at": "later",
    }
    call = index.update_by_script.await_args.kwargs
    assert (call["doc_id"], call["if_seq_no"], call["if_primary_term"]) == (
        JOB_ID,
        7,
        2,
    )
    assert call["script"]["source"] == WRITE_SCRIPT
    assert call["script"]["params"] == {"doc": {"position": 1}, "lease": 60000}


def jobs_index(exists, create_index=None):
    index = Mock(index_name=".elastic-connectors-sync-jobs", _retrier=_NoRetries())
    calls = Mock()
    calls.exists = index.client.indices.exists = AsyncMock(return_value=exists)
    calls.create_index = index.client.indices.create = create_index or AsyncMock()
    calls.create = index.client.create = AsyncMock()
    return index, calls


async def test_bridge_store_creates_the_jobs_index_before_the_first_job():
    jobs = jobs_server(Mock(param="bridge"))
    index, calls = jobs_index(exists=False)

    assert await BridgeStreamingJobStore(index).create(connector(jobs)) is True

    assert [call[0] for call in calls.mock_calls] == [
        "exists",
        "create_index",
        "create",
    ]
    calls.exists.assert_awaited_once_with(index=".elastic-connectors-sync-jobs")
    # The index template of Elasticsearch matches this name and adds the alias.
    calls.create_index.assert_awaited_once_with(
        index=".elastic-connectors-sync-jobs-v1"
    )


async def test_bridge_store_leaves_a_jobs_index_that_exists():
    jobs = jobs_server(Mock(param="bridge"))
    index, calls = jobs_index(exists=True)

    assert await BridgeStreamingJobStore(index).create(connector(jobs)) is True

    calls.create_index.assert_not_awaited()
    calls.create.assert_awaited_once()


async def test_bridge_store_accepts_a_jobs_index_that_another_process_created():
    jobs = jobs_server(Mock(param="bridge"))
    index, calls = jobs_index(
        exists=False,
        create_index=AsyncMock(
            side_effect=BadRequestError(
                "resource_already_exists_exception", Mock(status=400), {}
            )
        ),
    )

    assert await BridgeStreamingJobStore(index).create(connector(jobs)) is True

    calls.create.assert_awaited_once()


async def test_bridge_store_does_not_write_a_job_when_the_jobs_index_is_refused():
    jobs = jobs_server(Mock(param="bridge"))
    index, calls = jobs_index(
        exists=False,
        create_index=AsyncMock(
            side_effect=BadRequestError(
                "invalid_index_name_exception", Mock(status=400), {}
            )
        ),
    )

    with pytest.raises(BadRequestError):
        await BridgeStreamingJobStore(index).create(connector(jobs))

    calls.create.assert_not_awaited()


@pytest.mark.parametrize(
    "use_api, capabilities, expected",
    [
        (True, [{"supported": True}] * 4, ApiStreamingJobStore),
        (
            True,
            # The checkpoint endpoint is there, without a lease that Elasticsearch enforces.
            [{"supported": True}] * 3 + [{"supported": False}],
            BridgeStreamingJobStore,
        ),
        (True, [{"supported": None}], BridgeStreamingJobStore),
        (True, [ApiError("no handler", Mock(status=400), {})], BridgeStreamingJobStore),
        (True, [ApiError("forbidden", Mock(status=403), {})], BridgeStreamingJobStore),
        (True, [ApiError("gone", Mock(status=410), {})], BridgeStreamingJobStore),
        (False, [], BridgeStreamingJobStore),
    ],
)
async def test_store_follows_what_elasticsearch_offers(use_api, capabilities, expected):
    index = Mock(feature_use_connectors_api=use_api)
    index.client.perform_request = AsyncMock(side_effect=capabilities)

    assert isinstance(await streaming_job_store(index), expected)

    asked = [
        call.kwargs["params"] for call in index.client.perform_request.await_args_list
    ]
    assert (
        asked
        == [
            {
                "method": "PUT",
                "path": "/_connector/c/_streaming_job",
                "capabilities": "streaming_job",
            },
            {
                "method": "POST",
                "path": "/_connector/c/_streaming_job/_restart",
                "capabilities": "streaming_job",
            },
            {
                "method": "GET",
                "path": "/_connector/_sync_job/j",
                "capabilities": "seq_no,lease_expired",
            },
            {
                "method": "PUT",
                "path": "/_connector/_sync_job/j/_checkpoint",
                "capabilities": "streaming_job_checkpoint,if_seq_no,lease_duration,null_clears,job_fields,event,rejected_documents",
            },
        ][: len(capabilities)]
    )


async def test_store_is_not_chosen_while_elasticsearch_fails():
    index = Mock(feature_use_connectors_api=True)
    index.client.perform_request = AsyncMock(
        side_effect=ApiError("unavailable", Mock(status=503), {})
    )

    with pytest.raises(ApiError):
        await streaming_job_store(index)


def test_write_epochs_of_the_streaming_job_are_odd_and_above_every_floor():
    assert next_write_epoch(0, None) == 1
    assert next_write_epoch(1, 0) == 3
    assert next_write_epoch(3, 8) == 9
    assert next_write_epoch(3, 9) == 11
    assert next_write_epoch(None, 10) == 11


def test_restart_delay_doubles_up_to_a_quarter_of_an_hour():
    assert [restart_delay(failures) for failures in (1, 2, 3, 4, 7, 8, 50)] == [
        15,
        30,
        60,
        120,
        900,
        900,
        900,
    ]


def test_counters_stay_within_what_an_integer_field_holds():
    assert saturate(None) == 0
    assert saturate(12) == 12
    assert saturate(MAX_COUNTER) == MAX_COUNTER == 2_147_483_647
    assert saturate(MAX_COUNTER + 1) == MAX_COUNTER
    assert saturate(10**12) == MAX_COUNTER


def connector_with(**source):
    return Connector(
        Mock(),
        {
            "_id": "1",
            "_source": {"configuration": {}, "pipeline": {"name": "p"}} | source,
        },
    )


def test_definition_follows_name_key_cursor_field_and_sync_mode():
    selected = [
        {"name": "a", "sync_mode": "streaming"},
        {"name": "b", "sync_mode": "streaming", "cursor_field": "updated_at"},
        {"name": "c", "sync_mode": "incremental", "cursor_field": "updated_at"},
        {"name": "d", "sync_mode": "full"},
    ]
    catalog = {"streams": [{"name": "a", "primary_key": ["id"]}]}

    wanted = wanted_definitions(
        connector_with(selected_streams=selected, catalog=catalog)
    )

    assert wanted == {
        "a": stream_definition("a", ["id"]),
        "b": stream_definition("b", None, "updated_at"),
    }
    assert len(set(wanted.values()) | {stream_definition("a")}) == 3
    assert stream_definition("a", ["id"]) != stream_definition("a", ["id", "tenant"])
    assert stream_definition("a", None, None, "full") != stream_definition("a")
    # Without a selection the connector streams the streams a full sync prepared.
    assert wanted_definitions(connector_with()) is None
    assert wanted_definitions(connector_with(selected_streams=[])) == {}


def full_sync(jobs, snapshot_id, **states):
    """Leaves the cursor of the connector as a completed full sync does."""
    jobs.connectors["1"]["sync_cursor"] = {
        "checkpoint": {
            "destination": DESTINATION,
            "streams": [
                {"stream": name, "state": state, "complete": True}
                for name, state in states.items()
            ],
            "completed_snapshot": snapshot_id,
            "snapshot": None,
        }
    }


def select(jobs, *names):
    jobs.connectors["1"]["selected_streams"] = (
        [{"name": name, "sync_mode": "streaming"} for name in names] if names else None
    )


async def refreshed(jobs, **kwargs):
    """Applies what the job needs to match its connector, as a claim does."""
    job = await read(jobs)
    refresh = plan_refresh(job, connector(jobs), FakeStreamingSource, **kwargs)
    await job.take("A", doc=refresh.doc, streams=refresh.streams or None)
    return refresh


async def test_job_takes_the_snapshots_of_a_full_sync_from_the_connector(jobs):
    await create(jobs)
    select(jobs, "t", "u", "unread")
    full_sync(jobs, "s1", t={"lsn": 5}, u={"lsn": 5}, other={"lsn": 5})

    refresh = await refreshed(jobs)

    streams = stored(jobs)["streams"]
    assert set(streams) == {"t", "u", "unread"}
    assert streams["t"]["snapshot"] == SNAPSHOT_DONE
    assert streams["t"]["start_position"] == start_position(
        "s1", {"lsn": 5}, DESTINATION
    )
    assert streams["t"]["definition"] == stream_definition("t")
    assert streams["unread"]["snapshot"] == SNAPSHOT_PENDING
    assert refresh.reasons == [
        "a full sync took the snapshots of 2 streams",
        "unread selected",
    ]
    assert refresh.startable()

    # The same full sync is not taken twice, so the position that follows it stays.
    job = await read(jobs)
    again = plan_refresh(job, connector(jobs), FakeStreamingSource)
    assert not again.changed
    assert (again.doc, again.streams) == ({}, {})


async def test_new_full_sync_replaces_the_snapshots_and_the_position(jobs):
    await create(jobs)
    select(jobs, "t", "u")
    full_sync(jobs, "s1", t={"lsn": 5}, u={"lsn": 5})
    await refreshed(jobs)
    job = await read(jobs)
    await job.take("A", doc={"position": {"lsn": 9}})

    # The second full sync could not read u.
    full_sync(jobs, "s2", t={"lsn": 20})
    refresh = await refreshed(jobs)

    streams = stored(jobs)["streams"]
    assert stored(jobs)["position"] is None
    assert streams["t"]["start_position"] == start_position(
        "s2", {"lsn": 20}, DESTINATION
    )
    assert streams["u"]["snapshot"] == SNAPSHOT_PENDING
    assert streams["u"]["start_position"] == start_position("s2")
    assert refresh.reasons == ["a full sync took the snapshots of 1 streams"]


async def test_refresh_resets_only_the_streams_whose_definition_changed(jobs):
    await create(jobs)
    select(jobs, "kept", "rekeyed", "dropped")
    jobs.connectors["1"]["catalog"] = {
        "streams": [{"name": "rekeyed", "primary_key": ["id"]}]
    }
    full_sync(
        jobs, "s1", kept={"p": 1}, rekeyed={"p": 1}, dropped={"p": 1}, new={"p": 1}
    )
    await refreshed(jobs)
    job = await read(jobs)
    await job.take("A", doc={"position": {"p": 9}})

    select(jobs, "kept", "rekeyed", "new")
    jobs.connectors["1"]["catalog"] = {
        "streams": [{"name": "rekeyed", "primary_key": ["id", "tenant"]}]
    }
    job = await read(jobs)
    refresh = plan_refresh(job, connector(jobs), FakeStreamingSource)

    assert set(refresh.streams) == {"rekeyed", "new", "dropped"}
    assert refresh.streams["dropped"] is None
    # Both wait for the next full sync, also the one the last full sync happened to read.
    assert refresh.streams["new"]["snapshot"] == SNAPSHOT_PENDING
    assert refresh.streams["new"]["start_position"] == start_position("s1")
    assert refresh.streams["rekeyed"]["snapshot"] == SNAPSHOT_PENDING
    assert refresh.streams["rekeyed"]["start_position"] == start_position("s1")
    assert "position" not in refresh.doc
    assert not refresh.invalidated
    assert refresh.startable()
    assert refresh.reasons == [
        "new selected",
        "rekeyed changed",
        "dropped no longer selected",
    ]
    assert (
        refresh.doc["connector"]["selected_streams"]
        == (jobs.connectors["1"]["selected_streams"])
    )


@pytest.mark.parametrize(
    "catalog",
    [
        None,
        {"streams": []},
        {"streams": [{"name": "other", "primary_key": ["id"]}]},
        {
            "streams": [
                {
                    "name": "t",
                    "primary_key": ["id"],
                    "unreadable": {"missed_discoveries": 1},
                }
            ]
        },
    ],
)
async def test_stream_that_is_missing_from_the_catalog_keeps_its_position(
    jobs, catalog
):
    await create(jobs)
    select(jobs, "t")
    jobs.connectors["1"]["catalog"] = {
        "streams": [{"name": "t", "primary_key": ["id"]}]
    }
    full_sync(jobs, "s1", t={"lsn": 5})
    await refreshed(jobs)
    job = await read(jobs)
    await job.take("A", doc={"position": {"lsn": 9}})
    before = stored(jobs)["streams"]["t"]

    jobs.connectors["1"]["catalog"] = catalog
    missing = await refreshed(jobs)
    # A full sync that runs meanwhile does not change what the stream is either.
    full_sync(jobs, "s2", t={"lsn": 20})
    await refreshed(jobs)
    jobs.connectors["1"]["catalog"] = {
        "streams": [{"name": "t", "primary_key": ["id"]}]
    }
    job = await read(jobs)
    back = plan_refresh(job, connector(jobs), FakeStreamingSource)

    assert not missing.changed
    assert (missing.doc, missing.streams) == ({}, {})
    assert stored(jobs)["streams"]["t"]["definition"] == before["definition"]
    assert stored(jobs)["streams"]["t"]["snapshot"] == SNAPSHOT_DONE
    assert not back.changed


@pytest.mark.parametrize("selection", [("t",), ()])
async def test_stream_the_catalog_lists_for_the_first_time_keeps_its_snapshot(
    jobs, selection
):
    await create(jobs)
    # The table was created after the last discovery, so the catalog does not have it when the stream gets its entry.
    select(jobs, *selection)
    jobs.connectors["1"]["catalog"] = {"streams": []}
    full_sync(jobs, "s1", t={"lsn": 5})
    await refreshed(jobs)
    job = await read(jobs)
    await job.take("A", doc={"position": {"lsn": 9}})

    jobs.connectors["1"]["catalog"] = {
        "streams": [{"name": "t", "primary_key": ["id"]}]
    }
    listed = await refreshed(jobs)

    assert listed.reasons == []
    assert stored(jobs)["streams"]["t"]["snapshot"] == SNAPSHOT_DONE
    assert stored(jobs)["streams"]["t"]["start_position"]["state"] == {"lsn": 5}
    assert stored(jobs)["position"] == {"lsn": 9}

    # From here on the key the catalog had is what the stream is compared with.
    job = await read(jobs)
    assert not plan_refresh(job, connector(jobs), FakeStreamingSource).changed
    jobs.connectors["1"]["catalog"] = {
        "streams": [{"name": "t", "primary_key": ["id", "tenant"]}]
    }
    job = await read(jobs)
    rekeyed = plan_refresh(job, connector(jobs), FakeStreamingSource)
    assert rekeyed.reasons == ["t changed"]
    assert rekeyed.streams["t"]["snapshot"] == SNAPSHOT_PENDING


async def test_stream_that_returns_to_the_catalog_with_another_key_is_reset(jobs):
    await create(jobs)
    select(jobs, "t")
    jobs.connectors["1"]["catalog"] = {
        "streams": [{"name": "t", "primary_key": ["id"]}]
    }
    full_sync(jobs, "s1", t={"lsn": 5})
    await refreshed(jobs)
    jobs.connectors["1"]["catalog"] = {"streams": []}
    await refreshed(jobs)

    jobs.connectors["1"]["catalog"] = {
        "streams": [{"name": "t", "primary_key": ["id", "tenant"]}]
    }
    job = await read(jobs)
    refresh = plan_refresh(job, connector(jobs), FakeStreamingSource)

    assert refresh.reasons == ["t changed"]
    assert refresh.streams["t"]["snapshot"] == SNAPSHOT_PENDING


async def test_job_that_lost_what_it_had_waits_for_the_next_full_sync(jobs):
    await create(jobs)
    select(jobs, "t")
    full_sync(jobs, "s1", t={"lsn": 5})

    refresh = await refreshed(jobs, forget=True)

    assert stored(jobs)["streams"]["t"]["snapshot"] == SNAPSHOT_PENDING
    assert not refresh.startable()
    job = await read(jobs)
    assert not plan_refresh(job, connector(jobs), FakeStreamingSource).changed

    full_sync(jobs, "s2", t={"lsn": 8})
    await refreshed(jobs)
    assert stored(jobs)["streams"]["t"]["start_position"] == start_position(
        "s2", {"lsn": 8}, DESTINATION
    )


async def test_connector_without_a_selection_streams_what_the_full_sync_read(jobs):
    await create(jobs)
    select(jobs)
    full_sync(jobs, "s1", t={"lsn": 5}, u={"lsn": 5})
    jobs.connectors["1"]["sync_cursor"]["checkpoint"]["streams"].append(
        {"stream": "retired", "state": "retired", "complete": True}
    )

    await refreshed(jobs)
    assert set(stored(jobs)["streams"]) == {"t", "u"}

    full_sync(jobs, "s2", t={"lsn": 9}, v={"lsn": 9})
    await refreshed(jobs)

    streams = stored(jobs)["streams"]
    assert set(streams) == {"t", "v"}
    assert all(stream["snapshot"] == SNAPSHOT_DONE for stream in streams.values())


async def test_dead_letter_settings_keep_the_position(jobs):
    await create(jobs)
    select(jobs, "t")
    full_sync(jobs, "s1", t={"lsn": 5})
    await refreshed(jobs)
    job = await read(jobs)
    await job.take("A", doc={"position": {"lsn": 9}})

    jobs.connectors["1"]["configuration"] = jobs.connectors["1"]["configuration"] | {
        "dead_letter_enabled": {"value": True},
        "dead_letter_retention": {"value": "7d"},
    }
    refresh = await refreshed(jobs)

    assert not refresh.invalidated
    assert refresh.reasons == ["the configuration changed"]
    assert stored(jobs)["position"] == {"lsn": 9}
    assert stored(jobs)["streams"]["t"]["snapshot"] == SNAPSHOT_DONE


DEAD_LETTER_COUNTS = (
    "dead_letter_document_count",
    "dead_letter_failed_count",
    "dead_letter_withheld_count",
)


async def test_dead_letter_counts_are_saved_with_the_record_they_belong_to(jobs):
    job, owner = await claimed(jobs)
    record = rejections(2).to_doc() | {
        "dead_letter_data_stream": "logs-dead-letters",
        "dead_letter_error": "the data stream is missing",
    }
    record |= dict(zip(DEAD_LETTER_COUNTS, (1, 1, 0), strict=True))

    await job.owner_write(owner, doc={"position": {"lsn": 7}} | record)

    assert {key: stored(jobs)[key] for key in record} == record

    await job.owner_write(owner, doc={"dead_letter_error": None})

    assert stored(jobs)["dead_letter_error"] is None
    assert [stored(jobs)[key] for key in DEAD_LETTER_COUNTS] == [1, 1, 0]
    assert stored(jobs)["position"] == {"lsn": 7}


async def test_new_generation_counts_dead_letter_entries_from_zero(jobs):
    await create(jobs)
    select(jobs, "t")
    full_sync(jobs, "s1", t={"lsn": 5})
    await refreshed(jobs)
    job = await read(jobs)
    await job.take(
        "A",
        doc={"rejected_document_count": 5}
        | dict(zip(DEAD_LETTER_COUNTS, (4, 1, 2), strict=True)),
    )

    jobs.connectors["1"]["pipeline"] = {"name": "another"}
    job = await read(jobs)
    refresh = plan_refresh(job, connector(jobs), FakeStreamingSource)
    refresh.new_generation(job.generation + 1)
    await job.take("A", doc=refresh.doc, streams=refresh.streams or None)

    assert stored(jobs)["rejected_document_count"] == 0
    assert [stored(jobs)[key] for key in DEAD_LETTER_COUNTS] == [0, 0, 0]


async def test_new_generation_adds_no_dead_letter_counts(jobs):
    await create(jobs)
    select(jobs, "t")
    full_sync(jobs, "s1", t={"lsn": 5})
    await refreshed(jobs)

    jobs.connectors["1"]["pipeline"] = {"name": "another"}
    job = await read(jobs)
    refresh = plan_refresh(job, connector(jobs), FakeStreamingSource)
    refresh.new_generation(job.generation + 1)
    await job.take("A", doc=refresh.doc, streams=refresh.streams or None)

    assert not [key for key in DEAD_LETTER_COUNTS if key in stored(jobs)]


async def test_configuration_that_points_at_other_data_forgets_the_snapshots(jobs):
    await create(jobs)
    select(jobs, "t")
    full_sync(jobs, "s1", t={"lsn": 5})
    await refreshed(jobs)
    job = await read(jobs)
    await job.take("A", doc={"position": {"lsn": 9}})

    jobs.connectors["1"]["configuration"] = {"collection": {"value": "another"}}
    refresh = await refreshed(jobs)

    assert refresh.invalidated
    assert stored(jobs)["position"] is None
    assert stored(jobs)["streams"]["t"]["snapshot"] == SNAPSHOT_PENDING
    job = await read(jobs)
    assert not plan_refresh(job, connector(jobs), FakeStreamingSource).streams


async def test_job_follows_the_index_name_of_its_connector(jobs):
    await create(jobs)
    full_sync(jobs, "s1", t={"lsn": 5})
    await refreshed(jobs)
    job = await read(jobs)
    await job.take("A", doc={"position": {"lsn": 9}})

    jobs.connectors["1"]["index_name"] = "search-other"
    job = await read(jobs)
    refresh = plan_refresh(job, connector(jobs), FakeStreamingSource)

    # The worker that claims the job decides that the position is of another index.
    assert refresh.reasons == ["the index changed"]
    assert refresh.doc["connector"]["index_name"] == "search-other"
    assert not refresh.invalidated
    assert refresh.streams == {}


async def test_cursor_without_a_completed_full_sync_gives_no_snapshots(jobs):
    await create(jobs)
    full_sync(jobs, "s1", t={"lsn": 5})
    await refreshed(jobs)

    full_sync(jobs, None, t={"lsn": 7}, u={"lsn": 7})
    select(jobs, "t", "u")
    job = await read(jobs)
    refresh = plan_refresh(job, connector(jobs), FakeStreamingSource)

    assert set(refresh.streams) == {"u"}
    assert refresh.streams["u"]["snapshot"] == SNAPSHOT_PENDING
    assert stored(jobs)["streams"]["t"]["start_position"] == start_position(
        "s1", {"lsn": 5}, DESTINATION
    )
