#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The streaming job document: both stores, the compare-and-set writes of its owner, and what is derived from the connector."""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock

import pytest
from connectors_sdk.source import Checkpoint
from elasticsearch import ApiError, ConflictError

from connectors.fencing import StaleWorkerError
from connectors.protocol import Connector
from connectors.protocol.connectors import (
    StreamingGenerationChangedError,
    StreamingJobLostError,
)
from connectors.protocol.streaming_store import (
    WRITE_SCRIPT,
    ApiStreamingJobStore,
    BridgeStreamingJobStore,
    streaming_job_store,
)
from connectors.streaming_state import (
    MAX_COUNTER,
    MAX_EVENTS,
    SNAPSHOT_DONE,
    SNAPSHOT_PENDING,
    event,
    next_write_epoch,
    plan_refresh,
    restart_delay,
    saturate,
    seed_streams,
    stream_definition,
    wanted_definitions,
)
from tests.test_checkpointing import INDEX, FakeIndex, FakeJobsServer
from tests.test_streaming import FakeStreamingSource

JOB_ID = "1-streaming"
# Workers with the write epoch of their claim.
A = ("A", 1)
B = ("B", 3)


@pytest.fixture(name="jobs", params=["bridge", "api"])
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


def connector(jobs):
    return Connector(Mock(), {"_id": "1", "_source": jobs.connectors["1"]})


async def create(jobs):
    job, _ = await FakeIndex({}, jobs).create_streaming_job(connector(jobs))
    return job


async def claimed(jobs, owner=A, generation=1, lease_timeout=60):
    """The job as the worker that claimed it holds it."""
    job = await create(jobs) if JOB_ID not in jobs.docs else await read(jobs)
    worker_id, write_epoch = owner
    assert await job.write(
        doc={
            "status": "in_progress",
            "worker_id": worker_id,
            "write_epoch": write_epoch,
            "generation": generation,
        },
        lease_timeout=lease_timeout,
        claim=True,
    )
    return job


async def read(jobs):
    return await FakeIndex({}, jobs).streaming_job("1")


def stored(jobs):
    return jobs.docs[JOB_ID]["_source"]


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


async def test_write_applies_only_to_the_document_that_was_read(jobs):
    job, other = await create(jobs), await create(jobs)

    await job.write(doc={"position": {"lsn": 1}})
    with pytest.raises(ConflictError):
        await other.write(doc={"position": {"lsn": 99}})

    assert stored(jobs)["position"] == {"lsn": 1}
    await other.reload()
    assert other.position == {"lsn": 1}
    await other.write(doc={"position": {"lsn": 2}})
    assert stored(jobs)["position"] == {"lsn": 2}


async def test_writes_of_one_worker_follow_each_other_without_reading(jobs):
    job = await create(jobs)
    requests = len(jobs.requests)

    for lsn in range(5):
        await job.write(doc={"position": {"lsn": lsn}}, lease_timeout=30)

    assert stored(jobs)["position"] == {"lsn": 4}
    assert job.position == {"lsn": 4}
    assert job.get("lease_expires_at") == stored(jobs)["lease_expires_at"]
    # Only the writes, no read in between.
    assert len(jobs.requests) - requests == (5 if jobs.api else 0)


async def test_write_merges_streams_and_keeps_the_last_events(jobs):
    job = await create(jobs)

    await job.write(
        streams={
            "a": {"snapshot": "done", "start_position": {"lsn": 1}},
            "b": {"snapshot": "pending"},
        }
    )
    await job.write(streams={"a": {"indexed_document_count": 3}, "b": None})
    for number in range(MAX_EVENTS + 5):
        await job.write(event=event(1, "pending", "in_progress", f"claim {number}"))

    assert stored(jobs)["streams"] == {
        "a": {
            "snapshot": "done",
            "start_position": {"lsn": 1},
            "indexed_document_count": 3,
        }
    }
    assert job.streams == stored(jobs)["streams"]
    reasons = [entry["reason"] for entry in stored(jobs)["events"]]
    assert reasons == [f"claim {number}" for number in range(5, MAX_EVENTS + 5)]
    assert all(entry["at"] for entry in stored(jobs)["events"])


async def test_claim_waits_for_the_lease_on_the_clock_of_elasticsearch(jobs):
    await claimed(jobs, A, lease_timeout=60)
    taker = await read(jobs)

    assert not await taker.write(doc={"worker_id": "B"}, lease_timeout=60, claim=True)
    assert stored(jobs)["worker_id"] == "A"
    # The clock of the worker that wants the job does not count.
    assert not taker.lease_expired()

    jobs.now = datetime.now(timezone.utc) + timedelta(seconds=61)
    assert await taker.write(
        doc={"status": "in_progress", "worker_id": "B"}, lease_timeout=60, claim=True
    )
    assert stored(jobs)["worker_id"] == "B"
    expires = datetime.fromisoformat(stored(jobs)["lease_expires_at"])
    assert expires == jobs.now + timedelta(seconds=60)


async def test_job_that_is_not_running_is_claimed_whatever_its_lease_says(jobs):
    job = await claimed(jobs, A)
    await job.owner_write(A, doc={"status": "suspended"})

    taker = await read(jobs)
    assert await taker.write(
        doc={"status": "in_progress", "worker_id": "B"}, lease_timeout=60, claim=True
    )


async def test_worker_that_lost_the_lease_cannot_save_a_position(jobs):
    """It was frozen for longer than its lease, another worker claimed the job, and it comes back with a position to save."""
    stale = await claimed(jobs, A)
    await stale.owner_write(A, 1, doc={"position": {"lsn": 10}})
    jobs.now = datetime.now(timezone.utc) + timedelta(hours=1)
    taker = await read(jobs)
    assert await taker.write(
        doc={"status": "in_progress", "worker_id": "B", "write_epoch": 3},
        lease_timeout=60,
        claim=True,
    )
    await taker.owner_write(B, 1, doc={"position": {"lsn": 12}})

    with pytest.raises(StaleWorkerError):
        await stale.owner_write(A, 1, doc={"position": {"lsn": 11}})
    with pytest.raises(StaleWorkerError):
        await stale.owner_write(A, doc={"status": "suspended"})

    assert stored(jobs)["position"] == {"lsn": 12}
    assert stored(jobs)["status"] == "in_progress"
    assert stored(jobs)["worker_id"] == "B"


async def test_owner_reads_again_after_a_conflict_and_writes_if_it_still_holds_the_job(
    jobs,
):
    job = await claimed(jobs, A)
    # Another process wrote the document, for example the cancel API or a full sync that read the epoch.
    jobs.docs[JOB_ID]["_source"]["note"] = "written by another process"
    jobs.docs[JOB_ID]["_seq_no"] += 1

    await job.owner_write(A, 1, doc={"position": {"lsn": 5}})

    assert stored(jobs)["position"] == {"lsn": 5}
    assert stored(jobs)["note"] == "written by another process"


@pytest.mark.parametrize("status", ["suspended", "error", "canceled", "pending"])
async def test_owner_does_not_write_a_job_that_another_process_ended(jobs, status):
    job = await claimed(jobs, A)
    jobs.docs[JOB_ID]["_source"]["status"] = status
    jobs.docs[JOB_ID]["_seq_no"] += 1

    with pytest.raises(StaleWorkerError):
        await job.owner_write(A, 1, doc={"position": {"lsn": 5}})

    assert stored(jobs)["position"] is None


async def test_owner_keeps_writing_a_job_that_is_being_canceled(jobs):
    job = await claimed(jobs, A)
    jobs.docs[JOB_ID]["_source"]["status"] = "canceling"
    jobs.docs[JOB_ID]["_seq_no"] += 1

    await job.owner_write(A, 1, doc={"position": {"lsn": 5}})

    assert stored(jobs)["position"] == {"lsn": 5}


async def test_position_of_an_earlier_generation_is_not_saved(jobs):
    job = await claimed(jobs, A)
    jobs.docs[JOB_ID]["_source"].update(generation=2, position=None)
    jobs.docs[JOB_ID]["_seq_no"] += 1

    with pytest.raises(StreamingGenerationChangedError):
        await job.owner_write(A, 1, doc={"position": {"lsn": 5}})
    # What does not depend on the generation is still written.
    await job.owner_write(A, doc={"status": "suspended"})

    assert stored(jobs)["position"] is None
    assert stored(jobs)["status"] == "suspended"


async def test_check_is_made_on_the_copy_the_write_is_sent_with(jobs):
    """Two tasks of one worker write at the same time: the second must not go out with a sequence number the first one read after the takeover."""
    job = await claimed(jobs, A)
    jobs.docs[JOB_ID]["_source"]["worker_id"] = "B"
    jobs.docs[JOB_ID]["_seq_no"] += 1

    results = await asyncio.gather(
        job.owner_write(A, doc={"sync_health": {}}),
        job.owner_write(A, 1, doc={"position": {"lsn": 5}}),
        return_exceptions=True,
    )

    assert all(isinstance(result, StaleWorkerError) for result in results)
    assert stored(jobs)["position"] is None


async def test_write_of_an_owner_names_the_worker_and_the_epoch_of_its_claim(jobs):
    """Whatever the copy in memory says, Elasticsearch only applies the write to a document that names this claim."""
    job = await claimed(jobs, A)
    await job.write(doc={"write_epoch": 3})
    # The same worker id with a later claim, for example after it took its own job over.
    jobs.docs[JOB_ID]["_source"]["write_epoch"] = 5

    with pytest.raises(StaleWorkerError):
        await job.owner_write(A, doc={"position": {"lsn": 5}})

    assert stored(jobs)["position"] is None


async def test_deleted_job_tells_its_worker(jobs):
    job = await claimed(jobs, A)
    del jobs.docs[JOB_ID]

    with pytest.raises(StreamingJobLostError):
        await job.owner_write(A, 1, doc={"position": {"lsn": 5}})

    assert JOB_ID not in jobs.docs
    assert await read(jobs) is None


async def test_api_store_sends_the_write_to_the_job_endpoints():
    jobs = FakeJobsServer(api=True)
    jobs.connectors["1"] = {
        "index_name": INDEX,
        "service_type": "fake_streaming",
        "configuration": {},
    }
    job = await create(jobs)
    jobs.requests.clear()

    await job.write(
        doc={"status": "in_progress", "worker_id": "A", "write_epoch": 3},
        lease_timeout=60,
        claim=True,
    )
    await job.owner_write(
        ("A", 3),
        doc={"position": {"lsn": 1}},
        streams={"t": {"indexed_document_count": 2}},
    )
    await job.write(
        doc={"status": "pending", "generation": 2},
        event=event(2, "error", "pending", "again"),
    )

    assert jobs.requests == [
        (
            "PUT",
            "/_connector/_sync_job/1-streaming/_checkpoint",
            {
                "status": "in_progress",
                "worker_id": "A",
                "write_epoch": 3,
                "lease_timeout": 60.0,
                "claim": True,
                "if_seq_no": 0,
                "if_primary_term": 1,
            },
        ),
        (
            "PUT",
            "/_connector/_sync_job/1-streaming/_checkpoint",
            {
                "position": {"lsn": 1},
                "worker_id": "A",
                "write_epoch": 3,
                "streams": {"t": {"indexed_document_count": 2}},
                "if_seq_no": 1,
                "if_primary_term": 1,
            },
        ),
        (
            "PUT",
            "/_connector/_sync_job/1-streaming/_restart",
            {
                "status": "pending",
                "generation": 2,
                "event": {
                    "generation": 2,
                    "from": "error",
                    "to": "pending",
                    "reason": "again",
                },
                "if_seq_no": 2,
                "if_primary_term": 1,
            },
        ),
    ]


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


@pytest.mark.parametrize(
    "use_api, capabilities, expected",
    [
        (True, {"supported": True}, ApiStreamingJobStore),
        (True, {"supported": False}, BridgeStreamingJobStore),
        (True, ApiError("no handler", Mock(status=400), {}), BridgeStreamingJobStore),
        (True, ApiError("forbidden", Mock(status=403), {}), BridgeStreamingJobStore),
        (False, {"supported": True}, BridgeStreamingJobStore),
    ],
)
async def test_store_follows_what_elasticsearch_offers(use_api, capabilities, expected):
    index = Mock(feature_use_connectors_api=use_api)
    index.client.perform_request = AsyncMock(side_effect=[capabilities])

    assert isinstance(await streaming_job_store(index), expected)

    if use_api:
        call = index.client.perform_request.await_args
        assert call.args == ("GET", "/_capabilities")
        assert call.kwargs["params"] == {
            "method": "PUT",
            "path": "/_connector/id/_streaming_job",
        }
    else:
        index.client.perform_request.assert_not_awaited()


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
    # Without a selection the connector streams whatever a full sync prepared.
    assert wanted_definitions(connector_with()) is None


async def test_refresh_resets_only_the_streams_whose_definition_changed(jobs):
    job = await create(jobs)
    await job.write(
        doc={"position": {"lsn": 9}},
        streams={
            name: {
                "definition": stream_definition(name),
                "snapshot": SNAPSHOT_DONE,
                "start_position": {"lsn": 1},
                "indexed_document_count": 4,
            }
            for name in ("kept", "rekeyed", "dropped")
        },
    )
    jobs.connectors["1"]["selected_streams"] = [
        {"name": name, "sync_mode": "streaming"} for name in ("kept", "rekeyed", "new")
    ]
    jobs.connectors["1"]["catalog"] = {
        "streams": [{"name": "rekeyed", "primary_key": ["id", "tenant"]}]
    }

    refresh = plan_refresh(job, connector(jobs), FakeStreamingSource)

    assert set(refresh.streams) == {"rekeyed", "new", "dropped"}
    assert refresh.streams["dropped"] is None
    assert refresh.streams["new"]["snapshot"] == SNAPSHOT_PENDING
    assert refresh.streams["rekeyed"]["snapshot"] == SNAPSHOT_PENDING
    assert refresh.streams["rekeyed"]["start_position"] is None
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


async def test_refresh_changes_nothing_while_the_connector_stays_as_it_is(jobs):
    job = await create(jobs)
    await job.write(
        streams={"t": {"definition": stream_definition("t"), "snapshot": SNAPSHOT_DONE}}
    )

    refresh = plan_refresh(job, connector(jobs), FakeStreamingSource)

    assert not refresh.changed
    assert (refresh.doc, refresh.streams) == ({}, {})


def test_full_sync_seeds_the_streams_it_completed_with_a_state():
    job = Mock(streams={"gone": {}, "t": {}})
    done = {
        "t": Checkpoint("t", {"lsn": 5}, complete=True),
        "unread": Checkpoint("unread", {"lsn": 5}),
        "retired": Checkpoint("retired", "retired", complete=True),
        "stateless": Checkpoint("stateless", None, complete=True),
    }

    streams = seed_streams(job, connector_with(), done)

    assert streams["gone"] is None
    assert streams["t"]["snapshot"] == SNAPSHOT_DONE
    assert streams["t"]["start_position"] == {"lsn": 5}
    assert streams["t"]["definition"] == stream_definition("t")
    assert set(streams) == {"gone", "t"}
