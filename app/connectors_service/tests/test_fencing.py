#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Fencing, rejected documents and health of sync jobs of checkpointing sources,
through the real job runner, orchestrator, extractor and sink."""

import asyncio
import copy
import time
from unittest.mock import AsyncMock, Mock, patch

import pytest
from elastic_transport import ConnectionError as TransportConnectionError

from connectors.checkpoints import SyncCheckpoints
from connectors.es.sink import (
    END_DOCS,
    OP_DELETE,
    OP_INDEX,
    OP_UPDATE,
    Sink,
)
from connectors.fencing import (
    ELAPSED_BITS,
    MAX_WRITE_EPOCH,
    StaleWorkerError,
    StaleWriteError,
    WriteFence,
    lease_for,
    report_interval_for,
)
from connectors.protocol import JobStatus, JobType
from tests.services.test_streaming_job_scheduling import (
    schedule,
    turn_off,
    turn_on,
)
from tests.test_checkpointing import (
    BULK_OPTIONS,
    INDEX,
    FakeElasticsearch,
    FakeIndex,
    create_job,
    previously_synced,
    real_sleep,
    rows,
    run_job,
    streaming_job,
    until,
)
from tests.test_streaming import (
    STREAM,
    FakeStreamingSource,
    changed_by_another_process,
    freeze,
    position,
    start,
    stop,
    stored_position,
)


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
            "features": {"incremental_sync": {"enabled": True}},
            "sync_cursor": None,
            "configuration": {},
            "pipeline": {"name": "pipeline"},
            "scheduling": {"streaming": {"enabled": True}},
        }
    )


@pytest.fixture(name="source")
def fake_source(monkeypatch):
    for attribute, value in (
        ("tables", {}),
        ("changes", []),
        ("unreadable", ()),
        ("fails_with", None),
        ("hangs", False),
        ("started_from", []),
        ("saved", []),
        ("saving_fails", False),
        ("released", []),
    ):
        monkeypatch.setattr(FakeStreamingSource, attribute, value)
    return FakeStreamingSource


def offset(connector_index):
    return (position(connector_index) or {}).get("offset", 0)


def changes(*keys):
    return [(key, OP_INDEX, {"title": f"change of {key}"}) for key in keys]


def expired():
    return time.monotonic() - 1000, time.time() - 1000


def new_fence(renew=None, write_epoch=3, lease=10):
    fence = WriteFence(
        write_epoch, lease, renew or AsyncMock(side_effect=WriteFence.mark)
    )
    fence.renewed(WriteFence.mark())
    return fence


def test_lease_ends_after_its_seconds():
    fence = new_fence(lease=10)
    assert fence.valid()

    fence._renewed = (time.monotonic() - 11, time.time() - 11)

    assert not fence.valid()


def test_lease_ends_when_only_the_wall_clock_went_on():
    """A monotonic clock can stand still while the host is suspended."""
    fence = new_fence(lease=10)

    fence._renewed = (time.monotonic(), time.time() - 11)

    assert not fence.valid()


def test_lease_is_not_valid_before_the_first_report():
    assert not WriteFence(1, 10, AsyncMock()).valid()


async def test_check_does_not_report_while_the_lease_is_valid():
    fence = new_fence()

    await fence.check()

    fence._renew.assert_not_awaited()


async def test_check_renews_a_lease_that_ran_out_once_for_all_waiting_requests():
    fence = new_fence()
    fence._renewed = expired()

    await asyncio.gather(fence.check(), fence.check(), fence.check())

    fence._renew.assert_awaited_once()
    assert fence.valid()


async def test_check_raises_when_the_job_is_lost_and_never_asks_again():
    fence = new_fence(renew=AsyncMock(side_effect=StaleWorkerError("taken over")))
    fence._renewed = expired()

    with pytest.raises(StaleWorkerError):
        await fence.check()
    with pytest.raises(StaleWorkerError):
        await fence.check()

    fence._renew.assert_awaited_once()
    assert fence.lost


async def test_check_holds_writes_back_while_elasticsearch_does_not_answer():
    unreachable = TransportConnectionError("no route")
    fence = new_fence(
        renew=AsyncMock(side_effect=[unreachable, unreachable, WriteFence.mark()])
    )
    fence._renewed = expired()

    await fence.check()

    assert fence._renew.await_count == 3


def test_versions_order_by_write_epoch_before_time():
    earlier, later = new_fence(write_epoch=3), new_fence(write_epoch=4)
    earlier._started -= 10 * 365 * 24 * 3600

    first = later.version()

    assert earlier.version() < first <= later.version()
    assert first >> ELAPSED_BITS == 4


def test_write_epoch_has_to_fit_in_a_version():
    WriteFence(MAX_WRITE_EPOCH, 10, AsyncMock())
    with pytest.raises(ValueError):
        WriteFence(MAX_WRITE_EPOCH + 1, 10, AsyncMock())


def test_stale_write_error_knows_the_write_epoch_that_won():
    version = (7 << ELAPSED_BITS) + 12345
    error = StaleWriteError(
        "a",
        f"[a]: version conflict, current version [{version}] is higher than the one provided [5]",
    )

    assert error.newer_write_epoch() == 7
    assert StaleWriteError("a", "something else").newer_write_epoch() is None


def test_lease_and_report_interval_follow_the_timeout():
    assert lease_for(60) == 30
    assert report_interval_for(60, 10) == 10
    assert report_interval_for(6, 10) == 1
    assert report_interval_for(1, 10) == 0.5


def queue_of(*docs):
    queue = Mock()
    queue.get = AsyncMock(
        side_effect=[
            *(
                (
                    1,
                    {"_op_type": OP_INDEX, "_index": INDEX, "_id": doc_id, "doc": doc},
                )
                for doc_id, doc in docs
            ),
            (0, END_DOCS),
        ]
    )
    return queue


def new_sink(client, queue, **kwargs):
    return Sink(
        client=client,
        queue=queue,
        chunk_size=100,
        pipeline={"name": "pipeline"},
        chunk_mem_size=100,
        max_concurrency=1,
        max_retries=0,
        retry_interval=0,
        error_monitor=Mock(),
        **kwargs,
    )


async def test_sink_sends_no_bulk_request_once_the_lease_is_lost():
    client = FakeElasticsearch()
    fence = new_fence(renew=AsyncMock(side_effect=StaleWorkerError("taken over")))
    fence._renewed = expired()
    sink = new_sink(client, queue_of(("a", {"title": "old"})), fence=fence)

    with pytest.raises(StaleWorkerError):
        await sink.run()

    assert client.bulk_requests == []


async def test_sink_versions_index_and_delete_operations():
    fence = new_fence(write_epoch=5)
    sink = new_sink(FakeElasticsearch(), Mock(), fence=fence)

    index, doc = sink._bulk_op({"_id": "a", "_index": INDEX, "doc": {}}, OP_INDEX)
    (delete,) = sink._bulk_op({"_id": "a", "_index": INDEX}, OP_DELETE)
    update, _ = sink._bulk_op({"_id": "a", "_index": INDEX, "doc": {}}, OP_UPDATE)
    sink._version_batch([index, doc, delete, update])

    # A retry of the first operation after the second was applied must not be older than it.
    assert index[OP_INDEX]["version"] == delete[OP_DELETE]["version"]
    for action in (index[OP_INDEX], delete[OP_DELETE]):
        assert action["version"] >> ELAPSED_BITS == 5
        assert action["version_type"] == "external_gte"
    assert "version" not in update[OP_UPDATE]


async def test_sink_fails_on_a_write_that_a_later_claim_overtook():
    client = FakeElasticsearch()
    client.versions["a"] = 9 << ELAPSED_BITS
    checkpoints = SyncCheckpoints(
        None, JobType.INCREMENTAL, "fingerprint", "destination"
    )
    sink = new_sink(
        client,
        queue_of(("a", {"title": "old"})),
        fence=new_fence(write_epoch=5),
        checkpoints=checkpoints,
    )

    with pytest.raises(StaleWriteError) as raised:
        await sink.run()

    assert raised.value.newer_write_epoch() == 9
    assert client.docs == {}


async def test_streaming_writes_with_the_write_epoch_of_its_claim(
    es, connector_index, source
):
    es.seed(previously_synced(STREAM, 1))
    stored_position(connector_index, 0)
    source.changes = [*changes(2), (1, OP_DELETE, {})]
    runner, job_index, task = start(connector_index)

    await until(lambda: offset(connector_index) == 2)

    assert {doc_id: v >> ELAPSED_BITS for doc_id, v in es.versions.items()} == {
        "t-1": 1,
        "t-2": 1,
    }
    assert job_index.source["write_epoch"] == 1
    assert job_index.source["lease_timeout"] == 60
    assert job_index.source["lease_expires_at"] > job_index.source["last_seen"]
    assert "write_epoch" not in connector_index.source
    await stop(task)


async def test_every_claim_gets_a_higher_write_epoch(es, connector_index, source):
    """The streaming job and the content syncs of a connector count on two documents and never share an epoch."""
    stored_position(connector_index, 0)
    job = streaming_job(connector_index)
    _, _, task = start(connector_index)
    await until(lambda: job.get("write_epoch") == 1)
    await stop(task)

    source.tables = {STREAM: rows(1)}
    _, job_index = await run_job(connector_index, source_klass=FakeStreamingSource)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["write_epoch"] == 2
    assert connector_index.source["write_epoch"] == 2
    assert es.versions["t-1"] >> ELAPSED_BITS == 2

    _, _, task = start(connector_index)
    await until(lambda: job["write_epoch"] == 3)
    await stop(task)

    await run_job(connector_index, source_klass=FakeStreamingSource)
    assert connector_index.source["write_epoch"] == 4


async def test_worker_that_lost_its_job_writes_nothing_more(
    es, connector_index, source
):
    """The worker hung, another one took the job over, and the first continues with changes it still holds."""
    stored_position(connector_index, 0)
    source.changes = changes(1)
    runner, job_index, task = start(connector_index)
    await until(lambda: offset(connector_index) == 1)
    requests = len(es.bulk_requests)

    changed_by_another_process(connector_index, worker_id="the worker that took over")
    writes = len(connector_index.jobs.writes)
    runner._fence._renewed = expired()
    source.changes.extend(changes(2, 3))
    await asyncio.wait_for(task, timeout=10)

    assert len(es.bulk_requests) == requests
    assert "t-2" not in es.docs
    assert connector_index.jobs.writes[writes:] == []
    assert offset(connector_index) == 1
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert job_index.source["worker_id"] == "the worker that took over"


async def test_write_in_flight_of_a_worker_that_lost_its_job_is_rejected(
    es, connector_index, source
):
    """The bulk request left before the takeover and arrives after the new worker wrote the document."""
    stored_position(connector_index, 0)
    source.changes = changes(1)
    runner, job_index, task = start(connector_index)
    await until(lambda: offset(connector_index) == 1)

    async def taken_over():
        changed_by_another_process(
            connector_index, worker_id="the worker that took over", write_epoch=3
        )
        es.docs["t-2"] = {"title": "written by the new worker"}
        es.versions["t-2"] = 3 << ELAPSED_BITS

    es.before_bulk = taken_over
    source.changes.extend(changes(2))
    await asyncio.wait_for(task, timeout=10)

    assert es.docs["t-2"] == {"title": "written by the new worker"}
    assert offset(connector_index) == 1
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert job_index.source["write_epoch"] == 3


async def test_position_is_not_saved_on_a_job_another_worker_claimed(
    es, connector_index, source
):
    """The worker still holds an acknowledged position when it finds out, and has no report or bulk request to send before it."""
    stored_position(connector_index, 0)
    source.changes = changes(1)
    runner, job_index, task = start(connector_index)
    await until(lambda: offset(connector_index) == 1)

    thawed = freeze(runner)
    source.changes.extend(changes(2))
    await until(lambda: runner._acknowledged_position() == {"offset": 2})
    changed_by_another_process(connector_index, worker_id="the worker that took over")
    thawed.set()
    await asyncio.wait_for(task, timeout=10)

    assert offset(connector_index) == 1
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert source.saved == [{"offset": 1}]


async def test_job_outruns_versions_left_by_a_lost_epoch_counter(
    es, connector_index, source
):
    """The streaming job was created again for an index that an earlier one wrote with higher epochs."""
    es.seed(previously_synced(STREAM, 1))
    es.versions["t-1"] = 40 << ELAPSED_BITS
    stored_position(connector_index, 0)
    source.changes = changes(1)

    runner, job_index, task = start(connector_index)
    await asyncio.wait_for(task, timeout=10)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "a later claim of the connector wrote it" in job_index.source["error"]
    assert offset(connector_index) == 0
    assert job_index.source["write_epoch"] == 40

    job_index.source["status"] = JobStatus.PENDING.value
    _, _, task = start(connector_index)
    await until(lambda: offset(connector_index) == 1)
    assert es.versions["t-1"] >> ELAPSED_BITS == 41
    await stop(task)


async def test_job_that_was_created_again_writes_above_what_it_wrote_before(
    es, connector_index, source
):
    """The epoch went with the deleted job document, the documents it wrote kept their versions."""
    es.seed(previously_synced(STREAM, 1))
    es.versions["t-1"] = 41 << ELAPSED_BITS
    connector_index.jobs = None
    stored_position(connector_index, 0)
    connector_index.jobs.highest_version = es.versions["t-1"]
    source.changes = changes(1)

    _, job_index, task = start(connector_index)
    await until(lambda: offset(connector_index) == 1)
    await stop(task)

    assert job_index.source["write_epoch"] == 43
    assert es.versions["t-1"] >> ELAPSED_BITS == 43
    assert "restart" not in job_index.source


async def test_full_sync_after_a_deleted_streaming_job_writes_above_its_versions(
    es, connector_index, source
):
    es.seed(previously_synced(STREAM, 1))
    es.versions["t-1"] = 41 << ELAPSED_BITS
    source.tables = {STREAM: rows(1)}
    runner, job_index = create_job(connector_index, source_klass=FakeStreamingSource)
    connector_index.jobs.highest_version = es.versions["t-1"]

    await runner.execute()

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert es.versions["t-1"] >> ELAPSED_BITS == 42


async def test_full_sync_writes_above_a_deleted_streaming_job_the_scheduler_created_again(
    es, connector_index, source
):
    """The job stood two claims above the epoch counter of the connector when its document was deleted."""
    es.seed(previously_synced(STREAM, 1))
    es.versions["t-1"] = 5 << ELAPSED_BITS
    connector_index.source["write_epoch_counter"] = 2
    connector_index.source["scheduling"] = {"streaming": {"enabled": True}}
    source.tables = {STREAM: rows(1)}
    runner, job_index = create_job(connector_index, source_klass=FakeStreamingSource)
    connector_index.jobs.highest_version = es.versions["t-1"]
    service = await schedule(connector_index)
    turn_off(connector_index)
    await schedule(connector_index, service)
    turn_on(connector_index)
    await schedule(connector_index, service)
    assert streaming_job(connector_index)["worker_id"] == "scheduler"

    await runner.execute()

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert es.versions["t-1"] >> ELAPSED_BITS == 6


async def test_full_sync_outruns_the_versions_of_a_streaming_job_that_was_deleted(
    es, connector_index, source
):
    es.seed(previously_synced(STREAM, 1))
    es.versions["t-1"] = 41 << ELAPSED_BITS
    source.tables = {STREAM: rows(1)}

    _, job_index = await run_job(connector_index, source_klass=FakeStreamingSource)
    assert job_index.source["status"] == JobStatus.ERROR.value
    assert connector_index.source["write_epoch_counter"] == 41

    _, job_index = await run_job(connector_index, source_klass=FakeStreamingSource)
    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert es.versions["t-1"] >> ELAPSED_BITS == 42


async def test_full_sync_that_the_cleanup_failed_leaves_job_and_connector_alone(
    es, connector_index, source
):
    source.tables = {STREAM: rows(*range(1, 41))}
    job = {}

    async def failed_by_the_cleanup():
        job["index"].source["status"] = JobStatus.ERROR.value
        job["runner"]._fence._renewed = expired()

    job["runner"], job["index"] = create_job(
        connector_index, source_klass=FakeStreamingSource
    )
    es.before_bulk = failed_by_the_cleanup
    await asyncio.wait_for(job["runner"].execute(), timeout=10)

    # Only the requests that were on their way when the cleanup ran arrive.
    assert len(es.bulk_requests) <= BULK_OPTIONS["max_concurrency"]
    assert job["index"].source["status"] == JobStatus.ERROR.value
    assert connector_index.source["last_sync_status"] == JobStatus.IN_PROGRESS.value


async def test_operations_that_keep_failing_for_a_while_are_not_dropped(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    es.transient_failures = {"t-2": 1000}
    source.changes = changes(1, 2)

    runner, job_index, task = start(connector_index)
    await asyncio.wait_for(task, timeout=10)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "overloaded" in job_index.source["error"]
    assert offset(connector_index) == 0


async def test_fenced_job_makes_the_index_keep_the_versions_of_deletes(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    _, _, task = start(connector_index)

    await until(lambda: es.gc_deletes == 1800)
    await stop(task)


async def test_index_setting_is_left_alone_when_asked(es, connector_index, source):
    stored_position(connector_index, 0)
    source.changes = changes(1)
    with patch.dict("tests.test_checkpointing.BULK_OPTIONS", {"fence_gc_deletes": 0}):
        _, _, task = start(connector_index)
        await until(lambda: offset(connector_index) == 1)
        await stop(task)

    assert es.gc_deletes == 60


async def test_job_runs_when_the_index_setting_can_not_be_changed(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = changes(1)
    es.ensure_gc_deletes = AsyncMock(side_effect=ConnectionError("not allowed"))

    _, _, task = start(connector_index)
    await until(lambda: offset(connector_index) == 1)
    await stop(task)

    es.ensure_gc_deletes.assert_awaited_once_with(INDEX, 1800)


@pytest.mark.parametrize("job_type", [JobType.FULL, JobType.INCREMENTAL])
async def test_stale_worker_does_not_drop_the_checkpoints_of_a_changed_index(
    es, connector_index, source, job_type
):
    stored_position(connector_index, 1)
    source.tables = {STREAM: rows(1, 2)}
    saved = copy.deepcopy(connector_index.source["sync_cursor"])
    es.replace_index(INDEX)
    lookup = es.get_index_uuids

    async def _later_claim(index):
        connector_index.source["write_epoch"] += 1
        return await lookup(index)

    es.get_index_uuids = _later_claim
    runner, _ = await run_job(
        connector_index, job_type=job_type, source_klass=FakeStreamingSource
    )

    assert runner.checkpoints.invalidated
    assert connector_index.source["sync_cursor"] == saved


async def test_stale_worker_does_not_drop_the_position_of_a_changed_index(
    es, connector_index, source
):
    stored_position(connector_index, 1, position={"offset": 3})
    es.replace_index(INDEX)
    lookup = es.get_index_uuids

    async def _later_claim(index):
        changed_by_another_process(
            connector_index,
            worker_id="another worker",
            write_epoch=streaming_job(connector_index)["write_epoch"] + 2,
        )
        return await lookup(index)

    es.get_index_uuids = _later_claim
    _, _, task = start(connector_index)
    await asyncio.wait_for(task, timeout=10)

    job = streaming_job(connector_index)
    assert job["worker_id"] == "another worker"
    assert job["status"] == JobStatus.IN_PROGRESS.value
    assert job["position"] == {"offset": 3}
    assert job["streams"][STREAM]["snapshot"] == "done"
    assert source.started_from == []
