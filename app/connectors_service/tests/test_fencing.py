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
from connectors_sdk.source import Checkpoint, StreamPosition
from elastic_transport import ConnectionError as TransportConnectionError

from connectors.checkpoints import SyncCheckpoints
from connectors.es.sink import (
    END_DOCS,
    OP_DELETE,
    OP_INDEX,
    OP_UPDATE,
    Sink,
    is_destination_error,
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
from connectors.protocol.connectors import ProtocolError
from connectors.rejections import (
    DOCUMENT_TOO_LARGE,
    MAX_RECORDED,
    RejectedDocuments,
)
from connectors.streaming_state import parse_time
from connectors.sync_job_runner import SYNC_HEALTH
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
    ids,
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
        ("source_time", None),
        ("caught_up", False),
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


async def test_sink_records_a_document_that_is_too_large():
    rejected = RejectedDocuments(Mock())
    sink = new_sink(
        FakeElasticsearch(),
        queue_of(("big", {"body": "x" * 2_000_000, "_sync_stream": "t"})),
        max_text_document_size=1,
        checkpoints=SyncCheckpoints(
            None, JobType.INCREMENTAL, "fingerprint", "destination"
        ),
        rejected=rejected,
    )

    await sink.run()

    (record,) = rejected.to_doc()["rejected_documents"]
    assert (record["id"], record["stream"], record["type"]) == (
        "big",
        "t",
        DOCUMENT_TOO_LARGE,
    )


async def test_rejected_version_of_an_id_that_repeats_in_a_request_is_the_recorded_one():
    rejected = Mock()
    sink = new_sink(FakeElasticsearch(), Mock(), checkpoints=Mock(), rejected=rejected)
    accepted = {"n": 1, "_sync_stream": "t"}
    refused = {"n": "text", "_sync_stream": "t"}
    operations = [
        {OP_INDEX: {"_index": INDEX, "_id": "a"}},
        accepted,
        {OP_DELETE: {"_index": INDEX, "_id": "a"}},
        {OP_INDEX: {"_index": INDEX, "_id": "a"}},
        refused,
    ]
    error = {"type": "document_parsing_exception", "reason": "failed to parse [n]"}
    response = {
        "items": [
            {OP_INDEX: {"_id": "a", "result": "created", "status": 201}},
            {OP_DELETE: {"_id": "a", "result": "deleted", "status": 200}},
            {OP_INDEX: {"_id": "a", "status": 400, "error": error}},
        ]
    }

    await sink._process_bulk_response(response, {"a": OP_INDEX}, operations=operations)

    rejected.add.assert_called_once()
    assert rejected.add.call_args.kwargs["document"] == refused


def test_rejected_documents_keep_the_last_ones_and_count_all():
    rejected = RejectedDocuments(Mock())
    for number in range(MAX_RECORDED + 20):
        rejected.add(
            str(number),
            OP_INDEX,
            "t",
            {
                "type": "document_parsing_exception",
                "reason": "failed to parse",
                "caused_by": {"reason": "x" * 1000},
            },
            400,
        )

    doc = rejected.to_doc()
    assert doc["rejected_document_count"] == MAX_RECORDED + 20
    assert [r["id"] for r in doc["rejected_documents"]] == [
        str(number) for number in range(20, MAX_RECORDED + 20)
    ]
    assert doc["rejected_documents"][0]["reason"].startswith("failed to parse: xxx")
    assert len(doc["rejected_documents"][0]["reason"]) == 500
    assert rejected.recent_count() == MAX_RECORDED + 20


def test_rejected_documents_continue_the_record_of_a_resumed_job():
    rejected = RejectedDocuments(
        Mock(),
        stored={"rejected_document_count": 7, "rejected_documents": [{"id": "old"}]},
    )
    rejected.add("new", OP_INDEX, "t", {"type": "x", "reason": "y"}, 400)

    doc = rejected.to_doc()
    assert doc["rejected_document_count"] == 8
    assert [r["id"] for r in doc["rejected_documents"]] == ["old", "new"]


def test_rejected_documents_log_a_burst_once():
    logger = Mock()
    rejected = RejectedDocuments(logger)
    with patch("connectors.rejections.time.monotonic", return_value=120):
        for number in range(50):
            rejected.add(str(number), OP_INDEX, "t", {"type": "x", "reason": "y"})
    assert logger.warning.call_count == 10

    with patch("connectors.rejections.time.monotonic", return_value=180):
        rejected.add("later", OP_INDEX, "t", {"type": "x", "reason": "y"})
    assert logger.warning.call_count == 12
    assert "Skipped 40 more" in logger.warning.call_args_list[10].args[0]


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


async def test_streaming_skips_and_records_rejected_documents(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    es.rejected = ids(STREAM, 2)
    source.changes = changes(1, 2, 3)
    runner, job_index, task = start(connector_index)

    await until(lambda: offset(connector_index) == 3)
    await until(lambda: job_index.source.get("rejected_document_count") == 1)

    assert set(es.docs) == ids(STREAM, 1, 3)
    (record,) = job_index.source["rejected_documents"]
    assert record == {
        "id": "t-2",
        "operation": OP_INDEX,
        "stream": STREAM,
        "status": 400,
        "type": "document_parsing_exception",
        "reason": "no",
        "at": record["at"],
    }
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    await until(
        lambda: job_index.source[SYNC_HEALTH]["issues"] == ["rejected_documents"]
    )
    assert job_index.source[SYNC_HEALTH]["status"] == "degraded"
    await stop(task)
    assert job_index.source["rejected_document_count"] == 1
    assert job_index.source[SYNC_HEALTH]["status"] == "stopped"


@pytest.mark.parametrize("status", [409, 413, 429, 500, 507])
async def test_streaming_records_only_status_400_as_a_rejected_document(
    es, connector_index, source, status
):
    stored_position(connector_index, 0)
    es.rejected = ids(STREAM, 2)
    es.rejected_status = status
    source.changes = changes(1, 2, 3)

    runner, job_index, task = start(connector_index)
    await asyncio.wait_for(task, timeout=10)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert job_index.source["rejected_document_count"] == 0
    assert offset(connector_index) < 2
    assert "t-2" not in es.docs


async def test_position_waits_for_the_record_of_a_rejected_document(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    es.rejected = ids(STREAM, 2)
    source.changes = changes(1, 2, 3)
    report = FakeIndex.update_by_script

    async def failing_report(self, doc_id, script, **kwargs):
        if "rejected_documents" in (script["params"].get("doc") or {}):
            msg = "can't store the record"
            raise ProtocolError(msg)
        return await report(self, doc_id, script, **kwargs)

    with patch.object(FakeIndex, "update_by_script", failing_report):
        runner, job_index, task = start(connector_index)
        await until(lambda: runner._rejected is not None and runner._rejected.count)
        for _ in range(50):
            await real_sleep(0)
        saved_without_the_record = offset(connector_index)

    try:
        await until(lambda: offset(connector_index) == 3)
    finally:
        await stop(task)
    assert saved_without_the_record == 0
    assert job_index.source["rejected_document_count"] == 1


async def test_burst_of_rejected_documents_does_not_stop_a_streaming_sync(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    es.rejected = ids(STREAM, *range(1, 40))
    source.changes = changes(*range(1, 41))
    runner, job_index, task = start(connector_index)

    await until(lambda: offset(connector_index) == 40)
    await until(lambda: job_index.source.get("rejected_document_count") == 39)

    assert set(es.docs) == ids(STREAM, 40)
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value
    assert len(job_index.source["rejected_documents"]) == 39
    await stop(task)


async def test_streaming_sync_fails_when_most_documents_are_rejected(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    es.rejected = ids(STREAM, *range(1, 31))
    source.changes = changes(*range(1, 31))

    with patch.dict(
        "tests.test_checkpointing.BULK_OPTIONS",
        {"error_monitor": {"max_total_errors": 10, "max_error_rate": 0.5}},
    ):
        runner, job_index, task = start(connector_index)
        await asyncio.wait_for(task, timeout=10)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "Elasticsearch rejected" in job_index.source["error"]
    assert job_index.source["rejected_document_count"] >= 10


async def test_full_sync_skips_and_records_rejected_documents(
    es, connector_index, source
):
    """A run of rejected documents used to fail every attempt of the full sync at the same rows."""
    source.tables = {STREAM: rows(*range(1, 21))}
    es.seed(previously_synced(STREAM, 1, 99))
    es.rejected = ids(STREAM, *range(1, 16))

    _, job_index = await run_job(connector_index, source_klass=FakeStreamingSource)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["rejected_document_count"] == 15
    assert {r["id"] for r in job_index.source["rejected_documents"]} == ids(
        STREAM, *range(1, 16)
    )
    assert job_index.source[SYNC_HEALTH]["rejected_document_count"] == 15
    # The previous copy of a rejected document stays, a document that is gone from the source does not.
    assert set(es.docs) == ids(STREAM, 1, *range(16, 21))


async def test_index_that_cannot_be_written_fails_the_sync_where_it_is(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    es.item_error = {
        "status": 403,
        "error": {"type": "cluster_block_exception", "reason": "index read-only"},
    }
    source.changes = changes(1, 2)

    runner, job_index, task = start(connector_index)
    await asyncio.wait_for(task, timeout=10)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "can't be written" in job_index.source["error"]
    assert offset(connector_index) == 0
    assert job_index.source["rejected_document_count"] == 0


DESTINATION_ERRORS = [
    {
        "status": 400,
        "error": {
            "type": "illegal_argument_exception",
            "reason": "pipeline with id [search-default-ingestion] does not exist",
        },
    },
    {"status": 400, "error": {"type": "index_closed_exception", "reason": "closed"}},
    {
        "status": 403,
        "error": {"type": "security_exception", "reason": "action is unauthorized"},
    },
    {
        "status": 404,
        "error": {"type": "index_not_found_exception", "reason": "no such index"},
    },
]


@pytest.mark.parametrize("item_error", DESTINATION_ERRORS)
async def test_streaming_fails_when_the_destination_refuses_every_document(
    es, connector_index, source, item_error
):
    stored_position(connector_index, 0)
    es.item_error = item_error
    source.changes = changes(1, 2)

    runner, job_index, task = start(connector_index)
    await asyncio.wait_for(task, timeout=10)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "can't be written" in job_index.source["error"]
    assert item_error["error"]["reason"] in job_index.source["error"]
    assert offset(connector_index) == 0
    assert job_index.source["rejected_document_count"] == 0


@pytest.mark.parametrize("item_error", DESTINATION_ERRORS)
async def test_full_sync_fails_when_the_destination_refuses_every_document(
    es, connector_index, source, item_error
):
    source.tables = {STREAM: rows(1, 2, 3)}
    es.seed(previously_synced(STREAM, 1, 9))
    es.item_error = item_error

    _, job_index = await run_job(connector_index, source_klass=FakeStreamingSource)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "can't be written" in job_index.source["error"]
    assert item_error["error"]["reason"] in job_index.source["error"]
    assert job_index.source["rejected_document_count"] == 0
    assert set(es.docs) == ids(STREAM, 1, 9)
    assert not [
        action
        for request in es.bulk_requests
        for action in request
        if action[0] == OP_DELETE
    ]
    assert STREAM not in {
        stream["stream"]
        for stream in (connector_index.source["sync_cursor"] or {})
        .get("checkpoint", {})
        .get("streams", [])
        if stream["complete"]
    }
    assert connector_index.source.get("last_sync_status") != "completed"


@pytest.mark.parametrize(
    "status, error, expected",
    [
        (
            400,
            {"type": "document_parsing_exception", "reason": "failed to parse"},
            False,
        ),
        (400, {"type": "mapper_parsing_exception", "reason": "failed to parse"}, False),
        (
            400,
            {"type": "illegal_argument_exception", "reason": "unable to convert [x]"},
            False,
        ),
        (
            400,
            {"type": "illegal_argument_exception", "reason": "immense term"},
            False,
        ),
        (
            400,
            {
                "type": "illegal_argument_exception",
                "reason": "pipeline with id [mine] does not exist",
            },
            True,
        ),
        (400, {"type": "index_closed_exception", "reason": "closed"}, True),
        (400, {"type": "security_exception", "reason": "no"}, True),
        (403, {"type": "cluster_block_exception", "reason": "blocked"}, True),
        (404, {"type": "index_not_found_exception", "reason": "no such index"}, True),
        (401, None, True),
        (400, "not a dictionary", False),
        (None, {"type": "document_too_large", "reason": "big"}, False),
    ],
)
def test_failures_of_the_destination_are_told_from_those_of_a_document(
    status, error, expected
):
    assert is_destination_error(status, error) is expected


async def test_full_sync_that_wrote_nothing_deletes_nothing(
    es, connector_index, source
):
    source.tables = {STREAM: rows(1, 2, 3)}
    es.seed(previously_synced(STREAM, 1, 8, 9))
    es.rejected = ids(STREAM, 1, 2, 3)

    _, job_index = await run_job(connector_index, source_klass=FakeStreamingSource)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["rejected_document_count"] == 3
    assert job_index.source["indexed_document_count"] == 0
    assert job_index.source["deleted_document_count"] == 0
    assert set(es.docs) == ids(STREAM, 1, 8, 9)
    assert es.docs[f"{STREAM}-1"]["title"] == "old"


async def test_full_sync_of_an_emptied_source_still_deletes(
    es, connector_index, source
):
    source.tables = {STREAM: {}}
    es.seed(previously_synced(STREAM, 1, 2))

    _, job_index = await run_job(connector_index, source_klass=FakeStreamingSource)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert es.docs == {}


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


async def test_streaming_publishes_its_lag(es, connector_index, source):
    stored_position(connector_index, 0)
    source.changes = changes(1)
    source.source_time = time.time() - 5
    runner, job_index, task = start(connector_index)

    await until(lambda: job_index.source.get(SYNC_HEALTH, {}).get("lag_seconds"))

    health = job_index.source[SYNC_HEALTH]
    assert 5 <= health["lag_seconds"] < 10
    assert health["status"] == "healthy"
    assert health["issues"] == []
    assert health["job_id"] == "1-streaming"
    assert health["write_epoch"] == 1
    assert health["last_checkpoint_age_seconds"] < 5
    assert health["source_time"] is not None
    assert health["last_checkpoint_at"] is not None
    await stop(task)
    assert job_index.source[SYNC_HEALTH]["status"] == "stopped"
    assert job_index.source[SYNC_HEALTH]["job_status"] == "suspended"
    assert SYNC_HEALTH not in connector_index.source


async def test_stream_that_read_everything_reports_no_lag(es, connector_index, source):
    stored_position(connector_index, 0)
    source.changes = changes(1)
    source.source_time = time.time() - 5
    source.caught_up = True
    runner, job_index, task = start(connector_index)

    await until(lambda: job_index.source.get(SYNC_HEALTH, {}).get("caught_up"))

    health = job_index.source[SYNC_HEALTH]
    assert health["lag_seconds"] == 0
    assert health["issues"] == []
    # When the source last heard from its backend stays visible.
    contact = parse_time(health["source_time"]).timestamp()
    assert time.time() - 10 < contact <= time.time() - 5
    await stop(task)


async def test_stream_with_changes_after_its_last_position_reports_its_lag(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    reading = asyncio.Event()

    async def _changes_after_an_idle_position(self, filtering=None):
        yield StreamPosition({"offset": 0}, source_time=time.time() - 5, caught_up=True)
        await reading.wait()
        yield self._doc(STREAM, 1, {"title": "not acknowledged"}), None, OP_INDEX
        while True:
            await real_sleep(0)

    with patch.object(
        FakeStreamingSource, "get_docs_streaming", _changes_after_an_idle_position
    ):
        runner, job_index, task = start(connector_index)
        await until(lambda: job_index.source.get(SYNC_HEALTH, {}).get("caught_up"))
        reading.set()
        await until(lambda: job_index.source[SYNC_HEALTH]["caught_up"] is False)

        assert 5 <= job_index.source[SYNC_HEALTH]["lag_seconds"] < 10
        await stop(task)


async def test_stream_that_read_everything_lags_once_its_source_was_silent_too_long(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.source_time = time.time() - 1000
    source.caught_up = True
    runner, job_index, task = start(connector_index)

    await until(lambda: job_index.source.get(SYNC_HEALTH, {}).get("issues"))

    health = job_index.source[SYNC_HEALTH]
    assert health["issues"] == ["lagging"]
    assert health["lag_seconds"] >= 1000
    assert health["caught_up"] is False
    await stop(task)


def test_position_is_the_same_whether_or_not_the_source_read_everything():
    assert StreamPosition({"lsn": 1}, caught_up=True) == StreamPosition({"lsn": 1})
    assert Checkpoint("t", {"p": 1}, caught_up=True) == Checkpoint("t", {"p": 1})
    assert StreamPosition({"lsn": 1}).caught_up is False


async def test_streaming_that_is_behind_is_degraded_and_warns_once(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = changes(1)
    source.source_time = time.time() - 1000
    runner, job_index, task = start(connector_index)
    runner.sync_job.log_warning = Mock()

    await until(lambda: job_index.source.get(SYNC_HEALTH, {}).get("issues"))
    for _ in range(100):
        await real_sleep(0)

    assert job_index.source[SYNC_HEALTH]["issues"] == ["lagging"]
    assert job_index.source[SYNC_HEALTH]["status"] == "degraded"
    warnings = [
        call.args[0]
        for call in runner.sync_job.log_warning.call_args_list
        if "is behind" in call.args[0]
    ]
    assert len(warnings) == 1
    assert "lagging" in warnings[0]
    await stop(task)


async def test_lag_is_unknown_when_the_source_does_not_report_it(
    es, connector_index, source
):
    stored_position(connector_index, 0)
    source.changes = changes(1)
    runner, job_index, task = start(connector_index)

    await until(lambda: SYNC_HEALTH in job_index.source)

    assert job_index.source[SYNC_HEALTH]["lag_seconds"] is None
    assert job_index.source[SYNC_HEALTH]["status"] == "healthy"
    await stop(task)


def test_checkpoints_report_the_stream_that_is_furthest_behind():
    checkpoints = SyncCheckpoints(None, JobType.STREAMING, "fingerprint", "destination")
    assert checkpoints.applied_source_time() is None

    checkpoints.acknowledge(Checkpoint("a", {"p": 1}, True, source_time=100.0), 1)
    checkpoints.acknowledge(Checkpoint("b", {"p": 1}, True, source_time=90), 2)
    checkpoints.acknowledge(Checkpoint("c", {"p": 1}, True), 3)
    assert checkpoints.applied_source_time() == 90

    # A checkpoint without a time keeps the last one, a stream that lost its position has none.
    checkpoints.acknowledge(Checkpoint("b", {"p": 2}, True), 4)
    assert checkpoints.applied_source_time() == 90
    checkpoints.acknowledge(Checkpoint("b", None), 5)
    assert checkpoints.applied_source_time() == 100
    assert checkpoints.cursor()["checkpoint"]["streams"][0] == {
        "stream": "a",
        "state": {"p": 1},
        "complete": True,
    }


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
