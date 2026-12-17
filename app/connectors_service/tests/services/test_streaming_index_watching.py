#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest

from connectors.services.access_control_sync_job_execution import (
    AccessControlSyncJobExecutionService,
)
from connectors.services.content_sync_job_execution import (
    ContentSyncJobExecutionService,
)
from connectors.services.job_scheduling import JobSchedulingService
from connectors.services.streaming_sync_job_execution import (
    StreamingSyncJobExecutionService,
)
from tests.commons import AsyncIterator
from tests.es.test_index_watcher import FakeElasticsearch
from tests.services.test_index_watching import (
    EXECUTION,
    SCHEDULING,
    index_mock,
    make_service,
    polls_after,
    stop,
)


@pytest.fixture
def es():
    fake = FakeElasticsearch()
    client = Mock()
    client.client = fake
    client.close = AsyncMock()
    with (
        patch("connectors.es.index_watcher.ESClient", return_value=client),
        patch("connectors.es.index_watcher.SMALLEST_MIN_INTERVAL", 0.01),
    ):
        yield fake


@pytest.fixture
def connector_index(request):
    index = index_mock()
    sync_job_index = index_mock()
    sync_job_index.streaming_jobs = Mock(side_effect=lambda *_: AsyncIterator([]))
    # A poll reads the connectors or asks whether a job is pending first, depending on the service.
    index.polls = Mock()
    type(index.polls).call_count = property(
        lambda _: max(
            index.supported_connectors.call_count,
            sync_job_index.has_pending_jobs.call_count,
        )
    )
    with (
        patch(f"{request.param}.ConnectorIndex", return_value=index),
        patch(f"{request.param}.SyncJobIndex", return_value=sync_job_index),
    ):
        yield index


def checkpoint_stream(es, count):
    """The writes of a worker to the one streaming job document of connector 1: saved positions and heartbeats."""
    now = datetime.now(timezone.utc)
    return [
        lambda n=n: es.put_job(
            "1-streaming",
            job_type="streaming",
            status="in_progress",
            worker_id="worker",
            last_seen=(now + timedelta(seconds=n)).isoformat(),
        )
        for n in range(count)
    ]


def streaming_job(es, status, **fields):
    return lambda: es.put_job(
        "1-streaming", job_type="streaming", status=status, **fields
    )


async def polls_while(service, connector_index, writes, pace=0.02):
    """Returns how often the loop of the service ran while `writes` were made."""
    running = asyncio.ensure_future(service.run())
    before = await polls_after(connector_index)
    for write in writes:
        write()
        await asyncio.sleep(pace)
    polls = await polls_after(connector_index) - before
    await stop(service, running)
    assert service.errors[0] == 0
    return polls


@pytest.mark.parametrize(
    "service_klass, connector_index",
    [
        (ContentSyncJobExecutionService, EXECUTION),
        (AccessControlSyncJobExecutionService, EXECUTION),
        (StreamingSyncJobExecutionService, EXECUTION),
        (JobSchedulingService, SCHEDULING),
    ],
    indirect=["connector_index"],
)
@pytest.mark.asyncio
async def test_reports_of_a_running_streaming_job_wake_no_service(
    service_klass, connector_index, es, set_env
):
    service = make_service(service_klass)
    asked = len(es.requests)

    assert await polls_while(service, connector_index, checkpoint_stream(es, 10)) == 0
    assert len(es.requests) > asked


@pytest.mark.parametrize(
    "service_klass, job_type, status, fields, polls",
    [
        (StreamingSyncJobExecutionService, "streaming", "pending", {}, 1),
        (StreamingSyncJobExecutionService, "streaming", "suspended", {}, 1),
        (StreamingSyncJobExecutionService, "full", "completed", {}, 1),
        (StreamingSyncJobExecutionService, "full", "error", {}, 1),
        (StreamingSyncJobExecutionService, "full", "pending", {}, 0),
        (StreamingSyncJobExecutionService, "access_control", "completed", {}, 0),
        (
            StreamingSyncJobExecutionService,
            "streaming",
            "canceling",
            {"last_seen": "2026-01-01T00:00:00+00:00"},
            1,
        ),
        (
            StreamingSyncJobExecutionService,
            "streaming",
            "canceling",
            {"last_seen": "2999-01-01T00:00:00+00:00"},
            0,
        ),
        (ContentSyncJobExecutionService, "streaming", "suspended", {}, 1),
        (ContentSyncJobExecutionService, "streaming", "pending", {}, 0),
        (AccessControlSyncJobExecutionService, "streaming", "suspended", {}, 0),
    ],
)
@pytest.mark.parametrize("connector_index", [EXECUTION], indirect=True)
@pytest.mark.asyncio
async def test_execution_service_wakes_up_for_the_jobs_it_waits_for(
    service_klass, job_type, status, fields, polls, connector_index, es, set_env
):
    service = make_service(service_klass)

    def _write():
        es.put_job(job_type=job_type, status=status, **fields)

    assert await polls_while(service, connector_index, [_write]) == polls


@pytest.mark.parametrize("connector_index", [EXECUTION], indirect=True)
@pytest.mark.asyncio
async def test_streaming_job_that_stops_and_starts_wakes_its_service_once_per_change(
    connector_index, es, set_env
):
    """The document is the same through every status, so only its status tells the writes apart."""
    service = make_service(StreamingSyncJobExecutionService)
    running = asyncio.ensure_future(service.run())
    await polls_after(connector_index)

    async def polls_for(writes):
        before = connector_index.supported_connectors.call_count
        for write in writes:
            write()
            await asyncio.sleep(0.02)
        return await polls_after(connector_index, 0.05) - before

    assert await polls_for(checkpoint_stream(es, 3)) == 0
    assert await polls_for([streaming_job(es, "suspended")]) == 1
    assert await polls_for(checkpoint_stream(es, 3)) == 0
    assert await polls_for([streaming_job(es, "error")]) == 0
    assert await polls_for([streaming_job(es, "pending")]) == 1
    assert await polls_for(checkpoint_stream(es, 3)) == 0

    await stop(service, running)


def streaming(enabled):
    return {"scheduling": {"streaming": {"enabled": enabled}}}


@pytest.mark.parametrize("connector_index", [SCHEDULING], indirect=True)
@pytest.mark.asyncio
async def test_scheduler_wakes_up_when_streaming_is_turned_on_or_off(
    connector_index, es, set_env
):
    service = make_service(JobSchedulingService)
    running = asyncio.ensure_future(service.run())
    polls = await polls_after(connector_index)

    async def write(wakes_up, **fields):
        nonlocal polls
        es.put_connector("1", **fields)
        after = await polls_after(connector_index, 0.05)
        assert after - polls == wakes_up, fields
        polls = after

    def seen(enabled, selected=None):
        service._streaming_settings["1"] = (enabled, selected)

    await write(0)
    await write(1, **streaming(True))
    seen(True)
    # Heartbeats and sync bookkeeping of a connector that streams.
    await write(0, **streaming(True), last_seen="later")
    await write(0, **streaming(True), last_synced="later")
    await write(1, **streaming(False))
    seen(False)
    await write(0, **streaming(False), last_seen="later")
    await write(0, last_seen="even later")

    orders = {"name": "orders", "sync_mode": "streaming"}
    users = {"name": "users", "sync_mode": "full"}
    await write(1, selected_streams=[orders])
    seen(False, [("orders", "")])
    await write(0, selected_streams=[orders], last_seen="x")
    # Only the streams that are streamed matter to the streaming job.
    await write(0, selected_streams=[users, orders])
    await write(1, selected_streams=[users])
    seen(False, [])
    await write(0, selected_streams=[users | {"cursor_field": "at"}])

    await stop(service, running)


def test_scheduler_remembers_the_streaming_settings_it_acted_on(set_env):
    service = make_service(JobSchedulingService)
    on = {"id": "1", **streaming(True)}
    off = {"id": "1"}

    assert service._streaming_settings_changed(on)
    assert not service._streaming_settings_changed(off)

    service._streaming_settings["1"] = (True, None)

    assert not service._streaming_settings_changed(on)
    assert service._streaming_settings_changed(off)
