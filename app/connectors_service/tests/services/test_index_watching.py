#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest

from connectors.config import load_config
from connectors.es.index_watcher import IndexWatch, WakeUp
from connectors.protocol import (
    CONNECTORS_INDEX,
    JOBS_INDEX,
    JobType,
    content_execution_wake_up_query,
    job_execution_wake_up_query,
    scheduling_wake_up_query,
    streaming_execution_wake_up_query,
    supported_connectors_query,
)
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
from tests.services.test_base import CONFIG_FILE

SERVICES = [
    pytest.param(
        JobSchedulingService,
        "connectors.services.job_scheduling",
        IndexWatch(
            CONNECTORS_INDEX,
            scheduling_wake_up_query([], ["1"]),
            candidates=supported_connectors_query([], ["1"]),
            source=("scheduling.streaming", "selected_streams"),
        ),
        id="schedule",
    ),
    pytest.param(
        ContentSyncJobExecutionService,
        "connectors.services.job_execution",
        IndexWatch(JOBS_INDEX, content_execution_wake_up_query([], ["1"])),
        id="sync_content",
    ),
    pytest.param(
        StreamingSyncJobExecutionService,
        "connectors.services.job_execution",
        IndexWatch(JOBS_INDEX, streaming_execution_wake_up_query([], ["1"], 60)),
        id="sync_streaming",
    ),
    pytest.param(
        AccessControlSyncJobExecutionService,
        "connectors.services.job_execution",
        IndexWatch(
            JOBS_INDEX,
            job_execution_wake_up_query(JobType.ACCESS_CONTROL.value, [], ["1"]),
        ),
        id="sync_access_control",
    ),
]


def index_mock():
    index = Mock()
    index.stop_waiting = Mock()
    index.close = AsyncMock()
    index.supported_connectors = Mock(side_effect=lambda **_: AsyncIterator([]))
    index.pending_jobs = Mock(side_effect=lambda **_: AsyncIterator([]))
    index.streaming_jobs = Mock(side_effect=lambda *_: AsyncIterator([]))
    return index


@pytest.fixture
def indices(request):
    module = request.param
    connector_index, sync_job_index = index_mock(), index_mock()
    with (
        patch(f"{module}.ConnectorIndex", return_value=connector_index),
        patch(f"{module}.SyncJobIndex", return_value=sync_job_index),
    ):
        yield connector_index


def make_service(service_klass, **es_config):
    config = load_config(CONFIG_FILE)
    config["elasticsearch"].update(es_config)
    service = service_klass(config)
    service.idling = 7
    return service


@pytest.mark.parametrize(
    "service_klass, indices, watch", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_service_waits_on_its_index_between_polls(
    service_klass, indices, watch, request, set_env
):
    module = request.node.callspec.params["indices"]
    service = make_service(service_klass)
    waits = []

    async def _wait(idling):
        waits.append(idling)
        if len(waits) == 2:
            service.running = False
        return WakeUp.ADVANCED

    with patch(f"{module}.IndexWatcher") as watcher_klass:
        watcher = watcher_klass.return_value
        watcher.wait = AsyncMock(side_effect=_wait)
        watcher.close = AsyncMock()

        await service.run()

    if watch.candidates is not None:
        watch = replace(watch, changed=service._streaming_settings_changed)
    watcher_klass.assert_called_once_with(
        service.es_config, service.service_config, [watch], service.logger
    )
    assert waits == [7, 7]
    assert indices.supported_connectors.call_count == 2
    watcher.close.assert_awaited_once()
    watcher.cancel.assert_called()


@pytest.mark.parametrize("use_connectors_api", [True, False])
@pytest.mark.parametrize(
    "service_klass, indices, watch", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_stopping_a_service_ends_its_held_request(
    service_klass, indices, watch, use_connectors_api, set_env
):
    es = FakeElasticsearch()
    es.create(watch.index)
    client = Mock()
    client.client = es
    client.close = AsyncMock()
    service = make_service(service_klass, feature_use_connectors_api=use_connectors_api)
    service.idling = 30
    tasks_before = asyncio.all_tasks()

    with patch("connectors.es.index_watcher.ESClient", return_value=client):
        running = asyncio.ensure_future(service.run())
        await asyncio.sleep(0.2)
        assert es.held == 1
        assert es.requests[-1]["index"] == watch.index

        started = time.monotonic()
        service.stop()
        with pytest.raises(asyncio.CancelledError):
            await running

    assert time.monotonic() - started < 0.5
    assert es.held == 0
    assert es.cancelled == 1
    client.close.assert_awaited_once()
    assert asyncio.all_tasks() - tasks_before == set()


@pytest.mark.parametrize(
    "service_klass, indices, watch", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_service_wakes_up_when_its_index_changes(
    service_klass, indices, watch, set_env
):
    es = FakeElasticsearch()
    es.create(watch.index)
    client = Mock()
    client.client = es
    client.close = AsyncMock()
    service = make_service(service_klass)
    service.idling = 30

    with (
        patch("connectors.es.index_watcher.ESClient", return_value=client),
        patch("connectors.es.index_watcher.VISIBILITY_DELAYS", (0,)),
    ):
        running = asyncio.ensure_future(service.run())
        await asyncio.sleep(0.1)
        assert indices.supported_connectors.call_count == 1

        es.write(watch.index, relevant=True)
        await asyncio.sleep(0.1)
        assert indices.supported_connectors.call_count == 2

        service.stop()
        with pytest.raises(asyncio.CancelledError):
            await running


@pytest.mark.parametrize(
    "service_klass, indices, watch", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_service_with_long_polling_off_sleeps(
    service_klass, indices, watch, set_env
):
    service = make_service(service_klass)
    service.service_config["long_poll"] = False
    service.idling = 0.1

    with patch("connectors.es.index_watcher.ESClient") as client_klass:
        running = asyncio.ensure_future(service.run())
        await asyncio.sleep(0.25)
        service.stop()
        with pytest.raises(asyncio.CancelledError):
            await running

    client_klass.assert_not_called()
    assert indices.supported_connectors.call_count == 3


def fake_client(es):
    client = Mock()
    client.client = es
    client.close = AsyncMock()
    return client


async def polls_while(service, indices, es, writes, pace=0.02):
    """Runs the service against the fake Elasticsearch and returns how often its loop ran while `writes` were made."""
    with (
        patch("connectors.es.index_watcher.ESClient", return_value=fake_client(es)),
        patch("connectors.es.index_watcher.VISIBILITY_DELAYS", (0,)),
    ):
        running = asyncio.ensure_future(service.run())
        await asyncio.sleep(0.1)
        before = indices.supported_connectors.call_count
        for index, source in writes:
            es.write(index, source=source)
            await asyncio.sleep(pace)
        await asyncio.sleep(0.1)
        polls = indices.supported_connectors.call_count - before

        service.stop()
        with pytest.raises(asyncio.CancelledError):
            await running
    return polls


def job(job_type, status, job_id=None, **fields):
    return (
        JOBS_INDEX,
        {
            "_id": job_id or f"1-{job_type}",
            "job_type": job_type,
            "status": status,
            "connector": {"id": "1", "service_type": "mongodb"},
            **fields,
        },
    )


def checkpoint_stream(count):
    """The writes of a worker to the one streaming job document of connector 1: saved positions and heartbeats."""
    now = datetime.now(timezone.utc)
    return [
        job(
            "streaming",
            "in_progress",
            job_id="1-streaming",
            worker_id="worker",
            write_epoch=3,
            position={"lsn": n} if n % 2 else {"lsn": n - 1},
            checkpointed_at=(now + timedelta(seconds=n)).isoformat(),
            last_seen=(now + timedelta(seconds=n)).isoformat(),
            lease_expires_at=(now + timedelta(seconds=n + 60)).isoformat(),
            indexed_document_count=n * 10,
        )
        for n in range(count)
    ]


EXECUTION_SERVICES = [
    pytest.param(klass, "connectors.services.job_execution", id=klass.name)
    for klass in (
        ContentSyncJobExecutionService,
        AccessControlSyncJobExecutionService,
        StreamingSyncJobExecutionService,
    )
]


@pytest.mark.parametrize(
    "service_klass, indices", EXECUTION_SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_reports_of_a_running_streaming_job_wake_no_execution_service(
    service_klass, indices, set_env
):
    es = FakeElasticsearch()
    es.create(JOBS_INDEX)
    service = make_service(service_klass)
    service.idling = 30
    service.service_config["long_poll_min_interval"] = 0.01

    assert await polls_while(service, indices, es, checkpoint_stream(20)) == 0
    assert len(es.searches) > 0


@pytest.mark.parametrize(
    "service_klass, write, polls",
    [
        (StreamingSyncJobExecutionService, job("streaming", "pending"), 1),
        (StreamingSyncJobExecutionService, job("streaming", "suspended"), 1),
        (
            StreamingSyncJobExecutionService,
            job("streaming", "canceling", last_seen="2026-01-01T00:00:00+00:00"),
            1,
        ),
        (
            StreamingSyncJobExecutionService,
            job("streaming", "canceling", last_seen="2999-01-01T00:00:00+00:00"),
            0,
        ),
        (StreamingSyncJobExecutionService, job("full", "completed"), 1),
        (StreamingSyncJobExecutionService, job("full", "error"), 1),
        (StreamingSyncJobExecutionService, job("full", "pending"), 0),
        (StreamingSyncJobExecutionService, job("access_control", "completed"), 0),
        (ContentSyncJobExecutionService, job("streaming", "suspended"), 1),
        (ContentSyncJobExecutionService, job("streaming", "pending"), 0),
        (AccessControlSyncJobExecutionService, job("streaming", "suspended"), 0),
    ],
)
@pytest.mark.parametrize(
    "indices", ["connectors.services.job_execution"], indirect=True
)
@pytest.mark.asyncio
async def test_execution_service_wakes_up_for_the_jobs_it_waits_for(
    service_klass, write, polls, indices, set_env
):
    es = FakeElasticsearch()
    es.create(JOBS_INDEX)
    service = make_service(service_klass)
    service.idling = 30

    assert await polls_while(service, indices, es, [write]) == polls


@pytest.mark.parametrize(
    "indices", ["connectors.services.job_scheduling"], indirect=True
)
@pytest.mark.asyncio
async def test_checkpoints_of_the_streaming_job_do_not_wake_the_scheduler(
    indices, set_env
):
    es = FakeElasticsearch()
    es.create(CONNECTORS_INDEX)
    es.create(JOBS_INDEX)
    service = make_service(JobSchedulingService)
    service.idling = 30
    service.service_config["long_poll_min_interval"] = 0.01

    assert await polls_while(service, indices, es, checkpoint_stream(20)) == 0


@pytest.mark.parametrize(
    "indices", ["connectors.services.job_execution"], indirect=True
)
@pytest.mark.asyncio
async def test_streaming_job_that_stops_and_starts_wakes_its_services_once_per_change(
    indices, set_env
):
    """The document is the same through every status, so only its status tells the writes apart."""
    es = FakeElasticsearch()
    es.create(JOBS_INDEX)
    service = make_service(StreamingSyncJobExecutionService)
    service.idling = 30
    service.service_config["long_poll_min_interval"] = 0.01
    with (
        patch("connectors.es.index_watcher.ESClient", return_value=fake_client(es)),
        patch("connectors.es.index_watcher.VISIBILITY_DELAYS", (0,)),
    ):
        running = asyncio.ensure_future(service.run())
        await asyncio.sleep(0.1)

        async def polls_for(writes):
            before = indices.supported_connectors.call_count
            for index, source in writes:
                es.write(index, source=source)
                await asyncio.sleep(0.02)
            await asyncio.sleep(0.1)
            return indices.supported_connectors.call_count - before

        assert await polls_for(checkpoint_stream(5)) == 0
        assert await polls_for([job("streaming", "suspended", "1-streaming")]) == 1
        assert await polls_for(checkpoint_stream(5)) == 0
        assert await polls_for([job("streaming", "error", "1-streaming")]) == 0
        assert await polls_for([job("streaming", "pending", "1-streaming")]) == 1
        assert await polls_for(checkpoint_stream(5)) == 0

        service.stop()
        with pytest.raises(asyncio.CancelledError):
            await running


def connector_document(**fields):
    return (
        CONNECTORS_INDEX,
        {"_id": "1", "service_type": "mongodb", "status": "connected", **fields},
    )


def streaming(enabled):
    return {"scheduling": {"streaming": {"enabled": enabled}}}


@pytest.mark.parametrize(
    "indices", ["connectors.services.job_scheduling"], indirect=True
)
@pytest.mark.asyncio
async def test_scheduler_wakes_up_when_streaming_is_turned_on_or_off(indices, set_env):
    es = FakeElasticsearch()
    es.create(CONNECTORS_INDEX)
    service = make_service(JobSchedulingService)
    service.idling = 30
    service.service_config["long_poll_min_interval"] = 0.01

    def seen(enabled, selected=None):
        service._streaming_settings["1"] = (enabled, selected)

    assert await polls_while(service, indices, es, [connector_document()]) == 0

    service = make_service(JobSchedulingService)
    service.idling = 30
    service.service_config["long_poll_min_interval"] = 0.01
    with (
        patch("connectors.es.index_watcher.ESClient", return_value=fake_client(es)),
        patch("connectors.es.index_watcher.VISIBILITY_DELAYS", (0,)),
    ):
        running = asyncio.ensure_future(service.run())
        await asyncio.sleep(0.1)
        polls = indices.supported_connectors.call_count

        async def write(document, wakes_up):
            nonlocal polls
            es.write(*document[:1], source=document[1])
            await asyncio.sleep(0.1)
            assert indices.supported_connectors.call_count - polls == wakes_up
            polls = indices.supported_connectors.call_count

        await write(connector_document(**streaming(True)), 1)
        seen(True)
        # Heartbeats and sync bookkeeping of a connector that streams.
        await write(connector_document(**streaming(True), last_seen="later"), 0)
        await write(connector_document(**streaming(True), last_synced="later"), 0)
        await write(connector_document(**streaming(False)), 1)
        seen(False)
        await write(connector_document(**streaming(False), last_seen="later"), 0)
        await write(connector_document(last_seen="even later"), 0)

        orders = {"name": "orders", "sync_mode": "streaming"}
        users = {"name": "users", "sync_mode": "full"}
        await write(connector_document(selected_streams=[orders]), 1)
        seen(False, [("orders", "")])
        await write(connector_document(selected_streams=[orders], last_seen="x"), 0)
        # Only the streams that are streamed matter to the streaming job.
        await write(connector_document(selected_streams=[users, orders]), 0)
        await write(connector_document(selected_streams=[users]), 1)
        seen(False, [])
        await write(
            connector_document(selected_streams=[users | {"cursor_field": "at"}]), 0
        )

        service.stop()
        with pytest.raises(asyncio.CancelledError):
            await running


def test_scheduler_remembers_the_streaming_settings_it_acted_on(set_env):
    service = make_service(JobSchedulingService)
    on = {"_id": "1", "_source": streaming(True)}
    off = {"_id": "1", "_source": {}}

    assert service._streaming_settings_changed(on)
    assert not service._streaming_settings_changed(off)

    service._streaming_settings["1"] = (True, None)

    assert not service._streaming_settings_changed(on)
    assert service._streaming_settings_changed(off)
