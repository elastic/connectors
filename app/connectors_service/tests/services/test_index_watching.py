#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import time
from unittest.mock import AsyncMock, Mock, patch

import pytest

from connectors.config import load_config
from connectors.es.index_watcher import IndexWatch, WakeUp
from connectors.protocol import (
    CONNECTORS_INDEX,
    JOBS_INDEX,
    JobType,
    job_execution_wake_up_query,
    scheduling_wake_up_query,
)
from connectors.services.access_control_sync_job_execution import (
    AccessControlSyncJobExecutionService,
)
from connectors.services.content_sync_job_execution import (
    ContentSyncJobExecutionService,
)
from connectors.services.job_scheduling import JobSchedulingService
from tests.commons import AsyncIterator
from tests.es.test_index_watcher import FakeElasticsearch
from tests.services.test_base import CONFIG_FILE

SERVICES = [
    pytest.param(
        JobSchedulingService,
        "connectors.services.job_scheduling",
        IndexWatch(CONNECTORS_INDEX, scheduling_wake_up_query([], ["1"])),
        id="schedule",
    ),
    pytest.param(
        ContentSyncJobExecutionService,
        "connectors.services.job_execution",
        IndexWatch(
            JOBS_INDEX,
            job_execution_wake_up_query(
                [JobType.FULL.value, JobType.INCREMENTAL.value], [], ["1"]
            ),
        ),
        id="sync_content",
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
