#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from unittest.mock import AsyncMock, Mock, patch

import pytest

from connectors.services.job_execution import JobExecutionService
from connectors.services.streaming_sync_job_execution import (
    StreamingSyncJobExecutionService,
)
from tests.commons import AsyncIterator
from tests.services.test_base import CONFIG_FILE, create_service


@pytest.fixture
def service(set_env):
    service = create_service(StreamingSyncJobExecutionService, config_file=CONFIG_FILE)
    service.sync_job_index = Mock()
    return service


@pytest.mark.asyncio
async def test_runs_waiting_jobs_and_jobs_whose_worker_is_gone(service):
    waiting, stale = Mock(), Mock()
    service.sync_job_index.pending_jobs = AsyncIterator([waiting])
    service.sync_job_index.stale_streaming_jobs = AsyncIterator([stale])

    assert [job async for job in service._jobs_to_run(["1"])] == [waiting, stale]
    assert service.sync_job_index.pending_jobs.call_kwargs == [
        {"connector_ids": ["1"], "job_types": ["streaming"]}
    ]
    assert service.should_execute(Mock(), waiting)


@pytest.mark.asyncio
@pytest.mark.parametrize("content_sync_waiting", [True, False])
async def test_does_not_start_while_a_content_sync_waits(service, content_sync_waiting):
    service.sync_job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=content_sync_waiting
    )
    sync_job = Mock(connector_id="1")

    with patch.object(JobExecutionService, "_sync", AsyncMock()) as start:
        await service._sync(sync_job)

    assert start.await_count == (0 if content_sync_waiting else 1)


def polled_service(service, pending=(), stale=(), supported=("1",)):
    service.sync_job_index.pending_jobs = AsyncIterator(list(pending))
    service.sync_job_index.stale_streaming_jobs = AsyncIterator(list(stale))
    service.connector_index = Mock()
    service.connector_index.supported_connectors = AsyncIterator(
        [Mock(id=connector_id) for connector_id in supported]
    )
    return service


@pytest.mark.asyncio
async def test_poll_reads_its_connectors_and_then_their_waiting_and_stale_jobs(service):
    waiting, stale = Mock(connector_id="1"), Mock(connector_id="2")
    polled_service(service, [waiting], [stale], supported=("2", "1"))
    service.sync_job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=False
    )

    with patch.object(JobExecutionService, "_sync", AsyncMock()) as start:
        await service._poll(["mongodb"], ["1"])

    assert service.connector_index.supported_connectors.call_kwargs == [
        {"native_service_types": ["mongodb"], "connector_ids": ["1"]}
    ]
    assert service.sync_job_index.pending_jobs.call_kwargs == [
        {"connector_ids": ["1", "2"], "job_types": ["streaming"]}
    ]
    assert service.sync_job_index.stale_streaming_jobs.call_args == [(["1", "2"],)]
    assert [call.args for call in start.await_args_list] == [(waiting,), (stale,)]


@pytest.mark.asyncio
async def test_poll_without_connectors_searches_no_job(service):
    polled_service(service, supported=())

    await service._poll([], ["1"])

    assert service.sync_job_index.pending_jobs.call_count == 0
    assert service.sync_job_index.stale_streaming_jobs.call_count == 0


@pytest.mark.asyncio
async def test_poll_does_not_start_a_job_while_a_content_sync_waits(service):
    waiting = Mock(connector_id="1")
    polled_service(service, [waiting])
    service.sync_job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=True
    )

    with patch.object(JobExecutionService, "_sync", AsyncMock()) as start:
        await service._poll([], ["1"])

    service.sync_job_index.content_sync_waiting_or_running.assert_awaited_once_with("1")
    start.assert_not_awaited()
