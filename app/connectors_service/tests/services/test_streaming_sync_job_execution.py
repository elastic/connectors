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
async def test_does_not_take_over_a_job_it_still_runs(service):
    stalled, abandoned = Mock(id="stalled"), Mock(id="abandoned")
    service.sync_job_index.pending_jobs = AsyncIterator([])
    service.sync_job_index.stale_streaming_jobs = AsyncIterator([stalled, abandoned])
    service.sync_job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=False
    )
    finished, running = Mock(done=Mock(return_value=True)), Mock()
    running.done.return_value = False

    def _start(task):
        async def _sync(self, sync_job):
            service.sync_job_pool.tasks = {task}

        return patch.object(JobExecutionService, "_sync", _sync)

    with _start(finished):
        await service._sync(abandoned)
    with _start(running):
        await service._sync(stalled)

    assert [job async for job in service._jobs_to_run(["1"])] == [abandoned]
    assert service._job_tasks == {"stalled": running}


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


@pytest.mark.asyncio
async def test_takes_jobs_over_after_the_configured_timeout(service):
    service.service_config["streaming_takeover_timeout"] = 15
    service.sync_job_index.pending_jobs = AsyncIterator([])
    service.sync_job_index.stale_streaming_jobs = AsyncIterator([])

    assert [job async for job in service._jobs_to_run(["1"])] == []

    assert service.sync_job_index.stale_streaming_jobs.call_args == [(["1"], 15)]
