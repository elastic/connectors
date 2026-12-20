#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
from unittest.mock import AsyncMock, Mock, patch

import pytest

from connectors.config import streaming_takeover_timeout
from connectors.protocol import JobStatus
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


def job(status, job_id="1-streaming", lease_expired=True):
    return Mock(
        id=job_id,
        status=JobStatus(status),
        lease_expired=Mock(return_value=lease_expired),
    )


@pytest.mark.asyncio
async def test_runs_waiting_jobs_and_jobs_whose_lease_ran_out(service):
    jobs = {
        "pending": job("pending"),
        "suspended": job("suspended"),
        "abandoned": job("in_progress"),
        "canceling without a worker": job("canceling"),
        "running": job("in_progress", lease_expired=False),
        "failed": job("error"),
        "stopped": job("canceled"),
    }
    service.sync_job_index.streaming_jobs = AsyncIterator(list(jobs.values()))

    found = [found async for found in service._jobs_to_run(["1", "2"])]

    assert found == [
        jobs[name]
        for name in ("pending", "suspended", "abandoned", "canceling without a worker")
    ]
    assert service.sync_job_index.streaming_jobs.call_args == [(["1", "2"],)]


@pytest.mark.asyncio
async def test_does_not_take_over_a_job_it_still_runs(service):
    stalled, abandoned = job("in_progress", "stalled"), job("in_progress", "abandoned")
    service.sync_job_index.streaming_jobs = AsyncIterator([stalled, abandoned])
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
async def test_ends_a_canceled_job_without_a_worker_while_a_content_sync_waits(
    service,
):
    service.sync_job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=True
    )

    with patch.object(JobExecutionService, "_sync", AsyncMock()) as start:
        await service._sync(job("canceling"))

    start.assert_awaited_once()


def connector(enabled=True, selected=None):
    connector = Mock(selected_streams=selected, catalog=None)
    connector.streaming_sync_scheduling = {"enabled": enabled}
    return connector


@pytest.mark.parametrize(
    "status, enabled, selected, startable, executed",
    [
        ("pending", True, None, True, True),
        ("suspended", True, None, True, True),
        # Nothing to read before a full sync took a snapshot.
        ("pending", True, None, False, False),
        # The scheduler ends a job whose streaming is off.
        ("suspended", False, None, True, False),
        ("pending", True, [{"name": "t", "sync_mode": "full"}], True, False),
        ("pending", True, [], True, False),
        # A job that is being canceled has no worker, so one is started to end it.
        ("canceling", False, None, False, True),
    ],
)
def test_executes_a_job_that_is_wanted_and_has_something_to_read(
    service, status, enabled, selected, startable, executed
):
    service.source_list = {"fake": "tests.fake_sources:FakeSource"}
    sync_job = Mock(status=JobStatus(status), service_type="fake")
    refresh = Mock(startable=Mock(return_value=startable))

    with patch(
        "connectors.services.streaming_sync_job_execution.plan_refresh",
        return_value=refresh,
    ):
        assert (
            service.should_execute(connector(enabled, selected), sync_job) == executed
        )


def polled_service(service, jobs=(), supported=("1",)):
    service.sync_job_index.streaming_jobs = AsyncIterator(list(jobs))
    service.sync_job_index.pending_jobs = AsyncIterator([])
    service.connector_index = Mock()
    service.connector_index.supported_connectors = AsyncIterator(
        [Mock(id=connector_id) for connector_id in supported]
    )
    return service


@pytest.mark.asyncio
async def test_poll_reads_its_connectors_and_then_their_streaming_jobs_by_id(service):
    waiting = job("pending")
    waiting.connector_id = "1"
    polled_service(service, [waiting], supported=("2", "1"))
    service.sync_job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=False
    )

    with patch.object(JobExecutionService, "_sync", AsyncMock()) as start:
        await service._poll(["mongodb"], ["1"])

    assert service.connector_index.supported_connectors.call_kwargs == [
        {"native_service_types": ["mongodb"], "connector_ids": ["1"]}
    ]
    assert service.sync_job_index.streaming_jobs.call_args == [(["1", "2"],)]
    assert service.sync_job_index.pending_jobs.call_count == 0
    start.assert_awaited_once_with(waiting)
    assert {"1", "2"} <= service._supported_connector_ids


@pytest.mark.asyncio
async def test_poll_without_connectors_reads_no_job(service):
    polled_service(service, supported=())

    await service._poll([], ["1"])

    assert service.sync_job_index.streaming_jobs.call_count == 0


@pytest.mark.asyncio
async def test_poll_does_not_start_a_job_while_a_content_sync_waits(service):
    waiting = job("pending")
    waiting.connector_id = "1"
    polled_service(service, [waiting])
    service.sync_job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=True
    )

    with patch.object(JobExecutionService, "_sync", AsyncMock()) as start:
        await service._poll([], ["1"])

    service.sync_job_index.content_sync_waiting_or_running.assert_awaited_once_with("1")
    start.assert_not_awaited()


class Clock:
    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now


async def poll_every_second(service, clock, seconds, claims):
    """Offers the job to the service once a second. Returns the seconds at which it tried to claim it."""
    sync_job = job("pending")
    sync_job.service_type = "fake"
    attempts = []

    class Runner:
        def __init__(self, **_):
            self.streaming_claim = None

        async def execute(self):
            attempts.append(int(clock.now - start))
            self.streaming_claim = claims.pop(0)

    start = clock.now
    with (
        patch("connectors.services.job_execution.SyncJobRunner", Runner),
        patch(
            "connectors.services.job_execution.requires_platinum_license",
            return_value=False,
        ),
        patch.object(service, "should_execute", return_value=True),
    ):
        for _ in range(seconds):
            await service._sync(sync_job)
            await asyncio.gather(*service.sync_job_pool.tasks)
            await asyncio.sleep(0)
            clock.now += 1
    return attempts


@pytest.fixture
def clock(service):
    service.source_list = {"fake": "tests.fake_sources:FakeSource"}
    service.connector_index = Mock(fetch_by_id=AsyncMock())
    service.sync_job_index.content_sync_waiting_or_running = AsyncMock(
        return_value=False
    )
    clock = Clock()
    with patch("connectors.services.streaming_sync_job_execution.time", clock):
        yield clock


@pytest.mark.asyncio
async def test_claim_that_keeps_failing_is_retried_with_the_restart_delays(
    service, clock
):
    attempts = await poll_every_second(service, clock, 2000, [False] * 2000)

    assert attempts == [0, 15, 45, 105, 225, 465, 945, 1845]


@pytest.mark.asyncio
async def test_claim_that_succeeds_ends_the_delay(service, clock):
    claims = [False, False, True, False, False]

    attempts = await poll_every_second(service, clock, 100, claims + [None] * 100)

    # The third claim holds the job, and the failure after it waits as a first one does.
    assert attempts[:6] == [0, 15, 45, 46, 61, 91]


@pytest.mark.asyncio
async def test_claim_that_another_worker_won_is_not_delayed(service, clock):
    attempts = await poll_every_second(service, clock, 5, [None] * 5)

    assert attempts == [0, 1, 2, 3, 4]


async def start_run(service, sync_job, task):
    async def _sync(self, sync_job):
        service.sync_job_pool.tasks = {task}

    with patch.object(JobExecutionService, "_sync", _sync):
        await service._sync(sync_job)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["pending", "suspended"])
async def test_waits_for_its_own_run_of_a_job_that_can_be_claimed_again(
    service, clock, status
):
    # A job document that was deleted comes back under the same id while the run of the old one still reads the source.
    old_run = Mock(done=Mock(return_value=False))
    await start_run(service, job("in_progress"), old_run)
    again = job(status)
    service.sync_job_index.streaming_jobs = AsyncIterator([again], reusable=True)

    assert [found async for found in service._jobs_to_run(["1"])] == []

    old_run.done.return_value = True
    assert [found async for found in service._jobs_to_run(["1"])] == [again]


@pytest.mark.asyncio
async def test_claims_a_job_whose_old_run_does_not_end_after_the_takeover_timeout(
    service, clock
):
    old_run = Mock(done=Mock(return_value=False))
    await start_run(service, job("in_progress"), old_run)
    again = job("pending")
    service.sync_job_index.streaming_jobs = AsyncIterator([again], reusable=True)
    timeout = streaming_takeover_timeout(service.service_config)

    assert [found async for found in service._jobs_to_run(["1"])] == []
    clock.now += timeout - 1
    assert [found async for found in service._jobs_to_run(["1"])] == []
    clock.now += 1
    assert [found async for found in service._jobs_to_run(["1"])] == [again]


@pytest.mark.asyncio
async def test_wait_for_an_old_run_starts_again_with_the_next_run(service, clock):
    first_run = Mock(done=Mock(return_value=False))
    await start_run(service, job("in_progress"), first_run)
    again = job("pending")
    service.sync_job_index.streaming_jobs = AsyncIterator([again], reusable=True)
    assert [found async for found in service._jobs_to_run(["1"])] == []
    first_run.done.return_value = True
    assert [found async for found in service._jobs_to_run(["1"])] == [again]

    clock.now += 10 * streaming_takeover_timeout(service.service_config)
    second_run = Mock(done=Mock(return_value=False))
    await start_run(service, again, second_run)

    assert [found async for found in service._jobs_to_run(["1"])] == []
