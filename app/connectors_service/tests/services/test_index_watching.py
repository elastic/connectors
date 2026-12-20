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
from connectors.es.index_watcher import WakeUp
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

SCHEDULING = "connectors.services.job_scheduling"
EXECUTION = "connectors.services.job_execution"

SERVICES = [
    pytest.param(JobSchedulingService, SCHEDULING, (), id="schedule"),
    pytest.param(
        ContentSyncJobExecutionService,
        EXECUTION,
        ("full", "incremental", "streaming"),
        id="sync_content",
    ),
    pytest.param(
        AccessControlSyncJobExecutionService,
        EXECUTION,
        ("access_control",),
        id="sync_access_control",
    ),
]


def wake_up_writes(service_klass):
    """The writes a service wakes up for, as calls on the fake Elasticsearch."""
    if service_klass is JobSchedulingService:
        return [
            ("put_connector", {"status": "created"}),
            ("put_connector", {"status": "configured"}),
            ("put_connector", {"filtering_draft_state": "edited"}),
        ]
    job_type = (
        "access_control"
        if service_klass is AccessControlSyncJobExecutionService
        else "full"
    )
    return [
        ("put_job", {"job_type": job_type, "status": status})
        for status in ("pending", "suspended", "completed", "canceled", "error")
    ]


def ignored_writes(service_klass):
    """The writes a running sync and the services make all the time."""
    job_type = (
        "access_control"
        if service_klass is AccessControlSyncJobExecutionService
        else "full"
    )
    return [
        ("put_job", {"job_type": job_type, "status": "in_progress"}),
        ("put_job", {"job_type": job_type, "status": "canceling"}),
        ("put_connector", {"status": "connected", "last_seen": "now"}),
        ("put_connector", {"status": "error"}),
        ("put_connector", {"status": "needs_configuration"}),
        ("put_connector", {"filtering_draft_state": "valid"}),
    ]


def index_mock(connector_ids=()):
    index = Mock()
    index.stop_waiting = Mock()
    index.close = AsyncMock()
    index.supported_connectors = Mock(
        side_effect=lambda **_: AsyncIterator(
            [Mock(id=connector_id) for connector_id in connector_ids]
        )
    )
    index.pending_jobs = Mock(side_effect=lambda **_: AsyncIterator([]))
    index.has_pending_jobs = AsyncMock(return_value=False)
    return index


@pytest.fixture
def indices(request):
    module = request.param
    connector_index, sync_job_index = index_mock(), index_mock()
    # A scheduler poll reads the connectors, an execution poll asks whether a job is pending.
    connector_index.polls = (
        connector_index.supported_connectors
        if module == SCHEDULING
        else sync_job_index.has_pending_jobs
    )
    with (
        patch(f"{module}.ConnectorIndex", return_value=connector_index),
        patch(f"{module}.SyncJobIndex", return_value=sync_job_index),
    ):
        yield connector_index


@pytest.fixture
def es():
    fake = FakeElasticsearch()
    client = Mock()
    client.client = fake
    client.close = AsyncMock()
    fake.es_client = client
    with (
        patch("connectors.es.index_watcher.ESClient", return_value=client) as klass,
        patch("connectors.es.index_watcher.SMALLEST_MIN_INTERVAL", 0.01),
    ):
        fake.es_client_klass = klass
        yield fake


def make_service(service_klass, **service_config):
    config = load_config(CONFIG_FILE)
    config["service"].update({"wait_for_changes_min_interval": 0.01, **service_config})
    service = service_klass(config)
    service.idling = 30
    return service


async def stop(service, running):
    service.stop()
    with pytest.raises(asyncio.CancelledError):
        await running


async def polls_after(indices, delay=0.1):
    await asyncio.sleep(delay)
    return indices.polls.call_count


@pytest.mark.parametrize(
    "service_klass, indices, job_types", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_service_waits_for_changes_between_polls(
    service_klass, indices, job_types, request, set_env
):
    module = request.node.callspec.params["indices"]
    service = make_service(service_klass)
    service.idling = 7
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

    es_config, service_config, watch, logger = watcher_klass.call_args.args
    assert es_config is service.es_config
    assert service_config is service.service_config
    assert logger is service.logger
    assert watch.connector_ids == ("1",)
    assert watch.service_types == ()
    assert watch.job_types == job_types
    assert waits == [7, 7]
    assert indices.polls.call_count == 2
    watcher.close.assert_awaited_once()
    watcher.cancel.assert_called()


@pytest.mark.parametrize(
    "service_klass, indices, job_types", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_stopping_a_service_ends_its_held_request(
    service_klass, indices, job_types, es, set_env
):
    service = make_service(service_klass)
    tasks_before = asyncio.all_tasks()

    running = asyncio.ensure_future(service.run())
    await asyncio.sleep(0.2)
    assert es.held == 1

    started = time.monotonic()
    await stop(service, running)

    assert time.monotonic() - started < 0.5
    assert es.held == 0
    assert es.cancelled == 1
    es.es_client.close.assert_awaited_once()
    assert asyncio.all_tasks() - tasks_before == set()


@pytest.mark.parametrize(
    "service_klass, indices, job_types", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_service_wakes_up_for_the_writes_it_acts_on(
    service_klass, indices, job_types, es, set_env
):
    service = make_service(service_klass)
    running = asyncio.ensure_future(service.run())
    polls = await polls_after(indices)
    # The first wait takes the starting point and polls again.
    assert polls == 2

    for write, fields in wake_up_writes(service_klass):
        getattr(es, write)(**fields)
        polls += 1
        assert await polls_after(indices, 0.05) == polls, (write, fields)

    await stop(service, running)


@pytest.mark.parametrize(
    "service_klass, indices, job_types", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_writes_of_running_syncs_do_not_run_the_service_loop(
    service_klass, indices, job_types, es, set_env
):
    service = make_service(service_klass)
    running = asyncio.ensure_future(service.run())
    polls = await polls_after(indices)

    for _ in range(5):
        for write, fields in ignored_writes(service_klass):
            getattr(es, write)(**fields)
        await asyncio.sleep(0.02)

    assert await polls_after(indices) == polls
    assert es.held == 1
    await stop(service, running)


@pytest.mark.parametrize(
    "service_klass, indices, job_types", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_service_ignores_documents_of_other_services(
    service_klass, indices, job_types, es, set_env
):
    service = make_service(service_klass)
    running = asyncio.ensure_future(service.run())
    polls = await polls_after(indices)

    es.put_connector("2", status="configured")
    es.put_connector("1", status="configured", deleted=True)
    es.put_job("job-2", connector_id="2", status="pending")
    es.put_job("job-3", job_type="streaming", status="pending")
    other = "full" if "access_control" in job_types else "access_control"
    es.put_job("job-4", job_type=other, status="pending")

    assert await polls_after(indices) == polls
    await stop(service, running)


@pytest.mark.parametrize(
    "service_klass, indices, job_types", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_service_with_waiting_turned_off_sleeps(
    service_klass, indices, job_types, es, set_env
):
    service = make_service(service_klass, wait_for_changes=False)
    service.idling = 0.1

    running = asyncio.ensure_future(service.run())
    await asyncio.sleep(0.25)
    await stop(service, running)

    es.es_client_klass.assert_not_called()
    assert indices.polls.call_count == 3


@pytest.mark.parametrize(
    "service_klass, indices, job_types", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_service_without_the_endpoint_polls_on_the_interval(
    service_klass, indices, job_types, es, set_env
):
    es.supported = False
    service = make_service(service_klass)
    service.idling = 0.1

    running = asyncio.ensure_future(service.run())
    for write, fields in wake_up_writes(service_klass):
        getattr(es, write)(**fields)
    await asyncio.sleep(0.25)
    await stop(service, running)

    assert es.requests == []
    assert len(es.capability_requests) == 1
    assert indices.polls.call_count == 3


@pytest.mark.parametrize(
    "service_klass",
    [ContentSyncJobExecutionService, AccessControlSyncJobExecutionService],
)
@pytest.mark.asyncio
async def test_worker_mode_wakes_up_for_jobs_of_its_service_types(
    service_klass, es, set_env
):
    job_type = (
        "access_control"
        if service_klass is AccessControlSyncJobExecutionService
        else "full"
    )
    connector_index = index_mock(connector_ids=["known"])
    sync_job_index = index_mock()
    connector_index.polls = sync_job_index.has_pending_jobs
    service = make_service(service_klass, service_types=["mongodb"])
    service.connectors = {}

    with (
        patch(f"{EXECUTION}.ConnectorIndex", return_value=connector_index),
        patch(f"{EXECUTION}.SyncJobIndex", return_value=sync_job_index),
    ):
        running = asyncio.ensure_future(service.run())
        polls = await polls_after(connector_index)
        assert "connector_ids" not in es.requests[-1]
        assert es.requests[-1]["service_types"] == ["mongodb"]

        es.put_job("job-1", connector_id="known", job_type=job_type, status="pending")
        polls += 1
        assert await polls_after(connector_index, 0.05) == polls

        es.put_connector("other", service_type="mysql")
        es.put_job("job-2", connector_id="other", job_type=job_type, status="pending")
        es.put_connector("native", is_native=True)
        es.put_job("job-3", connector_id="native", job_type=job_type, status="pending")
        assert await polls_after(connector_index, 0.05) == polls

        es.put_connector("new")
        es.put_job("job-4", connector_id="new", job_type=job_type, status="pending")
        polls += 1
        assert await polls_after(connector_index, 0.05) == polls

        await stop(service, running)


def failing_poll(service_klass, indices):
    poll = (
        indices.supported_connectors
        if service_klass is JobSchedulingService
        else indices.polls
    )
    poll.works = poll.side_effect
    poll.side_effect = Exception("no index")
    return poll


@pytest.mark.parametrize(
    "service_klass, indices, job_types", SERVICES, indirect=["indices"]
)
@pytest.mark.parametrize("endpoint", [True, False])
@pytest.mark.asyncio
async def test_failed_poll_waits_for_idling_after_error_with_and_without_the_endpoint(
    service_klass, indices, job_types, endpoint, es, set_env
):
    es.supported = endpoint
    service = make_service(service_klass)
    service.idling = 0.05
    service.idling_after_error = 0.4
    poll = failing_poll(service_klass, indices)

    running = asyncio.ensure_future(service.run())
    await asyncio.sleep(0.1)
    for write, fields in wake_up_writes(service_klass):
        getattr(es, write)(**fields)
    await asyncio.sleep(0.2)

    # Neither the short interval nor a write it would wake up for ends the wait after an error.
    assert poll.call_count == 1
    assert es.requests == []
    assert es.capability_requests == []

    await asyncio.sleep(0.25)
    assert poll.call_count == 2
    await stop(service, running)


@pytest.mark.parametrize(
    "service_klass, indices, job_types", SERVICES, indirect=["indices"]
)
@pytest.mark.asyncio
async def test_failed_poll_is_followed_by_a_wait_for_changes_when_it_works_again(
    service_klass, indices, job_types, es, set_env
):
    service = make_service(service_klass)
    service.idling_after_error = 0.1
    poll = failing_poll(service_klass, indices)

    running = asyncio.ensure_future(service.run())
    await asyncio.sleep(0.05)
    poll.side_effect = poll.works
    await asyncio.sleep(0.2)

    assert es.held == 1
    await stop(service, running)


@pytest.mark.parametrize(
    "service_klass, indices",
    [
        pytest.param(ContentSyncJobExecutionService, EXECUTION, id="sync_content"),
        pytest.param(
            AccessControlSyncJobExecutionService, EXECUTION, id="sync_access_control"
        ),
    ],
    indirect=["indices"],
)
@pytest.mark.asyncio
async def test_idle_execution_service_holds_one_request_and_searches_nothing(
    service_klass, indices, es, set_env
):
    service = make_service(service_klass)
    service.idling = 0.1

    running = asyncio.ensure_future(service.run())
    await asyncio.sleep(0.05)
    # The first wait took the starting point and the poll after it found nothing.
    polls, requests = indices.polls.call_count, len(es.requests)
    assert (polls, requests) == (2, 2)

    await asyncio.sleep(0.03)
    assert es.held == 1
    assert indices.polls.call_count == polls
    assert len(es.requests) == requests
    indices.supported_connectors.assert_not_called()

    await asyncio.sleep(0.3)
    # Every interval that passes without a change is one request and one search that returns no document.
    idle_intervals = len(es.requests) - requests
    assert 2 <= idle_intervals <= 4
    assert indices.polls.call_count - polls in (idle_intervals - 1, idle_intervals)
    indices.supported_connectors.assert_not_called()
    await stop(service, running)


@pytest.mark.parametrize(
    "service_klass",
    [ContentSyncJobExecutionService, AccessControlSyncJobExecutionService],
)
@pytest.mark.asyncio
async def test_woken_execution_service_searches_jobs_before_it_reads_connectors(
    service_klass, es, set_env
):
    job_type = (
        "access_control"
        if service_klass is AccessControlSyncJobExecutionService
        else "full"
    )
    calls = []
    pending = []
    connector_index, sync_job_index = index_mock(), index_mock()

    async def _has_pending_jobs(_job_types):
        calls.append("has_pending_jobs")
        return bool(pending)

    def _pending_jobs(**kwargs):
        calls.append(("pending_jobs", kwargs["connector_ids"]))
        return AsyncIterator(list(pending))

    def _supported_connectors(**_):
        calls.append("supported_connectors")
        return AsyncIterator([Mock(id="native")])

    sync_job_index.has_pending_jobs = AsyncMock(side_effect=_has_pending_jobs)
    sync_job_index.pending_jobs = Mock(side_effect=_pending_jobs)
    connector_index.supported_connectors = Mock(side_effect=_supported_connectors)
    service = make_service(service_klass, service_types=["mongodb"])
    service._sync = AsyncMock()

    with (
        patch(f"{EXECUTION}.ConnectorIndex", return_value=connector_index),
        patch(f"{EXECUTION}.SyncJobIndex", return_value=sync_job_index),
    ):
        running = asyncio.ensure_future(service.run())
        await asyncio.sleep(0.05)
        assert set(calls) == {"has_pending_jobs"}
        calls.clear()

        # The service has not read this connector yet, a job only names it.
        es.put_job(
            "job-1", connector_id="native", job_type=job_type, status="completed"
        )
        await asyncio.sleep(0.05)
        assert calls == ["supported_connectors", "has_pending_jobs"]
        calls.clear()

        mine = Mock(connector_id="native")
        pending.append(mine)
        es.put_job("job-2", connector_id="native", job_type=job_type, status="pending")
        await asyncio.sleep(0.05)
        assert calls == [
            "has_pending_jobs",
            "supported_connectors",
            ("pending_jobs", ["native"]),
        ]
        service._sync.assert_awaited_once_with(mine)
        calls.clear()
        pending.clear()

        # A job of a connector we have not seen makes us read the connectors once, and it is someone else's.
        es.put_job("job-3", connector_id="other", job_type=job_type, status="pending")
        await asyncio.sleep(0.05)
        assert calls == ["supported_connectors"]
        calls.clear()

        es.put_job("job-4", connector_id="other", job_type=job_type, status="pending")
        await asyncio.sleep(0.05)
        assert calls == []

        await stop(service, running)
