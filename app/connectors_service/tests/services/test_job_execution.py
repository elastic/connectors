#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import itertools
import time
from unittest.mock import AsyncMock, Mock, patch

import pytest

from connectors.es.client import License
from connectors.es.index import DocumentNotFoundError
from connectors.es.index_watcher import IndexWatcher
from connectors.protocol import JobStatus, JobType
from connectors.services.access_control_sync_job_execution import (
    AccessControlSyncJobExecutionService,
)
from connectors.services.content_sync_job_execution import (
    ContentSyncJobExecutionService,
)
from connectors.utils import ConcurrentTasks
from tests.commons import AsyncIterator
from tests.services.test_base import (
    CONFIG_FILE,
    SERVICE_TEST_STOP_AFTER_SECONDS,
    create_and_run_service,
    create_service,
    run_service_with_stop_after,
)


def end(service):
    # `stop()` in a wait cancels the service the way a signal does, these tests look at a run that ends by itself.
    service.running = False


@pytest.fixture(autouse=True)
def sleep_between_polls():
    """The tests here are about the polls. `test_index_watching.py` has the waiting in between."""

    def _watcher(es_config, service_config, *args, **kwargs):
        return IndexWatcher(
            es_config, service_config | {"wait_for_changes": False}, *args, **kwargs
        )

    with patch("connectors.services.job_execution.IndexWatcher", _watcher):
        yield


@pytest.fixture(autouse=True)
def connector_index_mock():
    with patch(
        "connectors.services.job_execution.ConnectorIndex"
    ) as connector_index_klass_mock:
        connector_index_mock = Mock()
        connector_index_mock.stop_waiting = Mock()
        connector_index_mock.close = AsyncMock()
        connector_index_mock.has_active_license_enabled = AsyncMock(
            return_value=(True, None)
        )
        connector_index_klass_mock.return_value = connector_index_mock

        yield connector_index_mock


@pytest.fixture(autouse=True)
def sync_job_index_mock():
    with patch(
        "connectors.services.job_execution.SyncJobIndex"
    ) as sync_job_index_klass_mock:
        sync_job_index_mock = Mock()
        sync_job_index_mock.pending_jobs.return_value = AsyncIterator([])
        sync_job_index_mock.has_pending_jobs = AsyncMock(return_value=True)
        sync_job_index_mock.stop_waiting = Mock()
        sync_job_index_mock.close = AsyncMock()
        sync_job_index_klass_mock.return_value = sync_job_index_mock

        yield sync_job_index_mock


def concurrent_task_mock():
    task_mock = Mock()
    task_mock.try_put = Mock()
    task_mock.join = AsyncMock()
    task_mock.cancel = Mock()

    return task_mock


@pytest.fixture(autouse=True)
def concurrent_tasks_mocks():
    with patch(
        "connectors.services.job_execution.ConcurrentTasks"
    ) as concurrent_tasks_klass_mock:
        concurrent_content_syncs_tasks_mock = concurrent_task_mock()
        concurrent_tasks_klass_mock.return_value = concurrent_content_syncs_tasks_mock

        yield concurrent_content_syncs_tasks_mock


@pytest.fixture(autouse=True)
def sync_job_runner_mock():
    with patch(
        "connectors.services.job_execution.SyncJobRunner"
    ) as sync_job_runner_klass_mock:
        sync_job_runner_mock = Mock()
        sync_job_runner_mock.execute = AsyncMock()
        sync_job_runner_klass_mock.return_value = sync_job_runner_mock

        yield sync_job_runner_mock


def mock_connector(
    last_sync_status=JobStatus.COMPLETED,
    last_access_control_sync_status=JobStatus.COMPLETED,
    document_level_security_enabled=True,
):
    connector = Mock()
    connector.id = "1"
    connector.last_sync_status = last_sync_status
    connector.last_access_control_sync_status = last_access_control_sync_status
    connector.features = Mock()
    connector.features.document_level_security_enabled = Mock(
        return_value=document_level_security_enabled
    )

    return connector


def mock_sync_job(service_type="fake", job_type=JobType.FULL):
    sync_job = Mock()
    sync_job.service_type = service_type
    sync_job.connector_id = "1"
    sync_job.job_type = job_type

    return sync_job


@pytest.mark.asyncio
async def test_no_connector(connector_index_mock, concurrent_tasks_mocks, set_env):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector_index_mock.supported_connectors.return_value = AsyncIterator([])
    await create_and_run_service(ContentSyncJobExecutionService)

    sync_job_pool_mock.try_put.assert_not_called()


@pytest.mark.parametrize(
    "service_klass",
    [ContentSyncJobExecutionService, AccessControlSyncJobExecutionService],
)
@pytest.mark.asyncio
async def test_no_pending_jobs(
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    service_klass,
    set_env,
):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector = mock_connector()
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator([])
    await create_and_run_service(service_klass)

    sync_job_pool_mock.try_put.assert_not_called()


@pytest.mark.parametrize(
    "service_klass, job_type",
    [
        (ContentSyncJobExecutionService, JobType.FULL),
        (AccessControlSyncJobExecutionService, JobType.ACCESS_CONTROL),
    ],
)
@pytest.mark.asyncio
async def test_job_execution_with_unsupported_source(
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    service_klass,
    job_type,
    set_env,
):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector = mock_connector()
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    sync_job = mock_sync_job(service_type="mysql", job_type=job_type)
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator([sync_job])
    await create_and_run_service(service_klass)

    sync_job_pool_mock.try_put.assert_not_called()


@pytest.mark.parametrize(
    "service_klass, job_type",
    [
        (ContentSyncJobExecutionService, JobType.FULL),
        (AccessControlSyncJobExecutionService, JobType.ACCESS_CONTROL),
    ],
)
@pytest.mark.asyncio
async def test_job_execution_with_connector_not_found(
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    sync_job_runner_mock,
    service_klass,
    job_type,
    set_env,
):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector = mock_connector()
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    connector_index_mock.fetch_by_id = AsyncMock(side_effect=DocumentNotFoundError())
    sync_job = mock_sync_job(job_type=job_type)
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator([sync_job])
    await create_and_run_service(service_klass)

    sync_job_pool_mock.try_put.assert_not_called()


@pytest.mark.asyncio
async def test_access_control_sync_job_execution_with_premium_connector(
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    sync_job_runner_mock,
    set_env,
):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector = mock_connector()
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    connector_index_mock.fetch_by_id = AsyncMock(return_value=connector)
    sync_job = mock_sync_job(job_type=JobType.ACCESS_CONTROL)
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator([sync_job])
    await create_and_run_service(AccessControlSyncJobExecutionService)

    sync_job_pool_mock.try_put.assert_called_once_with(sync_job_runner_mock.execute)


@pytest.mark.asyncio
async def test_access_control_sync_job_execution_with_insufficient_license(
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    sync_job_runner_mock,
    set_env,
):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector = mock_connector()
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    connector_index_mock.fetch_by_id = AsyncMock(return_value=connector)
    connector_index_mock.has_active_license_enabled = AsyncMock(
        return_value=(False, License.BASIC)
    )

    sync_job = mock_sync_job(job_type=JobType.ACCESS_CONTROL)
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator([sync_job])
    await create_and_run_service(AccessControlSyncJobExecutionService)

    sync_job_pool_mock.try_put.assert_not_called()


@pytest.mark.asyncio
async def test_access_control_sync_job_execution_with_dls_feature_flag_disabled(
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    sync_job_runner_mock,
    set_env,
):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector = mock_connector(
        document_level_security_enabled=False,
    )

    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    connector_index_mock.fetch_by_id = AsyncMock(return_value=connector)

    sync_job = mock_sync_job(job_type=JobType.ACCESS_CONTROL)
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator([sync_job])

    await create_and_run_service(AccessControlSyncJobExecutionService)

    sync_job_pool_mock.try_put.assert_not_called()


@pytest.mark.parametrize(
    "service_klass, job_type",
    [
        (ContentSyncJobExecutionService, JobType.FULL),
        (AccessControlSyncJobExecutionService, JobType.ACCESS_CONTROL),
    ],
)
@pytest.mark.asyncio
async def test_job_execution_with_connector_still_syncing(
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    sync_job_runner_mock,
    service_klass,
    job_type,
    set_env,
):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector = mock_connector(
        last_sync_status=JobStatus.IN_PROGRESS,
        last_access_control_sync_status=JobStatus.IN_PROGRESS,
    )
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    connector_index_mock.fetch_by_id = AsyncMock(return_value=connector)
    sync_job = mock_sync_job(job_type=job_type)
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator([sync_job])
    await create_and_run_service(service_klass)

    sync_job_pool_mock.try_put.assert_not_called()


@pytest.mark.parametrize(
    "service_klass, job_type",
    [
        (ContentSyncJobExecutionService, JobType.FULL),
        (AccessControlSyncJobExecutionService, JobType.ACCESS_CONTROL),
    ],
)
@pytest.mark.asyncio
async def test_job_execution(
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    sync_job_runner_mock,
    service_klass,
    job_type,
    set_env,
):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector = mock_connector()
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    connector_index_mock.fetch_by_id = AsyncMock(return_value=connector)

    sync_job = mock_sync_job(job_type=job_type)
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator([sync_job])

    await create_and_run_service(service_klass)

    sync_job_pool_mock.try_put.assert_called_once_with(sync_job_runner_mock.execute)


@pytest.mark.parametrize(
    "service_klass, job_type",
    [
        (ContentSyncJobExecutionService, JobType.FULL),
        (AccessControlSyncJobExecutionService, JobType.ACCESS_CONTROL),
    ],
)
@pytest.mark.asyncio
async def test_job_execution_new_sync_job_not_blocked(
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    sync_job_runner_mock,
    service_klass,
    job_type,
    set_env,
):
    sync_job_pool_mock = concurrent_tasks_mocks

    connector = mock_connector()
    connector_index_mock.supported_connectors.side_effect = itertools.chain(
        [AsyncIterator([connector]), AsyncIterator([connector])],
        itertools.repeat(AsyncIterator([])),
    )
    connector_index_mock.fetch_by_id = AsyncMock(return_value=connector)

    first_sync_job = mock_sync_job(job_type=job_type)
    second_sync_job = mock_sync_job(job_type=job_type)
    sync_job_index_mock.pending_jobs.side_effect = itertools.chain(
        [AsyncIterator([first_sync_job]), AsyncIterator([second_sync_job])],
        itertools.repeat(AsyncIterator([])),
    )

    await create_and_run_service(
        service_klass, stop_after=SERVICE_TEST_STOP_AFTER_SECONDS
    )

    sync_job_pool_mock.try_put.assert_called_with(sync_job_runner_mock.execute)
    assert sync_job_pool_mock.try_put.call_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "service_klass",
    [ContentSyncJobExecutionService, AccessControlSyncJobExecutionService],
)
async def test_failed_poll_waits_longer(service_klass, sync_job_index_mock, set_env):
    sync_job_index_mock.has_pending_jobs.side_effect = Exception("no index")
    service = create_service(service_klass, config_file=CONFIG_FILE)
    service.idling = 3
    service.idling_after_error = 30
    service._sleeps.sleep = AsyncMock(side_effect=lambda _: service.stop())

    await service.run()

    service._sleeps.sleep.assert_awaited_once_with(30)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "service_klass",
    [ContentSyncJobExecutionService, AccessControlSyncJobExecutionService],
)
async def test_successful_poll_waits_for_idling(
    service_klass, connector_index_mock, set_env
):
    connector_index_mock.supported_connectors.return_value = AsyncIterator([])
    service = create_service(service_klass, config_file=CONFIG_FILE)
    service.idling = 3
    service.idling_after_error = 30
    service._sleeps.sleep = AsyncMock(side_effect=lambda _: end(service))

    await service.run()

    service._sleeps.sleep.assert_awaited_once_with(3)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "service_klass, job_type",
    [
        (ContentSyncJobExecutionService, JobType.FULL),
        (AccessControlSyncJobExecutionService, JobType.ACCESS_CONTROL),
    ],
)
async def test_job_that_failed_to_start_waits_for_idling_after_error(
    service_klass, job_type, connector_index_mock, sync_job_runner_mock, set_env
):
    connector_index_mock.fetch_by_id = AsyncMock(return_value=mock_connector())
    service = create_service(service_klass, config_file=CONFIG_FILE)
    service.idling = 3
    service.idling_after_error = 30
    service.connector_index = connector_index_mock
    service.sync_job_pool = ConcurrentTasks(max_concurrency=2)
    sync_job_runner_mock.execute.side_effect = Exception("write refused")
    failing, other = mock_sync_job(job_type=job_type), mock_sync_job(job_type=job_type)

    for _ in range(3):
        await service._sync(failing)
        await service.sync_job_pool.join()

    assert sync_job_runner_mock.execute.await_count == 1

    sync_job_runner_mock.execute.side_effect = None
    await service._sync(other)
    await service.sync_job_pool.join()

    assert sync_job_runner_mock.execute.await_count == 2

    with patch(
        "connectors.services.base.time.monotonic",
        return_value=time.monotonic() + service.idling_after_error,
    ):
        await service._sync(failing)
        await service.sync_job_pool.join()

    assert sync_job_runner_mock.execute.await_count == 3


SERVICES_AND_JOB_TYPES = [
    (ContentSyncJobExecutionService, JobType.FULL),
    (AccessControlSyncJobExecutionService, JobType.ACCESS_CONTROL),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("service_klass, job_type", SERVICES_AND_JOB_TYPES)
async def test_poll_without_pending_jobs_only_searches_for_jobs(
    service_klass,
    job_type,
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    set_env,
):
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [mock_connector()]
    )
    connector_index_mock.fetch_by_id = AsyncMock()
    sync_job_index_mock.has_pending_jobs.return_value = False
    service = create_service(service_klass, config_file=CONFIG_FILE)

    await run_service_with_stop_after(service)

    sync_job_index_mock.has_pending_jobs.assert_awaited_once_with(service.job_types)
    sync_job_index_mock.pending_jobs.assert_not_called()
    connector_index_mock.supported_connectors.assert_not_called()
    connector_index_mock.fetch_by_id.assert_not_awaited()
    concurrent_tasks_mocks.try_put.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("service_klass, job_type", SERVICES_AND_JOB_TYPES)
async def test_pending_job_reads_the_connectors_once_and_starts(
    service_klass,
    job_type,
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    sync_job_runner_mock,
    set_env,
):
    connector = mock_connector()
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    connector_index_mock.fetch_by_id = AsyncMock(return_value=connector)
    first, second = mock_sync_job(job_type=job_type), mock_sync_job(job_type=job_type)
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator([first, second])
    service = create_service(service_klass, config_file=CONFIG_FILE)

    await run_service_with_stop_after(service)

    connector_index_mock.supported_connectors.assert_called_once_with(
        native_service_types=[], connector_ids=["1"]
    )
    sync_job_index_mock.pending_jobs.assert_called_once_with(
        connector_ids=["1"], job_types=service.job_types
    )
    assert connector_index_mock.fetch_by_id.await_count == 2
    assert concurrent_tasks_mocks.try_put.call_count == 2
    concurrent_tasks_mocks.try_put.assert_called_with(sync_job_runner_mock.execute)


@pytest.mark.asyncio
@pytest.mark.parametrize("service_klass, job_type", SERVICES_AND_JOB_TYPES)
async def test_jobs_are_searched_for_the_connectors_of_this_service_only(
    service_klass,
    job_type,
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    sync_job_runner_mock,
    set_env,
):
    first, second = mock_connector(), mock_connector()
    second.id = "2"
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [first, second]
    )
    connector_index_mock.fetch_by_id = AsyncMock(return_value=first)
    sync_job_index_mock.pending_jobs.return_value = AsyncIterator(
        [mock_sync_job(job_type=job_type)]
    )
    service = create_service(service_klass, config_file=CONFIG_FILE)

    await run_service_with_stop_after(service)

    sync_job_index_mock.pending_jobs.assert_called_once_with(
        connector_ids=["1", "2"], job_types=service.job_types
    )
    concurrent_tasks_mocks.try_put.assert_called_once_with(sync_job_runner_mock.execute)


@pytest.mark.asyncio
@pytest.mark.parametrize("service_klass, job_type", SERVICES_AND_JOB_TYPES)
async def test_job_is_skipped_when_no_connector_is_supported(
    service_klass,
    job_type,
    connector_index_mock,
    sync_job_index_mock,
    concurrent_tasks_mocks,
    set_env,
):
    connector_index_mock.supported_connectors.return_value = AsyncIterator([])
    connector_index_mock.fetch_by_id = AsyncMock()
    service = create_service(service_klass, config_file=CONFIG_FILE)

    await run_service_with_stop_after(service)

    sync_job_index_mock.pending_jobs.assert_not_called()
    connector_index_mock.fetch_by_id.assert_not_awaited()
    concurrent_tasks_mocks.try_put.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("service_klass, job_type", SERVICES_AND_JOB_TYPES)
async def test_service_without_connectors_to_handle_does_not_search(
    service_klass, job_type, connector_index_mock, sync_job_index_mock, set_env
):
    service = create_service(service_klass, config_file=CONFIG_FILE)
    service.connectors = {}
    service.service_config["service_types"] = []

    await run_service_with_stop_after(service)

    sync_job_index_mock.has_pending_jobs.assert_not_awaited()
    sync_job_index_mock.pending_jobs.assert_not_called()
    connector_index_mock.supported_connectors.assert_not_called()
