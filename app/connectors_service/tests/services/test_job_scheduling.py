#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.source import ConfigurableFieldValueError, DataSourceConfiguration
from elasticsearch import ConflictError

from connectors.catalog import CatalogPublisher
from connectors.config import load_config
from connectors.es.client import License
from connectors.es.index import DocumentNotFoundError
from connectors.protocol import (
    DataSourceError,
    JobStatus,
    JobTriggerMethod,
    JobType,
    ServiceTypeNotConfiguredError,
    ServiceTypeNotSupportedError,
    Status,
)
from connectors.services.job_scheduling import JobSchedulingService
from tests.commons import AsyncIterator
from tests.services.test_base import (
    CONFIG_FILE,
    SERVICE_TEST_STOP_AFTER_SECONDS,
    SERVICE_TEST_STOP_GRACEFULLY,
    create_and_run_service,
)

JOB_TYPES = [JobType.FULL, JobType.ACCESS_CONTROL]


@pytest.fixture(autouse=True)
def connector_index_mock():
    with patch(
        "connectors.services.job_scheduling.ConnectorIndex"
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
        "connectors.services.job_scheduling.SyncJobIndex"
    ) as sync_job_index_klass_mock:
        sync_job_index_mock = Mock()
        sync_job_index_mock.create = AsyncMock(return_value="1")
        sync_job_index_mock.stop_waiting = Mock()
        sync_job_index_mock.close = AsyncMock()
        sync_job_index_klass_mock.return_value = sync_job_index_mock

        yield sync_job_index_mock


default_next_sync = datetime.now(timezone.utc) + timedelta(hours=1)


def mock_connector(
    status=Status.CONNECTED,
    service_type="fake",
    next_sync=default_next_sync,
    prepare_exception=None,
    last_sync_scheduled_at_by_job_type=None,
    document_level_security_enabled=True,
    incremental_sync_enabled=False,
    access_control_sync_scheduling_enabled=True,
):
    connector = Mock()
    connector.native = True
    connector.service_type = service_type
    connector.status = status
    connector.configuration = DataSourceConfiguration({})
    connector.access_control_sync_scheduling = {
        "enabled": access_control_sync_scheduling_enabled
    }
    connector.last_sync_scheduled_at_by_job_type.return_value = (
        last_sync_scheduled_at_by_job_type
    )

    connector.features.sync_rules_enabled = Mock(return_value=True)
    connector.features.document_level_security_enabled = Mock(
        return_value=document_level_security_enabled
    )
    connector.features.incremental_sync_enabled = Mock(
        return_value=incremental_sync_enabled
    )
    connector.validate_filtering = AsyncMock()
    connector.next_sync = Mock(return_value=next_sync)

    connector.close = AsyncMock()
    connector.prepare = AsyncMock(side_effect=prepare_exception)
    connector.heartbeat = AsyncMock()
    connector.reload = AsyncMock()
    connector.error = AsyncMock()
    connector.connected = AsyncMock()
    connector.update_last_sync_scheduled_at_by_job_type = AsyncMock()

    return connector


@pytest.mark.asyncio
async def test_no_connector(connector_index_mock, sync_job_index_mock, set_env):
    connector_index_mock.supported_connectors.return_value = AsyncIterator([])
    await create_and_run_service(JobSchedulingService)

    sync_job_index_mock.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_connector_ready_to_sync(
    connector_index_mock,
    sync_job_index_mock,
    set_env,
):
    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_awaited()
    connector.update_last_sync_scheduled_at_by_job_type.assert_awaited()

    for job_type in JOB_TYPES:
        sync_job_index_mock.create.assert_any_await(
            connector=connector,
            trigger_method=JobTriggerMethod.SCHEDULED,
            job_type=job_type,
        )

    assert sync_job_index_mock.create.await_count == len(JOB_TYPES)


@pytest.mark.asyncio
async def test_catalog_is_published_once_the_connector_is_connected(
    connector_index_mock, set_env
):
    connector = mock_connector()
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    with patch.object(CatalogPublisher, "publish", AsyncMock()) as publish:
        await create_and_run_service(JobSchedulingService)

    connector.connected.assert_awaited()
    publish.assert_awaited_once()
    assert publish.await_args[0][0] is connector


@pytest.mark.asyncio
async def test_catalog_is_not_published_when_the_source_cannot_be_reached(
    connector_index_mock, set_env
):
    connector = mock_connector()
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    with (
        patch("tests.fake_sources.FakeSource.ping", side_effect=Exception("down")),
        patch.object(CatalogPublisher, "publish", AsyncMock()) as publish,
    ):
        await create_and_run_service(JobSchedulingService)

    connector.error.assert_awaited()
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_connector_ready_to_sync_with_race_condition(
    connector_index_mock,
    sync_job_index_mock,
    set_env,
):
    connector = mock_connector(next_sync=datetime.now(timezone.utc))

    # Do nothing in the first call(in _should_schedule_on_demand_sync) and second call(in _should_schedule_scheduled_sync), and the last_sync_scheduled_at is updated by another instance in the subsequent calls
    def _reset_last_sync_scheduled_at_by_job_type():
        if connector.reload.await_count > 2:
            connector.last_sync_scheduled_at_by_job_type = Mock(
                return_value=datetime.now(timezone.utc) + timedelta(seconds=20)
            )

    connector.reload.side_effect = _reset_last_sync_scheduled_at_by_job_type
    connector.update_last_sync_scheduled_at_by_job_type.side_effect = ConflictError(
        message="This is an error message from test_connector_ready_to_sync_with_race_condition",
        meta=None,
        body={},
    )
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_awaited()
    connector.update_last_sync_scheduled_at_by_job_type.assert_awaited()
    sync_job_index_mock.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_connector_sync_disabled(
    connector_index_mock, sync_job_index_mock, set_env
):
    connector = mock_connector(next_sync=None)
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_awaited()
    connector.update_last_sync_scheduled_at_by_job_type.assert_not_awaited()
    sync_job_index_mock.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_connector_scheduled_access_control_sync_with_dls_feature_disabled(
    connector_index_mock,
    sync_job_index_mock,
    set_env,
):
    connector = mock_connector(
        next_sync=datetime.now(timezone.utc), document_level_security_enabled=False
    )
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_awaited()

    # only awaited once for a scheduled full sync
    connector.update_last_sync_scheduled_at_by_job_type.assert_awaited()
    sync_job_index_mock.create.assert_any_await(
        connector=connector,
        trigger_method=JobTriggerMethod.SCHEDULED,
        job_type=JobType.FULL,
    )
    assert sync_job_index_mock.create.await_count == 1


@pytest.mark.asyncio
async def test_connector_scheduled_access_control_sync_with_insufficient_license(
    connector_index_mock,
    sync_job_index_mock,
    set_env,
):
    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    connector_index_mock.has_active_license_enabled = AsyncMock(
        return_value=(False, License.BASIC)
    )

    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_awaited()

    # only awaited once for a scheduled full sync
    connector.update_last_sync_scheduled_at_by_job_type.assert_awaited()
    sync_job_index_mock.create.assert_any_await(
        connector=connector,
        trigger_method=JobTriggerMethod.SCHEDULED,
        job_type=JobType.FULL,
    )
    assert sync_job_index_mock.create.await_count == 1


@pytest.mark.asyncio
async def test_connector_dls_enabled_but_access_control_sync_scheduling_disabled(
    connector_index_mock,
    sync_job_index_mock,
    set_env,
):
    # The DLS feature is enabled, but access control sync scheduling is turned off.
    # The license should not be checked and no license error should be logged.
    connector = mock_connector(
        next_sync=datetime.now(timezone.utc),
        document_level_security_enabled=True,
        access_control_sync_scheduling_enabled=False,
    )
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    connector_index_mock.has_active_license_enabled = AsyncMock(
        return_value=(False, License.BASIC)
    )

    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_awaited()

    # license must not be checked when access control sync scheduling is disabled
    connector_index_mock.has_active_license_enabled.assert_not_awaited()
    connector.log_error.assert_not_called()

    # only awaited once for a scheduled full sync
    connector.update_last_sync_scheduled_at_by_job_type.assert_awaited()
    sync_job_index_mock.create.assert_any_await(
        connector=connector,
        trigger_method=JobTriggerMethod.SCHEDULED,
        job_type=JobType.FULL,
    )
    assert sync_job_index_mock.create.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "incremental_sync_enabled, service_type, schedule_incremental_sync",
    [
        (False, "fake", False),
        (False, "fake_with_incremental", False),
        (True, "fake", False),
        (True, "fake_with_incremental", True),
    ],
)
async def test_connector_scheduled_incremental_sync(
    incremental_sync_enabled,
    service_type,
    schedule_incremental_sync,
    connector_index_mock,
    sync_job_index_mock,
    set_env,
):
    connector = mock_connector(
        service_type=service_type,
        next_sync=datetime.now(timezone.utc),
        incremental_sync_enabled=incremental_sync_enabled,
        document_level_security_enabled=False,
    )
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_awaited()

    sync_job_index_mock.create.assert_any_await(
        connector=connector,
        trigger_method=JobTriggerMethod.SCHEDULED,
        job_type=JobType.FULL,
    )
    if schedule_incremental_sync:
        sync_job_index_mock.create.assert_any_await(
            connector=connector,
            trigger_method=JobTriggerMethod.SCHEDULED,
            job_type=JobType.INCREMENTAL,
        )
        assert sync_job_index_mock.create.await_count == 2
    else:
        assert sync_job_index_mock.create.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "connector_status",
    [Status.CREATED, Status.NEEDS_CONFIGURATION],
)
async def test_connector_not_configured(
    connector_status,
    connector_index_mock,
    sync_job_index_mock,
    set_env,
):
    connector = mock_connector(status=connector_status)
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_awaited()
    connector.update_last_sync_scheduled_at_by_job_type.assert_not_awaited()
    sync_job_index_mock.create.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "prepare_exception",
    [
        ServiceTypeNotConfiguredError,
        DocumentNotFoundError,
        ServiceTypeNotSupportedError,
        DataSourceError,
    ],
)
async def test_connector_prepare_failed(
    prepare_exception,
    connector_index_mock,
    sync_job_index_mock,
    set_env,
):
    connector = mock_connector(prepare_exception=prepare_exception())
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_not_awaited()
    connector.update_last_sync_scheduled_at_by_job_type.assert_not_awaited()
    sync_job_index_mock.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_run_when_sync_fails_then_continues_service_execution(
    connector_index_mock, set_env
):
    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    another_connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [connector, another_connector]
    )

    connector.heartbeat.side_effect = Exception("Something went wrong!")

    await create_and_run_service(
        JobSchedulingService, stop_after=SERVICE_TEST_STOP_AFTER_SECONDS
    )

    # assert that service tried to call connector heartbeat for all connectors
    connector.heartbeat.assert_awaited()
    another_connector.heartbeat.assert_awaited()

    # assert that service did not crash and kept asking index for connectors
    # we don't have a good criteria of what a "crashed service is"
    assert connector_index_mock.supported_connectors.call_count > 1


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_run_when_connector_fields_are_invalid(
    get_source_klass_mock, connector_index_mock, set_env
):
    error_message = "Something invalid is in config!"
    actual_error = Exception(error_message)

    data_source_mock = Mock()

    def _source_klass(config):
        return data_source_mock

    get_source_klass_mock.return_value = _source_klass

    data_source_mock.validate_config_fields = Mock()
    data_source_mock.validate_config = AsyncMock(side_effect=[actual_error])
    data_source_mock.ping = AsyncMock()
    data_source_mock.close = AsyncMock()

    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(
        JobSchedulingService, stop_after=SERVICE_TEST_STOP_GRACEFULLY
    )

    data_source_mock.validate_config_fields.assert_called()
    data_source_mock.validate_config.assert_awaited_once()
    data_source_mock.ping.assert_not_awaited()
    data_source_mock.close.assert_awaited_once()

    connector.error.assert_awaited_with(actual_error)


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_run_when_connector_failed_validation_then_succeeded(
    get_source_klass_mock, connector_index_mock, set_env
):
    error_message = "Something invalid is in config!"
    actual_error = Exception(error_message)

    data_source_mock = Mock()

    def _source_klass(config):
        return data_source_mock

    def _error_once():
        data_source_mock.validate_config.reset_mock(side_effect=True)
        raise actual_error

    get_source_klass_mock.return_value = _source_klass

    data_source_mock.validate_config_fields = Mock()
    data_source_mock.validate_config = AsyncMock(side_effect=_error_once)
    data_source_mock.ping = AsyncMock()
    data_source_mock.close = AsyncMock()

    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [connector], reusable=True
    )
    await create_and_run_service(
        JobSchedulingService, stop_after=SERVICE_TEST_STOP_AFTER_SECONDS
    )

    data_source_mock.validate_config_fields.assert_called()
    data_source_mock.validate_config.assert_awaited()
    data_source_mock.ping.assert_awaited()
    data_source_mock.close.assert_awaited()

    connector.error.assert_awaited_with(actual_error)
    connector.connected.assert_awaited()


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_run_when_connector_ping_fails(
    get_source_klass_mock, connector_index_mock, set_env
):
    error_message = "Something went wrong when trying to ping the data source!"
    actual_error = Exception(error_message)

    data_source_mock = Mock()

    def _source_klass(config):
        return data_source_mock

    get_source_klass_mock.return_value = _source_klass

    data_source_mock.validate_config_fields = Mock()
    data_source_mock.validate_config = AsyncMock()
    data_source_mock.ping = AsyncMock(side_effect=[actual_error])
    data_source_mock.close = AsyncMock()

    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(
        JobSchedulingService, stop_after=SERVICE_TEST_STOP_GRACEFULLY
    )

    data_source_mock.validate_config_fields.assert_called()
    data_source_mock.validate_config.assert_awaited_once()
    data_source_mock.ping.assert_awaited_once()
    data_source_mock.close.assert_awaited_once()

    connector.error.assert_awaited_with(actual_error)


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_run_when_connector_validate_config_fails(
    get_source_klass_mock, connector_index_mock, set_env
):
    data_source_mock = Mock()
    error = ConfigurableFieldValueError()

    def _source_klass(config):
        return data_source_mock

    get_source_klass_mock.return_value = _source_klass

    data_source_mock.validate_config_fields = Mock()
    data_source_mock.validate_config = AsyncMock(side_effect=error)
    data_source_mock.ping = AsyncMock()
    data_source_mock.close = AsyncMock()

    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])

    await create_and_run_service(
        JobSchedulingService, stop_after=SERVICE_TEST_STOP_GRACEFULLY
    )

    data_source_mock.validate_config_fields.assert_called()
    data_source_mock.validate_config.assert_awaited_once()
    data_source_mock.ping.assert_not_awaited()
    data_source_mock.close.assert_awaited_once()

    connector.error.assert_awaited_with(error)


@pytest.mark.asyncio
async def test_initial_loop_run_heartbeat_only_once(
    connector_index_mock, sync_job_index_mock, set_env
):
    connector = mock_connector(next_sync=None)
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [connector, connector, connector, connector]
    )  # to emulate 4 runs
    await create_and_run_service(JobSchedulingService)

    connector.prepare.assert_awaited()
    connector.heartbeat.assert_awaited()
    assert connector.heartbeat.call_count == 4
    # Only the first call to heartbeat should pass "True"
    assert connector.heartbeat.call_args_list[0].kwargs["force"] is True
    assert connector.heartbeat.call_args_list[1].kwargs["force"] is False
    assert connector.heartbeat.call_args_list[2].kwargs["force"] is False
    assert connector.heartbeat.call_args_list[3].kwargs["force"] is False
    connector.update_last_sync_scheduled_at_by_job_type.assert_not_awaited()
    sync_job_index_mock.create.assert_not_awaited()


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_run_when_validation_is_very_slow(
    get_source_klass_mock, connector_index_mock, set_env
):
    data_source_mock = Mock()

    def _source_klass(config):
        return data_source_mock

    async def _remote_validation():
        await asyncio.sleep(999)

    get_source_klass_mock.return_value = _source_klass

    data_source_mock.validate_config_fields = Mock()
    data_source_mock.validate_config = AsyncMock(side_effect=_remote_validation)
    data_source_mock.ping = AsyncMock()
    data_source_mock.close = AsyncMock()

    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    await create_and_run_service(
        JobSchedulingService, stop_after=SERVICE_TEST_STOP_AFTER_SECONDS
    )

    data_source_mock.validate_config_fields.assert_called()
    data_source_mock.validate_config.assert_awaited_once()
    data_source_mock.ping.assert_not_awaited()
    data_source_mock.close.assert_awaited_once()


def streaming_connector(
    position=None, last_sync_status=JobStatus.COMPLETED, selected_streams=None
):
    connector = mock_connector(service_type="fake_streaming")
    connector.id = "1"
    connector.selected_streams = selected_streams
    connector.streaming_sync_scheduling = {"enabled": True}
    connector.last_sync_status = last_sync_status
    connector.sync_cursor = {
        "checkpoint": {
            "streams": [{"stream": "t", "state": position, "complete": True}]
        }
    }
    return connector


async def keep_streaming_alive(
    connector, sync_job_index_mock, streaming_job_exists, failures=()
):
    sync_job_index_mock.streaming_sync_exists = AsyncMock(
        return_value=streaming_job_exists
    )
    sync_job_index_mock.recent_streaming_failures = AsyncMock(
        return_value=list(failures)
    )
    sync_job_index_mock.content_sync_waiting_or_running = AsyncMock(return_value=False)
    service = JobSchedulingService(load_config(CONFIG_FILE))
    service.sync_job_index = sync_job_index_mock
    await service._keep_streaming_sync_alive(connector)


@pytest.mark.asyncio
async def test_streaming_sync_is_created_after_a_full_sync_stored_a_position(
    sync_job_index_mock, set_env
):
    connector = streaming_connector(position={"offset": 1})
    await keep_streaming_alive(connector, sync_job_index_mock, False)

    sync_job_index_mock.create.assert_awaited_once_with(
        connector=connector,
        trigger_method=JobTriggerMethod.SCHEDULED,
        job_type=JobType.STREAMING,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "selected_streams, created",
    [
        (None, True),
        ([], False),
        ([{"name": "t", "sync_mode": "streaming"}], True),
        ([{"name": "t", "sync_mode": "full"}], False),
        # The position of a stream that is not streamed starts nothing.
        (
            [
                {"name": "t", "sync_mode": "full"},
                {"name": "other", "sync_mode": "streaming"},
            ],
            False,
        ),
    ],
)
async def test_streaming_sync_is_only_created_for_a_selection_with_a_streaming_stream(
    sync_job_index_mock, selected_streams, created, set_env
):
    connector = streaming_connector(
        position={"offset": 1}, selected_streams=selected_streams
    )
    await keep_streaming_alive(connector, sync_job_index_mock, False)

    assert sync_job_index_mock.create.await_count == int(created)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "position, last_sync_status, streaming_job_exists",
    [
        (None, JobStatus.COMPLETED, False),
        ({"offset": 1}, JobStatus.COMPLETED, True),
    ],
)
async def test_streaming_sync_is_not_created(
    sync_job_index_mock, position, last_sync_status, streaming_job_exists, set_env
):
    connector = streaming_connector(position, last_sync_status)
    await keep_streaming_alive(connector, sync_job_index_mock, streaming_job_exists)

    sync_job_index_mock.create.assert_not_awaited()


async def release_streaming(
    connector, sync_job_index_mock, streaming_job_exists=False, service=None
):
    sync_job_index_mock.streaming_sync_exists = AsyncMock(
        return_value=streaming_job_exists
    )
    service = service or JobSchedulingService(load_config(CONFIG_FILE))
    service.sync_job_index = sync_job_index_mock
    data_source = Mock(
        streaming_sync_enabled=True, release_streaming_resources=AsyncMock()
    )
    await service._release_streaming_resources(connector, data_source)
    return service, data_source.release_streaming_resources


def streaming_off(connector, selected_streams=None):
    connector.streaming_sync_scheduling = {"enabled": False}
    connector.selected_streams = selected_streams
    return connector


@pytest.mark.asyncio
async def test_streaming_resources_are_released_when_streaming_is_off(
    sync_job_index_mock, set_env
):
    connector = streaming_off(streaming_connector())

    service, released = await release_streaming(connector, sync_job_index_mock)
    released.assert_awaited_once()

    # Once per connector, the data source needs no reminder on every pass.
    _, released = await release_streaming(
        connector, sync_job_index_mock, service=service
    )
    released.assert_not_awaited()

    connector.streaming_sync_scheduling = {"enabled": True}
    _, released = await release_streaming(
        connector, sync_job_index_mock, service=service
    )
    released.assert_not_awaited()

    streaming_off(connector)
    _, released = await release_streaming(
        connector, sync_job_index_mock, service=service
    )
    released.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "enabled, selected_streams, streaming_job_exists, released",
    [
        (True, None, False, False),
        (False, None, True, False),
        (True, [], False, True),
        (False, [{"name": "t", "sync_mode": "streaming"}], False, False),
        (True, [{"name": "t", "sync_mode": "full"}], False, True),
        (True, [{"name": "t", "sync_mode": "full"}], True, False),
    ],
)
async def test_streaming_resources_are_kept_while_streaming_can_continue(
    sync_job_index_mock,
    enabled,
    selected_streams,
    streaming_job_exists,
    released,
    set_env,
):
    connector = streaming_connector(selected_streams=selected_streams)
    connector.streaming_sync_scheduling = {"enabled": enabled}

    _, release = await release_streaming(
        connector, sync_job_index_mock, streaming_job_exists
    )

    assert release.await_count == int(released)


@pytest.mark.asyncio
async def test_failing_release_of_streaming_resources_is_tried_again(
    sync_job_index_mock, set_env
):
    connector = streaming_off(streaming_connector())
    service = JobSchedulingService(load_config(CONFIG_FILE))
    service.sync_job_index = sync_job_index_mock
    sync_job_index_mock.streaming_sync_exists = AsyncMock(return_value=False)
    data_source = Mock(
        streaming_sync_enabled=True,
        release_streaming_resources=AsyncMock(side_effect=[ConnectionError, None]),
    )

    await service._release_streaming_resources(connector, data_source)
    await service._release_streaming_resources(connector, data_source)
    await service._release_streaming_resources(connector, data_source)

    assert data_source.release_streaming_resources.await_count == 2
    connector.log_warning.assert_called_once()


@pytest.mark.asyncio
async def test_sources_without_streaming_are_not_asked_to_release_anything(
    sync_job_index_mock, set_env
):
    connector = streaming_off(streaming_connector())
    service = JobSchedulingService(load_config(CONFIG_FILE))
    data_source = Mock(release_streaming_resources=AsyncMock())

    await service._release_streaming_resources(connector, data_source)

    data_source.release_streaming_resources.assert_not_awaited()


@pytest.mark.asyncio
async def test_streaming_sync_is_created_again_after_a_full_sync_failed(
    sync_job_index_mock, set_env
):
    """The position of the last completed full sync is still stored."""
    connector = streaming_connector({"offset": 1}, JobStatus.ERROR)
    await keep_streaming_alive(connector, sync_job_index_mock, False)

    sync_job_index_mock.create.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "seconds_since_failures, created",
    [
        # one failure: 15 seconds
        ([10], False),
        ([20], True),
        # three failures: 60 seconds
        ([40, 100, 200], False),
        ([70, 100, 200], True),
        # the delay stops growing at 15 minutes
        ([800, *range(900, 920)], False),
        ([1000, *range(1100, 1120)], True),
    ],
)
async def test_failed_streaming_sync_is_created_again_after_a_growing_delay(
    sync_job_index_mock, seconds_since_failures, created, set_env
):
    now = datetime.now(tz=timezone.utc)
    failures = [now - timedelta(seconds=seconds) for seconds in seconds_since_failures]

    await keep_streaming_alive(
        streaming_connector({"offset": 1}), sync_job_index_mock, False, failures
    )

    assert sync_job_index_mock.create.await_count == int(created)
