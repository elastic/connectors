#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.filtering.validation import FilteringValidationState
from connectors_sdk.source import ConfigurableFieldValueError, DataSourceConfiguration
from elasticsearch import ConflictError

from connectors.config import load_config
from connectors.es.client import License
from connectors.es.index import DocumentNotFoundError
from connectors.protocol import (
    DataSourceError,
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
    create_service,
    run_service_with_stop_after,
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
    draft_edited=False,
):
    connector = Mock()
    connector.id = "1"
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
    connector.filtering.get_draft_filter.return_value.has_validation_state = Mock(
        return_value=draft_edited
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
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)
    service.data_source_check_interval = 0
    await run_service_with_stop_after(service, SERVICE_TEST_STOP_AFTER_SECONDS)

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


def scheduling_service(connector_index_mock, sync_job_index_mock):
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)
    service.running = True
    service.connector_index = connector_index_mock
    service.sync_job_index = sync_job_index_mock
    return service


def mock_data_source(get_source_klass_mock, ping_error=None):
    data_source = Mock()
    data_source.validate_config = AsyncMock()
    data_source.ping = AsyncMock(side_effect=ping_error)
    data_source.close = AsyncMock()
    get_source_klass_mock.return_value = Mock(return_value=data_source)
    return data_source


def test_data_source_check_keeps_its_rate_by_default(set_env):
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)

    assert service.data_source_check_interval == 30


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_data_source_is_checked_once_per_interval(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock)
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector()

    for _ in range(10):
        await service._schedule(connector)

    data_source.validate_config.assert_awaited_once()
    data_source.ping.assert_awaited_once()
    connector.validate_filtering.assert_awaited_once()
    connector.connected.assert_awaited_once()
    assert connector.prepare.await_count == 10
    assert connector.next_sync.call_count == 10 * len(JOB_TYPES)

    with patch(
        "connectors.services.job_scheduling.time.monotonic",
        return_value=time.monotonic() + service.data_source_check_interval,
    ):
        await service._schedule(connector)

    assert data_source.ping.await_count == 2


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_data_source_is_checked_per_connector(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock)
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    first, second = mock_connector(), mock_connector()
    second.id = "2"

    await service._schedule(first)
    await service._schedule(second)
    await service._schedule(first)

    assert data_source.ping.await_count == 2


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_changed_configuration_is_checked_right_away(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock)
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector()

    await service._schedule(connector)
    await service._schedule(connector)
    connector.status = Status.CONFIGURED
    await service._schedule(connector)

    assert data_source.ping.await_count == 2


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_edited_sync_rules_are_validated_right_away(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock)
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector()

    await service._schedule(connector)
    draft = connector.filtering.get_draft_filter.return_value
    draft.has_validation_state.return_value = True
    await service._schedule(connector)

    assert data_source.ping.await_count == 2
    assert connector.validate_filtering.await_count == 2
    draft.has_validation_state.assert_called_with(FilteringValidationState.EDITED)


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_failed_check_is_not_repeated_for_edited_sync_rules(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock, ping_error=Exception("down"))
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector(draft_edited=True)

    for _ in range(5):
        await service._schedule(connector)

    data_source.ping.assert_awaited_once()
    connector.error.assert_awaited_once()


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_nothing_is_scheduled_until_a_failed_check_passes(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock, ping_error=Exception("down"))
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector(next_sync=datetime.now(timezone.utc))

    await service._schedule(connector)
    await service._schedule(connector)

    sync_job_index_mock.create.assert_not_awaited()

    data_source.ping.side_effect = None
    with patch(
        "connectors.services.job_scheduling.time.monotonic",
        return_value=time.monotonic() + service.data_source_check_interval,
    ):
        await service._schedule(connector)

    assert sync_job_index_mock.create.await_count == len(JOB_TYPES)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [Status.CREATED, Status.NEEDS_CONFIGURATION])
async def test_waiting_for_setup_is_logged_once_per_interval(
    status, connector_index_mock, sync_job_index_mock, set_env
):
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector(status=status)

    for _ in range(5):
        await service._schedule(connector)

    connector.log_info.assert_called_once()

    with patch(
        "connectors.services.job_scheduling.time.monotonic",
        return_value=time.monotonic() + service.data_source_check_interval,
    ):
        await service._schedule(connector)

    assert connector.log_info.call_count == 2


@pytest.mark.asyncio
async def test_failed_poll_waits_longer(connector_index_mock, set_env):
    connector_index_mock.supported_connectors.side_effect = Exception("no index")
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)
    service.idling = 3
    service.idling_after_error = 30
    service._sleeps.sleep = AsyncMock(side_effect=lambda _: service.stop())

    await service.run()

    service._sleeps.sleep.assert_awaited_once_with(30)


@pytest.mark.asyncio
async def test_successful_poll_waits_for_idling(connector_index_mock, set_env):
    connector_index_mock.supported_connectors.return_value = AsyncIterator([])
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)
    service.idling = 3
    service.idling_after_error = 30
    service._sleeps.sleep = AsyncMock(side_effect=lambda _: service.stop())

    await service.run()

    service._sleeps.sleep.assert_awaited_once_with(3)


def test_explicit_long_idling_also_applies_after_an_error(set_env):
    config = load_config(CONFIG_FILE)
    config["service"]["idling"] = 120

    service = JobSchedulingService(config)

    assert service.idling_after_error == 120


async def _fail_recheck_by_ping_then_close(data_source, connector):
    data_source.ping.side_effect = Exception("down")
    data_source.close.side_effect = Exception("can't close")


async def _fail_recheck_by_status_write(data_source, connector):
    data_source.ping.side_effect = Exception("down")
    connector.error.side_effect = Exception("write refused")


async def _fail_recheck_by_cancellation(data_source, connector):
    data_source.ping.side_effect = asyncio.CancelledError()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fail_recheck",
    [
        _fail_recheck_by_ping_then_close,
        _fail_recheck_by_status_write,
        _fail_recheck_by_cancellation,
    ],
)
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_passed_check_does_not_outlive_a_recheck_that_did_not_pass(
    get_source_klass_mock,
    fail_recheck,
    connector_index_mock,
    sync_job_index_mock,
    set_env,
):
    data_source = mock_data_source(get_source_klass_mock)
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector()

    await service._schedule(connector)

    connector.status = Status.CONFIGURED
    await fail_recheck(data_source, connector)
    try:
        await service._schedule(connector)
    except (Exception, asyncio.CancelledError):
        pass

    connector.status = Status.ERROR
    connector.next_sync.return_value = datetime.now(timezone.utc)
    await service._schedule(connector)

    assert data_source.ping.await_count == 2
    sync_job_index_mock.create.assert_not_awaited()


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_close_failure_does_not_fail_a_check_that_passed(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock)
    data_source.close.side_effect = Exception("can't close")
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector(next_sync=datetime.now(timezone.utc))

    await service._schedule(connector)

    connector.connected.assert_awaited_once()
    connector.error.assert_not_awaited()
    connector.log_warning.assert_called_once()
    assert sync_job_index_mock.create.await_count == len(JOB_TYPES)


def stop_after_polls(service, polls):
    def _sleep(_):
        if service._sleeps.sleep.await_count >= polls:
            service.stop()

    service._sleeps.sleep = AsyncMock(side_effect=_sleep)


@pytest.mark.asyncio
async def test_failed_scheduling_waits_for_idling_after_error(
    connector_index_mock, set_env
):
    failing, healthy = mock_connector(), mock_connector()
    healthy.id = "2"
    failing.heartbeat.side_effect = Exception("write refused")
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [failing, healthy], reusable=True
    )
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)
    service.idling = 3
    service.idling_after_error = 30
    stop_after_polls(service, 5)

    await service.run()

    assert failing.prepare.await_count == 1
    assert healthy.prepare.await_count == 5
    assert [call.args for call in service._sleeps.sleep.await_args_list] == [(3,)] * 5

    stop_after_polls(service, 1)
    with patch(
        "connectors.services.job_scheduling.time.monotonic",
        return_value=time.monotonic() + service.idling_after_error,
    ):
        await service.run()

    assert failing.prepare.await_count == 2


@pytest.mark.asyncio
async def test_schedule_is_checked_from_before_the_failure_once_scheduling_recovers(
    connector_index_mock, set_env
):
    connector = mock_connector()
    connector.heartbeat.side_effect = Exception("write refused")
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [connector], reusable=True
    )
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)
    service.idling = 3
    service.idling_after_error = 30
    before_failure = service.last_wake_up_time
    stop_after_polls(service, 4)
    await service.run()

    assert service.last_wake_up_time > before_failure
    assert service._unscheduled_since == {connector.id: before_failure}

    connector.heartbeat.side_effect = None
    service._try_schedule_sync = AsyncMock(wraps=service._try_schedule_sync)
    stop_after_polls(service, 1)
    with patch(
        "connectors.services.job_scheduling.time.monotonic",
        return_value=time.monotonic() + service.idling_after_error,
    ):
        await service.run()

    assert connector.next_sync.call_args_list[0].args[1] == before_failure
    assert service._unscheduled_since == {}


async def _hang(*_):
    await asyncio.Event().wait()


async def _yield(*_):
    await asyncio.sleep(0)


def service_with_slots(slots):
    config = load_config(CONFIG_FILE)
    config["service"]["max_concurrent_scheduling_tasks"] = slots
    return create_service(JobSchedulingService, config=config)


def mock_connectors(count):
    connectors = [mock_connector() for _ in range(count)]
    for number, connector in enumerate(connectors):
        connector.id = str(number)
    return connectors


@pytest.mark.asyncio
async def test_every_connector_is_scheduled_on_every_poll_with_fewer_slots(
    connector_index_mock, set_env
):
    connectors = mock_connectors(10)
    for connector in connectors:
        connector.prepare.side_effect = _yield
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        connectors, reusable=True
    )
    service = service_with_slots(2)
    running = 0
    most_running = 0
    schedule = service._schedule

    async def _schedule(connector):
        nonlocal running, most_running
        running += 1
        most_running = max(most_running, running)
        try:
            await schedule(connector)
        finally:
            running -= 1

    service._schedule = _schedule
    stop_after_polls(service, 3)

    await service.run()

    assert [connector.prepare.await_count for connector in connectors] == [3] * 10
    assert most_running == 2


@pytest.mark.asyncio
async def test_stop_ends_a_poll_that_waits_for_a_slot(connector_index_mock, set_env):
    hanging, waiting, last = mock_connectors(3)
    started = asyncio.Event()

    async def _start_and_hang(*_):
        started.set()
        await _hang()

    hanging.prepare.side_effect = _start_and_hang
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [hanging, waiting, last]
    )
    service = service_with_slots(1)
    service._sleeps.sleep = AsyncMock()
    run = asyncio.create_task(service.run())
    await started.wait()

    service.stop()
    await asyncio.wait_for(run, timeout=1)

    waiting.prepare.assert_not_awaited()
    last.prepare.assert_not_awaited()
    service._sleeps.sleep.assert_not_awaited()
    assert len(service.schedule_tasks_pool) == 0


@pytest.mark.asyncio
async def test_schedule_is_checked_from_when_the_previous_poll_started(
    connector_index_mock, set_env
):
    connector = mock_connector()
    checked_at = []
    connector.prepare.side_effect = lambda *_: checked_at.append(
        datetime.now(timezone.utc)
    )
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [connector], reusable=True
    )
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)
    stop_after_polls(service, 2)

    await service.run()

    assert connector.next_sync.call_args_list[-1].args[1] <= checked_at[0]


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_data_source_check_that_hangs_fails_after_the_timeout(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock)
    data_source.validate_config.side_effect = _hang
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    service.data_source_check_timeout = 0.01
    connector = mock_connector(next_sync=datetime.now(timezone.utc))

    await service._schedule(connector)

    data_source.ping.assert_not_awaited()
    data_source.close.assert_awaited_once()
    connector.connected.assert_not_awaited()
    connector.error.assert_awaited_once()
    assert "timed out after 0.01 seconds" in str(connector.error.await_args.args[0])
    assert service._data_source_checks[connector.id][1] is False
    sync_job_index_mock.create.assert_not_awaited()


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_timeout_of_the_data_source_itself_keeps_its_error(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    error = TimeoutError("no answer from the data source")
    mock_data_source(get_source_klass_mock, ping_error=error)
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector()

    await service._schedule(connector)

    connector.error.assert_awaited_once_with(error)


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_close_that_hangs_does_not_keep_the_check_running(
    get_source_klass_mock, connector_index_mock, sync_job_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock)
    data_source.close.side_effect = _hang
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    service.data_source_check_timeout = 0.01
    connector = mock_connector()

    await service._schedule(connector)

    connector.connected.assert_awaited_once()
    connector.log_warning.assert_called_once()


@pytest.mark.asyncio
async def test_disabled_scheduling_does_not_reload_the_connector(
    connector_index_mock, sync_job_index_mock, set_env
):
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector.sync_scheduling_enabled = Mock(return_value=False)

    await service._try_schedule_sync(connector, JobType.FULL)

    connector.sync_scheduling_enabled.assert_called_once_with(JobType.FULL)
    connector.reload.assert_not_awaited()
    connector.update_last_sync_scheduled_at_by_job_type.assert_not_awaited()
    sync_job_index_mock.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_connector_is_reloaded_once_for_job_types_that_are_not_due(
    connector_index_mock, sync_job_index_mock, set_env
):
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector(
        service_type="fake_with_incremental", incremental_sync_enabled=True
    )

    await service._schedule(connector)

    assert connector.next_sync.call_count == 3
    assert connector.reload.await_count == 1


@pytest.mark.asyncio
async def test_connector_is_reloaded_after_a_sync_is_scheduled(
    connector_index_mock, sync_job_index_mock, set_env
):
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector(
        service_type="fake_with_incremental",
        next_sync=datetime.now(timezone.utc),
        incremental_sync_enabled=True,
    )

    await service._schedule(connector)

    assert sync_job_index_mock.create.await_count == 3
    assert connector.reload.await_count == 3


@pytest.mark.asyncio
async def test_connector_is_reloaded_after_a_disabled_job_type(
    connector_index_mock, sync_job_index_mock, set_env
):
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector()
    connector.sync_scheduling_enabled = Mock(
        side_effect=lambda job_type: job_type == JobType.FULL
    )

    await service._schedule(connector)

    assert connector.reload.await_count == 1


@pytest.mark.asyncio
async def test_conflicting_write_reloads_a_connector_that_was_not_reloaded(
    connector_index_mock, sync_job_index_mock, set_env
):
    service = scheduling_service(connector_index_mock, sync_job_index_mock)
    connector = mock_connector(next_sync=datetime.now(timezone.utc))
    connector.update_last_sync_scheduled_at_by_job_type.side_effect = [
        ConflictError(message="changed", meta=None, body={}),
        None,
    ]

    await service._try_schedule_sync(connector, JobType.FULL, reload=False)

    assert connector.reload.await_count == 1
    sync_job_index_mock.create.assert_awaited_once()


@pytest.mark.asyncio
async def test_scheduling_that_recovers_is_polled_at_idling_again(
    connector_index_mock, set_env
):
    connector = mock_connector()
    connector.heartbeat.side_effect = Exception("write refused")
    connector_index_mock.supported_connectors.return_value = AsyncIterator(
        [connector], reusable=True
    )
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)
    service.idling = 3
    service.idling_after_error = 30
    stop_after_polls(service, 1)
    await service.run()

    connector.heartbeat.side_effect = None
    stop_after_polls(service, 3)
    with patch(
        "connectors.services.job_scheduling.time.monotonic",
        return_value=time.monotonic() + service.idling_after_error,
    ):
        await service.run()

    assert connector.prepare.await_count == 4


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_state_of_a_connector_that_is_gone_is_dropped(
    get_source_klass_mock, connector_index_mock, set_env
):
    data_source = mock_data_source(get_source_klass_mock)
    staying, leaving = mock_connector(), mock_connector()
    leaving.id = "2"
    waiting = mock_connector(status=Status.NEEDS_CONFIGURATION)
    waiting.id = "3"
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)

    async def poll(connectors):
        connector_index_mock.supported_connectors.return_value = AsyncIterator(
            connectors
        )
        stop_after_polls(service, 1)
        await service.run()

    await poll([staying, leaving, waiting])

    assert set(service._data_source_checks) == {"1", "2"}
    assert set(service._waiting_for_setup_logged_at) == {"3"}

    await poll([staying])

    assert set(service._data_source_checks) == {"1"}
    assert service._waiting_for_setup_logged_at == {}
    assert data_source.ping.await_count == 2

    await poll([staying, leaving])

    assert data_source.ping.await_count == 3
    assert set(service._data_source_checks) == {"1", "2"}


@pytest.mark.asyncio
@patch("connectors.services.job_scheduling.get_source_klass")
async def test_state_is_kept_when_the_poll_fails(
    get_source_klass_mock, connector_index_mock, set_env
):
    mock_data_source(get_source_klass_mock)
    connector = mock_connector()
    service = create_service(JobSchedulingService, config_file=CONFIG_FILE)
    connector_index_mock.supported_connectors.return_value = AsyncIterator([connector])
    stop_after_polls(service, 1)
    await service.run()

    connector_index_mock.supported_connectors.side_effect = Exception("no index")
    stop_after_polls(service, 1)
    await service.run()

    assert set(service._data_source_checks) == {"1"}
