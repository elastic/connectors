#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
from unittest.mock import ANY, AsyncMock, Mock, patch

import pytest
from elasticsearch import (
    ApiError,
    ConflictError,
)
from elasticsearch import (
    AuthorizationException as ElasticAuthorizationException,
)
from elasticsearch import (
    NotFoundError as ElasticNotFoundError,
)

from connectors.es.client import License
from connectors.es.index import DocumentNotFoundError
from connectors.filtering.validation import InvalidFilteringError
from connectors.protocol import Filter, JobStatus, JobType, Pipeline
from connectors.protocol.connectors import ProtocolError
from connectors.source import BaseDataSource
from connectors.sync_job_runner import (
    ApiKeyNotFoundError,
    SyncJobRunner,
    SyncJobStartError,
)
from tests.commons import AsyncIterator

SEARCH_INDEX_NAME = "search-mysql"
ACCESS_CONTROL_INDEX_NAME = ".search-acl-filter-search-mysql"
TOTAL_DOCUMENT_COUNT = 100
SYNC_CURSOR = {"foo": "bar"}


def mock_connector():
    connector = Mock()
    connector.id = "1"
    connector.index_name = SEARCH_INDEX_NAME
    connector.acl_index_name = ACCESS_CONTROL_INDEX_NAME
    connector.last_sync_status = JobStatus.COMPLETED
    connector.features.sync_rules_enabled.return_value = True
    connector.features.incremental_sync_enabled.return_value = True
    connector.features.native_connector_api_keys_enabled.return_value = True
    connector.sync_cursor = SYNC_CURSOR
    connector.document_count = AsyncMock(return_value=TOTAL_DOCUMENT_COUNT)
    connector.sync_starts = AsyncMock(return_value=True)
    connector.sync_done = AsyncMock()
    connector.reload = AsyncMock()
    connector.native = True

    return connector


def mock_sync_job(job_type, index_name):
    sync_job = Mock()
    sync_job.id = "1"
    sync_job.configuration = {}
    sync_job.service_type = "mysql"
    sync_job.index_name = index_name
    sync_job.status = JobStatus.IN_PROGRESS
    sync_job.job_type = job_type
    sync_job.pipeline = Pipeline({})
    sync_job.filtering = Filter()
    sync_job.is_content_sync = Mock(
        return_value=job_type in (JobType.FULL, JobType.INCREMENTAL)
    )
    sync_job.claim = AsyncMock()
    sync_job.done = AsyncMock()
    sync_job.fail = AsyncMock()
    sync_job.cancel = AsyncMock()
    sync_job.suspend = AsyncMock()
    sync_job.reload = AsyncMock()
    sync_job.validate_filtering = AsyncMock()
    sync_job.update_metadata = AsyncMock()

    return sync_job


def create_runner(
    source_changed=True,
    source_available=True,
    validate_config_exception=None,
    job_type=JobType.FULL,
    index_name=SEARCH_INDEX_NAME,
    sync_cursor=SYNC_CURSOR,
    connector=None,
    service_config=None,
    es_config=None,
):
    source_klass = Mock()
    data_provider = Mock()
    data_provider.tweak_bulk_options = Mock()
    data_provider.changed = AsyncMock(return_value=source_changed)
    data_provider.set_features = Mock()
    data_provider.validate_config_fields = Mock()
    data_provider.validate_config = AsyncMock(side_effect=validate_config_exception)
    data_provider.ping = AsyncMock()
    if not source_available:
        data_provider.ping.side_effect = Exception()
    data_provider.sync_cursor = Mock(return_value=sync_cursor)
    data_provider.close = AsyncMock()

    # mock get_docs_incrementally to not rely on a call to `execute`
    data_provider.get_docs_incrementally = Mock()
    data_provider.get_docs_incrementally.__func__ = Mock()

    source_klass.return_value = data_provider

    sync_job = mock_sync_job(job_type=job_type, index_name=index_name)
    if not connector:
        connector = mock_connector()

    es_config = es_config if es_config is not None else {}
    service_config = service_config if service_config is not None else {}

    return SyncJobRunner(
        source_klass=source_klass,
        sync_job=sync_job,
        connector=connector,
        es_config=es_config,
        service_config=service_config,
    )


@pytest.fixture(autouse=True)
def sync_orchestrator_mock():
    with patch(
        "connectors.sync_job_runner.SyncOrchestrator"
    ) as sync_orchestrator_klass_mock:
        sync_orchestrator_mock = Mock()
        sync_orchestrator_mock.prepare_content_index = AsyncMock()
        sync_orchestrator_mock.async_bulk = AsyncMock()
        sync_orchestrator_mock.done = Mock(return_value=True)
        sync_orchestrator_mock.get_error = Mock(return_value=None)
        sync_orchestrator_mock.cancel = AsyncMock()
        sync_orchestrator_mock.ingestion_stats = Mock(return_value={})
        sync_orchestrator_mock.close = AsyncMock()
        sync_orchestrator_mock.has_active_license_enabled = AsyncMock(
            return_value=(True, License.PLATINUM)
        )
        sync_orchestrator_klass_mock.return_value = sync_orchestrator_mock

        yield sync_orchestrator_mock


@pytest.fixture(autouse=True)
def es_management_client_mock():
    with patch(
        "connectors.sync_job_runner.ESManagementClient"
    ) as es_management_client_klass_mock:
        es_management_client_mock = Mock()
        es_management_client_mock.get_connector_secret = AsyncMock(
            return_value="my-secret"
        )
        es_management_client_mock.close = AsyncMock()
        es_management_client_klass_mock.return_value = es_management_client_mock

        yield es_management_client_mock


def create_runner_yielding_docs(docs=None):
    if docs is None:
        docs = []

    sync_job_runner = create_runner()

    # initialize explicitly to not rely on a call to `execute`
    data_provider = Mock()
    data_provider.get_docs.return_value = AsyncIterator(docs)
    sync_job_runner.data_provider = data_provider

    return sync_job_runner


@pytest.mark.asyncio
async def test_connector_content_sync_starts_fail():
    sync_job_runner = create_runner()

    # Do nothing in the first call, and the last_sync_status is set to `in_progress` by another instance in the subsequent calls
    def _reset_last_sync_status():
        if sync_job_runner.connector.reload.await_count > 1:
            sync_job_runner.connector.last_sync_status = JobStatus.IN_PROGRESS

    sync_job_runner.connector.reload.side_effect = _reset_last_sync_status
    sync_job_runner.connector.sync_starts.side_effect = ConflictError(
        message="This is an error message from test_connector_sync_starts_fail",
        meta=None,
        body={},
    )

    with pytest.raises(SyncJobStartError):
        await sync_job_runner.execute()

    assert sync_job_runner.sync_orchestrator is None
    sync_job_runner.connector.sync_starts.assert_awaited()
    sync_job_runner.sync_job.claim.assert_not_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_not_awaited()


@pytest.mark.asyncio
async def test_connector_access_control_sync_starts_fail():
    sync_job_runner = create_runner(job_type=JobType.ACCESS_CONTROL)

    # Do nothing in the first call, and the last_access_control_sync_status is set to `in_progress` by another instance in the subsequent calls
    def _reset_last_sync_status():
        if sync_job_runner.connector.reload.await_count > 1:
            sync_job_runner.connector.last_access_control_sync_status = (
                JobStatus.IN_PROGRESS
            )

    sync_job_runner.connector.reload.side_effect = _reset_last_sync_status
    sync_job_runner.connector.sync_starts.side_effect = ConflictError(
        message="This is an error message from test_connector_sync_starts_fail",
        meta=None,
        body={},
    )

    with pytest.raises(SyncJobStartError):
        await sync_job_runner.execute()

    assert sync_job_runner.sync_orchestrator is None
    sync_job_runner.connector.sync_starts.assert_awaited_with(JobType.ACCESS_CONTROL)
    sync_job_runner.sync_job.claim.assert_not_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_not_awaited()


@pytest.mark.asyncio
async def test_connector_incremental_sync_job_starts_fail():
    connector = mock_connector()
    # disable incremental sync
    connector.features.incremental_sync_enabled.return_value = False

    sync_job_runner = create_runner(job_type=JobType.INCREMENTAL, connector=connector)

    await sync_job_runner.execute()

    sync_job_runner.connector.sync_starts.assert_awaited()
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()


@pytest.mark.asyncio
async def test_connector_content_claim_fails():
    sync_job_runner = create_runner()

    # Do nothing in the first call, and the last_sync_status is set to `in_progress` by another instance in the subsequent calls
    def _reset_last_sync_status():
        if sync_job_runner.connector.reload.await_count > 1:
            sync_job_runner.connector.last_sync_status = JobStatus.IN_PROGRESS

    sync_job_runner.connector.reload.side_effect = _reset_last_sync_status
    sync_job_runner.sync_job.claim.side_effect = ProtocolError("mocking failed claim")

    await sync_job_runner.execute()

    assert sync_job_runner.sync_orchestrator is None
    sync_job_runner.connector.sync_starts.assert_awaited()
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited()


@pytest.mark.parametrize(
    "job_type, sync_cursor_to_claim, sync_cursor_to_update",
    [
        (JobType.FULL, None, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None, None),
    ],
)
@pytest.mark.asyncio
async def test_source_not_changed(
    job_type, sync_cursor_to_claim, sync_cursor_to_update
):
    sync_job_runner = create_runner(source_changed=False, job_type=job_type)
    await sync_job_runner.execute()

    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }

    assert sync_job_runner.sync_orchestrator is None
    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited_with(sync_cursor=sync_cursor_to_claim)
    sync_job_runner.sync_job.done.assert_awaited_with(ingestion_stats=ingestion_stats)
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor_to_update
    )


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
async def test_source_invalid_config(job_type, sync_cursor):
    sync_job_runner = create_runner(
        job_type=job_type,
        validate_config_exception=Exception(),
        sync_cursor=sync_cursor,
    )
    await sync_job_runner.execute()

    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }

    assert sync_job_runner.sync_orchestrator is None
    sync_job_runner.connector.sync_starts.assert_awaited()
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        ANY, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
async def test_source_not_available(job_type, sync_cursor):
    sync_job_runner = create_runner(
        job_type=job_type, source_available=False, sync_cursor=sync_cursor
    )
    await sync_job_runner.execute()

    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }

    assert sync_job_runner.sync_orchestrator is None
    sync_job_runner.connector.sync_starts.assert_awaited()
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        ANY, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )


@pytest.mark.parametrize("job_type", [JobType.FULL, JobType.INCREMENTAL])
@pytest.mark.asyncio
async def test_invalid_filtering(job_type, sync_orchestrator_mock):
    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats

    sync_job_runner = create_runner(job_type=job_type)
    sync_job_runner.sync_job.validate_filtering.side_effect = InvalidFilteringError()
    await sync_job_runner.execute()

    sync_job_runner.connector.sync_starts.assert_awaited()
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        ANY, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=SYNC_CURSOR
    )
    sync_job_runner.sync_orchestrator.cancel.assert_called_once()


@pytest.mark.asyncio
async def test_invalid_filtering_access_control_sync_still_executed(
    sync_orchestrator_mock,
):
    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats

    sync_job_runner = create_runner(job_type=JobType.ACCESS_CONTROL)
    sync_job_runner.sync_job.validate_filtering.side_effect = InvalidFilteringError()

    await sync_job_runner.execute()

    sync_job_runner.connector.sync_starts.assert_awaited_with(JobType.ACCESS_CONTROL)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_job.done.assert_awaited()
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=None
    )
    sync_job_runner.sync_orchestrator.cancel.assert_called_once()


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
async def test_async_bulk_error(job_type, sync_cursor, sync_orchestrator_mock):
    error = "something wrong"
    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
    }
    sync_orchestrator_mock.get_error.return_value = error
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_job_runner = create_runner(job_type=job_type, sync_cursor=sync_cursor)
    await sync_job_runner.execute()

    ingestion_stats["total_document_count"] = TOTAL_DOCUMENT_COUNT

    sync_job_runner.connector.sync_starts.assert_awaited()
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        error, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )
    sync_job_runner.sync_orchestrator.cancel.assert_called_once()


@pytest.mark.asyncio
async def test_access_control_sync_fails_with_insufficient_license(
    sync_orchestrator_mock,
):
    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }

    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_orchestrator_mock.has_active_license_enabled.return_value = (
        False,
        License.BASIC,
    )

    sync_job_runner = create_runner(job_type=JobType.ACCESS_CONTROL)
    await sync_job_runner.execute()

    sync_job_runner.connector.sync_starts.assert_awaited_with(JobType.ACCESS_CONTROL)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_not_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        ANY, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=None
    )
    sync_job_runner.sync_orchestrator.cancel.assert_called_once()


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
async def test_sync_job_runner(job_type, sync_cursor, sync_orchestrator_mock):
    ingestion_stats = {
        "indexed_document_count": 25,
        "indexed_document_volume": 30,
        "deleted_document_count": 20,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_job_runner = create_runner(job_type=job_type, sync_cursor=sync_cursor)
    await sync_job_runner.execute()

    ingestion_stats["total_document_count"] = TOTAL_DOCUMENT_COUNT

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.done.assert_awaited_with(ingestion_stats=ingestion_stats)
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )
    sync_job_runner.sync_orchestrator.cancel.assert_called_once()


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
async def test_sync_job_runner_suspend(job_type, sync_cursor, sync_orchestrator_mock):
    ingestion_stats = {
        "indexed_document_count": 25,
        "indexed_document_volume": 30,
        "deleted_document_count": 20,
    }
    sync_orchestrator_mock.done.return_value = False
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_job_runner = create_runner(job_type=job_type, sync_cursor=sync_cursor)
    task = asyncio.create_task(sync_job_runner.execute())
    asyncio.get_event_loop().call_later(0.1, task.cancel)
    await task

    ingestion_stats["total_document_count"] = TOTAL_DOCUMENT_COUNT

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_awaited_with(
        ingestion_stats=ingestion_stats
    )
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )
    sync_job_runner.sync_orchestrator.cancel.assert_called_once()


@patch("connectors.sync_job_runner.ES_ID_SIZE_LIMIT", 1)
@pytest.mark.asyncio
async def test_prepare_docs_when_original_id_and_hashed_id_too_long_then_skip_doc():
    _id_too_long = "ab"

    sync_job_runner = create_runner_yielding_docs(docs=[({"_id": _id_too_long}, None)])
    sync_job_runner.source_klass.hash_id.return_value = _id_too_long

    docs = []
    async for doc, _, _ in sync_job_runner.prepare_docs():
        docs.append(doc)

    assert len(docs) == 0


@pytest.mark.asyncio
async def test_prepare_docs_adds_the_pipeline_settings():
    sync_job_runner = create_runner_yielding_docs(docs=[({"_id": "1"}, None)])
    sync_job_runner.sync_job.pipeline = Pipeline(
        {"name": "my-pipeline", "extract_binary_content": False}
    )

    docs = [doc async for doc, _, _ in sync_job_runner.prepare_docs()]

    assert docs == [
        {
            "_id": "1",
            "_extract_binary_content": False,
            "_reduce_whitespace": True,
            "_run_ml_inference": True,
        }
    ]


@pytest.mark.asyncio
async def test_prepare_docs_without_a_pipeline_leaves_the_pipeline_settings_out():
    sync_job_runner = create_runner_yielding_docs(docs=[({"_id": "1"}, None)])
    sync_job_runner.sync_job.pipeline = Pipeline({"name": "_none"})

    docs = [doc async for doc, _, _ in sync_job_runner.prepare_docs()]

    assert docs == [{"_id": "1"}]


@patch("connectors.sync_job_runner.ES_ID_SIZE_LIMIT", 10)
@pytest.mark.parametrize("_id", ["ab", 1, 1.5])
@pytest.mark.asyncio
async def test_prepare_docs_when_original_id_below_limit_then_yield_doc_with_original_id(
    _id,
):
    sync_job_runner = create_runner_yielding_docs(docs=[({"_id": _id}, None)])

    docs = []
    async for doc, _, _ in sync_job_runner.prepare_docs():
        docs.append(doc)

    assert len(docs) == 1
    assert docs[0]["_id"] == _id


@patch("connectors.sync_job_runner.ES_ID_SIZE_LIMIT", 3)
@pytest.mark.asyncio
async def test_prepare_docs_when_original_id_above_limit_and_hashed_id_below_limit_then_yield_doc_with_hashed_id():
    _id_too_long = "abcd"
    hashed_id = "a"

    sync_job_runner = create_runner_yielding_docs(docs=[({"_id": _id_too_long}, None)])
    sync_job_runner.source_klass.hash_id.return_value = hashed_id

    docs = []
    async for doc, _, _ in sync_job_runner.prepare_docs():
        docs.append(doc)

    assert len(docs) == 1
    assert docs[0]["_id"] == hashed_id


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
@patch("connectors.sync_job_runner.JOB_REPORTING_INTERVAL", 0)
@patch("connectors.sync_job_runner.JOB_CHECK_INTERVAL", 0)
async def test_sync_job_runner_reporting_metadata(
    job_type, sync_cursor, sync_orchestrator_mock
):
    ingestion_stats = {
        "indexed_document_count": 15,
        "indexed_document_volume": 230,
        "deleted_document_count": 10,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_orchestrator_mock.done.return_value = False
    sync_job_runner = create_runner(job_type=job_type, sync_cursor=sync_cursor)
    task = asyncio.create_task(sync_job_runner.execute())
    asyncio.get_event_loop().call_later(0.1, task.cancel)
    await task

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.update_metadata.assert_awaited_with(
        ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_awaited_with(
        ingestion_stats=ingestion_stats | {"total_document_count": TOTAL_DOCUMENT_COUNT}
    )
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )


@pytest.mark.asyncio
async def test_update_ingestion_stats_survives_transient_errors():
    # Transient ES errors must not permanently stop last_seen updates.
    sync_job_runner = create_runner()
    sync_job_runner.sync_orchestrator = Mock()
    sync_job_runner.sync_orchestrator.ingestion_stats.return_value = {
        "indexed_document_count": 1,
        "indexed_document_volume": 1,
        "deleted_document_count": 0,
    }
    sync_job_runner.reload_sync_job = AsyncMock(return_value=True)
    sync_job_runner.sync_job.update_metadata = AsyncMock(
        side_effect=[
            ProtocolError("connection timeout"),
            None,
            asyncio.CancelledError(),
        ]
    )
    sync_job_runner.sync_job.log_warning = Mock()

    with pytest.raises(asyncio.CancelledError):
        await sync_job_runner.update_ingestion_stats(interval=0)

    assert sync_job_runner.sync_job.update_metadata.await_count == 3
    sync_job_runner.sync_job.log_warning.assert_called()
    _, kwargs = sync_job_runner.sync_job.log_warning.call_args
    assert kwargs.get("exc_info") is True


@pytest.mark.asyncio
async def test_update_ingestion_stats_survives_reload_errors():
    sync_job_runner = create_runner()
    sync_job_runner.sync_orchestrator = Mock()
    sync_job_runner.sync_orchestrator.ingestion_stats.return_value = {
        "indexed_document_count": 1,
        "indexed_document_volume": 1,
        "deleted_document_count": 0,
    }
    sync_job_runner.reload_sync_job = AsyncMock(
        side_effect=[
            ApiError(503, meta=Mock(), body="error"),
            True,
        ]
    )
    sync_job_runner.sync_job.update_metadata = AsyncMock(
        side_effect=asyncio.CancelledError()
    )
    sync_job_runner.sync_job.log_warning = Mock()

    with pytest.raises(asyncio.CancelledError):
        await sync_job_runner.update_ingestion_stats(interval=0)

    assert sync_job_runner.reload_sync_job.await_count == 2
    sync_job_runner.sync_job.update_metadata.assert_awaited_once()
    sync_job_runner.sync_job.log_warning.assert_called_once()
    _, kwargs = sync_job_runner.sync_job.log_warning.call_args
    assert kwargs.get("exc_info") is True


@pytest.mark.asyncio
@patch("connectors.sync_job_runner.JOB_REPORTING_INTERVAL", 0)
@patch("connectors.sync_job_runner.JOB_CHECK_INTERVAL", 0)
async def test_sync_job_runner_survives_transient_check_job_errors(
    sync_orchestrator_mock,
):
    ingestion_stats = {
        "indexed_document_count": 1,
        "indexed_document_volume": 1,
        "deleted_document_count": 0,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_orchestrator_mock.done.side_effect = [False, False, True]
    sync_job_runner = create_runner()
    sync_job_runner.sync_job.log_warning = Mock()

    check_job_calls = 0

    async def check_job_side_effect():
        nonlocal check_job_calls
        check_job_calls += 1
        if check_job_calls == 1:
            raise ApiError(503, meta=Mock(), body="error")

    sync_job_runner.check_job = check_job_side_effect

    await sync_job_runner.execute()

    assert check_job_calls == 2
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.done.assert_awaited()
    sync_job_runner.sync_job.log_warning.assert_called_once()
    _, kwargs = sync_job_runner.sync_job.log_warning.call_args
    assert kwargs.get("exc_info") is True


@pytest.mark.parametrize(
    "job_type", [JobType.FULL, JobType.INCREMENTAL, JobType.ACCESS_CONTROL]
)
@pytest.mark.asyncio
@patch("connectors.sync_job_runner.JOB_REPORTING_INTERVAL", 0)
@patch("connectors.sync_job_runner.JOB_CHECK_INTERVAL", 0)
async def test_sync_job_runner_connector_not_found(job_type, sync_orchestrator_mock):
    ingestion_stats = {
        "indexed_document_count": 15,
        "indexed_document_volume": 230,
        "deleted_document_count": 10,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_orchestrator_mock.done.return_value = False
    sync_job_runner = create_runner(job_type=job_type)

    # Do nothing in the first call(in sync_starts), then raise DocumentNotFoundError,
    def _raise_document_not_found_error():
        if sync_job_runner.connector.reload.await_count > 1:
            raise DocumentNotFoundError()

    sync_job_runner.connector.reload.side_effect = _raise_document_not_found_error
    await sync_job_runner.execute()

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        ANY, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_not_awaited()


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
@patch("connectors.sync_job_runner.JOB_REPORTING_INTERVAL", 0)
@patch("connectors.sync_job_runner.JOB_CHECK_INTERVAL", 0)
async def test_sync_job_runner_sync_job_not_found(
    job_type, sync_cursor, sync_orchestrator_mock
):
    ingestion_stats = {
        "indexed_document_count": 15,
        "indexed_document_volume": 230,
        "deleted_document_count": 10,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_orchestrator_mock.done.return_value = False
    sync_job_runner = create_runner(job_type=job_type, sync_cursor=sync_cursor)
    sync_job_runner.sync_job.reload.side_effect = DocumentNotFoundError()
    await sync_job_runner.execute()

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(None, cursor=sync_cursor)


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
@patch("connectors.sync_job_runner.JOB_REPORTING_INTERVAL", 0)
@patch("connectors.sync_job_runner.JOB_CHECK_INTERVAL", 0)
async def test_sync_job_runner_canceled(job_type, sync_cursor, sync_orchestrator_mock):
    ingestion_stats = {
        "indexed_document_count": 15,
        "indexed_document_volume": 230,
        "deleted_document_count": 10,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_orchestrator_mock.done.return_value = False
    sync_job_runner = create_runner(job_type=job_type, sync_cursor=sync_cursor)

    def _update_job_status():
        sync_job_runner.sync_job.status = JobStatus.CANCELING

    sync_job_runner.sync_job.reload.side_effect = _update_job_status
    await sync_job_runner.execute()

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_awaited_with(
        ingestion_stats=ingestion_stats | {"total_document_count": TOTAL_DOCUMENT_COUNT}
    )
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
@patch("connectors.sync_job_runner.JOB_REPORTING_INTERVAL", 0)
@patch("connectors.sync_job_runner.JOB_CHECK_INTERVAL", 0)
async def test_sync_job_runner_not_running(
    job_type, sync_cursor, sync_orchestrator_mock
):
    ingestion_stats = {
        "indexed_document_count": 15,
        "indexed_document_volume": 230,
        "deleted_document_count": 10,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_orchestrator_mock.done.return_value = False
    sync_job_runner = create_runner(job_type=job_type, sync_cursor=sync_cursor)

    def _update_job_status():
        sync_job_runner.sync_job.status = JobStatus.COMPLETED

    sync_job_runner.sync_job.reload.side_effect = _update_job_status
    await sync_job_runner.execute()

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        ANY,
        ingestion_stats=ingestion_stats
        | {"total_document_count": TOTAL_DOCUMENT_COUNT},
    )
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )


@pytest.mark.asyncio
async def test_sync_job_runner_sets_features_for_data_provider():
    sync_job_runner = create_runner()

    await sync_job_runner.execute()

    assert sync_job_runner.data_provider.set_features.called


def test_skip_unchanged_documents_enabled():
    sync_job_runner = create_runner()

    class MockDataSource(BaseDataSource):
        def __init__(self, config):
            pass

    assert (
        sync_job_runner._skip_unchanged_documents_enabled(
            data_provider=MockDataSource(Mock()),
            job_type=JobType.INCREMENTAL,
        )
        is True
    )


def test_skip_unchanged_documents_enabled_disabled():
    sync_job_runner = create_runner()

    class MockDataSource(BaseDataSource):
        def __init__(self, config):
            pass

        def get_docs_incrementally(self, sync_cursor, filtering=None):
            pass

    assert (
        sync_job_runner._skip_unchanged_documents_enabled(
            data_provider=MockDataSource(Mock()),
            job_type=JobType.INCREMENTAL,
        )
        is False
    )


def test_skip_unchanged_documents_enabled_disabled_by_full_sync():
    sync_job_runner = create_runner()

    class MockDataSource(BaseDataSource):
        def __init__(self, config):
            pass

    assert (
        sync_job_runner._skip_unchanged_documents_enabled(
            data_provider=MockDataSource(Mock()),
            job_type=JobType.FULL,
        )
        is False
    )


@patch(
    "connectors.sync_job_runner.SyncJobRunner._skip_unchanged_documents_enabled",
    Mock(return_value=True),
)
@pytest.mark.asyncio
async def test_incremental_sync_with_skip_unchanged_documents_generator():
    sync_job_runner = create_runner(job_type=JobType.INCREMENTAL)

    data_provider = Mock()
    data_provider.sync_job.filtering = {}
    data_provider.get_docs.return_value = AsyncIterator([])
    sync_job_runner.data_provider = data_provider

    async for _doc, _, _ in sync_job_runner.generator():
        pass

    sync_job_runner.data_provider.get_docs.assert_called_once_with(
        filtering=data_provider.sync_job.filtering
    )


@patch(
    "connectors.sync_job_runner.SyncJobRunner._skip_unchanged_documents_enabled",
    Mock(return_value=False),
)
@pytest.mark.asyncio
async def test_incremental_sync_without_skip_unchanged_documents_generator():
    connector = mock_connector()
    connector.sync_cursor = {}

    sync_job_runner = create_runner(job_type=JobType.INCREMENTAL, connector=connector)

    data_provider = Mock()
    data_provider.get_docs_incrementally = AsyncIterator([])
    data_provider.sync_job.filtering = {}
    data_provider.get_docs.return_value = AsyncIterator([])
    sync_job_runner.data_provider = data_provider

    async for _doc, _, _ in sync_job_runner.generator():
        pass

    sync_job_runner.data_provider.get_docs_incrementally.assert_called_once_with(
        filtering=data_provider.sync_job.filtering, sync_cursor=connector.sync_cursor
    )


async def test_unsupported_job_type():
    connector = mock_connector()
    connector.sync_cursor = {}

    sync_job_runner = create_runner(job_type="unsupported_type", connector=connector)

    with pytest.raises(SyncJobStartError):
        await sync_job_runner.execute()


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
async def test_native_connector_sync_fails_when_api_key_secret_missing(
    job_type, sync_cursor, sync_orchestrator_mock, es_management_client_mock
):
    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    es_management_client_mock.get_connector_secret.side_effect = ElasticNotFoundError(
        message="not found", meta=None, body={}
    )

    sync_job_runner = create_runner(job_type=job_type, sync_cursor=sync_cursor)

    await sync_job_runner.execute()

    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        ANY, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()

    assert sync_job_runner.sync_orchestrator is None

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )


@patch(
    "connectors.sync_job_runner.SyncJobRunner._update_native_connector_authentication",
    AsyncMock(),
)
@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
async def test_native_sync_runs_with_secrets_disabled_when_no_permissions(
    job_type, sync_cursor, sync_orchestrator_mock
):
    ingestion_stats = {
        "indexed_document_count": 25,
        "indexed_document_volume": 30,
        "deleted_document_count": 20,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats

    sync_job_runner = create_runner(
        job_type=job_type,
        sync_cursor=sync_cursor,
        service_config={"_use_native_connector_api_keys": False},
    )

    error_meta = Mock()
    error_meta.status = 403
    sync_job_runner._update_native_connector_authentication.side_effect = (
        ElasticAuthorizationException(message=None, meta=error_meta, body={})
    )

    await sync_job_runner.execute()

    ingestion_stats["total_document_count"] = TOTAL_DOCUMENT_COUNT

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner._update_native_connector_authentication.assert_not_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.done.assert_awaited_with(ingestion_stats=ingestion_stats)
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )
    sync_job_runner.sync_orchestrator.cancel.assert_called_once()


@patch(
    "connectors.sync_job_runner.SyncJobRunner._update_native_connector_authentication",
    AsyncMock(),
)
@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
async def test_native_sync_fails_with_secrets_enabled_when_no_permissions(
    job_type, sync_cursor, sync_orchestrator_mock, es_management_client_mock
):
    expected_error = f"Connector is not authorized to access index [{SEARCH_INDEX_NAME}]. API key may need to be regenerated. Status code: [403]."
    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats

    sync_job_runner = create_runner(
        job_type=job_type,
        sync_cursor=sync_cursor,
    )

    error_meta = Mock()
    error_meta.status = 403
    sync_job_runner._update_native_connector_authentication.side_effect = (
        ElasticAuthorizationException(message=None, meta=error_meta, body={})
    )

    await sync_job_runner.execute()

    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner._update_native_connector_authentication.assert_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        expected_error, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
        (JobType.ACCESS_CONTROL, None),
    ],
)
@pytest.mark.asyncio
async def test_connector_client_sync_succeeds_when_api_key_secret_missing(
    job_type, sync_cursor, sync_orchestrator_mock
):
    connector = mock_connector()
    connector.native = False

    ingestion_stats = {
        "indexed_document_count": 25,
        "indexed_document_volume": 30,
        "deleted_document_count": 20,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats
    sync_orchestrator_mock.update_authorization = AsyncMock(
        side_effect=ApiKeyNotFoundError()
    )

    sync_job_runner = create_runner(
        job_type=job_type, connector=connector, sync_cursor=sync_cursor
    )
    await sync_job_runner.execute()

    ingestion_stats["total_document_count"] = TOTAL_DOCUMENT_COUNT

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_orchestrator.async_bulk.assert_awaited()
    sync_job_runner.sync_job.done.assert_awaited_with(ingestion_stats=ingestion_stats)
    sync_job_runner.sync_job.fail.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )


@pytest.mark.parametrize(
    "job_type, sync_cursor",
    [
        (JobType.FULL, SYNC_CURSOR),
        (JobType.INCREMENTAL, SYNC_CURSOR),
    ],
)
@pytest.mark.asyncio
async def test_native_connector_content_sync_fails_when_api_key_invalid(
    job_type, sync_cursor, sync_orchestrator_mock
):
    expected_error = f"Connector is not authorized to access index [{SEARCH_INDEX_NAME}]. API key may need to be regenerated. Status code: [403]."
    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats

    error_meta = Mock()
    error_meta.status = 403
    sync_orchestrator_mock.prepare_content_index.side_effect = (
        ElasticAuthorizationException(message=None, meta=error_meta, body={})
    )

    sync_job_runner = create_runner(job_type=job_type, sync_cursor=sync_cursor)

    await sync_job_runner.execute()

    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        expected_error, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=sync_cursor
    )


@pytest.mark.asyncio
async def test_native_acl_connector_sync_fails_when_api_key_invalid(
    sync_orchestrator_mock,
):
    job_type = JobType.ACCESS_CONTROL
    expected_error = f"Connector is not authorized to access index [{ACCESS_CONTROL_INDEX_NAME}]. API key may need to be regenerated. Status code: [403]."

    ingestion_stats = {
        "indexed_document_count": 0,
        "indexed_document_volume": 0,
        "deleted_document_count": 0,
        "total_document_count": TOTAL_DOCUMENT_COUNT,
    }
    sync_orchestrator_mock.ingestion_stats.return_value = ingestion_stats

    error_meta = Mock()
    error_meta.status = 403
    sync_orchestrator_mock.async_bulk.side_effect = ElasticAuthorizationException(
        message=None, meta=error_meta, body={}
    )

    sync_job_runner = create_runner(
        job_type=job_type, index_name=ACCESS_CONTROL_INDEX_NAME, sync_cursor=None
    )

    await sync_job_runner.execute()

    sync_job_runner.sync_job.claim.assert_awaited()
    sync_job_runner.sync_job.fail.assert_awaited_with(
        expected_error, ingestion_stats=ingestion_stats
    )
    sync_job_runner.sync_job.done.assert_not_awaited()
    sync_job_runner.sync_job.cancel.assert_not_awaited()
    sync_job_runner.sync_job.suspend.assert_not_awaited()

    sync_job_runner.connector.sync_starts.assert_awaited_with(job_type)
    sync_job_runner.connector.sync_done.assert_awaited_with(
        sync_job_runner.sync_job, cursor=None
    )


@pytest.mark.parametrize(
    "sync_job_config,pipeline_config,expected_enabled,expected_log",
    [
        (
            {"use_text_extraction_service": True},
            {"extract_binary_content": True},
            True,
            "Binary content extraction via local extraction service is enabled for",
        ),
        (
            {"use_text_extraction_service": True},
            {"extract_binary_content": False},
            True,
            "Binary content extraction via local extraction service is enabled for",
        ),
        (
            {"use_text_extraction_service": False},
            {"extract_binary_content": True},
            True,
            "Binary content extraction via pipelines is enabled for",
        ),
        (
            {"use_text_extraction_service": False},
            {"extract_binary_content": True, "name": "_none"},
            False,
            "Binary content extraction is disabled for",
        ),
        (
            {"use_text_extraction_service": False},
            {"extract_binary_content": False},
            False,
            "Binary content extraction is disabled for",
        ),
        (
            {"foo": "bar"},
            {"faa": "bor"},
            False,
            "Binary content extraction is disabled for",
        ),
    ],
)
def test_content_extraction_enabled(
    sync_job_config, pipeline_config, expected_enabled, expected_log, patch_logger
):
    sync_job_runner = create_runner()

    class MockDataSource(BaseDataSource):
        def __init__(self, config):
            pass

    assert (
        sync_job_runner._content_extraction_enabled(
            sync_job_config=sync_job_config,
            pipeline_config=pipeline_config,
        )
        is expected_enabled
    )
    patch_logger.assert_present(expected_log)
