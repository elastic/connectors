#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import hashlib
import json
import time
import uuid

import elasticsearch
from connectors_sdk.config import DataSourceFrameworkConfig
from connectors_sdk.logger import logger
from connectors_sdk.source import (
    BaseDataSource,
    Checkpoint,
    SnapshotRestartRequired,
    StreamingResyncRequired,
    StreamTruncated,
)
from elastic_transport import ConnectionError as ElasticTransportConnectionError
from elasticsearch import (
    ApiError,
)
from elasticsearch import (
    AuthorizationException as ElasticAuthorizationException,
)

from connectors.catalog import selection_fingerprint
from connectors.checkpoints import CHECKPOINT_KEY, SyncCheckpoints
from connectors.config import (
    DEFAULT_CHECKPOINT_INTERVAL,
    DEFAULT_CHECKPOINT_MAX_DOCS,
)
from connectors.es.client import License, with_concurrency_control
from connectors.es.index import DocumentNotFoundError
from connectors.es.license import requires_platinum_license
from connectors.es.sink import (
    BULK_RESPONSES,
    CREATES_QUEUED,
    DELETES_QUEUED,
    OP_INDEX,
    RESULT_ERROR,
    UPDATES_QUEUED,
    SyncOrchestrator,
    UnsupportedJobType,
)
from connectors.job_streams import JobStreamReporter
from connectors.protocol import JobStatus, JobType
from connectors.protocol.connectors import (
    DELETED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_VOLUME,
    ProtocolError,
)
from connectors.utils import truncate_id

UTF_8 = "utf-8"

BASIC_RULE_FIELDS = ("id", "policy", "field", "rule", "value", "order")
# How long a streaming job that has to make way for a content sync waits for the next checkpoint of its source.
STREAMING_STOP_TIMEOUT = 30
JOB_REPORTING_INTERVAL = 10
JOB_CHECK_INTERVAL = 5
ES_ID_SIZE_LIMIT = 512

_RETRIABLE_INGESTION_STATS_ERRORS = (
    ApiError,
    ElasticTransportConnectionError,
    ProtocolError,
)


class SyncJobRunningError(Exception):
    pass


class InsufficientESLicenseError(Exception):
    def __init__(self, required_license, actual_license):
        super().__init__(
            f"Minimum required Elasticsearch license: '{required_license.value}'. Actual license: '{actual_license.value}'."
        )


class SyncJobStartError(Exception):
    pass


class ConnectorNotFoundError(Exception):
    def __init__(self, connector_id):
        super().__init__(f"Connector is not found for connector ID {connector_id}.")


class ConnectorJobNotFoundError(Exception):
    def __init__(self, job_id):
        super().__init__(f"Connector job is not found for job ID {job_id}.")


class ConnectorJobCanceledError(Exception):
    pass


class StreamPositionMovedError(Exception):
    pass


class StreamingJobTakenOverError(Exception):
    pass


class StreamingSettingsChangedError(Exception):
    pass


class StreamingSelectionChangedError(Exception):
    pass


class StreamingStopTimeoutError(Exception):
    pass


class ConnectorJobNotRunningError(Exception):
    def __init__(self, job_id, status):
        super().__init__(
            f"Connector job (ID: {job_id}) is not running but in status of {status}."
        )


class SyncJobRunner:
    """The class to run a sync job.

    It takes a sync job, and tries to claim it, and executes it. It also makes sure the sync job is updated
    appropriately when it errors out, is canceled, completes successfully or the service shuts down.

    Arguments:
        - `source_klass`: The source class of the connector
        - `sync_job`: The sync job to run
        - `connector`: The connector of the sync job
        - `es_config`: The elasticsearch configuration to build connection to Elasticsearch server

    """

    def __init__(
        self,
        source_klass,
        sync_job,
        connector,
        es_config,
        service_config,
    ):
        self.source_klass = source_klass
        self.data_provider = None
        self.sync_job = sync_job
        self.connector = connector
        self.es_config = es_config
        self.service_config = service_config
        self.sync_orchestrator = None
        self.job_reporting_task = None
        self.bulk_options = self.es_config.get("bulk", {})
        self.checkpoints = None
        self._persisted_checkpoints = (0, 0, time.monotonic())
        self._job_streams = JobStreamReporter(sync_job)
        self._start_time = None
        # The stream positions of a streaming job as they are stored on the connector.
        self._saved_streams = []
        self._selection = None
        self._stopping = False
        self._stopping_since = 0.0
        # Tells this run of a streaming job apart from a worker that takes the job over.
        self._worker_id = uuid.uuid4().hex
        self.running = False
        self._enable_bulk_operations_logging = self.bulk_options.get(
            "enable_operations_logging"
        )

    async def execute(self):
        if self.running:
            msg = f"Sync job {self.sync_job.id} is already running."
            raise SyncJobRunningError(msg)

        self.running = True

        job_type = self.sync_job.job_type

        self.sync_job.log_debug(f"Starting execution of {job_type} sync job.")

        await self.sync_starts()  # This MUST be the last line before the `try` begins

        try:
            sync_cursor = (
                self.connector.sync_cursor
                if self.sync_job.job_type == JobType.INCREMENTAL
                else None
            )
            self._start_time = time.time()
            if job_type == JobType.STREAMING:
                if not await self._claim_streaming_sync():
                    return
            else:
                await self.sync_job.claim(sync_cursor=sync_cursor)
                self.sync_job.log_debug("Successfully claimed the sync job.")

            self.data_provider = self.source_klass(
                configuration=self.sync_job.configuration
            )
            self.data_provider.set_logger(self.sync_job.logger)
            self.data_provider.set_connector_id(self.connector.id)
            self.data_provider.set_framework_config(
                self._data_source_framework_config()
            )

            self.sync_job.log_debug("Instantiated data provider for the sync job.")

            if self.sync_job.is_content_sync():
                self._selection = self.connector.selected_streams
                self.data_provider.set_selected_streams(self._selection)

            self.checkpoints = self._load_checkpoints()
            if self.checkpoints is not None:
                if self.checkpoints.resumed:
                    self.sync_job.log_info(
                        f"Resuming the unfinished full sync {self.checkpoints.snapshot_id}"
                    )
                self.data_provider.set_checkpoints(
                    dict(self.checkpoints.streams),
                    synced_streams=self.checkpoints.synced_streams,
                )
                self._saved_streams = self._stored_streams()
                if self.sync_job.job_type == JobType.STREAMING:
                    self._job_streams.continue_counts()

            if not await self.data_provider.changed():
                self.sync_job.log_info("No change in remote source, skipping sync")
                await self._sync_done(sync_status=JobStatus.COMPLETED)
                return

            self.data_provider.set_features(self.connector.features)

            self.sync_job.log_debug("Validating configuration")
            self.data_provider.validate_config_fields()
            await self.data_provider.validate_config()

            self.sync_job.log_debug("Pinging the backend")
            await self.data_provider.ping()

            job_type = self.sync_job.job_type

            # allows the data provider to change the bulk options
            bulk_options = self.bulk_options.copy()
            self.data_provider.tweak_bulk_options(bulk_options)

            self.sync_orchestrator = SyncOrchestrator(
                self.es_config, self.sync_job.logger
            )

            if job_type in [JobType.INCREMENTAL, JobType.FULL, JobType.STREAMING]:
                self.sync_job.log_info(f"Executing {job_type.value} sync")
                await self._execute_content_sync_job(job_type, bulk_options)
            elif job_type == JobType.ACCESS_CONTROL:
                self.sync_job.log_info("Executing access control sync")
                await self._execute_access_control_sync_job(job_type, bulk_options)
            else:
                raise UnsupportedJobType

            self.job_reporting_task = asyncio.create_task(
                self.update_ingestion_stats(JOB_REPORTING_INTERVAL)
            )

            while not self.sync_orchestrator.done():
                try:
                    await self.check_job()
                except (
                    ConnectorJobCanceledError,
                    ConnectorJobNotRunningError,
                    ConnectorNotFoundError,
                    ConnectorJobNotFoundError,
                    StreamingJobTakenOverError,
                ):
                    raise
                except _RETRIABLE_INGESTION_STATS_ERRORS as e:
                    self.sync_job.log_warning(
                        f"Failed to check job status; will retry. Error: {e}",
                        exc_info=True,
                    )
                if job_type == JobType.STREAMING:
                    await self._streaming_tick()
                else:
                    await self._persist_checkpoints()
                await asyncio.sleep(JOB_CHECK_INTERVAL)
            sync_error = self.sync_orchestrator.get_error()
            sync_status = JobStatus.COMPLETED if sync_error is None else JobStatus.ERROR
            if job_type == JobType.STREAMING and sync_error is None:
                sync_status = JobStatus.SUSPENDED
            await self._sync_done(sync_status=sync_status, sync_error=sync_error)
        except StreamingJobTakenOverError:
            self.sync_job.log_warning(
                "Another worker took over the streaming sync, stopping without saving positions."
            )
            await self._stop_tasks()
        except StreamingSettingsChangedError:
            self.sync_job.log_info(
                "The configuration, sync rules or pipeline of the connector changed, ending the streaming sync. The next one uses them."
            )
            await self._sync_done(sync_status=JobStatus.CANCELED)
        except StreamingSelectionChangedError:
            # The selection is read from the connector when a job starts, so the same job continues with it.
            self.sync_job.log_info(
                "The selected streams changed, suspending the streaming sync to continue with the new selection."
            )
            await self._sync_done(sync_status=JobStatus.SUSPENDED)
        except StreamPositionMovedError:
            self.sync_job.log_warning(
                "Another job moved the stream positions, suspending to continue from there."
            )
            await self._sync_done(sync_status=JobStatus.SUSPENDED)
        except StreamingStopTimeoutError:
            self.sync_job.log_warning(
                f"The source did not reach a checkpoint within {STREAMING_STOP_TIMEOUT} seconds, suspending the streaming sync at its last one."
            )
            await self._sync_done(sync_status=JobStatus.SUSPENDED)
        except asyncio.CancelledError:
            self.sync_job.log_warning("Caught signal to suspend the job.")
            self.sync_job.log_debug("with stack:", exc_info=True)
            await self._sync_done(sync_status=JobStatus.SUSPENDED)
        except ConnectorJobCanceledError:
            self.sync_job.log_warning("Caught signal to cancel the job.")
            self.sync_job.log_debug("with stack:", exc_info=True)
            await self._sync_done(sync_status=JobStatus.CANCELED)
        except ConnectorNotFoundError as e:
            self.sync_job.log_error(e, exc_info=True)
            await self._sync_done(sync_status=JobStatus.ERROR, sync_error=e)
            await self._release_streaming_resources()
        except ElasticAuthorizationException as e:
            error_msg = f"Connector is not authorized to access index [{self.sync_job.index_name}]. API key may need to be regenerated. Status code: [{e.status_code}]."
            self.sync_job.log_error(error_msg, exc_info=True)
            await self._sync_done(sync_status=JobStatus.ERROR, sync_error=error_msg)
        except Exception as e:
            self.sync_job.log_error(e, exc_info=True)
            await self._sync_done(sync_status=JobStatus.ERROR, sync_error=e)
        finally:
            self.running = False
            self.sync_job.log_info("Job terminated. Cleaning up.")
            if self.sync_orchestrator is not None:
                await self.sync_orchestrator.close()
            if self.data_provider is not None:
                await self.data_provider.close()

    def _load_checkpoints(self):
        if (
            not self.sync_job.is_content_sync()
            or getattr(self.source_klass, "checkpointing_enabled", False) is not True
        ):
            return None

        return SyncCheckpoints(
            self.connector.sync_cursor,
            self.sync_job.job_type,
            self._job_fingerprint(),
            resume=self.bulk_options.get("checkpoint", {}).get("resume", True),
        )

    def _job_fingerprint(self):
        """Changes with the settings that decide which documents a sync writes and how."""
        settings = [
            self.sync_job.configuration.to_dict(),
            dict(self.sync_job.filtering),
            dict(self.sync_job.pipeline),
        ]
        selected_streams = self.data_provider.selected_streams()
        if selected_streams:
            settings.append(selection_fingerprint(selected_streams))
        return hashlib.sha256(
            json.dumps(settings, sort_keys=True, default=str).encode(UTF_8)
        ).hexdigest()

    async def _persist_checkpoints(self):
        """Saves newly acknowledged checkpoints, at most once per interval unless many documents were acknowledged."""
        if self.checkpoints is None:
            return

        version, operations, persisted_at = self._persisted_checkpoints
        options = self.bulk_options.get("checkpoint", {})
        if self.checkpoints.version == version or (
            time.monotonic() - persisted_at
            < options.get("interval", DEFAULT_CHECKPOINT_INTERVAL)
            and self.checkpoints.acknowledged_operations - operations
            < options.get("max_docs", DEFAULT_CHECKPOINT_MAX_DOCS)
        ):
            return

        persisting = (
            self.checkpoints.version,
            self.checkpoints.acknowledged_operations,
            time.monotonic(),
        )
        try:
            await self.connector.update_sync_cursor(self.checkpoints.cursor())
            self._persisted_checkpoints = persisting
            await self._report_job_streams(JobStatus.IN_PROGRESS)
        except _RETRIABLE_INGESTION_STATS_ERRORS as e:
            self.sync_job.log_warning(
                f"Failed to save checkpoints; will retry. Error: {e}", exc_info=True
            )

    def _stored_streams(self):
        cursor = self.connector.sync_cursor or {}
        return (cursor.get(CHECKPOINT_KEY) or {}).get("streams") or []

    async def _content_sync_waiting_or_running(self):
        return await self.sync_job.index.content_sync_waiting_or_running(
            self.connector.id
        )

    async def _release_streaming_resources(self):
        """The connector is gone, so nothing will continue its streams from what they left on the backend."""
        if (
            self.data_provider is None
            or not self.sync_job.is_content_sync()
            or getattr(self.source_klass, "streaming_sync_enabled", False) is not True
        ):
            return
        try:
            await self.data_provider.release_streaming_resources()
        except Exception as e:
            self.sync_job.log_warning(
                f"Failed to release the streaming resources of the deleted connector: {e}",
                exc_info=True,
            )

    async def _checkpoints_saved(self):
        try:
            await self.data_provider.checkpoints_saved(
                [
                    Checkpoint(stream["stream"], stream["state"], stream["complete"])
                    for stream in self._saved_streams
                ]
            )
        except Exception as e:
            self.sync_job.log_warning(
                f"The data source failed to handle the saved stream positions: {e}",
                exc_info=True,
            )

    async def _claim_streaming_sync(self):
        """Claims the job for this worker and ends it when it has to wait or was replaced."""
        try:
            await self.sync_job.claim_exclusively(self._worker_id)
        except elasticsearch.ConflictError:
            self.sync_job.log_info(
                "Another worker claimed the streaming sync, leaving it alone"
            )
            return False
        self.sync_job.log_debug("Successfully claimed the sync job.")

        if await self.sync_job.index.earlier_streaming_sync_exists(self.sync_job):
            self.sync_job.log_info(
                "The connector already has a streaming sync, canceling this one"
            )
            await self._sync_done(sync_status=JobStatus.CANCELED)
            return False

        if self._settings_changed():
            raise StreamingSettingsChangedError

        # The job is in progress by now, so a content sync that starts later waits for it.
        if await self._content_sync_waiting_or_running():
            self.sync_job.log_info(
                "A content sync is waiting or running, suspending the streaming sync until it is done"
            )
            await self._sync_done(sync_status=JobStatus.SUSPENDED)
            return False
        return True

    def _settings_changed(self):
        """A job is created with a copy of the connector's settings, which a streaming job would use forever."""

        def settings(configuration, filtering, pipeline):
            # Elasticsearch formats the dates of a rule its own way in the copy, so only what a rule does is compared.
            return json.dumps(
                [
                    {key: configuration[key] for key in configuration.to_dict()},
                    [
                        [rule.get(field) for field in BASIC_RULE_FIELDS]
                        for rule in filtering.basic_rules
                    ],
                    filtering.get_advanced_rules(),
                    dict(pipeline),
                ],
                sort_keys=True,
                default=str,
            )

        return settings(
            self.sync_job.configuration, self.sync_job.filtering, self.sync_job.pipeline
        ) != settings(
            self.connector.configuration,
            self.connector.filtering.get_active_filter(),
            self.connector.pipeline,
        )

    async def _streaming_tick(self):
        """Saves the acknowledged positions and makes way for a content sync."""
        if self._settings_changed():
            raise StreamingSettingsChangedError

        if self.connector.selected_streams != self._selection:
            raise StreamingSelectionChangedError

        if self._stored_streams() != self._saved_streams:
            raise StreamPositionMovedError

        # A source that waits for its server yields no checkpoint to stop at.
        if (
            self._stopping
            and time.monotonic() - self._stopping_since >= STREAMING_STOP_TIMEOUT
        ):
            raise StreamingStopTimeoutError

        try:
            await self._save_streaming_checkpoints()
            if not self._stopping and await self._content_sync_waiting_or_running():
                self.sync_job.log_info(
                    "A content sync is waiting, stopping at the next checkpoint"
                )
                self._stopping = True
                self._stopping_since = time.monotonic()
        except _RETRIABLE_INGESTION_STATS_ERRORS as e:
            self.sync_job.log_warning(
                f"Failed to save stream positions; will retry. Error: {e}",
                exc_info=True,
            )

    async def _save_streaming_checkpoints(self, force=False, status=None, error=None):
        streams = self.checkpoints.cursor()[CHECKPOINT_KEY]["streams"]
        _, operations, persisted_at = self._persisted_checkpoints
        options = self.bulk_options.get("checkpoint", {})
        if streams != self._saved_streams and (
            force
            or time.monotonic() - persisted_at
            >= options.get("interval", DEFAULT_CHECKPOINT_INTERVAL)
            or self.checkpoints.acknowledged_operations - operations
            >= options.get("max_docs", DEFAULT_CHECKPOINT_MAX_DOCS)
        ):
            await self.connector.update_sync_cursor(self.checkpoints.cursor())
            self._saved_streams = streams
            self._persisted_checkpoints = (
                self.checkpoints.version,
                self.checkpoints.acknowledged_operations,
                time.monotonic(),
            )
            await self._checkpoints_saved()
        elif not force:
            return

        await self._report_streams(status or JobStatus.IN_PROGRESS, error)

    async def _report_streams(self, status, error=None):
        rejected = (
            self.sync_orchestrator.ingestion_stats().get(
                f"{BULK_RESPONSES}.{RESULT_ERROR}", 0
            )
            if self.sync_orchestrator is not None
            else 0
        )
        await self._job_streams.report(
            [
                Checkpoint(stream["stream"], stream["state"], stream["complete"])
                for stream in self._saved_streams
            ],
            status,
            error,
            rejected=rejected,
        )

    async def _streaming_sync_done(self, sync_status, sync_error):
        if self.checkpoints is None:
            return

        if isinstance(sync_error, StreamingResyncRequired):
            # Without a position the job is not started again before a full sync stored a new one.
            for stream in sync_error.streams:
                self.checkpoints.acknowledge(
                    Checkpoint(stream, None),
                    self.checkpoints.acknowledged_operations,
                )

        if not await self.reload_connector():
            return
        moved = self._stored_streams() != self._saved_streams
        if moved:
            self.sync_job.log_warning(
                "Not saving stream positions: another job changed them"
            )
            self._saved_streams = self._stored_streams()
        try:
            if moved:
                await self._report_streams(sync_status, sync_error)
            else:
                await self._save_streaming_checkpoints(
                    force=True, status=sync_status, error=sync_error
                )
        except _RETRIABLE_INGESTION_STATS_ERRORS as e:
            self.sync_job.log_warning(f"Failed to save stream positions: {e}")

    def _data_source_framework_config(self):
        return DataSourceFrameworkConfig(
            self.service_config.get("max_file_download_size")
        )

    async def _report_job_streams(self, status, error=None):
        # A streaming job reports the positions it saved, in `_report_streams`.
        if self.checkpoints is not None and self.sync_job.job_type != JobType.STREAMING:
            await self._job_streams.report(
                list(self.checkpoints.streams.values()), status, error
            )

    async def _prepare_stream_mappings(self):
        mappings = await self.data_provider.stream_mappings()
        if not mappings:
            return
        try:
            added = (
                await self.sync_orchestrator.es_management_client.ensure_field_mappings(
                    self.sync_job.index_name, mappings
                )
            )
        except ApiError as e:
            self.sync_job.log_warning(
                f"Could not add the field mappings of the selected streams, they are mapped dynamically: {e}"
            )
            return
        if added:
            self.sync_job.log_info(
                f"Mapped {len(added)} fields of the selected streams: {', '.join(added)}"
            )

    async def _execute_access_control_sync_job(self, job_type, bulk_options):
        if requires_platinum_license(self.sync_job, self.connector, self.source_klass):
            (
                is_platinum_license_enabled,
                license_enabled,
            ) = await self.sync_orchestrator.has_active_license_enabled(
                License.PLATINUM
            )

            if not is_platinum_license_enabled:
                raise InsufficientESLicenseError(
                    required_license=License.PLATINUM, actual_license=license_enabled
                )

        await self.sync_orchestrator.async_bulk(
            self.sync_job.index_name,
            self.generator(),
            self.sync_job.pipeline,
            job_type,
            options=bulk_options,
            enable_bulk_operations_logging=self._enable_bulk_operations_logging,
        )

    def _skip_unchanged_documents_enabled(self, job_type, data_provider):
        """
        Check if timestamp optimization is enabled for the current data source.
        Timestamp optimization can be enabled only for incremental jobs.
        """
        # The job type is not incremental, so we can't use timestamp optimization
        if job_type != JobType.INCREMENTAL:
            return False

        if self.checkpoints is not None:
            return False

        # Data provider has to have the method get_docs_incrementally (inherent from BaseDataSource or implemented in a subclass)
        if not hasattr(data_provider, "get_docs_incrementally"):
            return False

        # make sure that the data provider is not overriding the default implementation of get_docs_incrementally
        return (
            data_provider.get_docs_incrementally.__func__
            is BaseDataSource.get_docs_incrementally
        )

    async def _execute_content_sync_job(self, job_type, bulk_options):
        if (
            self.sync_job.job_type == JobType.INCREMENTAL
            and not self.connector.features.incremental_sync_enabled()
        ):
            msg = f"Connector {self.connector.id} does not support incremental sync."
            raise UnsupportedJobType(msg)

        if job_type == JobType.STREAMING and (
            self.checkpoints is None
            or getattr(self.source_klass, "streaming_sync_enabled", False) is not True
        ):
            msg = f"Connector {self.connector.id} does not support streaming sync."
            raise UnsupportedJobType(msg)

        sync_rules_enabled = self.connector.features.sync_rules_enabled()
        if sync_rules_enabled:
            await self.sync_job.validate_filtering(validator=self.data_provider)

        logger.debug("Preparing the content index")

        await self.sync_orchestrator.prepare_content_index(
            index_name=self.sync_job.index_name, language_code=self.sync_job.language
        )
        if self.checkpoints is not None:
            await self.sync_orchestrator.prepare_checkpoint_fields(
                self.sync_job.index_name
            )
        await self._prepare_stream_mappings()

        await self.sync_orchestrator.async_bulk(
            self.sync_job.index_name,
            self.prepare_docs(),
            self.sync_job.pipeline,
            job_type,
            filter_=self.sync_job.filtering,
            sync_rules_enabled=sync_rules_enabled,
            content_extraction_enabled=self._content_extraction_enabled(
                self.sync_job.configuration, self.sync_job.pipeline
            ),
            options=bulk_options,
            skip_unchanged_documents=self._skip_unchanged_documents_enabled(
                job_type, self.data_provider
            ),
            enable_bulk_operations_logging=self._enable_bulk_operations_logging,
            checkpoints=self.checkpoints,
        )

    async def _stop_tasks(self):
        if self.job_reporting_task is not None and not self.job_reporting_task.done():
            self.job_reporting_task.cancel()
            try:
                await self.job_reporting_task
            except asyncio.CancelledError:
                self.sync_job.log_debug("Job reporting task is stopped.")
        if self.sync_orchestrator is not None:
            await (
                self.sync_orchestrator.cancel()
            )  # in case the extractor/sink tasks are still running

    def _owned_by_another_worker(self):
        return (
            self.sync_job.job_type == JobType.STREAMING
            and self.sync_job.worker_id not in (None, self._worker_id)
        )

    async def _taken_over(self):
        return await self.reload_sync_job() and self._owned_by_another_worker()

    async def _sync_done(self, sync_status, sync_error=None):
        await self._stop_tasks()
        if await self._taken_over():
            self.sync_job.log_warning(
                "Another worker took over the streaming sync, leaving its state alone."
            )
            return

        ingestion_stats = (
            {}
            if self.sync_orchestrator is None
            else self.sync_orchestrator.ingestion_stats()
        )
        # Elasticsearch only accepts stream state while the job is running.
        await self._report_job_streams(sync_status, sync_error)
        persisted_stats = {
            INDEXED_DOCUMENT_COUNT: ingestion_stats.get(INDEXED_DOCUMENT_COUNT, 0),
            INDEXED_DOCUMENT_VOLUME: ingestion_stats.get(INDEXED_DOCUMENT_VOLUME, 0),
            DELETED_DOCUMENT_COUNT: ingestion_stats.get(DELETED_DOCUMENT_COUNT, 0),
        }

        if self.sync_job.job_type == JobType.STREAMING:
            # Stream state can only be reported on a job that is still in progress.
            await self._streaming_sync_done(sync_status, sync_error)

        if await self.reload_sync_job():
            if await self.reload_connector():
                persisted_stats[
                    "total_document_count"
                ] = await self.connector.document_count()

            if sync_status == JobStatus.ERROR:
                await self.sync_job.fail(sync_error, ingestion_stats=persisted_stats)
            elif sync_status == JobStatus.SUSPENDED:
                await self.sync_job.suspend(ingestion_stats=persisted_stats)
            elif sync_status == JobStatus.CANCELED:
                await self.sync_job.cancel(ingestion_stats=persisted_stats)
            else:
                await self.sync_job.done(ingestion_stats=persisted_stats)

        if (
            self.sync_job.job_type != JobType.STREAMING
            and await self.reload_connector()
        ):
            sync_cursor = (
                None
                if not self.data_provider  # If we failed before initializing the data provider, we don't need to change the cursor
                else (
                    self.data_provider.sync_cursor()
                    if self.sync_job.is_content_sync()
                    else None
                )
            )
            if self.checkpoints is not None:
                if (
                    sync_status == JobStatus.COMPLETED
                    and self.sync_orchestrator is not None
                ):
                    sync_cursor = self.checkpoints.final_cursor(sync_cursor)
                else:
                    if isinstance(sync_error, SnapshotRestartRequired):
                        self.checkpoints.discard_snapshot()
                    sync_cursor = self.checkpoints.cursor()
                    # `sync_done` only writes the cursor of a completed job.
                    await self.connector.update_sync_cursor(sync_cursor)
            await self.connector.sync_done(
                self.sync_job if await self.reload_sync_job() else None,
                cursor=sync_cursor,
            )

        self.sync_job.log_info(
            f"Sync ended with status {sync_status.value} -- "
            f"created: {ingestion_stats.get(CREATES_QUEUED, 0)} | "
            f"updated: {ingestion_stats.get(UPDATES_QUEUED, 0)} | "
            f"deleted: {ingestion_stats.get(DELETES_QUEUED, 0)} "
            f"(took {int(time.time() - self._start_time)} seconds)"  # pyright: ignore
        )
        self.log_counters(ingestion_stats)

    def log_counters(self, counters):
        """
        Logs out a dump of everything in "counters"

        This serves a dual-purpose:
        1. Providing human-readable counts on separate lines, which can be helpful for
            visualizing how a counter changes over multiple runs (like in Discover)
        2. Providing a machine-readable hash of all counters, that can be easily copy-pasted
           into a REPL or script for analysis.
        See more of the discussion: https://github.com/elastic/connectors/pull/2323
        :param counters: a dictionary of counter_name -> counter_value like: {"added": 2, "deleted": 1}
        """
        self.sync_job.log_info("--- Counters ---")
        for k, v in sorted(counters.items()):
            self.sync_job.log_info(f"'{k}' : {v}")
        self.sync_job.log_info(f"full counters dictionary: {counters}")
        self.sync_job.log_info("----------------")

    @with_concurrency_control()
    async def sync_starts(self):
        if not await self.reload_connector():
            msg = f"Couldn't reload connector {self.connector.id}"
            raise SyncJobStartError(msg)

        job_type = self.sync_job.job_type

        if job_type == JobType.STREAMING:
            # A streaming job leaves the connector's last sync status to the content syncs.
            return

        if (
            job_type in [JobType.FULL, JobType.INCREMENTAL]
            and getattr(self.source_klass, "streaming_sync_enabled", False) is True
            and await self.sync_job.index.streaming_sync_running(self.connector.id)
        ):
            msg = f"The streaming sync of connector {self.connector.id} has to stop before a {job_type.value} sync can start"
            raise SyncJobStartError(msg)

        if job_type in [JobType.FULL, JobType.INCREMENTAL]:
            if self.connector.last_sync_status == JobStatus.IN_PROGRESS:
                logger.debug(
                    f"A content sync job is started for connector {self.connector.id} by another connector instance, skipping..."
                )
                msg = f"A content sync job is started for connector {self.connector.id} by another connector instance"
                raise SyncJobStartError(msg)
        elif job_type == JobType.ACCESS_CONTROL:
            if self.connector.last_access_control_sync_status == JobStatus.IN_PROGRESS:
                logger.debug(
                    f"An access control sync job is started for connector {self.connector.id} by another connector instance, skipping..."
                )
                msg = f"An access control sync job is started for connector {self.connector.id} by another connector instance"
                raise SyncJobStartError(msg)
        else:
            logger.error(f"Unknown job type: '{job_type}'. Skipping running sync job")
            msg = f"Unknown job type: '{job_type}'. Skipping running sync job"
            raise SyncJobStartError(msg)

        try:
            await self.connector.sync_starts(job_type)
        except elasticsearch.ConflictError:
            raise
        except Exception as e:
            raise SyncJobStartError from e

    async def prepare_docs(self):
        self.sync_job.log_debug(f"Using pipeline {self.sync_job.pipeline}")

        async for item in self.generator():
            if isinstance(item, (Checkpoint, StreamTruncated)):
                yield item
                continue

            doc, lazy_download, operation = item
            doc_id = str(doc.get("_id", ""))
            doc_id_size = len(doc_id.encode(UTF_8))

            if doc_id_size > ES_ID_SIZE_LIMIT:
                self.sync_job.log_debug(
                    f"Id '{truncate_id(doc_id)}' is too long: {doc_id_size} of maximum {ES_ID_SIZE_LIMIT} bytes, hashing"
                )

                hashed_id = self.source_klass.hash_id(doc_id)
                hashed_id_size = len(hashed_id.encode(UTF_8))

                if hashed_id_size > ES_ID_SIZE_LIMIT:
                    self.sync_job.log_error(
                        f"Hashed document id '{hashed_id}' with a size of '{hashed_id_size}' bytes is above the size limit of '{ES_ID_SIZE_LIMIT}' bytes."
                        f"Check the `hash_id` implementation of {self.source_klass.name}."
                    )
                    continue

                doc["_id"] = hashed_id

            # adapt doc for pipeline settings
            doc["_extract_binary_content"] = self.sync_job.pipeline[
                "extract_binary_content"
            ]
            doc["_reduce_whitespace"] = self.sync_job.pipeline["reduce_whitespace"]
            doc["_run_ml_inference"] = self.sync_job.pipeline["run_ml_inference"]
            yield doc, lazy_download, operation

    async def _streaming_docs(self):
        docs = self.data_provider.get_docs_streaming(filtering=self.sync_job.filtering)
        try:
            async for item in docs:
                if isinstance(item, Checkpoint):
                    yield item
                    # Everything yielded so far is covered by this checkpoint, so the job can end here.
                    if self._stopping:
                        return
                    continue

                self._job_streams.count(item)
                yield item
        finally:
            await docs.aclose()

    async def _checkpointed_docs(self):
        if self.sync_job.job_type == JobType.STREAMING:
            async for item in self._streaming_docs():
                yield item
        elif self.sync_job.job_type == JobType.FULL:
            async for item in self.data_provider.get_docs(
                filtering=self.sync_job.filtering
            ):
                item = item if isinstance(item, Checkpoint) else (*item, OP_INDEX)
                self._job_streams.count(item)
                yield item
        else:
            async for item in self.data_provider.get_docs_incrementally(
                sync_cursor=self.connector.sync_cursor,
                filtering=self.sync_job.filtering,
            ):
                self._job_streams.count(item)
                yield item

    async def generator(self):
        if self.checkpoints is not None:
            async for item in self._checkpointed_docs():
                yield item
            return

        skip_unchanged_documents = self._skip_unchanged_documents_enabled(
            self.sync_job.job_type, self.data_provider
        )

        match [self.sync_job.job_type, skip_unchanged_documents]:
            case [JobType.FULL, _]:
                async for doc, lazy_download in self.data_provider.get_docs(
                    filtering=self.sync_job.filtering
                ):
                    yield doc, lazy_download, OP_INDEX
            case [JobType.INCREMENTAL, optimization] if optimization is False:
                async for (
                    doc,
                    lazy_download,
                    operation,
                ) in self.data_provider.get_docs_incrementally(
                    sync_cursor=self.connector.sync_cursor,
                    filtering=self.sync_job.filtering,
                ):
                    yield doc, lazy_download, operation
            case [JobType.INCREMENTAL, optimization] if optimization is True:
                async for doc, lazy_download in self.data_provider.get_docs(
                    filtering=self.sync_job.filtering
                ):
                    yield doc, lazy_download, OP_INDEX
            case [JobType.ACCESS_CONTROL, _]:
                async for doc in self.data_provider.get_access_control():
                    yield doc, None, None
            case _:
                raise UnsupportedJobType

    async def update_ingestion_stats(self, interval):
        while True:
            await asyncio.sleep(interval)

            try:
                if not await self.reload_sync_job() or self._owned_by_another_worker():
                    break

                result = self.sync_orchestrator.ingestion_stats()
                ingestion_stats = {
                    INDEXED_DOCUMENT_COUNT: result.get(INDEXED_DOCUMENT_COUNT, 0),
                    INDEXED_DOCUMENT_VOLUME: result.get(INDEXED_DOCUMENT_VOLUME, 0),
                    DELETED_DOCUMENT_COUNT: result.get(DELETED_DOCUMENT_COUNT, 0),
                }
                await self.sync_job.update_metadata(ingestion_stats=ingestion_stats)
            except _RETRIABLE_INGESTION_STATS_ERRORS as e:
                self.sync_job.log_warning(
                    f"Failed to update ingestion stats; will retry. Error: {e}",
                    exc_info=True,
                )

    async def check_job(self):
        if not await self.reload_connector():
            raise ConnectorNotFoundError(self.connector.id)

        # Elasticsearch marks a deleted connector and keeps its document.
        if self.connector.get("deleted", default=False) is True:
            raise ConnectorNotFoundError(self.connector.id)

        if not await self.reload_sync_job():
            raise ConnectorJobNotFoundError(self.sync_job.id)

        if self._owned_by_another_worker():
            raise StreamingJobTakenOverError

        if self.sync_job.status == JobStatus.CANCELING:
            raise ConnectorJobCanceledError

        if self.sync_job.status != JobStatus.IN_PROGRESS:
            raise ConnectorJobNotRunningError(self.sync_job.id, self.sync_job.status)

    async def reload_sync_job(self):
        try:
            await self.sync_job.reload()
            return True
        except DocumentNotFoundError:
            self.sync_job.log_error("Couldn't reload sync job")
            return False

    async def reload_connector(self):
        try:
            await self.connector.reload()
            return True
        except DocumentNotFoundError:
            self.connector.log_error("Couldn't reload connector")
            return False

    def _content_extraction_enabled(self, sync_job_config, pipeline_config):
        if sync_job_config.get("use_text_extraction_service"):
            logger.debug(
                f"Binary content extraction via local extraction service is enabled for connector {self.connector.id} during sync job {self.sync_job.id}."
            )
            return True

        if pipeline_config.get("extract_binary_content"):
            logger.debug(
                f"Binary content extraction via pipelines is enabled for connector {self.connector.id} during sync job {self.sync_job.id}."
            )
            return True

        logger.debug(
            f"Binary content extraction is disabled for connector {self.connector.id} during sync job {self.sync_job.id}."
        )
        return False
