#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import hashlib
import json
import socket
import time
import uuid
from datetime import datetime, timezone

import elasticsearch
from connectors_sdk.catalog import SYNC_MODE_STREAMING
from connectors_sdk.config import DataSourceFrameworkConfig
from connectors_sdk.logger import logger
from connectors_sdk.source import (
    BaseDataSource,
    Checkpoint,
    SnapshotRestartRequired,
    StreamingResyncRequired,
    StreamPosition,
    StreamTruncated,
)
from connectors_sdk.utils import iso_utc
from elastic_transport import ConnectionError as ElasticTransportConnectionError
from elasticsearch import (
    ApiError,
)
from elasticsearch import (
    AuthorizationException as ElasticAuthorizationException,
)

from connectors.catalog import selection_fingerprint
from connectors.checkpoints import (
    SyncCheckpoints,
    destination_documents,
    has_uuids,
    same_index,
    unfinished_snapshot_id,
)
from connectors.config import (
    DEFAULT_CHECKPOINT_INTERVAL,
    DEFAULT_CHECKPOINT_MAX_DOCS,
    DEFAULT_ERROR_WINDOW_SECONDS,
    DEFAULT_FENCE_GC_DELETES,
    DEFAULT_STREAMING_LAG_WARNING_THRESHOLD,
    idle_job_timeout,
    streaming_pause_retention,
    streaming_takeover_timeout,
)
from connectors.dead_letter import dead_letter_queue
from connectors.es.client import License, with_concurrency_control
from connectors.es.index import DocumentNotFoundError
from connectors.es.license import requires_platinum_license
from connectors.es.management_client import ESManagementClient
from connectors.es.sink import (
    CREATES_QUEUED,
    DELETES_QUEUED,
    OP_INDEX,
    UPDATES_QUEUED,
    SyncOrchestrator,
    UnsupportedJobType,
)
from connectors.fencing import (
    ELAPSED_BITS,
    StaleWorkerError,
    StaleWriteError,
    WriteFence,
    lease_for,
    report_interval_for,
)
from connectors.job_streams import JobStreamReporter
from connectors.protocol import JobStatus, JobType
from connectors.protocol.connectors import (
    DELETED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_VOLUME,
    RUNNING_STATUSES,
    ProtocolError,
    error_message,
)
from connectors.rejections import (
    REJECTED_DOCUMENT_COUNT,
    REJECTED_DOCUMENTS,
    RejectedDocuments,
)
from connectors.streaming_state import (
    JOB_COUNTERS,
    MAX_COUNTER,
    POSITION_STREAM,
    RESTART_RESET_AFTER,
    SNAPSHOT_DONE,
    SNAPSHOT_PENDING,
    STREAM_COUNTERS,
    after,
    destination_of,
    event,
    full_sync_unfinished,
    has_streaming_streams,
    own_snapshot_of,
    plan_refresh,
    release_resources,
    restart_delay,
    saturate,
    snapshot_of,
    snapshots_while_streaming,
    start_position,
    streaming_enabled,
    wanted_definitions,
    with_own_snapshot,
)
from connectors.utils import truncate_id

UTF_8 = "utf-8"

# How long a streaming job that has to make way for a content sync waits for the next checkpoint of its source.
STREAMING_STOP_TIMEOUT = 30
JOB_REPORTING_INTERVAL = 10
JOB_CHECK_INTERVAL = 5
ES_ID_SIZE_LIMIT = 512
SYNC_HEALTH = "sync_health"
HEALTH_LOG_INTERVAL = 60

LAG_WARNING_INTERVAL = 300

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


class StreamingJobTakenOverError(Exception):
    pass


class StreamingSettingsChangedError(Exception):
    pass


class StreamingTurnedOffError(Exception):
    pass


class StreamingStopTimeoutError(Exception):
    pass


class ConnectorJobNotRunningError(Exception):
    def __init__(self, job_id, status):
        super().__init__(
            f"Connector job (ID: {job_id}) is not running but in status of {status}."
        )


def _iso(epoch_seconds):
    if epoch_seconds is None:
        return None
    return iso_utc(datetime.fromtimestamp(epoch_seconds, tz=timezone.utc))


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
        self._saved_position = None
        # `True` once the streaming job is claimed, `False` when the claim raised.
        self.streaming_claim = None
        # The generation of the streaming job its reader was started with.
        self._generation = None
        self._counter_base = {}
        self._reported_stream_counts = {}
        self._counter_saturated = False
        # The streaming job of the connector as a full or incremental sync found it.
        self._streaming_job = None
        self._stopping = False
        self._stopping_since = 0.0
        # Tells this run of a job apart from a worker that takes the job over.
        self._worker_id = uuid.uuid4().hex
        self._fence = None
        self._rejected = None
        self._rejected_reported = 0
        self._health_logged_at = time.monotonic()
        self._lag_warned_at = None
        # The last position the source yielded, `None` once it yielded something after it.
        self._newest_position = None
        # The claim found a configuration that points at other data, so this run takes no snapshot.
        self._invalidated = False
        # The snapshots this streaming job takes itself, by stream, and the checkpoint of each that is saved.
        self._own_snapshots = {}
        self._saved_own_snapshots = {}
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
            if not await self._claim(job_type, sync_cursor):
                return

            self.data_provider = self.source_klass(
                configuration=self.sync_job.configuration
            )
            self.data_provider.set_logger(self.sync_job.logger)
            self.data_provider.set_connector_id(self.connector.id)
            if getattr(self.source_klass, "streaming_sync_enabled", False) is True:
                self.data_provider.set_cluster_uuid(
                    await self.sync_job.index.cluster_uuid()
                )
            self.data_provider.set_framework_config(
                self._data_source_framework_config()
            )

            self.sync_job.log_debug("Instantiated data provider for the sync job.")

            if self.sync_job.is_content_sync():
                self.data_provider.set_selected_streams(self._streams_to_read())

            await self._prepare_checkpoints()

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
                self.update_ingestion_stats(
                    JOB_REPORTING_INTERVAL
                    if self._fence is None
                    else report_interval_for(
                        self._lease_timeout(), JOB_REPORTING_INTERVAL
                    )
                )
            )

            await self._watch_job(job_type)
            sync_error = self.sync_orchestrator.get_error()
            sync_status = JobStatus.COMPLETED if sync_error is None else JobStatus.ERROR
            if job_type == JobType.STREAMING and sync_error is None:
                sync_status = JobStatus.SUSPENDED
            await self._sync_done(sync_status=sync_status, sync_error=sync_error)
        except (StreamingJobTakenOverError, StaleWorkerError) as e:
            reason = str(e) or "Another worker took it over."
            self.sync_job.log_warning(
                f"This worker no longer runs the sync job, stopping without saving positions or job state. {reason}"
            )
            await self._stop_tasks()
        except StreamingSettingsChangedError as e:
            self.sync_job.log_info(
                f"Suspending the streaming sync to continue with the settings of the connector: {e}"
            )
            await self._sync_done(sync_status=JobStatus.SUSPENDED, reason=str(e))
        except StreamingTurnedOffError as e:
            self.sync_job.log_info(f"Ending the streaming sync: {e}")
            await self._sync_done(sync_status=JobStatus.CANCELED, reason=str(e))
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
            if self.sync_job.job_type == JobType.STREAMING:
                await self._stop_tasks()
                # Written first: if it fails the job stays canceling and the worker that takes it over tries again.
                await self.connector.disable_streaming()
            await self._sync_done(
                sync_status=JobStatus.CANCELED, reason="canceled by the user"
            )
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
            if self._rejected is not None:
                await self._rejected.close()
            if self.data_provider is not None:
                await self.data_provider.close()

    def _streams_to_read(self):
        """The selection of the connector. A streaming job leaves out the streams that wait for their snapshot."""
        selected = self.connector.selected_streams
        if self.sync_job.job_type != JobType.STREAMING or selected is None:
            return selected
        started = {*self.sync_job.started_streams(), *self._streams_to_snapshot()}
        waiting = [
            stream.get("name")
            for stream in selected
            if stream.get("sync_mode") == SYNC_MODE_STREAMING
            and stream.get("name") not in started
        ]
        if waiting:
            self.sync_job.log_info(
                f"Not streaming {', '.join(waiting)} yet: streaming starts after the next full sync, which takes the snapshot"
            )
        return [stream for stream in selected if stream.get("name") not in waiting]

    def _streams_to_snapshot(self):
        """The pending streams whose snapshot this streaming job takes itself, by name."""
        if (
            self._invalidated
            or not snapshots_while_streaming(self.source_klass)
            or full_sync_unfinished(self.connector)
        ):
            return {}
        return {
            name: stream
            for name, stream in self.sync_job.streams.items()
            if stream.get("snapshot") == SNAPSHOT_PENDING
        }

    async def _prepare_own_snapshots(self):
        """Gives every snapshot this job takes its marker, and notes the markers of the documents its end deletes.

        Both are stored before the source reads, so a job that continues the snapshot stamps and deletes the same.
        """
        client = self.sync_orchestrator.es_management_client
        new = {}
        for name, stream in self._streams_to_snapshot().items():
            own = own_snapshot_of(stream)
            if own is None:
                sweep = await client.stream_markers(self.sync_job.index_name, name)
                if sweep is None:
                    self.sync_job.log_warning(
                        f"The documents of stream '{name}' have too many different snapshot markers to tell the ones from before its snapshot, "
                        "so documents of rows that were deleted meanwhile stay until a full sync"
                    )
                own = {
                    "marker": uuid.uuid4().hex,
                    "sweep": sweep or [],
                    "rejected": False,
                    "state": None,
                }
                new[name] = {"start_position": with_own_snapshot(stream, own)}
            self._own_snapshots[name] = own
            self._saved_own_snapshots[name] = Checkpoint(name, own.get("state"))
        if new:
            await self.sync_job.owner_write(
                self._owner(), streams=new, lease_timeout=self._lease_timeout()
            )
        self.checkpoints.stream_markers = {
            name: own["marker"] for name, own in self._own_snapshots.items()
        }
        self.checkpoints.stream_sweeps = {
            name: own["sweep"] for name, own in self._own_snapshots.items()
        }
        self.checkpoints.stream_rejected = self._rejected_in_own_snapshot

    def _rejected_in_own_snapshot(self, stream):
        own = self._own_snapshots.get(stream) or {}
        return bool(own.get("rejected") or self._rejected.by_stream.get(stream))

    def _own_snapshot_changes(self):
        """What the acknowledged checkpoints of the snapshots this job takes change on their streams, and those checkpoints."""
        changes, acknowledged = {}, {}
        for name, own in self._own_snapshots.items():
            checkpoint = self.checkpoints.streams.get(name)
            rejected = self._rejected_in_own_snapshot(name)
            if checkpoint is None or (
                checkpoint is self._saved_own_snapshots.get(name)
                and rejected == bool(own.get("rejected"))
            ):
                continue
            stream = self.sync_job.streams.get(name)
            if stream is None:
                continue
            acknowledged[name] = (checkpoint, rejected)
            if checkpoint.complete:
                changes[name] = {
                    "snapshot": SNAPSHOT_DONE,
                    "start_position": start_position(
                        snapshot_of(stream),
                        checkpoint.state,
                        self.checkpoints.destination,
                    ),
                }
            else:
                changes[name] = {
                    "start_position": with_own_snapshot(
                        stream,
                        own | {"state": checkpoint.state, "rejected": rejected},
                    )
                }
        return changes, acknowledged

    def _own_snapshots_saved(self, acknowledged):
        for name, (checkpoint, rejected) in acknowledged.items():
            self._saved_own_snapshots[name] = checkpoint
            self._own_snapshots[name]["rejected"] = rejected
            if checkpoint.complete:
                del self._own_snapshots[name]
                self.sync_job.log_info(
                    f"The snapshot of stream '{name}' is done, it is streamed from here on"
                )

    async def _prepare_checkpoints(self):
        self.checkpoints = await self._load_checkpoints()
        streaming = self.sync_job.job_type == JobType.STREAMING
        if self.checkpoints is not None and streaming:
            await self._require_snapshots_of_destination()
            self._saved_position = self.sync_job.position
            self.data_provider.set_streaming_position(self._saved_position)
            self.data_provider.set_checkpoints(
                {
                    name: Checkpoint(name, (own_snapshot_of(stream) or {}).get("state"))
                    for name, stream in self._streams_to_snapshot().items()
                }
                | {
                    name: Checkpoint(name, state, complete=True)
                    for name, state in self.sync_job.started_streams().items()
                }
            )
        elif self.checkpoints is not None:
            if self.checkpoints.invalidated:
                self.sync_job.log_info(
                    f"The checkpoints were not saved for the current index {self.sync_job.index_name}, dropping them"
                )
            if self._streaming_job is not None:
                self.data_provider.set_streaming_position(self._streaming_job.position)
            self.data_provider.set_checkpoints(
                dict(self.checkpoints.streams),
                synced_streams=self.checkpoints.synced_streams,
            )
            if self.checkpoints.resumed:
                if await self.data_provider.can_continue_full_sync():
                    self.sync_job.log_info(
                        f"Resuming the unfinished full sync {self.checkpoints.snapshot_id}"
                    )
                else:
                    self.sync_job.log_info(
                        f"The data source can't continue the unfinished full sync {self.checkpoints.snapshot_id}, starting over"
                    )
                    self.checkpoints.start_over()
                    self.data_provider.set_checkpoints(
                        dict(self.checkpoints.streams),
                        synced_streams=self.checkpoints.synced_streams,
                    )
        if self.checkpoints is not None:
            continues = streaming
            if continues:
                self._job_streams.continue_counts()
            self._rejected = RejectedDocuments(
                self.sync_job.logger,
                stored={
                    key: self.sync_job.get(key)
                    for key in (REJECTED_DOCUMENT_COUNT, REJECTED_DOCUMENTS)
                }
                if continues
                else None,
                window=self.bulk_options.get("error_monitor", {}).get(
                    "error_window_seconds", DEFAULT_ERROR_WINDOW_SECONDS
                ),
                dead_letter=dead_letter_queue(
                    self.sync_job,
                    self.connector,
                    self.es_config,
                    write_epoch=self._write_epoch(),
                    continues=continues,
                ),
            )

    async def _require_snapshots_of_destination(self):
        """The position follows snapshots that a full sync wrote to one index, so another index does not hold what it continues."""
        destination = self.checkpoints.destination
        started = list(self.sync_job.started_streams())
        moved = [
            name
            for name in started
            if not same_index(destination_of(self.sync_job.streams[name]), destination)
        ]
        if moved:
            raise StreamingResyncRequired(
                moved,
                f"the index {self.sync_job.index_name} is not the one the last full sync wrote to",
            )
        if not started or has_uuids(destination):
            return
        # Without UUIDs an index that was created again looks the same, except that it is empty.
        documents = destination_documents(self.connector.sync_cursor, destination)
        if documents and await self.connector.document_count() == 0:
            raise StreamingResyncRequired(
                started,
                f"the index {self.sync_job.index_name} is empty and the last full sync left {documents} documents in it",
            )

    async def _watch_job(self, job_type):
        """Returns when the extractor and the sink are done."""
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

    async def _claim(self, job_type, sync_cursor):
        if job_type == JobType.STREAMING:
            try:
                return await self._claim_streaming_sync()
            except Exception:
                if self._fence is None:
                    self.streaming_claim = False
                raise
        await self.sync_job.claim(sync_cursor=sync_cursor)
        self.sync_job.log_debug("Successfully claimed the sync job.")
        if self._checkpointing_source():
            await self._fence_claimed_job()
        return True

    def _checkpointing_source(self):
        return (
            self.sync_job.is_content_sync()
            and getattr(self.source_klass, "checkpointing_enabled", False) is True
        )

    def _lease_timeout(self):
        if self.sync_job.job_type == JobType.STREAMING:
            return streaming_takeover_timeout(self.service_config)
        return idle_job_timeout(self.service_config)

    def _write_epoch(self):
        return None if self._fence is None else self._fence.write_epoch

    def _owner(self):
        """The claim of this worker, which every write to the streaming job names."""
        return self._worker_id, self._write_epoch()

    async def _start_fence(self, write_epoch, mark):
        """The job document names this worker by now. Everything read from the connector before this is outdated."""
        self._fence = WriteFence(
            write_epoch,
            lease_for(self._lease_timeout()),
            self._report_job,
            self.sync_job.logger,
        )
        self._fence.renewed(mark)
        if self.sync_job.job_type == JobType.STREAMING:
            return
        if not await self.connector.register_write_epoch(write_epoch):
            self._fence.lost = True
            msg = f"A later claim than write epoch {write_epoch} is registered on the connector"
            raise StaleWorkerError(msg)
        if not await self.reload_connector():
            raise ConnectorNotFoundError(self.connector.id)

    def _streaming_source(self):
        return getattr(self.source_klass, "streaming_sync_enabled", False) is True

    async def _highest_written_epoch(self):
        """The write epoch of the highest version in the content index, 0 if it has none.

        A streaming job that was deleted took its epoch with it, and the documents it wrote keep theirs.
        """
        try:
            response = await self.sync_job.index.client.search(
                index=self.sync_job.index_name,
                size=1,
                sort=[{"_version": "desc"}],
                version=True,
                source=False,
                ignore_unavailable=True,
            )
        except _RETRIABLE_INGESTION_STATS_ERRORS as e:
            self.sync_job.log_warning(
                f"Could not read the highest document version of the index: {e}"
            )
            return 0
        hits = response["hits"]["hits"]
        return hits[0]["_version"] >> ELAPSED_BITS if hits else 0

    async def _fence_claimed_job(self):
        floor = 0
        if self._streaming_source():
            self._streaming_job = await self.sync_job.index.streaming_job(
                self.connector.id
            )
            if self._streaming_job is not None:
                # The writers of the streaming job count on its own document.
                floor = self._streaming_job.write_epoch
            if not floor:
                floor = await self._highest_written_epoch()
        write_epoch = await self.connector.reserve_write_epoch(floor=floor)
        mark = WriteFence.mark()
        await self.sync_job.adopt(self._worker_id, write_epoch, self._lease_timeout())
        await self._start_fence(write_epoch, mark)

    def _streaming_counters(self):
        """The counters of this generation of the streaming job, which stay within what their mapping holds."""
        stats = (
            {}
            if self.sync_orchestrator is None
            else self.sync_orchestrator.ingestion_stats()
        )
        counters = {
            key: self._counter_base.get(key, 0) + stats.get(key, 0)
            for key in (
                INDEXED_DOCUMENT_COUNT,
                INDEXED_DOCUMENT_VOLUME,
                DELETED_DOCUMENT_COUNT,
            )
        }
        return self._saturated(counters)

    def _saturated(self, counters):
        if not self._counter_saturated and any(
            value > MAX_COUNTER for value in counters.values()
        ):
            self._counter_saturated = True
            self.sync_job.log_warning(
                f"A counter of the streaming sync passed {MAX_COUNTER}, which is the highest value its field holds. It stays there until the next generation of the job."
            )
        return {key: saturate(value) for key, value in counters.items()}

    def _rejected_record(self):
        record = self._rejected.to_doc()
        return record | self._saturated(
            {REJECTED_DOCUMENT_COUNT: record[REJECTED_DOCUMENT_COUNT]}
        )

    def _changed_stream_counts(self, status=None, error=None):
        """The counters of the streams that counted since the last report, and with `status` every stream that is read."""
        changes = {}
        rejected = {} if self._rejected is None else self._rejected.by_stream
        for stream, counts in self._job_streams.counts(rejected).items():
            if stream not in self.sync_job.streams:
                continue
            counts = self._saturated(counts)
            if self._reported_stream_counts.get(stream) != counts:
                changes[stream] = dict(counts)
        if status is not None:
            for stream in {*self.sync_job.started_streams(), *self._own_snapshots}:
                changes[stream] = changes.get(stream, {}) | {
                    "status": status.value,
                    "error": error,
                }
        return changes

    async def _report_streaming_job(self):
        mark = WriteFence.mark()
        doc = self._streaming_counters() | {SYNC_HEALTH: self._sync_health()}
        rejected_version = None
        if self._rejected is not None:
            if self._rejected.version != self._rejected_reported:
                rejected_version = self._rejected.version
                doc.update(self._rejected_record())
        restart = self.sync_job.restart
        if (
            restart.get("count")
            and time.time() - (self._start_time or time.time()) >= RESTART_RESET_AFTER
        ):
            doc["restart"] = restart | {"count": 0, "next_attempt_at": None}
        streams = self._changed_stream_counts()
        await self.sync_job.owner_write(
            self._owner(),
            doc=doc,
            streams=streams or None,
            lease_timeout=self._lease_timeout(),
        )
        self._reported_stream_counts.update(streams)
        if rejected_version is not None:
            self._rejected_reported = rejected_version
        return mark

    async def _report_job(self):
        """Reports progress and health to the job document, which also renews the lease of the fence."""
        if self.sync_job.job_type == JobType.STREAMING:
            return await self._report_streaming_job()
        mark = WriteFence.mark()
        stats = (
            {}
            if self.sync_orchestrator is None
            else self.sync_orchestrator.ingestion_stats()
        )
        doc = {
            INDEXED_DOCUMENT_COUNT: stats.get(INDEXED_DOCUMENT_COUNT, 0),
            INDEXED_DOCUMENT_VOLUME: stats.get(INDEXED_DOCUMENT_VOLUME, 0),
            DELETED_DOCUMENT_COUNT: stats.get(DELETED_DOCUMENT_COUNT, 0),
            SYNC_HEALTH: self._sync_health(),
        }
        rejected_version = None
        if (
            self._rejected is not None
            and self._rejected.version != self._rejected_reported
        ):
            rejected_version = self._rejected.version
            doc.update(self._rejected.to_doc())
        if not await self.sync_job.report(self._worker_id, doc):
            msg = "Another worker took the sync job over or another process ended it."
            raise StaleWorkerError(msg)
        if rejected_version is not None:
            self._rejected_reported = rejected_version
        return mark

    async def _record_rejections(self):
        """A position only moves past a rejected document once the job document has its record,
        and its dead letter entry is written or the job document has counted it as failed."""
        if self._fence is None or self._rejected is None:
            return
        if self._rejected.version != self._rejected_reported:
            await self._fence.renew()
        await self._rejected.settle()
        if self._rejected.version != self._rejected_reported:
            await self._fence.renew()

    def _sync_health(self, job_status=JobStatus.IN_PROGRESS):
        now = time.time()
        threshold = self.service_config.get(
            "streaming_lag_warning_threshold", DEFAULT_STREAMING_LAG_WARNING_THRESHOLD
        )
        streaming = self.sync_job.job_type == JobType.STREAMING
        source_time = lag = checkpoint_at = checkpoint_age = None
        if self.checkpoints is not None:
            source_time = self.checkpoints.applied_source_time() if streaming else None
            checkpoint_at = self.checkpoints.acknowledged_at
        caught_up = False
        if source_time is not None:
            lag = round(max(now - source_time, 0), 3)
            # A source that says it read everything and then goes silent is behind by an unknown amount.
            caught_up = self._caught_up() and not (threshold and lag > threshold)
            if caught_up:
                lag = 0
        if checkpoint_at is not None:
            checkpoint_age = round(max(now - checkpoint_at, 0), 3)

        issues = []
        if job_status == JobStatus.IN_PROGRESS and streaming and threshold:
            if lag is not None and lag > threshold:
                issues.append("lagging")
            # A source yields checkpoints while it is idle, so none for this long means it is stuck or Elasticsearch does not answer.
            stalled_for = (
                checkpoint_age
                if checkpoint_age is not None
                else now - (self._start_time or now)
            )
            if stalled_for > threshold:
                issues.append("stalled")
        recently_rejected = (
            0 if self._rejected is None else self._rejected.recent_count()
        )
        if recently_rejected:
            issues.append("rejected_documents")
        if job_status == JobStatus.IN_PROGRESS and self.data_provider is not None:
            issues.extend(self.data_provider.health_issues())

        if job_status != JobStatus.IN_PROGRESS:
            status = "stopped"
        else:
            status = "degraded" if issues else "healthy"
        return {
            "status": status,
            "issues": issues,
            "job_id": self.sync_job.id,
            "job_type": self.sync_job.job_type.value,
            "job_status": job_status.value,
            "updated_at": iso_utc(),
            "lag_seconds": lag,
            "caught_up": caught_up,
            "source_time": _iso(source_time),
            "last_checkpoint_at": _iso(checkpoint_at),
            "last_checkpoint_age_seconds": checkpoint_age,
            REJECTED_DOCUMENT_COUNT: 0
            if self._rejected is None
            else self._rejected.count,
            "recently_rejected_document_count": recently_rejected,
            "write_epoch": self._write_epoch(),
        }

    def _caught_up(self):
        """Whether the source had nothing newer than its last position and everything up to it is acknowledged."""
        newest = self._newest_position
        return (
            newest is not None
            and newest.caught_up
            and self.checkpoints.streams.get(POSITION_STREAM) is newest
        )

    def _log_health(self, health):
        now = time.monotonic()
        lag = health["lag_seconds"]
        summary = (
            f"lag {'unknown' if lag is None else f'{lag:.1f} seconds'}, "
            f"last checkpoint {'none yet' if health['last_checkpoint_age_seconds'] is None else str(round(health['last_checkpoint_age_seconds'], 1)) + ' seconds ago'}, "
            f"rejected documents {health[REJECTED_DOCUMENT_COUNT]} ({health['recently_rejected_document_count']} recently)"
        )
        if "lagging" in health["issues"] or "stalled" in health["issues"]:
            if (
                self._lag_warned_at is None
                or now - self._lag_warned_at >= LAG_WARNING_INTERVAL
            ):
                self._lag_warned_at = now
                self.sync_job.log_warning(
                    f"Streaming sync is behind ({', '.join(health['issues'])}): {summary}"
                )
            return
        if self._lag_warned_at is not None:
            self._lag_warned_at = None
            self.sync_job.log_info(f"Streaming sync caught up: {summary}")
        if now - self._health_logged_at >= HEALTH_LOG_INTERVAL:
            self._health_logged_at = now
            self.sync_job.log_info(f"Streaming sync health: {summary}")

    async def _load_checkpoints(self):
        if not self._checkpointing_source():
            return None

        # The orchestrator and its client only exist once the source was validated.
        client = ESManagementClient(self.es_config)
        try:
            destination = await self._destination(client)
        finally:
            await client.close()

        streaming = self.sync_job.job_type == JobType.STREAMING
        return SyncCheckpoints(
            None if streaming else self.connector.sync_cursor,
            self.sync_job.job_type,
            self._job_fingerprint(),
            destination,
            resume=self.bulk_options.get("checkpoint", {}).get("resume", True),
            # The sweep of the full sync that continues would delete what the stream wrote without it.
            unfinished=unfinished_snapshot_id(self.connector.sync_cursor, destination)
            if streaming
            else None,
        )

    async def _destination(self, client):
        """Changes when the index name changes, the index is created again or an alias gets other indices.

        The index name alone where Elasticsearch names no UUIDs, `None` if the index does not exist.
        """
        uuids = await client.get_index_uuids(self.sync_job.index_name)
        if uuids is None:
            return self.sync_job.index_name
        if not uuids:
            return None
        return f"{self.sync_job.index_name}/{','.join(sorted(uuids.values()))}"

    def _job_fingerprint(self):
        """Changes with the settings that decide which documents a sync writes and how."""
        settings = [
            self.sync_job.configuration.to_dict(),
            dict(self.sync_job.filtering),
            dict(self.sync_job.pipeline),
        ]
        selected_streams = self.data_provider.selected_streams()
        if selected_streams is not None:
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
            await self._save_cursor(self.checkpoints.cursor())
            self._persisted_checkpoints = persisting
            await self._report_job_streams(JobStatus.IN_PROGRESS)
        except _RETRIABLE_INGESTION_STATS_ERRORS as e:
            self.sync_job.log_warning(
                f"Failed to save checkpoints; will retry. Error: {e}", exc_info=True
            )

    async def _save_cursor(self, cursor):
        await self._record_rejections()
        if not await self.connector.update_sync_cursor(
            cursor, write_epoch=self._write_epoch()
        ):
            if self._fence is not None:
                self._fence.lost = True
            msg = "A later claim of the connector is registered, its sync cursor was left alone."
            raise StaleWorkerError(msg)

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

    async def _position_saved(self):
        try:
            await self.data_provider.position_saved(self._saved_position)
        except Exception as e:
            self.sync_job.log_warning(
                f"The data source failed to handle the saved position: {e}",
                exc_info=True,
            )

    async def _release_outdated_resources(self):
        await release_resources(
            self.source_klass,
            self.sync_job.configuration,
            self.connector.id,
            await self.sync_job.index.cluster_uuid(),
            self.sync_job.logger,
        )

    async def _end_canceling_streaming_sync(self):
        """The worker of a job the user canceled is gone, so the job is ended for it."""
        await self.connector.disable_streaming()
        try:
            ended = await self.sync_job.take(
                self._worker_id,
                doc={
                    "status": JobStatus.CANCELED.value,
                    "canceled_at": iso_utc(),
                    "release_at": after(self._pause_retention()),
                },
                event=event(
                    self.sync_job.generation,
                    JobStatus.CANCELING.value,
                    JobStatus.CANCELED.value,
                    "canceled by the user, its worker was gone",
                ),
                claim=True,
            )
        except elasticsearch.ConflictError:
            ended = False
        if ended:
            self.sync_job.log_info("Ended a canceled streaming sync without a worker")

    def _pause_retention(self):
        return streaming_pause_retention(self.service_config, self.connector)

    async def _claim_streaming_sync(self):
        """Claims the streaming job for this worker with the settings and the selection of the connector."""
        job = self.sync_job
        if job.status == JobStatus.CANCELING:
            await self._end_canceling_streaming_sync()
            return False

        refresh = plan_refresh(job, self.connector, self.source_klass)
        self._invalidated = refresh.invalidated
        if refresh.invalidated:
            await self._release_outdated_resources()
        previous = job.status.value
        taken_from = job.worker_id if previous in RUNNING_STATUSES else None
        # Higher than what the content syncs of the connector reserved, and than what a job before this one wrote.
        floor = self.connector.get("write_epoch_counter", default=0)
        if not job.write_epoch:
            floor = max(floor, await self._highest_written_epoch())
        generation = job.generation
        if refresh.changed:
            generation = refresh.new_generation(generation + 1)
        refresh.reading(JobStatus.IN_PROGRESS.value)
        reason = (
            f"claimed by worker {self._worker_id}"
            if taken_from is None
            else f"worker {self._worker_id} took it over from {taken_from}, which stopped reporting"
        )
        if refresh.changed:
            reason += f"; {refresh.reason}"
        mark = WriteFence.mark()
        try:
            write_epoch = await job.take(
                self._worker_id,
                floor,
                doc=refresh.doc
                | {
                    "status": JobStatus.IN_PROGRESS.value,
                    "started_at": iso_utc(),
                    "worker_hostname": socket.gethostname(),
                    "lease_timeout": self._lease_timeout(),
                    "generation": generation,
                    "error": None,
                    "release_at": None,
                },
                streams=refresh.streams or None,
                event=event(generation, previous, JobStatus.IN_PROGRESS.value, reason),
                lease_timeout=self._lease_timeout(),
                claim=True,
            )
        except elasticsearch.ConflictError:
            write_epoch = None
        if write_epoch is None:
            self.sync_job.log_info(
                "Another worker holds the streaming sync, leaving it alone"
            )
            return False
        self.sync_job.log_info(
            f"Claimed the streaming sync as worker {self._worker_id} with write epoch {write_epoch}"
        )
        self._generation = generation
        self._counter_base = {key: job.get(key, default=0) for key in JOB_COUNTERS}
        self._reported_stream_counts = {
            name: {key: stream.get(key, 0) for key in STREAM_COUNTERS}
            for name, stream in job.streams.items()
        }
        await self._start_fence(write_epoch, mark)
        self.streaming_claim = True

        # The job is in progress by now, so a content sync that starts later waits for it.
        if await self._content_sync_waiting_or_running():
            self.sync_job.log_info(
                "A content sync is waiting or running, suspending the streaming sync until it is done"
            )
            await self._sync_done(
                sync_status=JobStatus.SUSPENDED,
                reason="a content sync is waiting or running",
            )
            return False
        if not job.started_streams() and not self._streams_to_snapshot():
            self.sync_job.log_info(
                "No stream has a snapshot yet, the streaming sync waits for a full sync"
            )
            await self._sync_done(
                sync_status=JobStatus.SUSPENDED,
                reason="no stream has a snapshot, a full sync takes them",
            )
            return False
        return True

    async def _streaming_tick(self):
        """Saves the acknowledged position, follows the connector and makes way for a content sync."""
        if not streaming_enabled(self.connector):
            msg = "streaming was turned off"
            raise StreamingTurnedOffError(msg)
        if not has_streaming_streams(self.connector):
            msg = "no stream is selected for streaming anymore"
            raise StreamingTurnedOffError(msg)

        refresh = plan_refresh(self.sync_job, self.connector, self.source_klass)
        if refresh.changed:
            raise StreamingSettingsChangedError(refresh.reason)

        # A source that waits for its server yields no position to stop at.
        if (
            self._stopping
            and time.monotonic() - self._stopping_since >= STREAMING_STOP_TIMEOUT
        ):
            raise StreamingStopTimeoutError

        try:
            await self._save_streaming_position()
            if not self._stopping and await self._content_sync_waiting_or_running():
                self.sync_job.log_info(
                    "A content sync is waiting, stopping at the next position"
                )
                self._stopping = True
                self._stopping_since = time.monotonic()
        except _RETRIABLE_INGESTION_STATS_ERRORS as e:
            self.sync_job.log_warning(
                f"Failed to save the position; will retry. Error: {e}",
                exc_info=True,
            )

    def _acknowledged_position(self):
        acknowledged = self.checkpoints.streams.get(POSITION_STREAM)
        return self._saved_position if acknowledged is None else acknowledged.state

    async def _save_streaming_position(self):
        position = self._acknowledged_position()
        streams, acknowledged = self._own_snapshot_changes()
        _, operations, persisted_at = self._persisted_checkpoints
        options = self.bulk_options.get("checkpoint", {})
        if (position == self._saved_position and not streams) or (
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
        await self._rejected.settle()
        mark = WriteFence.mark()
        doc = {"position": position, "checkpointed_at": iso_utc()}
        rejected_version = self._rejected.version
        if rejected_version != self._rejected_reported:
            # The position only moves past a rejected document together with its record.
            doc.update(self._rejected_record())
        await self.sync_job.owner_write(
            self._owner(),
            doc=doc,
            streams=streams or None,
            lease_timeout=self._lease_timeout(),
        )
        self._fence.renewed(mark)
        self._rejected_reported = rejected_version
        self._saved_position = position
        self._persisted_checkpoints = persisting
        self._own_snapshots_saved(acknowledged)
        await self._position_saved()

    async def _streaming_sync_done(self, sync_status, sync_error=None, reason=None):
        """Ends this run of the streaming job with one write, which only applies while this worker holds the job."""
        await self._stop_tasks()
        job = self.sync_job
        generation = job.generation if self._generation is None else self._generation
        doc = {
            "status": sync_status.value,
            "error": None if sync_error is None else error_message(sync_error),
            SYNC_HEALTH: self._sync_health(sync_status),
        } | self._streaming_counters()
        if self._rejected is not None:
            # The last position is only saved past entries that are written or counted as failed.
            await self._rejected.close()
            doc.update(self._rejected_record())
        streams = self._changed_stream_counts(
            sync_status, doc["error"] if sync_status == JobStatus.ERROR else None
        )
        position = None
        save_position = True
        acknowledged = {}
        if self.checkpoints is not None:
            own_changes, acknowledged = self._own_snapshot_changes()
            for name, changes in own_changes.items():
                streams[name] = streams.get(name, {}) | changes
        if isinstance(sync_error, StreamingResyncRequired):
            for stream in sync_error.streams:
                acknowledged.pop(stream, None)
                if stream in job.streams:
                    # It keeps the id of the snapshot it had, so only a later full sync brings it back.
                    streams[stream] = streams.get(stream, {}) | {
                        "snapshot": SNAPSHOT_PENDING,
                        "start_position": start_position(
                            snapshot_of(job.streams[stream])
                        ),
                        "status": JobStatus.ERROR.value,
                        "error": doc["error"],
                    }
            if not {*job.started_streams(), *self._own_snapshots} - set(
                sync_error.streams
            ):
                # No stream is left that the position is good for.
                save_position = False
                doc.update({"position": None, "checkpointed_at": None})
        if save_position and self.checkpoints is not None:
            position = self._acknowledged_position()
            if position != self._saved_position:
                doc.update({"position": position, "checkpointed_at": iso_utc()})
            else:
                position = None
        if isinstance(sync_error, StaleWriteError):
            newer = sync_error.newer_write_epoch()
            if newer is not None:
                # Another writer used higher epochs than the job knows, the next claim has to be above them.
                doc["write_epoch"] = max(job.write_epoch, newer)
        if sync_status == JobStatus.ERROR:
            failures = job.restart.get("count", 0) + 1
            doc["restart"] = {
                "count": failures,
                "next_attempt_at": after(restart_delay(failures)),
                "last_error": doc["error"],
                "last_error_at": iso_utc(),
            }
        if sync_status in (JobStatus.ERROR, JobStatus.CANCELED):
            doc["completed_at"] = iso_utc()
        if sync_status == JobStatus.CANCELED:
            doc["canceled_at"] = iso_utc()
            doc["release_at"] = after(self._pause_retention())
        if self._fence is not None and await self.reload_connector():
            try:
                doc["total_document_count"] = saturate(
                    await self.connector.document_count()
                )
            except Exception as e:
                self.sync_job.log_debug(f"Could not count the documents: {e}")

        if reason is None:
            reason = doc["error"] or (
                "a content sync is waiting"
                if self._stopping
                else "the service is shutting down"
            )
        change = event(generation, job.status.value, sync_status.value, reason)
        try:
            await job.owner_write(
                self._owner(), doc=doc, streams=streams or None, event=change
            )
        except StaleWorkerError as e:
            self.sync_job.log_warning(
                f"This worker no longer runs the streaming sync, leaving its state alone. {e}"
            )
            return
        except (*_RETRIABLE_INGESTION_STATS_ERRORS, elasticsearch.ConflictError) as e:
            self.sync_job.log_error(
                f"Failed to store the end of the streaming sync, another worker takes it over when its lease runs out: {e}"
            )
            return
        self._own_snapshots_saved(acknowledged)
        if position is not None:
            self._saved_position = position
            await self._position_saved()

        stats = (
            {}
            if self.sync_orchestrator is None
            else self.sync_orchestrator.ingestion_stats()
        )
        self.sync_job.log_info(
            f"Streaming sync ended with status {sync_status.value} -- "
            f"created: {stats.get(CREATES_QUEUED, 0)} | "
            f"updated: {stats.get(UPDATES_QUEUED, 0)} | "
            f"deleted: {stats.get(DELETES_QUEUED, 0)} "
            f"(took {int(time.time() - (self._start_time or time.time()))} seconds)"
        )
        self.log_counters(stats)

    async def _create_streaming_job(self):
        """The streaming job takes the snapshots of this full sync from the cursor of the connector.

        A job that exists by then is not asked to release what this full sync prepared on the backend.
        """
        if not (
            wanted_definitions(self.connector)
            or (
                streaming_enabled(self.connector)
                and has_streaming_streams(self.connector)
            )
        ):
            return
        await self.sync_job.index.create_streaming_job(self.connector)

    def _data_source_framework_config(self):
        return DataSourceFrameworkConfig(
            self.service_config.get("max_file_download_size")
        )

    async def _report_job_streams(self, status, error=None):
        if self.checkpoints is not None:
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
            if self.checkpoints.destination is None:
                # The index did not exist when the checkpoints were loaded.
                self.checkpoints.destination = await self._destination(
                    self.sync_orchestrator.es_management_client
                )
            await self.sync_orchestrator.prepare_checkpoint_fields(
                self.sync_job.index_name
            )
        gc_deletes = bulk_options.get("fence_gc_deletes", DEFAULT_FENCE_GC_DELETES)
        if self._fence is not None and gc_deletes:
            await self.sync_orchestrator.keep_delete_versions(
                self.sync_job.index_name, gc_deletes
            )
        await self._prepare_stream_mappings()
        if job_type == JobType.STREAMING:
            await self._prepare_own_snapshots()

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
            fence=self._fence,
            rejected=self._rejected,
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
            self.sync_job.job_type == JobType.STREAMING or self._fence is not None
        ) and self.sync_job.worker_id not in (None, self._worker_id)

    async def _taken_over(self):
        if not await self.reload_sync_job():
            return False
        if self._owned_by_another_worker():
            return True
        # The cleanup fails a job that stopped reporting, whatever its worker does later.
        return self._fence is not None and (
            self._fence.lost or self.sync_job.status.value not in RUNNING_STATUSES
        )

    async def _sync_done(self, sync_status, sync_error=None, reason=None):
        if self.sync_job.job_type == JobType.STREAMING:
            await self._streaming_sync_done(sync_status, sync_error, reason)
            return

        await self._stop_tasks()
        if await self._taken_over():
            self.sync_job.log_warning(
                "Another worker took the sync job over or another process ended it, leaving its state alone."
            )
            return

        if isinstance(sync_error, StaleWriteError):
            await self._outrun_write_epoch(sync_error)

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

        final = {}
        if self._rejected is not None:
            await self._rejected.close()
            final["fields"] = self._rejected.to_doc() | {
                SYNC_HEALTH: self._sync_health(sync_status)
            }

        if (
            self.checkpoints is not None
            and sync_status == JobStatus.COMPLETED
            and self.sync_orchestrator is not None
            and self.data_provider
        ):
            if self.sync_job.job_type == JobType.FULL and not has_uuids(
                self.checkpoints.destination
            ):
                self.checkpoints.destination_documents = (
                    await self.connector.document_count()
                )
            # A job that is completed while the cursor still has its snapshot would be continued by the next full sync, which then reads nothing.
            try:
                await self._save_cursor(
                    self.checkpoints.final_cursor(self.data_provider.sync_cursor())
                )
            except StaleWorkerError as e:
                self.sync_job.log_warning(f"Not saving the sync cursor: {e}")
                return
            if self.sync_job.job_type == JobType.FULL and self._streaming_source():
                try:
                    await self._create_streaming_job()
                except Exception as e:
                    self.sync_job.log_error(
                        f"Failed to create the streaming job for the snapshots of this full sync: {e}",
                        exc_info=True,
                    )

        if await self.reload_sync_job():
            if await self.reload_connector():
                persisted_stats[
                    "total_document_count"
                ] = await self.connector.document_count()

            if sync_status == JobStatus.ERROR:
                await self.sync_job.fail(
                    sync_error, ingestion_stats=persisted_stats, **final
                )
            elif sync_status == JobStatus.SUSPENDED:
                await self.sync_job.suspend(ingestion_stats=persisted_stats, **final)
            elif sync_status == JobStatus.CANCELED:
                await self.sync_job.cancel(ingestion_stats=persisted_stats, **final)
            else:
                await self.sync_job.done(ingestion_stats=persisted_stats, **final)

        if await self.reload_connector():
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
                    try:
                        await self._save_cursor(sync_cursor)
                    except StaleWorkerError as e:
                        self.sync_job.log_warning(f"Not saving the sync cursor: {e}")
                        return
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

    async def _outrun_write_epoch(self, error):
        """A document has a higher version than this job writes, although no other worker runs the job.

        The epoch counter of the connector was lost, for example because the connector was
        created again on an index it wrote before. The next job reserves a higher one.
        """
        newer = error.newer_write_epoch()
        if newer is None or not await self.reload_connector():
            return
        try:
            await self.connector.reserve_write_epoch(floor=newer, step=0)
        except Exception as e:
            self.sync_job.log_warning(
                f"Failed to raise the write epoch of the connector: {e}"
            )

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
            and await self.sync_job.index.streaming_sync_running(
                self.connector.id, streaming_takeover_timeout(self.service_config)
            )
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

            doc, lazy_download, operation = item[:3]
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
            yield (doc, lazy_download, operation, *item[3:])

    async def _streaming_docs(self):
        docs = self.data_provider.get_docs_streaming(filtering=self.sync_job.filtering)
        try:
            async for item in docs:
                if isinstance(item, StreamPosition):
                    self._newest_position = Checkpoint(
                        POSITION_STREAM,
                        item.state,
                        complete=True,
                        source_time=item.source_time,
                        caught_up=item.caught_up,
                    )
                    yield self._newest_position
                    # Everything yielded so far is covered by this position, so the job can end here.
                    if self._stopping:
                        return
                    continue

                self._newest_position = None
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
                if not isinstance(item, Checkpoint):
                    doc, lazy_download, *operation = item
                    # An operation the source names is a change it read next to the snapshot.
                    change = bool(operation)
                    operation = operation[0] if change else OP_INDEX
                    self._job_streams.count((doc, lazy_download, operation))
                    item = (doc, lazy_download, operation, change)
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
                if self._fence is not None:
                    await self._fence.renew()
                    if self.sync_job.job_type == JobType.STREAMING:
                        self._log_health(self._sync_health())
                    continue

                if not await self.reload_sync_job() or self._owned_by_another_worker():
                    break

                result = self.sync_orchestrator.ingestion_stats()
                ingestion_stats = {
                    INDEXED_DOCUMENT_COUNT: result.get(INDEXED_DOCUMENT_COUNT, 0),
                    INDEXED_DOCUMENT_VOLUME: result.get(INDEXED_DOCUMENT_VOLUME, 0),
                    DELETED_DOCUMENT_COUNT: result.get(DELETED_DOCUMENT_COUNT, 0),
                }
                await self.sync_job.update_metadata(ingestion_stats=ingestion_stats)
            except StaleWorkerError:
                break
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

        if self._owned_by_another_worker() or (
            self._fence is not None and self._fence.lost
        ):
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
