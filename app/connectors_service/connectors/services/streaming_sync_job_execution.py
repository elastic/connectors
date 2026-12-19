#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import time
from functools import cached_property

from connectors.config import streaming_takeover_timeout
from connectors.protocol import JobStatus, JobType, streaming_execution_wake_up
from connectors.protocol.connectors import RUNNING_STATUSES
from connectors.services.job_execution import JobExecutionService
from connectors.streaming_state import (
    has_streaming_streams,
    plan_refresh,
    restart_delay,
    streaming_enabled,
)
from connectors.utils import get_source_klass

CLAIMABLE = (JobStatus.PENDING, JobStatus.SUSPENDED)


class StreamingSyncJobExecutionService(JobExecutionService):
    """Runs the streaming job of every connector, which stays in progress until it is turned off or the service stops."""

    name = "sync_streaming"

    def __init__(self, config):
        super().__init__(config, "streaming_sync_job_execution_service")
        # The tasks of the jobs this service started, by job id.
        self._job_tasks = {}
        # The claims that failed in a row and the time of the next attempt, by job id.
        self._failed_claims = {}
        # Since when a job waits for the run this service still has of it, by job id.
        self._waiting_for_run = {}

    @cached_property
    def display_name(self):
        return "streaming sync job execution"

    @cached_property
    def max_concurrency_config(self):
        return "service.max_concurrent_streaming_syncs"

    @cached_property
    def job_types(self):
        return [JobType.STREAMING.value]

    @cached_property
    def max_concurrency(self):
        return self.service_config.get("max_concurrent_streaming_syncs")

    def should_execute(self, connector, sync_job):
        if sync_job.status == JobStatus.CANCELING:
            return True
        if not (streaming_enabled(connector) and has_streaming_streams(connector)):
            sync_job.log_debug("Streaming is off, the scheduler ends the job")
            return False
        source_klass = get_source_klass(self.source_list[sync_job.service_type])
        if not plan_refresh(sync_job, connector, source_klass).startable():
            sync_job.log_debug(
                "No stream has a snapshot yet, the streaming sync waits for a full sync"
            )
            return False
        return True

    @property
    def _watched_job_types(self):
        return [*self.job_types, JobType.FULL.value, JobType.INCREMENTAL.value]

    def _job_wakes_up(self, job):
        return streaming_execution_wake_up(
            job, streaming_takeover_timeout(self.service_config)
        )

    async def _poll(self, native_service_types, connector_ids):
        self.logger.debug(
            f"Polling every {self.idling} seconds for {self.display_name}"
        )
        # The streaming job of a connector is read by an id that comes from the connector, so the connectors are read first.
        supported_connector_ids = await self._read_supported_connector_ids(
            native_service_types, connector_ids
        )
        if len(supported_connector_ids) == 0:
            self.logger.debug(
                f"There's no supported connectors found with native service types [{', '.join(native_service_types)}] or connector ids [{', '.join(connector_ids)}]"
            )
            return
        async for sync_job in self._jobs_to_run(sorted(supported_connector_ids)):
            await self._sync(sync_job)

    async def _jobs_to_run(self, connector_ids):
        async for sync_job in self.sync_job_index.streaming_jobs(connector_ids):
            if sync_job.status in CLAIMABLE:
                if not self._old_run_holds(sync_job):
                    yield sync_job
                continue
            if (
                sync_job.status.value not in RUNNING_STATUSES
                or not sync_job.lease_expired()
            ):
                continue
            task = self._job_tasks.get(sync_job.id)
            if task is not None and not task.done():
                # A job this service runs could not report, for example while Elasticsearch was down.
                sync_job.log_debug(
                    "The streaming sync stopped reporting and is still run by this service"
                )
                continue
            sync_job.log_info("Taking over a streaming sync that stopped reporting")
            yield sync_job

    def _old_run_holds(self, sync_job):
        """A job that can be claimed again waits until the run this service has of it ended, for the takeover timeout at most.

        That run still reads the source, and the next one fails on what it holds there, such as a replication slot.
        """
        task = self._job_tasks.get(sync_job.id)
        if task is None or task.done():
            self._waiting_for_run.pop(sync_job.id, None)
            return False
        since, waited_for = self._waiting_for_run.get(sync_job.id, (None, None))
        if waited_for is not task:
            since = time.monotonic()
            self._waiting_for_run[sync_job.id] = (since, task)
        if time.monotonic() - since >= streaming_takeover_timeout(self.service_config):
            sync_job.log_warning(
                "The run this service has of the streaming sync has not ended, starting the next one next to it"
            )
            return False
        sync_job.log_debug(
            "The streaming sync can be claimed again, waiting for the run of this service to end"
        )
        return True

    async def _sync(self, sync_job):
        # Ending a canceled job writes no document, so it does not wait for a content sync.
        if (
            sync_job.status != JobStatus.CANCELING
            and await self.sync_job_index.content_sync_waiting_or_running(
                sync_job.connector_id
            )
        ):
            sync_job.log_debug("A content sync is waiting or running, skip the job...")
            return
        _, retry_at = self._failed_claims.get(sync_job.id, (0, 0))
        if time.monotonic() < retry_at:
            sync_job.log_debug(
                f"The last claim failed, the next attempt is in {int(retry_at - time.monotonic()) + 1} seconds"
            )
            return
        running = set(self.sync_job_pool.tasks)
        await super()._sync(sync_job)
        self._job_tasks = {
            job_id: task for job_id, task in self._job_tasks.items() if not task.done()
        }
        for task in set(self.sync_job_pool.tasks) - running:
            self._job_tasks[sync_job.id] = task

    def _job_started(self, sync_job, sync_job_runner, task):
        task.add_done_callback(
            lambda _: self._claim_ended(sync_job, sync_job_runner.streaming_claim)
        )

    def _claim_ended(self, sync_job, claimed):
        if claimed:
            self._failed_claims.pop(sync_job.id, None)
        elif claimed is False:
            failures = self._failed_claims.get(sync_job.id, (0, 0))[0] + 1
            delay = restart_delay(failures)
            self._failed_claims[sync_job.id] = (failures, time.monotonic() + delay)
            sync_job.log_warning(
                f"Could not claim the streaming sync {failures} times in a row, the next attempt is in {delay} seconds"
            )
