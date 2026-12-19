#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from functools import cached_property

from connectors.protocol import JobType, streaming_execution_wake_up
from connectors.services.job_execution import JobExecutionService


class StreamingSyncJobExecutionService(JobExecutionService):
    """Runs streaming sync jobs, which stay in progress until they are canceled or the service stops."""

    name = "sync_streaming"

    def __init__(self, config):
        super().__init__(config, "streaming_sync_job_execution_service")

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
        return True

    @property
    def _watched_job_types(self):
        return [*self.job_types, JobType.FULL.value, JobType.INCREMENTAL.value]

    def _job_wakes_up(self, job):
        return streaming_execution_wake_up(job)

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
        async for sync_job in super()._jobs_to_run(connector_ids):
            yield sync_job
        # These jobs were in progress when their worker died.
        async for sync_job in self.sync_job_index.stale_streaming_jobs(connector_ids):
            sync_job.log_info("Taking over a streaming sync that stopped reporting")
            yield sync_job

    async def _sync(self, sync_job):
        if await self.sync_job_index.content_sync_waiting_or_running(
            sync_job.connector_id
        ):
            sync_job.log_debug("A content sync is waiting or running, skip the job...")
            return
        await super()._sync(sync_job)
