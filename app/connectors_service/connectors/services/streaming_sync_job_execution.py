#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from functools import cached_property

from connectors.config import streaming_takeover_timeout
from connectors.protocol import JobType
from connectors.services.job_execution import JobExecutionService


class StreamingSyncJobExecutionService(JobExecutionService):
    """Runs streaming sync jobs, which stay in progress until they are canceled or the service stops."""

    name = "sync_streaming"

    def __init__(self, config):
        super().__init__(config, "streaming_sync_job_execution_service")
        # The tasks of the jobs this service started, by job id.
        self._job_tasks = {}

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

    async def _jobs_to_run(self, connector_ids):
        async for sync_job in super()._jobs_to_run(connector_ids):
            yield sync_job
        # These jobs were in progress when their worker died.
        async for sync_job in self.sync_job_index.stale_streaming_jobs(
            connector_ids, streaming_takeover_timeout(self.service_config)
        ):
            task = self._job_tasks.get(sync_job.id)
            if task is not None and not task.done():
                # A job this service runs could not report, for example while Elasticsearch was down.
                sync_job.log_debug(
                    "The streaming sync stopped reporting and is still run by this service"
                )
                continue
            sync_job.log_info("Taking over a streaming sync that stopped reporting")
            yield sync_job

    async def _sync(self, sync_job):
        if await self.sync_job_index.content_sync_waiting_or_running(
            sync_job.connector_id
        ):
            sync_job.log_debug("A content sync is waiting or running, skip the job...")
            return
        running = set(self.sync_job_pool.tasks)
        await super()._sync(sync_job)
        self._job_tasks = {
            job_id: task for job_id, task in self._job_tasks.items() if not task.done()
        }
        for task in set(self.sync_job_pool.tasks) - running:
            self._job_tasks[sync_job.id] = task
