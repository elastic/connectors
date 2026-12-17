#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import functools
from functools import cached_property

from connectors.es.client import License
from connectors.es.index import DocumentNotFoundError
from connectors.es.index_watcher import IndexWatcher, Watch
from connectors.es.license import requires_platinum_license
from connectors.protocol import (
    ConnectorIndex,
    DataSourceError,
    SyncJobIndex,
    is_supported_connector,
    job_execution_wake_up,
)
from connectors.services.base import BaseService, RecentFailures
from connectors.sync_job_runner import SyncJobRunner
from connectors.utils import ConcurrentTasks, get_source_klass


class JobExecutionService(BaseService):
    name = "execute"

    def __init__(self, config, service_name):
        super().__init__(config, service_name)
        self.idling = self.service_config["idling"]
        self.idling_after_error = max(
            self.idling, self.service_config["idling_after_error"]
        )
        self.source_list = config["sources"]
        self.sync_job_pool = ConcurrentTasks(max_concurrency=self.max_concurrency)
        self._supported_connector_ids = set(self.connectors.keys())
        self._other_connector_ids = set()
        self._unseen_connector_ids = set()
        self._job_of_supported_connector = False
        self._failed_jobs = RecentFailures()

    def stop(self):
        super().stop()
        self.sync_job_pool.cancel()

    @cached_property
    def display_name(self):
        raise NotImplementedError()

    @cached_property
    def max_concurrency_config(self):
        raise NotImplementedError()

    @cached_property
    def job_types(self):
        raise NotImplementedError()

    @cached_property
    def max_concurrency(self):
        raise NotImplementedError()

    def should_execute(self, connector, sync_job):
        raise NotImplementedError()

    @property
    def _watched_job_types(self):
        job_types = self.job_types
        return job_types if isinstance(job_types, list) else [str(job_types)]

    def _job_wakes_up(self, job):
        return job_execution_wake_up(job, self._watched_job_types)

    def _wake_up(self, native_service_types, connector_ids, connectors, sync_jobs):
        # A job only names its connector, so we keep the ids of the connectors we handle and of the ones we don't.
        for connector in connectors:
            self._remember(
                connector["id"],
                is_supported_connector(connector, native_service_types, connector_ids),
            )
        connector_ids_of_jobs = {
            job.get("connector_id") for job in sync_jobs if self._job_wakes_up(job)
        }
        # A poll without a pending job reads no connectors, so we find out about the connector of a job when we first see it.
        self._unseen_connector_ids = (
            connector_ids_of_jobs
            - self._supported_connector_ids
            - self._other_connector_ids
        )
        self._job_of_supported_connector = bool(
            connector_ids_of_jobs & self._supported_connector_ids
        )
        return self._job_of_supported_connector or bool(self._unseen_connector_ids)

    async def _woken_for_other_connectors(self, native_service_types, connector_ids):
        """Tells whether the jobs that ended the wait all belong to connectors we don't handle."""
        unseen, self._unseen_connector_ids = self._unseen_connector_ids, set()
        if not unseen:
            return False
        supported = await self._read_supported_connector_ids(
            native_service_types, connector_ids
        )
        for connector_id in unseen:
            self._remember(connector_id, connector_id in supported)
        return not self._job_of_supported_connector and not unseen & supported

    async def _read_supported_connector_ids(self, native_service_types, connector_ids):
        supported = {
            connector.id
            async for connector in self.connector_index.supported_connectors(
                native_service_types=native_service_types,
                connector_ids=connector_ids,
            )
        }
        self._supported_connector_ids.update(supported)
        return supported

    def _remember(self, connector_id, supported):
        known, other = self._supported_connector_ids, self._other_connector_ids
        if not supported:
            known, other = other, known
        known.add(connector_id)
        other.discard(connector_id)

    async def _jobs_to_run(self, connector_ids):
        async for sync_job in self.sync_job_index.pending_jobs(
            connector_ids=connector_ids,
            job_types=self.job_types,
        ):
            yield sync_job

    async def _sync(self, sync_job):
        if sync_job.service_type not in self.source_list:
            msg = f"Couldn't find data source class for {sync_job.service_type}"
            raise DataSourceError(msg)
        source_klass = get_source_klass(self.source_list[sync_job.service_type])
        connector_id = sync_job.connector_id

        sync_job.log_debug(f"Detected pending {sync_job.job_type} sync.")

        if self._failed_jobs.within(sync_job.id, self.idling_after_error):
            sync_job.log_debug(
                f"Starting the job failed less than {self.idling_after_error} seconds ago, skipping this poll"
            )
            return

        try:
            connector = await self.connector_index.fetch_by_id(connector_id)
        except DocumentNotFoundError:
            sync_job.log_error("Couldn't find connector")
            return

        if requires_platinum_license(sync_job, connector, source_klass):
            (
                is_platinum_license_enabled,
                license_enabled,
            ) = await self.connector_index.has_active_license_enabled(License.PLATINUM)

            if not is_platinum_license_enabled:
                sync_job.log_error(
                    f"Minimum required Elasticsearch license: '{License.PLATINUM.value}'. Actual license: '{license_enabled.value}'."
                )
                return

        if not self.should_execute(connector, sync_job):
            return

        sync_job_runner = SyncJobRunner(
            source_klass=source_klass,
            sync_job=sync_job,
            connector=connector,
            es_config=self._override_es_config(connector),
            service_config=self.service_config,
        )

        sync_job.log_debug(f"Attempting to start {sync_job.job_type} sync.")

        task = self.sync_job_pool.try_put(sync_job_runner.execute)
        if task is None:
            sync_job.log_debug(
                f"{self.display_name.capitalize()} service is already running {self.max_concurrency} sync jobs and can't run more at this poinit. Increase '{self.max_concurrency_config}' in config if you want the service to run more sync jobs."  # pyright: ignore
            )
        else:
            self._failed_jobs.watch(sync_job.id, task)
            self._job_started(sync_job, sync_job_runner, task)

    async def _poll(self, native_service_types, connector_ids):
        self.logger.debug(
            f"Polling every {self.idling} seconds for {self.display_name}"
        )
        if not native_service_types and not connector_ids:
            return
        # We read the connectors once a job shows up so a poll without work is a single search.
        supported_connector_ids = None
        async for sync_job in self._jobs_to_run(None):
            if supported_connector_ids is None:
                supported_connector_ids = await self._read_supported_connector_ids(
                    native_service_types, connector_ids
                )
                if len(supported_connector_ids) == 0:
                    self.logger.debug(
                        f"There's no supported connectors found with native service types [{', '.join(native_service_types)}] or connector ids [{', '.join(connector_ids)}]"
                    )
            supported = sync_job.connector_id in supported_connector_ids
            self._remember(sync_job.connector_id, supported)
            if supported:
                await self._sync(sync_job)

    def _job_started(self, sync_job, sync_job_runner, task):
        pass

    async def _run(self):
        self.connector_index = ConnectorIndex(self.es_config)
        self.sync_job_index = SyncJobIndex(self.es_config)

        native_service_types = self.service_config.get("service_types", []) or []
        if len(native_service_types) > 0:
            self.logger.debug(
                f"Native support for {self.display_name} for {', '.join(native_service_types)}"
            )
        else:
            self.logger.debug(
                f"No native service types configured for {self.display_name}"
            )

        connector_ids = list(self.connectors.keys())

        self.index_watcher = IndexWatcher(
            self.es_config,
            self.service_config,
            Watch(
                relevant=functools.partial(
                    self._wake_up, native_service_types, connector_ids
                ),
                connector_ids=tuple(connector_ids),
                service_types=tuple(native_service_types),
                job_types=tuple(self._watched_job_types),
            ),
            self.logger,
            sleep=lambda seconds: self._sleeps.sleep(seconds),
        )

        self.logger.info(
            f"{self.display_name.capitalize()} service started, listening to events from {self.es_config['host']}"
        )

        try:
            while self.running:
                failed = False
                try:
                    if not await self._woken_for_other_connectors(
                        native_service_types, connector_ids
                    ):
                        await self._poll(native_service_types, connector_ids)
                except Exception as e:
                    self.logger.error(e, exc_info=True)
                    self.raise_if_spurious(e)
                    failed = True

                # Immediately break instead of sleeping
                if not self.running:
                    break
                if failed:
                    await self._sleeps.sleep(self.idling_after_error)
                else:
                    self._unseen_connector_ids = set()
                    await self.index_watcher.wait(self.idling)
        finally:
            await self.sync_job_pool.join()
            await self.index_watcher.close()
            if self.connector_index is not None:
                self.connector_index.stop_waiting()
                await self.connector_index.close()
            if self.sync_job_index is not None:
                self.sync_job_index.stop_waiting()
                await self.sync_job_index.close()
        return 0
