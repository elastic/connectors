#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""
Event loop

- polls for work by calling Elasticsearch on a regular basis
- instantiates connector plugins
- mirrors an Elasticsearch index with a collection of documents
"""

import asyncio
import functools
import time
from datetime import datetime, timezone

from connectors_sdk.filtering.validation import FilteringValidationState

from connectors.es.client import License, with_concurrency_control
from connectors.es.index import DocumentNotFoundError
from connectors.protocol import (
    ConnectorIndex,
    DataSourceError,
    JobTriggerMethod,
    JobType,
    ServiceTypeNotConfiguredError,
    ServiceTypeNotSupportedError,
    Status,
    SyncJobIndex,
)
from connectors.services.base import BaseService, RecentFailures
from connectors.utils import ConcurrentTasks, get_source_klass


class JobSchedulingService(BaseService):
    name = "schedule"

    def __init__(self, config):
        super().__init__(config, "job_scheduling_service")
        self.idling = self.service_config["idling"]
        self.idling_after_error = max(
            self.idling, self.service_config["idling_after_error"]
        )
        self.data_source_check_interval = self.service_config[
            "data_source_check_interval"
        ]
        self.data_source_check_timeout = self.service_config[
            "data_source_check_timeout"
        ]
        self._data_source_checks = {}
        self._waiting_for_setup_logged_at = {}
        self._failed_scheduling = RecentFailures()
        self._unscheduled_since = {}
        self.heartbeat_interval = self.service_config["heartbeat"]
        self.source_list = config["sources"]
        self.first_run = True
        self.last_wake_up_time = datetime.now(timezone.utc)
        self.max_concurrency = self.service_config.get(
            "max_concurrent_scheduling_tasks"
        )
        self.schedule_tasks_pool = ConcurrentTasks(max_concurrency=self.max_concurrency)

    def stop(self):
        super().stop()
        self.schedule_tasks_pool.cancel()

    async def _schedule(self, connector):
        # To do some first-time stuff
        just_started = self.first_run
        self.first_run = False

        if self.running is False:
            connector.log_debug("Skipping run because service is terminating")
            return

        if connector.native:
            connector.log_debug("Natively supported")

        try:
            await connector.prepare(
                self.connectors.get(connector.id, {}), self.config["sources"]
            )
        except DocumentNotFoundError:
            connector.log_error("Couldn't find connector")
            return
        except ServiceTypeNotConfiguredError:
            connector.log_error("Service type is not configured")
            return
        except ServiceTypeNotSupportedError:
            connector.log_debug(f"Can't handle source of type {connector.service_type}")
            return
        except DataSourceError as e:
            await connector.error(e)
            connector.log_error(e, exc_info=True)
            raise

        # the heartbeat is always triggered
        await connector.heartbeat(self.heartbeat_interval, force=just_started)

        connector.log_debug(f"Status is {connector.status}")

        # we trigger a sync
        if connector.status == Status.CREATED:
            self._log_waiting_for_setup(
                connector,
                "Connector has just been created and cannot sync. Wait for Kibana to initialise connector correctly before proceeding.",
            )
            return

        if connector.status == Status.NEEDS_CONFIGURATION:
            self._log_waiting_for_setup(
                connector,
                "Connector is not configured yet. Finish connector configuration in Kibana to make it possible to run a sync.",
            )
            return
        self._waiting_for_setup_logged_at.pop(connector.id, None)

        if connector.service_type not in self.source_list:
            msg = f"Couldn't find data source class for {connector.service_type}"
            raise DataSourceError(msg)

        source_klass = get_source_klass(self.source_list[connector.service_type])

        if self._data_source_check_is_due(connector):
            checked_at = time.monotonic()
            # A check that raises or gets cancelled must not leave an earlier pass in place.
            self._data_source_checks[connector.id] = (checked_at, False)
            passed = await self._check_data_source(connector, source_klass)
            self._data_source_checks[connector.id] = (checked_at, passed)

        if not self._data_source_checks[connector.id][1]:
            return

        reloaded = False

        if connector.features.document_level_security_enabled() and (
            connector.access_control_sync_scheduling.get("enabled", False)
        ):
            (
                is_platinum_license_enabled,
                license_enabled,
            ) = await self.connector_index.has_active_license_enabled(License.PLATINUM)  # pyright: ignore

            if is_platinum_license_enabled:
                reloaded = await self._try_schedule_sync(
                    connector, JobType.ACCESS_CONTROL
                )
            else:
                connector.log_error(
                    f"Minimum required Elasticsearch license: '{License.PLATINUM.value}'. Actual license: '{license_enabled.value}'. Skipping access control sync scheduling..."
                )

        if (
            connector.features.incremental_sync_enabled()
            and source_klass.incremental_sync_enabled
        ):
            reloaded = await self._try_schedule_sync(
                connector, JobType.INCREMENTAL, reload=not reloaded
            )

        await self._try_schedule_sync(connector, JobType.FULL, reload=not reloaded)

    def _log_waiting_for_setup(self, connector, message):
        now = time.monotonic()
        logged_at = self._waiting_for_setup_logged_at.get(connector.id)
        if logged_at is not None and now - logged_at < self.data_source_check_interval:
            connector.log_debug(message)
            return
        self._waiting_for_setup_logged_at[connector.id] = now
        connector.log_info(message)

    def _scheduled(self, connector_id, task):
        if not task.cancelled() and task.exception() is None:
            self._unscheduled_since.pop(connector_id, None)

    def _forget_connectors_other_than(self, connector_ids):
        for state in (
            self._data_source_checks,
            self._waiting_for_setup_logged_at,
            self._unscheduled_since,
        ):
            for connector_id in state.keys() - connector_ids:
                del state[connector_id]

    def _data_source_check_is_due(self, connector):
        """We reach out to the data source on its own interval so a short polling interval doesn't multiply the calls to it."""
        if connector.id not in self._data_source_checks:
            return True
        checked_at, passed = self._data_source_checks[connector.id]
        if time.monotonic() - checked_at >= self.data_source_check_interval:
            return True
        if connector.status == Status.CONFIGURED:
            return True
        # A failed check leaves the draft edited, so we only validate it early after a check that passed.
        return (
            passed
            and connector.features.sync_rules_enabled()
            and connector.filtering.get_draft_filter().has_validation_state(
                FilteringValidationState.EDITED
            )
        )

    async def _check_data_source(self, connector, source_klass):
        data_source = source_klass(connector.configuration)
        data_source.set_logger(connector.logger)
        # A data source that hangs would keep its scheduling slot until the service restarts.
        check_timeout = asyncio.timeout(self.data_source_check_timeout)

        try:
            async with check_timeout:
                connector.log_debug("Validating configuration")
                data_source.validate_config_fields()
                await data_source.validate_config()

                connector.log_debug("Pinging the backend")
                await data_source.ping()

                if connector.features.sync_rules_enabled():
                    await connector.validate_filtering(validator=data_source)

            connector.log_debug(
                "Connector is configured correctly and can reach the data source"
            )
            await connector.connected()
        except Exception as e:
            error = (
                DataSourceError(
                    f"Data source check timed out after {self.data_source_check_timeout} seconds"
                )
                if check_timeout.expired()
                else e
            )
            connector.log_error(error, exc_info=True)
            await connector.error(error)
            return False
        finally:
            try:
                await asyncio.wait_for(
                    data_source.close(), self.data_source_check_timeout
                )
            except Exception as e:
                connector.log_warning(
                    f"Couldn't close the data source after checking it: {e}",
                    exc_info=True,
                )
        return True

    async def _run(self):
        """Main event loop."""
        self.connector_index = ConnectorIndex(self.es_config)
        self.sync_job_index = SyncJobIndex(self.es_config)

        native_service_types = self.service_config.get("service_types", []) or []
        if len(native_service_types) > 0:
            self.logger.debug(
                f"Native support for job scheduling for {', '.join(native_service_types)}"
            )
        else:
            self.logger.debug("No service types configured")
        connector_ids = list(self.connectors.keys())

        self.logger.info(
            f"Job Scheduling Service started, listening to events from {self.es_config['host']}"
        )

        try:
            while self.running:
                idling = self.idling
                woke_up_at = datetime.now(timezone.utc)
                try:
                    self.logger.debug(
                        f"Polling every {self.idling} seconds for Job Scheduling"
                    )
                    polled = set()
                    async for connector in self.connector_index.supported_connectors(
                        native_service_types=native_service_types,
                        connector_ids=connector_ids,
                    ):
                        if not self.running:
                            break
                        polled.add(connector.id)
                        # A connector we skip or fail keeps this time so its schedule is still checked from there later.
                        self._unscheduled_since.setdefault(
                            connector.id, self.last_wake_up_time
                        )
                        if self._failed_scheduling.within(
                            connector.id, self.idling_after_error
                        ):
                            connector.log_debug(
                                f"Scheduling failed less than {self.idling_after_error} seconds ago, skipping this poll"
                            )
                            continue
                        task = await self.schedule_tasks_pool.put(
                            functools.partial(self._schedule, connector)
                        )
                        self._failed_scheduling.watch(connector.id, task)
                        task.add_done_callback(
                            functools.partial(self._scheduled, connector.id)
                        )
                    else:
                        self._forget_connectors_other_than(polled)

                except Exception as e:
                    self.logger.error(e, exc_info=True)
                    self.raise_if_spurious(e)
                    idling = self.idling_after_error

                # Immediately break instead of sleeping
                await self.schedule_tasks_pool.join()
                if not self.running:
                    break
                # A poll can take a while, and schedules that came up during it are checked by the next one.
                self.last_wake_up_time = woke_up_at
                await self._sleeps.sleep(idling)
        finally:
            if self.connector_index is not None:
                self.connector_index.stop_waiting()
                await self.connector_index.close()
            if self.sync_job_index is not None:
                self.sync_job_index.stop_waiting()
                await self.sync_job_index.close()
        return 0

    async def _try_schedule_sync(self, connector, job_type, reload=True):
        """Returns whether the connector is still as Elasticsearch has it, so the next job type doesn't need to reload it."""
        if not connector.sync_scheduling_enabled(job_type):
            connector.log_debug(f"'{job_type.value}' sync scheduling is disabled")
            return not reload

        up_to_date = not reload
        this_wake_up_time = datetime.now(timezone.utc)
        last_wake_up_time = self._unscheduled_since.get(
            connector.id, self.last_wake_up_time
        )

        self.logger.debug(
            f"Scheduler woke up at {this_wake_up_time}. Previously woke up at {last_wake_up_time}."
        )

        @with_concurrency_control()
        async def _should_schedule(job_type):
            nonlocal up_to_date
            if not up_to_date:
                try:
                    await connector.reload()
                except DocumentNotFoundError:
                    connector.log_error("Couldn't reload connector")
                    return False
                up_to_date = True

            job_type_value = job_type.value

            last_sync_scheduled_at = connector.last_sync_scheduled_at_by_job_type(
                job_type
            )

            self.logger.debug(f"Last sync was scheduled at {last_sync_scheduled_at}")

            if (
                last_sync_scheduled_at is not None
                and last_sync_scheduled_at > last_wake_up_time
            ):
                connector.log_debug(
                    f"A scheduled '{job_type_value}' sync is created by another connector instance, skipping..."
                )
                return False

            try:
                next_sync = connector.next_sync(job_type, last_wake_up_time)
                connector.log_debug(f"Next '{job_type_value}' sync is at {next_sync}")
            except Exception as e:
                connector.log_error(e, exc_info=True)
                up_to_date = False
                await connector.error(str(e))
                return False

            if next_sync is None:
                connector.log_debug(f"'{job_type_value}' sync scheduling is disabled")
                return False

            if this_wake_up_time < next_sync:
                next_sync_due = (next_sync - datetime.now(timezone.utc)).total_seconds()
                connector.log_debug(
                    f"Next '{job_type_value}' sync due in {int(next_sync_due)} seconds"
                )
                return False

            # The write changes the document, and a conflict means it had already changed.
            up_to_date = False
            await connector.update_last_sync_scheduled_at_by_job_type(
                job_type, next_sync
            )

            return True

        if await _should_schedule(job_type):
            connector.log_info(f"Creating a scheduled '{job_type.value}' sync...")
            await self.sync_job_index.create(
                connector=connector,
                trigger_method=JobTriggerMethod.SCHEDULED,
                job_type=job_type,
            )
        return up_to_date
