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

import functools
import time
from datetime import datetime, timezone

from connectors_sdk.catalog import SYNC_MODE_STREAMING
from connectors_sdk.filtering.validation import FilteringValidationState

from connectors.catalog import CatalogPublisher
from connectors.config import (
    DEFAULT_CATALOG_DISCOVERY_INTERVAL,
    DEFAULT_CATALOG_MISSING_STREAM_DISCOVERIES,
)
from connectors.es.client import License, with_concurrency_control
from connectors.es.index import DocumentNotFoundError
from connectors.es.index_watcher import IndexWatcher, Watch
from connectors.protocol import (
    ConnectorIndex,
    DataSourceError,
    JobStatus,
    JobTriggerMethod,
    JobType,
    ServiceTypeNotConfiguredError,
    ServiceTypeNotSupportedError,
    Status,
    SyncJobIndex,
    is_supported_connector,
    scheduling_wake_up,
)
from connectors.services.base import BaseService, RecentFailures
from connectors.utils import ConcurrentTasks, get_source_klass


def streaming_settings(streaming_scheduling, selected_streams):
    """What a user changes about streaming and expects the scheduler to act on at once."""
    selected = None
    if isinstance(selected_streams, list):
        selected = sorted(
            (str(stream.get("name")), str(stream.get("cursor_field") or ""))
            for stream in selected_streams
            if stream.get("sync_mode") == SYNC_MODE_STREAMING
        )
    return (streaming_scheduling.get("enabled", False) is True, selected)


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
        self._data_source_checks = {}
        self._waiting_for_setup_logged_at = {}
        self._failed_scheduling = RecentFailures()
        self._unscheduled_since = {}
        self.heartbeat_interval = self.service_config["heartbeat"]
        self.source_list = config["sources"]
        self.first_run = True
        # The streaming settings of each connector as the scheduler last acted on them.
        self._streaming_settings = {}
        self.last_wake_up_time = datetime.now(timezone.utc)
        self.max_concurrency = self.service_config.get(
            "max_concurrent_scheduling_tasks"
        )
        self.schedule_tasks_pool = ConcurrentTasks(max_concurrency=self.max_concurrency)
        self.catalog_publisher = CatalogPublisher(
            self.service_config.get(
                "catalog_discovery_interval", DEFAULT_CATALOG_DISCOVERY_INTERVAL
            ),
            self.service_config.get(
                "catalog_missing_stream_discoveries",
                DEFAULT_CATALOG_MISSING_STREAM_DISCOVERIES,
            ),
        )

    def stop(self):
        super().stop()
        self.schedule_tasks_pool.cancel()

    def _streaming_settings_changed(self, connector):
        """`connector` is a connector as `_connector/_wait` returns it."""
        streaming = (connector.get("scheduling") or {}).get("streaming") or {}
        return streaming_settings(
            streaming, connector.get("selected_streams")
        ) != self._streaming_settings.get(connector["id"], streaming_settings({}, None))

    async def _schedule(self, connector):
        # To do some first-time stuff
        just_started = self.first_run
        self.first_run = False
        self._streaming_settings[connector.id] = streaming_settings(
            connector.streaming_sync_scheduling, connector.selected_streams
        )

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

        if connector.features.document_level_security_enabled() and (
            connector.access_control_sync_scheduling.get("enabled", False)
        ):
            (
                is_platinum_license_enabled,
                license_enabled,
            ) = await self.connector_index.has_active_license_enabled(License.PLATINUM)  # pyright: ignore

            if is_platinum_license_enabled:
                await self._try_schedule_sync(connector, JobType.ACCESS_CONTROL)
            else:
                connector.log_error(
                    f"Minimum required Elasticsearch license: '{License.PLATINUM.value}'. Actual license: '{license_enabled.value}'. Skipping access control sync scheduling..."
                )

        if (
            connector.features.incremental_sync_enabled()
            and source_klass.incremental_sync_enabled
        ):
            await self._try_schedule_sync(connector, JobType.INCREMENTAL)

        await self._try_schedule_sync(connector, JobType.FULL)

        if getattr(source_klass, "streaming_sync_enabled", False) and (
            connector.streaming_sync_scheduling.get("enabled", False)
        ):
            await self._keep_streaming_sync_alive(connector)

    async def _keep_streaming_sync_alive(self, connector):
        """Creates a streaming job if the connector has none and a full sync left a position to start from."""
        try:
            await connector.reload()
        except DocumentNotFoundError:
            return

        checkpoint = (connector.sync_cursor or {}).get("checkpoint") or {}
        positions = [
            stream
            for stream in checkpoint.get("streams") or []
            if stream.get("state") is not None
        ]
        if connector.last_sync_status != JobStatus.COMPLETED or not positions:
            connector.log_debug("Streaming sync waits for a completed full sync")
            return

        selected = connector.selected_streams
        if selected is not None and not any(
            stream.get("sync_mode") == SYNC_MODE_STREAMING for stream in selected
        ):
            connector.log_debug(
                "Streaming sync waits for a stream that is selected with the sync mode 'streaming'"
            )
            return

        if await self.sync_job_index.streaming_sync_exists(  # pyright: ignore
            connector.id
        ) or await self.sync_job_index.content_sync_waiting_or_running(  # pyright: ignore
            connector.id
        ):
            return

        connector.log_info("Creating a streaming sync...")
        await self.sync_job_index.create(  # pyright: ignore
            connector=connector,
            trigger_method=JobTriggerMethod.SCHEDULED,
            job_type=JobType.STREAMING,
        )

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
            self._streaming_settings,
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

        try:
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
            await self.catalog_publisher.publish(connector, data_source)
        except Exception as e:
            connector.log_error(e, exc_info=True)
            await connector.error(e)
            return False
        finally:
            try:
                await data_source.close()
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

        def _wake_up(connectors, _sync_jobs):
            return any(
                is_supported_connector(connector, native_service_types, connector_ids)
                and (
                    scheduling_wake_up(connector)
                    or self._streaming_settings_changed(connector)
                )
                for connector in connectors
            )

        self.index_watcher = IndexWatcher(
            self.es_config,
            self.service_config,
            Watch(
                relevant=_wake_up,
                connector_ids=tuple(connector_ids),
                service_types=tuple(native_service_types),
            ),
            self.logger,
            sleep=lambda seconds: self._sleeps.sleep(seconds),
        )

        self.logger.info(
            f"Job Scheduling Service started, listening to events from {self.es_config['host']}"
        )

        try:
            while self.running:
                failed = False
                try:
                    self.logger.debug(
                        f"Polling every {self.idling} seconds for Job Scheduling"
                    )
                    polled = set()
                    async for connector in self.connector_index.supported_connectors(
                        native_service_types=native_service_types,
                        connector_ids=connector_ids,
                    ):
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
                        task = self.schedule_tasks_pool.try_put(
                            functools.partial(self._schedule, connector)
                        )
                        if task is None:
                            connector.log_debug(
                                f"Job Scheduling service is already running {self.max_concurrency} concurrent scheduling jobs and can't run more at this point. Increase 'max_concurrent_scheduling_tasks' in config if you want the service to run more concurrent scheduling jobs."  # pyright: ignore
                            )
                        else:
                            self._failed_scheduling.watch(connector.id, task)
                            task.add_done_callback(
                                functools.partial(self._scheduled, connector.id)
                            )
                    self._forget_connectors_other_than(polled)

                except Exception as e:
                    self.logger.error(e, exc_info=True)
                    self.raise_if_spurious(e)
                    failed = True

                # Immediately break instead of sleeping
                await self.schedule_tasks_pool.join()
                if not self.running:
                    break
                self.last_wake_up_time = datetime.now(timezone.utc)
                if failed:
                    await self._sleeps.sleep(self.idling_after_error)
                else:
                    await self.index_watcher.wait(self.idling)
        finally:
            await self.index_watcher.close()
            if self.connector_index is not None:
                self.connector_index.stop_waiting()
                await self.connector_index.close()
            if self.sync_job_index is not None:
                self.sync_job_index.stop_waiting()
                await self.sync_job_index.close()
        return 0

    async def _try_schedule_sync(self, connector, job_type):
        this_wake_up_time = datetime.now(timezone.utc)
        last_wake_up_time = self._unscheduled_since.get(
            connector.id, self.last_wake_up_time
        )

        self.logger.debug(
            f"Scheduler woke up at {this_wake_up_time}. Previously woke up at {last_wake_up_time}."
        )

        @with_concurrency_control()
        async def _should_schedule(job_type):
            try:
                await connector.reload()
            except DocumentNotFoundError:
                connector.log_error("Couldn't reload connector")
                return False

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
