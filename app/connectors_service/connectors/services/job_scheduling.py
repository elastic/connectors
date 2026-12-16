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
from datetime import datetime, timedelta, timezone

from connectors_sdk.catalog import SYNC_MODE_STREAMING

from connectors.catalog import CatalogPublisher
from connectors.config import DEFAULT_CATALOG_DISCOVERY_INTERVAL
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
from connectors.services.base import BaseService
from connectors.utils import ConcurrentTasks, get_source_klass

# Seconds before a failed streaming sync is started again, doubled with every failure in the last hour.
STREAMING_RESTART_DELAY = 15
STREAMING_RESTART_MAX_DELAY = 900


class JobSchedulingService(BaseService):
    name = "schedule"

    def __init__(self, config):
        super().__init__(config, "job_scheduling_service")
        self.idling = self.service_config["idling"]
        self.heartbeat_interval = self.service_config["heartbeat"]
        self.source_list = config["sources"]
        self.first_run = True
        self.last_wake_up_time = datetime.now(timezone.utc)
        self.max_concurrency = self.service_config.get(
            "max_concurrent_scheduling_tasks"
        )
        self.schedule_tasks_pool = ConcurrentTasks(max_concurrency=self.max_concurrency)
        self.catalog_publisher = CatalogPublisher(
            self.service_config.get(
                "catalog_discovery_interval", DEFAULT_CATALOG_DISCOVERY_INTERVAL
            )
        )
        # Connectors whose data source was told that streaming is off, so it is told once.
        self._streaming_released = set()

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
            connector.log_info(
                "Connector has just been created and cannot sync. Wait for Kibana to initialise connector correctly before proceeding."
            )
            return

        if connector.status == Status.NEEDS_CONFIGURATION:
            connector.log_info(
                "Connector is not configured yet. Finish connector configuration in Kibana to make it possible to run a sync."
            )
            return

        if connector.service_type not in self.source_list:
            msg = f"Couldn't find data source class for {connector.service_type}"
            raise DataSourceError(msg)

        source_klass = get_source_klass(self.source_list[connector.service_type])
        data_source = source_klass(connector.configuration)
        data_source.set_logger(connector.logger)
        data_source.set_connector_id(connector.id)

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
            await self._release_streaming_resources(connector, data_source)
        except Exception as e:
            connector.log_error(e, exc_info=True)
            await connector.error(e)
            return
        finally:
            await data_source.close()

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

    def _streaming_wanted(self, connector):
        selected = connector.selected_streams
        if selected is not None:
            return any(
                stream.get("sync_mode") == SYNC_MODE_STREAMING for stream in selected
            )
        return connector.streaming_sync_scheduling.get("enabled", False)

    async def _release_streaming_resources(self, connector, data_source):
        """Lets the data source remove what streaming left on the backend once streaming is off and no streaming job is left."""
        if getattr(data_source, "streaming_sync_enabled", False) is not True:
            return
        if self._streaming_wanted(connector):
            self._streaming_released.discard(connector.id)
            return
        if connector.id in self._streaming_released:
            return

        try:
            if await self.sync_job_index.streaming_sync_exists(  # pyright: ignore
                connector.id
            ):
                return
            await data_source.release_streaming_resources()
            self._streaming_released.add(connector.id)
        except Exception as e:
            connector.log_warning(
                f"Failed to release the streaming resources of the data source: {e}",
                exc_info=True,
            )

    async def _keep_streaming_sync_alive(self, connector):
        """Creates a streaming job if the connector has none and a full sync left a position to start from."""
        try:
            await connector.reload()
        except DocumentNotFoundError:
            return

        selected = connector.selected_streams
        streaming = {
            stream.get("name")
            for stream in selected or []
            if stream.get("sync_mode") == SYNC_MODE_STREAMING
        }
        if selected is not None and not streaming:
            connector.log_debug(
                "Streaming sync waits for a stream that is selected with the sync mode 'streaming'"
            )
            return

        checkpoint = (connector.sync_cursor or {}).get("checkpoint") or {}
        # With a selection, only the positions of the streams it streams can start a job.
        positions = [
            stream
            for stream in checkpoint.get("streams") or []
            if stream.get("state") is not None
            and (selected is None or stream.get("stream") in streaming)
        ]
        # A position is only stored by a completed full sync, and a later one that fails leaves it valid.
        if not positions:
            connector.log_debug("Streaming sync waits for a completed full sync")
            return

        if await self.sync_job_index.streaming_sync_exists(  # pyright: ignore
            connector.id
        ) or await self.sync_job_index.content_sync_waiting_or_running(  # pyright: ignore
            connector.id
        ):
            return

        failures = await self.sync_job_index.recent_streaming_failures(  # pyright: ignore
            connector.id
        )
        if failures:
            delay = min(
                STREAMING_RESTART_DELAY * 2 ** (len(failures) - 1),
                STREAMING_RESTART_MAX_DELAY,
            )
            if datetime.now(tz=timezone.utc) - failures[0] < timedelta(seconds=delay):
                connector.log_debug(
                    f"Streaming sync failed {len(failures)} times in the last hour, waiting {delay} seconds before the next attempt"
                )
                return

        connector.log_info("Creating a streaming sync...")
        await self.sync_job_index.create(  # pyright: ignore
            connector=connector,
            trigger_method=JobTriggerMethod.SCHEDULED,
            job_type=JobType.STREAMING,
        )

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
                try:
                    self.logger.debug(
                        f"Polling every {self.idling} seconds for Job Scheduling"
                    )
                    async for connector in self.connector_index.supported_connectors(
                        native_service_types=native_service_types,
                        connector_ids=connector_ids,
                    ):
                        if not self.schedule_tasks_pool.try_put(
                            functools.partial(self._schedule, connector)
                        ):
                            connector.log_debug(
                                f"Job Scheduling service is already running {self.max_concurrency} concurrent scheduling jobs and can't run more at this point. Increase 'max_concurrent_scheduling_tasks' in config if you want the service to run more concurrent scheduling jobs."  # pyright: ignore
                            )

                except Exception as e:
                    self.logger.error(e, exc_info=True)
                    self.raise_if_spurious(e)

                # Immediately break instead of sleeping
                await self.schedule_tasks_pool.join()
                if not self.running:
                    break
                self.last_wake_up_time = datetime.now(timezone.utc)
                await self._sleeps.sleep(self.idling)
        finally:
            if self.connector_index is not None:
                self.connector_index.stop_waiting()
                await self.connector_index.close()
            if self.sync_job_index is not None:
                self.sync_job_index.stop_waiting()
                await self.sync_job_index.close()
        return 0

    async def _try_schedule_sync(self, connector, job_type):
        this_wake_up_time = datetime.now(timezone.utc)
        last_wake_up_time = self.last_wake_up_time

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
