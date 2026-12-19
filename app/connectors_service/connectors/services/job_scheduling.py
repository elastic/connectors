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
from elasticsearch import ConflictError

from connectors.catalog import CatalogPublisher
from connectors.config import (
    DEFAULT_CATALOG_DISCOVERY_INTERVAL,
    DEFAULT_CATALOG_MISSING_STREAM_DISCOVERIES,
    streaming_pause_retention,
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
from connectors.protocol.connectors import RUNNING_STATUSES
from connectors.services.base import BaseService, RecentFailures
from connectors.streaming_state import (
    SNAPSHOT_DONE,
    after,
    completed_snapshot,
    event,
    has_streaming_streams,
    passed,
    pending_stream,
    plan_refresh,
    release_resources,
    streaming_enabled,
)
from connectors.utils import ConcurrentTasks, get_source_klass

# The name under which a scheduler writes the streaming job while no worker holds it.
SCHEDULER = "scheduler"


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
        # Connectors whose data source was told that streaming is off, so it is told once.
        self._streaming_released = set()
        # Connectors with a new streaming job whose data source could not release what the lost one held.
        self._streaming_release_failed = set()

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
            check_passed = await self._check_data_source(connector, source_klass)
            self._data_source_checks[connector.id] = (checked_at, check_passed)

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
        await self._look_after_streaming_sync(connector, source_klass)

    async def _look_after_streaming_sync(self, connector, source_klass):
        if getattr(source_klass, "streaming_sync_enabled", False) is not True:
            return
        try:
            await self._manage_streaming_sync(
                connector,
                source_klass,
                self._streaming_unavailable(connector, source_klass),
            )
        except ConflictError:
            connector.log_debug(
                "The streaming sync changed while it was looked at, the next pass looks again"
            )
        except Exception as e:
            connector.log_error(
                f"Failed to look after the streaming sync: {e}", exc_info=True
            )

    def _streaming_settings_to_act_on(self, connector):
        return self._streaming_settings.get(connector.id) != streaming_settings(
            connector.streaming_sync_scheduling, connector.selected_streams
        )

    async def _apply_streaming_settings(self, connector):
        """Acts on changed streaming settings of a connector whose scheduling waits after a failure, so that turning streaming off stops it."""
        self._streaming_settings[connector.id] = streaming_settings(
            connector.streaming_sync_scheduling, connector.selected_streams
        )
        if connector.service_type not in self.source_list:
            return
        source_klass = get_source_klass(self.source_list[connector.service_type])
        await self._look_after_streaming_sync(connector, source_klass)

    def _streaming_unavailable(self, connector, source_klass):
        """Why the source can't stream with this configuration, or `None`. It is asked of a source that is not connected."""
        data_source = source_klass(connector.configuration)
        data_source.set_logger(connector.logger)
        data_source.set_connector_id(connector.id)
        unavailable = getattr(data_source, "streaming_unavailable", None)
        return unavailable() if callable(unavailable) else None

    async def _release(self, connector, source_klass, configuration=None):
        return await release_resources(
            source_klass,
            configuration or connector.configuration,
            connector.id,
            await self.sync_job_index.cluster_uuid(),  # pyright: ignore
            connector.logger,
        )

    async def _content_sync_waiting_or_running(self, connector):
        return await self.sync_job_index.content_sync_waiting_or_running(  # pyright: ignore
            connector.id
        )

    async def _manage_streaming_sync(self, connector, source_klass, unavailable=None):
        """Creates the streaming job of a connector that streams and moves it between the states no worker is in.

        `unavailable` is why the source can't stream with its configuration, `None` when it can.
        """
        try:
            await connector.reload()
        except DocumentNotFoundError:
            return

        wanted = streaming_enabled(connector) and has_streaming_streams(connector)
        job = await self.sync_job_index.streaming_job(connector.id)  # pyright: ignore
        created = False
        if job is None:
            if not wanted:
                if connector.id not in self._streaming_released:
                    # A new job has no position, so nothing can continue what an earlier one left on the backend.
                    if await self._release(connector, source_klass):
                        self._streaming_released.add(connector.id)
                return
            self._streaming_released.discard(connector.id)
            job, created = await self.sync_job_index.create_streaming_job(connector)  # pyright: ignore
            if created:
                connector.log_info("Created the streaming sync job")
                if not await self._content_sync_waiting_or_running(
                    connector
                ) and not await self._release(connector, source_klass):
                    # The worker of a deleted job can still read from the backend, so the release is tried again.
                    self._streaming_release_failed.add(connector.id)
        elif connector.id in self._streaming_release_failed:
            await self._release_again(connector, source_klass, job)

        running = job.status.value in RUNNING_STATUSES
        if running and (wanted or not job.lease_expired()):
            # A worker holds the job, or the next one takes it over.
            return

        # A job that was created here lost what it had, so it waits for the snapshots of the next full sync.
        refresh = plan_refresh(job, connector, source_klass, forget=created)
        if refresh.invalidated:
            await self._release(connector, source_klass, job.configuration)
        status = job.status
        doc = dict(refresh.doc)
        generation = job.generation
        reasons = list(refresh.reasons)
        to_status = status

        if not wanted:
            if status != JobStatus.CANCELED:
                to_status = JobStatus.CANCELED
                reasons.insert(0, "streaming was turned off")
                doc.update(
                    {
                        "status": to_status.value,
                        "canceled_at": after(0),
                        "release_at": after(
                            streaming_pause_retention(self.service_config, connector)
                        ),
                    }
                )
            if (
                not has_streaming_streams(connector)
                and not passed(job.release_at)
                and (job.release_at is not None or self._holds_position(job))
            ):
                # Nothing can be resumed, so nothing is kept.
                doc["release_at"] = after(0)
        elif status == JobStatus.CANCELED:
            to_status = JobStatus.PENDING
            reasons.insert(0, "streaming was turned on")
            doc.update({"status": to_status.value, "release_at": None})
        elif (
            status == JobStatus.ERROR
            and refresh.startable()
            and (
                job.restart.get("next_attempt_at") is None
                or passed(job.restart.get("next_attempt_at"))
            )
        ):
            to_status = JobStatus.PENDING
            reasons.insert(
                0,
                f"attempt {int(job.restart.get('count') or 0) + 1} after the last failure",
            )
            doc["status"] = to_status.value

        if refresh.changed or to_status == JobStatus.PENDING != status:
            generation = refresh.new_generation(generation + 1)
            doc.update(refresh.doc)
        if doc or refresh.streams:
            written = await job.manage(
                SCHEDULER,
                doc=doc,
                streams=refresh.streams or None,
                event=event(
                    generation, status.value, to_status.value, "; ".join(reasons)
                )
                if reasons
                else None,
                # Elasticsearch decides whether the lease of a worker that stopped reporting ran out.
                claim=running,
            )
            if not written:
                return
            if reasons:
                connector.log_info(
                    f"Streaming sync is {to_status.value}: {'; '.join(reasons)}"
                )

        if wanted:
            await self._report_unavailable(connector, job, unavailable)

        if not wanted and passed(job.release_at):
            await self._release_paused_sync(connector, source_klass, job)

    async def _report_unavailable(self, connector, job, unavailable):
        """A job that waits is never claimed, so no reader gets to say why the source can't stream."""
        if job.status != JobStatus.PENDING:
            return
        stored = job.get("error")
        if unavailable is not None and stored != unavailable:
            if await job.manage(
                SCHEDULER,
                doc={"error": unavailable},
                event=event(
                    job.generation, job.status.value, job.status.value, unavailable
                ),
            ):
                connector.log_warning(f"Streaming sync waits: {unavailable}")
        elif (
            unavailable is None
            and stored is not None
            and stored != job.restart.get("last_error")
        ):
            await job.manage(SCHEDULER, doc={"error": None})

    async def _release_again(self, connector, source_klass, job):
        """Releases what a lost streaming job held, unless a full sync prepared the streams since or is about to."""
        if self._holds_position(job) or await self._content_sync_waiting_or_running(
            connector
        ):
            self._streaming_release_failed.discard(connector.id)
        elif await self._release(connector, source_klass):
            self._streaming_release_failed.discard(connector.id)

    def _holds_position(self, job):
        return job.position is not None or any(
            stream.get("snapshot") == SNAPSHOT_DONE for stream in job.streams.values()
        )

    async def _release_paused_sync(self, connector, source_klass, job):
        """A streaming sync that stayed off past its deadline gives up its position and what the source holds for it."""
        if await self._content_sync_waiting_or_running(connector):
            return
        if self._holds_position(job):
            # Written before the release, so no worker continues from a position the backend no longer has.
            snapshot_id, _, _ = completed_snapshot(connector)
            await job.manage(
                SCHEDULER,
                doc={"position": None, "checkpointed_at": None},
                streams={
                    name: pending_stream(stream.get("definition"), snapshot_id)
                    for name, stream in job.streams.items()
                },
                event=event(
                    job.generation,
                    job.status.value,
                    job.status.value,
                    "it was not turned on again in time, its position and what the source held for it are released",
                ),
            )
            connector.log_warning(
                "The streaming sync was not turned on again in time. Releasing its position and what the data source holds for it, it needs a full sync to start again."
            )
        if await self._release(connector, source_klass):
            await job.manage(SCHEDULER, doc={"release_at": None})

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
        checked_at, check_passed = self._data_source_checks[connector.id]
        if time.monotonic() - checked_at >= self.data_source_check_interval:
            return True
        if connector.status == Status.CONFIGURED:
            return True
        # A failed check leaves the draft edited, so we only validate it early after a check that passed.
        return (
            check_passed
            and connector.features.sync_rules_enabled()
            and connector.filtering.get_draft_filter().has_validation_state(
                FilteringValidationState.EDITED
            )
        )

    async def _check_data_source(self, connector, source_klass):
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
                            if self._streaming_settings_to_act_on(connector):
                                self.schedule_tasks_pool.try_put(
                                    functools.partial(
                                        self._apply_streaming_settings, connector
                                    )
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
