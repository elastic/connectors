#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Wakes a service up when a connector or a sync job it has to act on is written.

`IndexWatcher.wait` replaces the sleep between two polls. It holds a
`POST _connector/_wait` request open and returns when Elasticsearch reports a
document the service cares about, or when the polling interval passed. It sleeps
when Elasticsearch does not have the endpoint.
"""

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum

from elastic_transport import TransportError
from elasticsearch import ApiError

from connectors.es.client import ESClient

WAIT_PATH = "/_connector/_wait"
CAPABILITY = "wait_for_match"
PRIVILEGE = "monitor_connector"

DEFAULT_MIN_INTERVAL = 1
SMALLEST_MIN_INTERVAL = 0.1
MAX_HOLD = 30
REPROBE_INTERVAL = 600
REQUEST_TIMEOUT_MARGIN = 10
SIZE = 100
TRANSIENT_STATUSES = (408, 429)

NO_CHECKPOINT = -1
INDICES = ("connectors", "sync_jobs")


class WakeUp(Enum):
    ADVANCED = "change"
    TIMEOUT = "timeout"
    FALLBACK = "fallback"


@dataclass(frozen=True)
class Watch:
    """The documents a service asks for, and its rule for the ones that wake it up.

    `relevant` gets the connectors and the sync jobs written since the last look.
    """

    relevant: Callable[[list, list], bool]
    connector_ids: tuple = ()
    service_types: tuple = ()
    job_types: tuple = ()

    def filters(self):
        filters = {}
        # A service that has both asks for every connector, so that neither filter narrows the other.
        if self.connector_ids and not self.service_types:
            filters["connector_ids"] = list(self.connector_ids)
        if self.service_types and not self.connector_ids:
            filters["service_types"] = list(self.service_types)
        if self.job_types:
            filters["job_types"] = list(self.job_types)
        return filters


class IndexWatcher:
    """Waits for a relevant change in the connector indices, for at most the polling interval."""

    def __init__(self, es_config, service_config, watch, logger_):
        self._logger = logger_
        self._watch = watch
        self._min_interval = max(
            float(
                service_config.get(
                    "wait_for_changes_min_interval", DEFAULT_MIN_INTERVAL
                )
            ),
            SMALLEST_MIN_INTERVAL,
        )
        self._enabled = bool(service_config.get("wait_for_changes", True))
        self._client = ESClient(es_config) if self._enabled else None
        self._checkpoints = None
        self._supported = False
        self._unavailable_until = None
        self._last_wake_up = None
        self._waiting = None
        self._closed = False

        if not self._enabled:
            self._logger.info(
                "Waiting for changes is off (service.wait_for_changes), sleeping between polls"
            )

    async def wait(self, idling):
        """Raises `CancelledError` when cancelled, the way a cancelled sleep does."""
        self._waiting = asyncio.ensure_future(self._wait(idling))
        try:
            return await self._waiting
        finally:
            self._waiting = None

    def cancel(self):
        if self._waiting is not None:
            self._waiting.cancel()

    async def close(self):
        self.cancel()
        if self._client is not None and not self._closed:
            self._closed = True
            await self._client.close()

    async def _wait(self, idling):
        started = time.monotonic()
        deadline = started + idling

        cause = WakeUp.FALLBACK
        if self._enabled and not self._closed and self._is_available():
            cause = await self._guarded(started, deadline)

        if cause is WakeUp.ADVANCED:
            self._last_wake_up = time.monotonic()
        else:
            await asyncio.sleep(max(deadline - time.monotonic(), 0))

        waited = time.monotonic() - started
        self._logger.debug(f"Woke up after {waited:.1f} seconds: {cause.value}")
        return cause

    def _is_available(self):
        return (
            self._unavailable_until is None
            or time.monotonic() >= self._unavailable_until
        )

    async def _guarded(self, started, deadline):
        try:
            return await self._watch_until(started, deadline)
        except asyncio.CancelledError:
            raise
        except ApiError as e:
            if e.status_code == 403:
                self._mark_unavailable(
                    f"the API key or user needs the `{PRIVILEGE}` cluster privilege"
                )
            elif 400 <= e.status_code < 500 and e.status_code not in TRANSIENT_STATUSES:
                self._mark_unavailable(f"{e.status_code}: {_reason(e)}")
            else:
                self._logger.debug(
                    f"Could not wait for changes this time: {e.status_code} {_reason(e)}"
                )
        except (TransportError, asyncio.TimeoutError) as e:
            self._logger.debug(
                f"Could not wait for changes this time: {type(e).__name__}: {e}"
            )
        except Exception as e:
            self._logger.warning(
                "Unexpected error while waiting for changes", exc_info=True
            )
            self._mark_unavailable(f"{type(e).__name__}: {e}")
        return WakeUp.FALLBACK

    async def _watch_until(self, started, deadline):
        if not self._supported:
            if not await self._has_endpoint():
                self._mark_unavailable("Elasticsearch does not have the endpoint")
                return WakeUp.FALLBACK
            self._supported = True

        next_request_at = started
        if self._last_wake_up is not None:
            next_request_at = max(started, self._last_wake_up + self._min_interval)

        while True:
            if self._checkpoints is None:
                await self._start()
                await asyncio.sleep(
                    max(min(next_request_at, deadline) - time.monotonic(), 0)
                )
                # The poll before this wait may have missed what was written before the starting point.
                return WakeUp.ADVANCED

            hold = min(deadline - max(time.monotonic(), next_request_at), MAX_HOLD)
            if hold <= 0:
                return WakeUp.TIMEOUT
            await asyncio.sleep(max(next_request_at - time.monotonic(), 0))

            if await self._changed(hold):
                return WakeUp.ADVANCED
            next_request_at = time.monotonic() + self._min_interval

    async def _has_endpoint(self):
        try:
            response = await self._request().perform_request(
                "GET",
                "/_capabilities",
                params={
                    "method": "POST",
                    "path": WAIT_PATH,
                    "capabilities": CAPABILITY,
                },
                headers={"accept": "application/json"},
            )
        except ApiError as e:
            if e.status_code == 403:
                # We can't ask, so the request itself has to tell.
                return True
            if 400 <= e.status_code < 500 and e.status_code not in TRANSIENT_STATUSES:
                return False
            raise
        return response["supported"] is True

    async def _start(self):
        response = await self._post({})
        self._mark_available()
        self._checkpoints = dict(response["checkpoints"])

    async def _changed(self, hold):
        checkpoints = self._checkpoints or {}
        missing = [index for index in INDICES if checkpoints[index] == NO_CHECKPOINT]
        response = await self._post(
            {
                # 0 for an index that does not exist makes the request wait for it.
                "checkpoints": {index: max(checkpoints[index], 0) for index in INDICES},
                **self._watch.filters(),
                "timeout": f"{max(int(hold * 1000), 1)}ms",
                "size": SIZE,
                # The first write to a new index is left out of the answer, so we have to see every answer.
                "wait_for_match": not missing,
            },
            hold,
        )
        self._mark_available()

        found = dict(response["checkpoints"])
        replaced = any(found[index] < checkpoints[index] for index in INDICES)
        created = any(found[index] > NO_CHECKPOINT for index in missing)
        self._checkpoints = found
        if response["timed_out"]:
            return False

        truncated = response.get("truncated") or {}
        return (
            replaced
            or created
            or any(truncated.get(index) for index in INDICES)
            or self._watch.relevant(response["connectors"], response["sync_jobs"])
        )

    async def _post(self, body, hold=0):
        return await self._request(hold).perform_request(
            "POST",
            WAIT_PATH,
            headers={"accept": "application/json", "content-type": "application/json"},
            body=body,
        )

    def _request(self, hold=0):
        return self._client.client.options(  # pyright: ignore[reportOptionalMemberAccess]
            request_timeout=hold + REQUEST_TIMEOUT_MARGIN, max_retries=0
        )

    def _mark_unavailable(self, reason):
        if self._unavailable_until is None:
            self._logger.info(
                f"Can't wait for changes through {WAIT_PATH} ({reason}). "
                f"Sleeping between polls, trying again every {REPROBE_INTERVAL // 60} minutes."
            )
        else:
            self._logger.debug(f"Still can't wait for changes ({reason})")
        self._supported = False
        self._unavailable_until = time.monotonic() + REPROBE_INTERVAL

    def _mark_available(self):
        if self._unavailable_until is not None:
            self._logger.info("Waiting for changes works again")
            self._unavailable_until = None


def _reason(error):
    body = error.body if isinstance(error.body, dict) else {}
    details = body.get("error")
    if isinstance(details, dict) and details.get("reason"):
        return details["reason"]
    return error.message
