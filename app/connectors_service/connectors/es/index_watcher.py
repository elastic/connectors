#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Wakes a service up when the Elasticsearch indices it polls change.

`IndexWatcher.wait` replaces the sleep between two polls. It long-polls the
global checkpoints of each watched index and returns when a document the
service cares about was written, or when the polling interval passed.
"""

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum

from elastic_transport import TransportError
from elasticsearch import ApiError

from connectors.es.client import ESClient

DEFAULT_MIN_INTERVAL = 1
SMALLEST_MIN_INTERVAL = 0.1
MAX_HOLD = 30
REPROBE_INTERVAL = 600
# An index that keeps advancing is asked `BURST` times in a row, then once per
# `BUSY_INTERVAL_FACTOR` minimum intervals.
BURST = 10
BUSY_INTERVAL_FACTOR = 5
# Seconds to wait before each look at a write, which is searchable only after a refresh.
VISIBILITY_DELAYS = (0.05, 1, 1)
REQUEST_TIMEOUT_MARGIN = 10
# Lets a request that Elasticsearch held until the deadline answer, so its connection is reused.
DEADLINE_GRACE = 1
TRANSIENT_STATUSES = (408, 429)

# The most candidates `changed` is asked about in one look, more than that wakes the service up.
MAX_CANDIDATES = 100

NO_CHECKPOINT = -1


class WakeUp(Enum):
    ADVANCED = "index advanced"
    TIMEOUT = "timeout"
    FALLBACK = "fallback"


class _Outcome(Enum):
    CHANGED = "changed"
    QUIET = "quiet"
    FAILED = "failed"


@dataclass(frozen=True)
class IndexWatch:
    """An index to watch, and the query that selects the documents whose writes matter.

    A write to a document that matches `candidates` matters when `changed` returns true for
    the hit, which has the `source` fields. This is for fields that are not mapped.
    """

    index: str
    query: dict | None
    candidates: dict | None = None
    source: tuple = ()
    changed: Callable | None = None


class _Budget:
    """Allows a burst of `capacity` events, then one event per `refill` seconds."""

    def __init__(self, capacity, refill):
        self._capacity = capacity
        self._refill = refill
        self._tokens = capacity
        self._updated_at = time.monotonic()

    def spend(self):
        self._top_up()
        self._tokens -= 1

    def delay(self):
        self._top_up()
        return max(1 - self._tokens, 0) * self._refill

    def _top_up(self):
        now = time.monotonic()
        earned = (now - self._updated_at) / self._refill
        self._tokens = min(self._capacity, self._tokens + earned)
        self._updated_at = now


class _WatchState:
    def __init__(self, watch, min_interval):
        self.index = watch.index
        self.query = watch.query
        self.candidates = watch.candidates
        self.source = list(watch.source)
        self.changed = watch.changed
        self.min_interval = min_interval
        self.budget = _Budget(BURST, min_interval * BUSY_INTERVAL_FACTOR)
        self.checkpoints = None
        self.missing = False
        # After a failed request the index may have been replaced, so we read its checkpoints again.
        self.stale = False
        # Writes up to `searched` have been looked at, writes up to `target` exist.
        self.searched = NO_CHECKPOINT
        self.target = NO_CHECKPOINT
        self.next_request_at = 0.0
        self.unavailable_until = None

    def observe(self, checkpoints):
        previous = self.checkpoints
        self.checkpoints = list(checkpoints)
        self.target = max(self.checkpoints, default=NO_CHECKPOINT)

        if previous is None:
            # Everything in an index that did not exist before is new.
            self.searched = NO_CHECKPOINT if self.missing else self.target
            self.missing = False
            return True

        went_backwards = len(previous) != len(self.checkpoints) or any(
            new < old for new, old in zip(self.checkpoints, previous, strict=True)
        )
        if went_backwards:
            self.searched = NO_CHECKPOINT
            return True

        return self.checkpoints != previous

    def forget(self, missing=False):
        self.checkpoints = None
        self.missing = missing
        self.searched = self.target = NO_CHECKPOINT


class IndexWatcher:
    """Waits for a change in one of the watched indices, for at most the polling interval.

    Falls back to a plain sleep when long polling is turned off, refused or failing.
    """

    def __init__(self, es_config, service_config, watches, logger_):
        self._logger = logger_
        self._min_interval = max(
            float(service_config.get("long_poll_min_interval", DEFAULT_MIN_INTERVAL)),
            SMALLEST_MIN_INTERVAL,
        )
        self._enabled = bool(service_config.get("long_poll", True))
        self._watches = [
            _WatchState(watch, self._min_interval)
            for watch in watches
            if self._enabled and watch.query is not None
        ]
        self._client = ESClient(es_config) if self._watches else None
        self._last_wake_up = None
        self._waiting = None
        self._closed = False

        if self._watches:
            names = ", ".join(watch.index for watch in self._watches)
            self._logger.info(f"Long polling is on: waking up on changes in {names}")
        elif self._enabled:
            self._logger.info(
                "Long polling is off: there is no index to watch, sleeping between polls"
            )
        else:
            self._logger.info(
                "Long polling is off (service.long_poll), sleeping between polls"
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

        cause, index, ready_at = WakeUp.FALLBACK, None, started
        watches = [watch for watch in self._watches if self._is_available(watch)]
        if watches and not self._closed:
            if self._last_wake_up is not None:
                ready_at = max(started, self._last_wake_up + self._min_interval)
            cause, index = await self._watch_all(watches, ready_at, deadline)

        now = time.monotonic()
        if cause is WakeUp.ADVANCED:
            self._last_wake_up = now
        else:
            await asyncio.sleep(max(deadline - now, 0))

        waited = time.monotonic() - started
        reason = f"{index} advanced" if index else cause.value
        self._logger.debug(f"Woke up after {waited:.1f} seconds: {reason}")
        return cause

    async def _watch_all(self, watches, ready_at, deadline):
        if ready_at >= deadline:
            return WakeUp.TIMEOUT, None
        await asyncio.sleep(max(ready_at - time.monotonic(), 0))

        tasks = {
            asyncio.ensure_future(self._watch(watch, deadline)): watch
            for watch in watches
        }
        cause = WakeUp.FALLBACK
        try:
            pending = set(tasks)
            while pending:
                done, pending = await asyncio.wait(
                    pending,
                    timeout=max(deadline + DEADLINE_GRACE - time.monotonic(), 0),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    return WakeUp.TIMEOUT, None
                for task in done:
                    outcome = task.result()
                    if outcome is _Outcome.CHANGED:
                        return WakeUp.ADVANCED, tasks[task].index
                    if outcome is _Outcome.QUIET:
                        cause = WakeUp.TIMEOUT
            return cause, None
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def _is_available(self, watch):
        return (
            watch.unavailable_until is None
            or time.monotonic() >= watch.unavailable_until
        )

    async def _watch(self, watch, deadline):
        try:
            return await self._watch_until(watch, deadline)
        except asyncio.CancelledError:
            raise
        except ApiError as e:
            if _is_index_missing(e):
                self._logger.debug(f"{watch.index} does not exist yet")
                watch.forget(missing=True)
                return _Outcome.QUIET
            if 400 <= e.status_code < 500 and e.status_code not in TRANSIENT_STATUSES:
                self._mark_unavailable(watch, f"{e.status_code}: {_reason(e)}")
            else:
                watch.stale = True
                self._logger.debug(
                    f"Could not watch {watch.index} this time: {e.status_code} {_reason(e)}"
                )
            return _Outcome.FAILED
        except (TransportError, asyncio.TimeoutError) as e:
            watch.stale = True
            self._logger.debug(
                f"Could not watch {watch.index} this time: {type(e).__name__}: {e}"
            )
            return _Outcome.FAILED
        except Exception as e:
            self._logger.warning(
                f"Unexpected error while watching {watch.index}", exc_info=True
            )
            self._mark_unavailable(watch, f"{type(e).__name__}: {e}")
            return _Outcome.FAILED

    async def _watch_until(self, watch, deadline):
        while True:
            if watch.searched < watch.target and await self._relevant_change(watch):
                return _Outcome.CHANGED

            if watch.stale or (watch.checkpoints is None and not watch.missing):
                await self._read_checkpoints(watch)
                continue

            hold = min(
                deadline - max(time.monotonic(), watch.next_request_at), MAX_HOLD
            )
            if hold <= 0:
                return _Outcome.QUIET
            await asyncio.sleep(max(watch.next_request_at - time.monotonic(), 0))

            response = await self._request(hold).fleet.global_checkpoints(
                index=watch.index,
                wait_for_advance=True,
                wait_for_index=True,
                checkpoints=watch.checkpoints,
                timeout=f"{max(int(hold * 1000), 1)}ms",
            )
            self._mark_available(watch)

            now = time.monotonic()
            if watch.observe(response["global_checkpoints"]):
                watch.budget.spend()
            watch.next_request_at = now + max(watch.min_interval, watch.budget.delay())

    async def _read_checkpoints(self, watch):
        watch.stale = False
        try:
            response = await self._request().fleet.global_checkpoints(index=watch.index)
        except ApiError as e:
            if not _is_index_missing(e):
                raise
            self._logger.debug(f"{watch.index} does not exist yet")
            watch.forget(missing=True)
            return
        self._mark_available(watch)
        watch.observe(response["global_checkpoints"])

    async def _relevant_change(self, watch):
        """Looks at the writes above `searched`, giving them time to become searchable."""
        target = watch.target
        aggs = {"relevant": {"filter": watch.query}}
        if watch.candidates is not None:
            aggs["candidates"] = {
                "filter": watch.candidates,
                "aggs": {
                    "hits": {
                        "top_hits": {"size": MAX_CANDIDATES, "_source": watch.source}
                    }
                },
            }
        for delay in VISIBILITY_DELAYS:
            await asyncio.sleep(delay)
            response = await self._request().search(
                index=watch.index,
                query={"range": {"_seq_no": {"gt": watch.searched}}},
                sort=[{"_seq_no": "desc"}],
                size=1,
                source=False,
                track_total_hits=False,
                aggs=aggs,
                expand_wildcards="hidden",
            )
            hits = response["hits"]["hits"]
            visible = hits[0]["sort"][0] if hits else watch.searched
            aggregations = response["aggregations"]
            if aggregations["relevant"]["doc_count"] > 0 or _candidate_changed(
                watch, aggregations
            ):
                watch.searched = visible
                return True
            if visible >= target:
                break

        watch.searched = max(target, watch.searched)
        return False

    def _request(self, hold=0):
        return self._client.client.options(  # pyright: ignore[reportOptionalMemberAccess]
            request_timeout=hold + REQUEST_TIMEOUT_MARGIN, max_retries=0
        )

    def _mark_unavailable(self, watch, reason):
        if watch.unavailable_until is None:
            self._logger.info(
                f"Can't long poll {watch.index} ({reason}). "
                f"Sleeping between polls, trying again every {REPROBE_INTERVAL // 60} minutes."
            )
        else:
            self._logger.debug(f"Still can't long poll {watch.index} ({reason})")
        watch.forget()
        watch.unavailable_until = time.monotonic() + REPROBE_INTERVAL

    def _mark_available(self, watch):
        if watch.unavailable_until is not None:
            self._logger.info(f"Long polling {watch.index} works again")
            watch.unavailable_until = None


def _candidate_changed(watch, aggregations):
    if watch.candidates is None:
        return False
    candidates = aggregations["candidates"]
    hits = candidates["hits"]["hits"]["hits"]
    return candidates["doc_count"] > len(hits) or any(
        watch.changed(hit) for hit in hits
    )


def _error_details(error):
    body = error.body if isinstance(error.body, dict) else {}
    details = body.get("error")
    return details if isinstance(details, dict) else {}


def _is_index_missing(error):
    return (
        error.status_code == 404
        and _error_details(error).get("type") == "index_not_found_exception"
    )


def _reason(error):
    return _error_details(error).get("reason") or error.message
