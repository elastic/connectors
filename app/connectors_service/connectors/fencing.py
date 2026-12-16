#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Keeps a worker that lost its sync job from writing to the content index.

Two mechanisms, see docs/cdc/operations.md:

- a lease: a worker only starts a bulk request within `lease` seconds of its last
  report to the job document, and another worker only takes the job over after
  `2 * lease` seconds without a report
- a write epoch: every claim of a job gets a higher epoch, which is the external
  version of the documents it writes, so Elasticsearch rejects a write that arrives
  after a later claim wrote the same document
"""

import asyncio
import re
import time

from connectors_sdk.logger import logger
from elastic_transport import ConnectionError as ElasticTransportConnectionError
from elasticsearch import ApiError

# The low bits of a document version are the milliseconds since the claim, which keeps
# the versions of one claim increasing and ahead of other writers that add one per write.
ELAPSED_BITS = 38
MAX_ELAPSED = (1 << ELAPSED_BITS) - 1
MAX_WRITE_EPOCH = (1 << (63 - ELAPSED_BITS)) - 1
VERSION_TYPE = "external_gte"
VERSION_CONFLICT = "version_conflict_engine_exception"
RENEW_RETRY_INTERVAL = 1

_CURRENT_VERSION = re.compile(r"current version \[(\d+)\]")


class StaleWorkerError(Exception):
    """The job belongs to another worker or was ended by another process."""


class StaleWriteError(StaleWorkerError):
    """Elasticsearch rejected a write because a later claim already wrote the document."""

    def __init__(self, doc_id, reason):
        super().__init__(
            f"Elasticsearch rejected the write of document '{doc_id}' because a later claim of the connector wrote it: {reason}"
        )
        self.reason = str(reason)

    def newer_write_epoch(self):
        """The epoch of the write that won, if Elasticsearch reported its version."""
        match = _CURRENT_VERSION.search(self.reason)
        return None if match is None else int(match.group(1)) >> ELAPSED_BITS


def write_epoch_of(version):
    return version >> ELAPSED_BITS


class WriteFence:
    """The lease and write epoch of one claim of a sync job.

    Arguments:
    - `write_epoch` -- the epoch reserved for this claim
    - `lease` -- seconds after a report during which bulk requests may start
    - `renew` -- coroutine that reports to the job document and returns the `mark()` taken
      before the report was sent, or raises `StaleWorkerError`
    """

    def __init__(self, write_epoch, lease, renew, logger_=None):
        if write_epoch > MAX_WRITE_EPOCH:
            msg = f"Write epoch {write_epoch} does not fit in a document version"
            raise ValueError(msg)
        self.write_epoch = write_epoch
        self.lease = lease
        self._renew = renew
        self._logger = logger_ or logger
        self._started = time.monotonic()
        self._renewed = None
        self._lock = asyncio.Lock()
        self.lost = False

    @staticmethod
    def mark():
        """Take it before sending a report, the lease counts from there."""
        return time.monotonic(), time.time()

    def renewed(self, mark):
        if self._renewed is None or mark > self._renewed:
            self._renewed = mark

    def valid(self):
        if self.lost or self._renewed is None:
            return False
        # A monotonic clock can stand still while the host is suspended, the wall clock does not.
        monotonic, wall = self._renewed
        elapsed = max(time.monotonic() - monotonic, time.time() - wall)
        return elapsed < self.lease

    def version(self):
        elapsed = int((time.monotonic() - self._started) * 1000)
        return (self.write_epoch << ELAPSED_BITS) | min(elapsed, MAX_ELAPSED)

    async def renew(self):
        """Reports to the job document, raises `StaleWorkerError` when the job is lost."""
        try:
            self.renewed(await self._renew())
        except StaleWorkerError:
            self.lost = True
            raise

    async def check(self):
        """Returns while the lease is valid, after renewing it if needed. Call right before sending a bulk request."""
        while not self.valid():
            if self.lost:
                msg = "The sync job is no longer owned by this worker"
                raise StaleWorkerError(msg)
            async with self._lock:
                if self.valid():
                    return
                try:
                    await self.renew()
                except (ApiError, ElasticTransportConnectionError) as e:
                    self._logger.warning(
                        f"Holding back writes: could not report to the sync job to renew the lease: {e}"
                    )
                    await asyncio.sleep(RENEW_RETRY_INTERVAL)


def lease_for(timeout):
    """Half of the time after which a silent job is taken over or failed.

    The other half covers a bulk request in flight and the clocks of the hosts drifting apart.
    """
    return timeout / 2


def report_interval_for(timeout, default):
    return max(min(default, timeout / 6), 0.5)
