#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The documents of a sync job that Elasticsearch rejected and the sync skipped."""

import time
from collections import deque

from connectors_sdk.utils import iso_utc

from connectors.utils import SlidingCounter

REJECTED_DOCUMENT_COUNT = "rejected_document_count"
REJECTED_DOCUMENTS = "rejected_documents"
MAX_RECORDED = 100
MAX_REASON_LENGTH = 500
LOGGED_PER_MINUTE = 10
DOCUMENT_TOO_LARGE = "document_too_large"


class RejectedDocuments:
    """Counts rejected documents and keeps the last `MAX_RECORDED` of them for the sync job document.

    Arguments:
    - `stored` -- the sync job document of a job that continues, which may hold an earlier record
    - `window` -- seconds over which `recent_count` looks back
    - `dead_letter` -- a `DeadLetterQueue` that also gets every rejected document -- default: `None`
    """

    def __init__(self, logger_, stored=None, window=300, dead_letter=None):
        stored = stored or {}
        self._logger = logger_
        self.count = stored.get(REJECTED_DOCUMENT_COUNT) or 0
        self._recorded = deque(
            stored.get(REJECTED_DOCUMENTS) or [], maxlen=MAX_RECORDED
        )
        self._recent = SlidingCounter(window)
        self._log_minute = None
        self._logged = 0
        self.version = 0
        # Counted since this run of the job started.
        self.by_stream = {}
        self._dead_letter = dead_letter
        if dead_letter is not None:
            dead_letter.on_change = self._changed

    def _changed(self):
        self.version += 1

    def add(self, doc_id, operation, stream, error, status=None, document=None):
        error = error if isinstance(error, dict) else {"reason": str(error)}
        reason = str(error.get("reason", ""))
        cause = error.get("caused_by")
        if isinstance(cause, dict) and cause.get("reason"):
            reason = f"{reason}: {cause['reason']}"
        entry = {
            "id": doc_id,
            "operation": operation,
            "stream": stream,
            "status": status,
            "type": error.get("type"),
            "reason": reason[:MAX_REASON_LENGTH],
            "at": iso_utc(),
        }
        self._recorded.append(entry)
        self.count += 1
        self.by_stream[stream] = self.by_stream.get(stream, 0) + 1
        self.version += 1
        self._recent.add()
        self._log(entry)
        if self._dead_letter is not None:
            self._dead_letter.offer(entry, document, error)

    def _log(self, entry):
        minute = int(time.monotonic() // 60)
        if minute != self._log_minute:
            if self._logged > LOGGED_PER_MINUTE:
                self._logger.warning(
                    f"Skipped {self._logged - LOGGED_PER_MINUTE} more rejected documents, {self.count} in this sync so far"
                )
            self._log_minute = minute
            self._logged = 0
        self._logged += 1
        if self._logged <= LOGGED_PER_MINUTE:
            self._logger.warning(
                f"Skipping document '{entry['id']}' of stream '{entry['stream']}': '{entry['operation']}' was rejected with {entry['type']}: {entry['reason']}"
            )

    def recent_count(self):
        return self._recent.total()

    def to_doc(self):
        doc = {
            REJECTED_DOCUMENT_COUNT: self.count,
            REJECTED_DOCUMENTS: list(self._recorded),
        }
        if self._dead_letter is not None:
            doc.update(self._dead_letter.to_doc())
        return doc

    async def settle(self):
        """Returns once the dead letter entry of every document rejected so far is written or counted as failed."""
        if self._dead_letter is not None:
            await self._dead_letter.drain()

    async def close(self):
        if self._dead_letter is not None:
            await self._dead_letter.close()
