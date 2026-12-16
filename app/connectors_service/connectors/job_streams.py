#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Mirrors the position, status and counters of every stream of a sync job to its sync job document."""

from connectors_sdk.source import STREAM_FIELD

from connectors.es.sink import OP_DELETE
from connectors.protocol import JobStatus, JobType
from connectors.protocol.connectors import (
    DELETED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_COUNT,
)

REJECTED_DOCUMENT_COUNT = "rejected_document_count"
STREAM_COUNTS = (
    INDEXED_DOCUMENT_COUNT,
    DELETED_DOCUMENT_COUNT,
    REJECTED_DOCUMENT_COUNT,
)


class JobStreamReporter:
    def __init__(self, sync_job):
        self._sync_job = sync_job
        self._supported = True
        self._counts = {}
        self._reported = {}

    def continue_counts(self):
        """A job that is resumed keeps counting where its last report ended."""
        self._counts = {
            stream: {key: reported.get(key) or 0 for key in STREAM_COUNTS}
            for stream, reported in self._sync_job.get("streams", default={}).items()
        }

    def counts(self, rejected):
        """The counters of every stream, with the documents `rejected` by stream since the job continued."""
        return {
            stream: {key: counts.get(key, 0) for key in STREAM_COUNTS}
            | {
                REJECTED_DOCUMENT_COUNT: counts.get(REJECTED_DOCUMENT_COUNT, 0)
                + rejected.get(stream, 0)
            }
            for stream, counts in self._counts.items()
        }

    def count(self, item):
        """Counts an operation the source yielded, which Elasticsearch may still reject."""
        if not isinstance(item, tuple):
            return
        doc, _, operation = item
        stream = doc.get(STREAM_FIELD)
        if stream is None:
            return
        key = (
            DELETED_DOCUMENT_COUNT if operation == OP_DELETE else INDEXED_DOCUMENT_COUNT
        )
        counts = self._counts.setdefault(stream, {})
        counts[key] = counts.get(key, 0) + 1

    def _fields(self, checkpoint, job_status, error, rejected):
        status = job_status
        # The streams of a streaming job never complete, their checkpoints only mark positions.
        if (
            checkpoint.complete
            and job_status != JobStatus.COMPLETED
            and self._sync_job.job_type != JobType.STREAMING
        ):
            status = JobStatus.COMPLETED
        counts = self._counts.get(checkpoint.stream, {})
        fields = {
            "status": status.value,
            INDEXED_DOCUMENT_COUNT: counts.get(INDEXED_DOCUMENT_COUNT, 0),
            DELETED_DOCUMENT_COUNT: counts.get(DELETED_DOCUMENT_COUNT, 0),
        }
        if isinstance(checkpoint.state, dict):
            fields["cursor"] = checkpoint.state
        if error is not None and status == JobStatus.ERROR:
            fields["error"] = str(error)
        if rejected is not None:
            fields[REJECTED_DOCUMENT_COUNT] = (
                counts.get(REJECTED_DOCUMENT_COUNT, 0) + rejected
            )
        return fields

    async def report(self, checkpoints, job_status, error=None, rejected=None):
        """Sends the streams that changed since the last report. Elasticsearch only accepts it while the job is running.

        `rejected` is the number of documents Elasticsearch rejected in this run of the job.
        It is only reported for a job with one stream because rejections are not tracked per stream.
        """
        if not self._supported:
            return

        if len(checkpoints) != 1:
            rejected = None
        for checkpoint in checkpoints:
            fields = self._fields(checkpoint, job_status, error, rejected)
            if self._reported.get(checkpoint.stream) == fields:
                continue
            try:
                if not await self._sync_job.update_stream_checkpoint(
                    checkpoint.stream, **fields
                ):
                    self._sync_job.log_debug(
                        "Elasticsearch has no sync job checkpoint endpoint, stream state is only stored on the connector"
                    )
                    self._supported = False
                    return
                self._reported[checkpoint.stream] = fields
            except Exception as e:
                # The state on the job is a copy for the UI, the sync must not fail without it.
                self._sync_job.log_warning(
                    f"Failed to report the state of stream '{checkpoint.stream}': {e}"
                )
