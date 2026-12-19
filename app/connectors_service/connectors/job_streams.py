#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Mirrors the checkpoint and counters of every stream of a content sync to its sync job document."""

from connectors_sdk.source import STREAM_FIELD, Checkpoint
from elasticsearch import ApiError

from connectors.catalog import is_missing_endpoint
from connectors.es.sink import OP_DELETE
from connectors.protocol import JobStatus
from connectors.protocol.connectors import (
    DELETED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_COUNT,
)


class JobStreamReporter:
    def __init__(self, sync_job):
        self._sync_job = sync_job
        self._supported = bool(sync_job.index.feature_use_connectors_api)
        self._counts = {}
        self._reported = {}

    def count(self, item):
        """Counts a document the source yielded, which Elasticsearch may still reject."""
        if isinstance(item, Checkpoint):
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

    def _fields(self, checkpoint, job_status, error):
        status = job_status
        if checkpoint.complete and job_status != JobStatus.COMPLETED:
            status = JobStatus.COMPLETED
        counts = self._counts.get(checkpoint.stream, {})
        fields = {
            "stream": checkpoint.stream,
            "status": status.value,
            INDEXED_DOCUMENT_COUNT: counts.get(INDEXED_DOCUMENT_COUNT, 0),
            DELETED_DOCUMENT_COUNT: counts.get(DELETED_DOCUMENT_COUNT, 0),
        }
        if isinstance(checkpoint.state, dict):
            fields["cursor"] = checkpoint.state
        if error is not None and status == JobStatus.ERROR:
            fields["error"] = str(error)
        return fields

    async def report(self, checkpoints, job_status, error=None):
        """Sends the streams that changed since the last report. Elasticsearch only accepts it while the job is running."""
        if not self._supported:
            return

        for checkpoint in checkpoints:
            fields = self._fields(checkpoint, job_status, error)
            if self._reported.get(checkpoint.stream) == fields:
                continue
            try:
                await self._sync_job.index.api.client.perform_request(
                    "PUT",
                    f"/_connector/_sync_job/{self._sync_job.id}/_checkpoint",
                    headers={
                        "accept": "application/json",
                        "content-type": "application/json",
                    },
                    body=fields,
                )
                self._reported[checkpoint.stream] = fields
            except ApiError as e:
                if is_missing_endpoint(e):
                    self._sync_job.log_debug(
                        "Elasticsearch has no sync job checkpoint endpoint, stream state is only stored on the connector"
                    )
                    self._supported = False
                    return
                self._sync_job.log_warning(
                    f"Failed to report the state of stream '{checkpoint.stream}': {e}"
                )
            except Exception as e:
                # The state on the job is a copy for the UI, the sync must not fail without it.
                self._sync_job.log_warning(
                    f"Failed to report the state of stream '{checkpoint.stream}': {e}",
                    exc_info=True,
                )
