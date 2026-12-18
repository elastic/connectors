#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Reads and writes the streaming job document of a connector.

Two implementations with the same interface:

- `ApiStreamingJobStore` uses the `_connector` API of an Elasticsearch that has the
  streaming job endpoints
- `BridgeStreamingJobStore` writes the document in the sync jobs index, for an
  Elasticsearch without them

`streaming_job_store` picks one per Elasticsearch connection.

A write fails with `elasticsearch.ConflictError` if the document changed since it was
read. Its parameters:

- `doc` -- top level fields to set
- `streams` -- stream entries to merge by name, `None` removes an entry
- `event` -- appended to `events`, which keeps the last `max_events`
- `lease` -- milliseconds until another worker may claim the job
- `claim` -- refuse the write while the lease of the job runs
- `owner` -- the `worker_id` and `write_epoch` of the worker that sends the write,
  which is refused unless the document has both

A write without `owner` takes the job for the `worker_id` and `write_epoch` in `doc`,
and is refused unless that epoch is higher than the one of the document.

It returns `applied`, the new `_seq_no` and `_primary_term`, and the `last_seen` and
`lease_expires_at` that were set.
"""

from datetime import datetime, timedelta, timezone
from functools import partial

from connectors_sdk.logger import logger
from connectors_sdk.utils import iso_utc
from elasticsearch import ApiError, BadRequestError, ConflictError
from elasticsearch import NotFoundError as ElasticNotFoundError

from connectors.streaming_state import (
    RUNNING,
    STREAMING_JOB_SUFFIX,
    connector_snapshot,
    parse_time,
    streaming_job_id,
)

# The index template of Elasticsearch matches this name and adds the alias the jobs are read by.
CONCRETE_INDEX_SUFFIX = "-v1"
STREAMING_JOB_PATH = "/_connector/{connector_id}/_streaming_job"
JSON_HEADERS = {"accept": "application/json", "content-type": "application/json"}
# What an Elasticsearch has to offer for the API store: the fixed-id job and the job level checkpoint with its lease.
CAPABILITIES = (
    ("PUT", "/_connector/c/_streaming_job", "streaming_job"),
    ("POST", "/_connector/c/_streaming_job/_restart", "streaming_job"),
    (
        "PUT",
        "/_connector/_sync_job/j/_checkpoint",
        "streaming_job_checkpoint,if_seq_no",
    ),
)
# The fields the job level checkpoint of the connector API takes, the others are only stored by the bridge.
# The endpoint answers 400 to a null in any of them except `position`.
CHECKPOINT_FIELDS = (
    "worker_id",
    "write_epoch",
    "position",
    "checkpointed_at",
    "status",
    "error",
    "release_at",
    "sync_health",
    "restart",
)
CHECKPOINT_STREAM_FIELDS = (
    "definition",
    "snapshot",
    "start_position",
    "status",
    "error",
    "indexed_document_count",
    "deleted_document_count",
    "rejected_document_count",
)

_SCRIPT_NOW = "Instant.ofEpochMilli(ctx._now).toString()"
WRITE_SCRIPT = (
    "boolean apply = true;"
    " if (params.claim == true) {"
    " def status = ctx._source.status; def expires = ctx._source.lease_expires_at;"
    " if ((status == 'in_progress' || status == 'canceling') && expires != null"
    " && Instant.parse(expires).toEpochMilli() > ctx._now) { apply = false } }"
    " def epoch = ctx._source.write_epoch;"
    " if (params.owner != null) {"
    " if (ctx._source.worker_id != params.owner.worker_id || epoch == null"
    " || ((Number) epoch).longValue() != ((Number) params.owner.write_epoch).longValue()) { apply = false } }"
    " else if (params.doc != null && params.doc.write_epoch != null && epoch != null"
    " && ((Number) params.doc.write_epoch).longValue() <= ((Number) epoch).longValue()) { apply = false }"
    " if (apply == false) { ctx.op = 'none' } else {"
    " if (params.doc != null) { ctx._source.putAll(params.doc) }"
    " if (params.streams != null) {"
    " if (!(ctx._source.streams instanceof Map)) { ctx._source.streams = new HashMap() }"
    " for (def e : params.streams.entrySet()) {"
    " def current = ctx._source.streams.get(e.getKey());"
    " if (e.getValue() == null) { ctx._source.streams.remove(e.getKey()) }"
    " else if (current instanceof Map) { current.putAll(e.getValue()) }"
    " else { ctx._source.streams.put(e.getKey(), e.getValue()) } } }"
    " if (params.event != null) {"
    " if (!(ctx._source.events instanceof List)) { ctx._source.events = new ArrayList() }"
    f" def event = new HashMap(params.event); event.put('at', {_SCRIPT_NOW});"
    " ctx._source.events.add(event);"
    " while (ctx._source.events.size() > params.max_events) { ctx._source.events.remove(0) } }"
    " if (params.lease != null) {"
    f" ctx._source.last_seen = {_SCRIPT_NOW};"
    " ctx._source.lease_expires_at = Instant.ofEpochMilli(ctx._now + ((Number) params.lease).longValue()).toString() } }"
)


class StreamingJobMissingError(Exception):
    """The streaming job document does not exist."""


def _result(applied, response, source):
    source = source or {}
    return {
        "applied": applied,
        "_seq_no": response.get("_seq_no"),
        "_primary_term": response.get("_primary_term"),
        "last_seen": source.get("last_seen"),
        "lease_expires_at": source.get("lease_expires_at"),
    }


class BridgeStreamingJobStore:
    """Writes the document directly, with a scripted update that is conditional on the sequence number."""

    name = "bridge"

    def __init__(self, index):
        self._index = index

    async def fetch(self, job_id):
        docs = await self.fetch_many([job_id])
        return docs[0] if docs else None

    async def fetch_many(self, job_ids):
        # A get by id reads what was written last, a search would only see what was refreshed.
        response = await self._index._retrier.execute_with_retry(
            partial(self._index.client.mget, index=self._index.index_name, ids=job_ids)
        )
        return [dict(doc) for doc in response["docs"] if doc.get("found")]

    async def _ensure_index(self):
        """A document written under the alias of a missing index creates a plain index of that name, and the sync job API fails from then on."""
        indices = self._index.client.indices
        name = self._index.index_name
        if await self._index._retrier.execute_with_retry(
            partial(indices.exists, index=name)
        ):
            return
        try:
            await self._index._retrier.execute_with_retry(
                partial(indices.create, index=f"{name}{CONCRETE_INDEX_SUFFIX}")
            )
        except BadRequestError as e:
            if "resource_already_exists_exception" not in str(e):
                raise

    async def create(self, connector):
        await self._ensure_index()
        now = iso_utc()
        document = {
            "connector": connector_snapshot(connector),
            "trigger_method": "scheduled",
            "job_type": "streaming",
            "status": "pending",
            "indexed_document_count": 0,
            "indexed_document_volume": 0,
            "deleted_document_count": 0,
            "created_at": now,
            "last_seen": now,
            "generation": 1,
            "position": None,
            "streams": {},
            "events": [],
        }
        try:
            await self._index._retrier.execute_with_retry(
                partial(
                    self._index.client.create,
                    index=self._index.index_name,
                    id=streaming_job_id(connector.id),
                    document=document,
                )
            )
        except ConflictError:
            return False
        return True

    async def write(self, job_id, seq_no, primary_term, params):
        try:
            response = await self._index.update_by_script(
                doc_id=job_id,
                script={"lang": "painless", "source": WRITE_SCRIPT, "params": params},
                if_seq_no=seq_no,
                if_primary_term=primary_term,
                source_includes=["last_seen", "lease_expires_at"],
            )
        except ElasticNotFoundError as e:
            raise StreamingJobMissingError(job_id) from e
        return _result(
            response["result"] != "noop",
            response,
            response.get("get", {}).get("_source"),
        )


class ApiStreamingJobStore:
    """Uses the streaming job endpoints of the `_connector` API.

    - `PUT _connector/{connector_id}/_streaming_job` creates the job unless it exists
    - `GET _connector/_sync_job/{id}` returns it
    - `PUT _connector/_sync_job/{id}/_checkpoint` with the job level body takes every write
      of a worker. Elasticsearch compares `worker_id` and `write_epoch` with the stored ones:
      the same worker may write, another one only with a higher epoch
    - `POST _connector/{connector_id}/_streaming_job/_restart` copies the connector to the job,
      starts a new generation and moves a job that ended back to `pending`

    What the endpoints do not take is left out: `events`, the counters and the rejected
    documents of the job, the copy of the connector at a claim, and a field that is set to
    `None` other than `position`. Elasticsearch removes `error` when the status changes and
    `release_at` when a job leaves `error` or `canceled`. Elasticsearch does not
    look at `lease_expires_at`, so a claim is refused here, by the clock of this host.
    """

    name = "api"

    def __init__(self, index):
        self._index = index
        self.now = lambda: datetime.now(timezone.utc)

    async def _request(self, method, path, body=None):
        return await self._index._retrier.execute_with_retry(
            partial(
                self._index.client.perform_request,
                method,
                path,
                headers=JSON_HEADERS,
                body=body,
            )
        )

    async def fetch(self, job_id):
        try:
            job = await self._request("GET", f"/_connector/_sync_job/{job_id}")
        except ElasticNotFoundError:
            return None
        job = dict(job)
        return {
            "_id": job_id,
            "_seq_no": job.pop("_seq_no", None),
            "_primary_term": job.pop("_primary_term", None),
            "_source": job,
        }

    async def fetch_many(self, job_ids):
        jobs = [await self.fetch(job_id) for job_id in job_ids]
        return [job for job in jobs if job is not None]

    async def create(self, connector):
        response = await self._request(
            "PUT", STREAMING_JOB_PATH.format(connector_id=connector.id)
        )
        return response.get("created") is True

    async def _lease_runs(self, job_id):
        job = await self.fetch(job_id)
        if job is None:
            raise StreamingJobMissingError(job_id)
        expires = parse_time(job["_source"].get("lease_expires_at"))
        return (
            job["_source"].get("status") in RUNNING
            and expires is not None
            and expires > self.now()
        )

    async def _restart(self, job_id, doc, seq_no, primary_term):
        """The copy of the connector and the generation of a job are only written by the restart endpoint."""
        connector_id = job_id.removesuffix(STREAMING_JOB_SUFFIX)
        to_pending = doc.get("status") == "pending"
        try:
            restarted = await self._request(
                "POST", f"/_connector/{connector_id}/_streaming_job/_restart"
            )
        except ConflictError:
            if to_pending:
                raise
            # A job whose streaming is off keeps the copy of the connector it has.
            return seq_no, primary_term
        if to_pending:
            del doc["status"]
        return restarted["_seq_no"], restarted["_primary_term"]

    async def write(self, job_id, seq_no, primary_term, params):
        doc = dict(params.get("doc") or {})
        if params.get("claim") and await self._lease_runs(job_id):
            return _result(False, {}, {})
        try:
            if "connector" in doc or doc.get("status") == "pending":
                seq_no, primary_term = await self._restart(
                    job_id, doc, seq_no, primary_term
                )

            body = {
                key: doc[key]
                for key in CHECKPOINT_FIELDS
                if key in doc and (doc[key] is not None or key == "position")
            }
            body |= params.get("owner") or {}
            if "write_epoch" in doc:
                # A worker that raises the epoch for the next claim stays the owner with it.
                body["write_epoch"] = doc["write_epoch"]
            elif "worker_id" in body and "write_epoch" not in body:
                # The endpoint wants an epoch with every write. Zero is the one of a job no worker claimed.
                body["write_epoch"] = 0
            if params.get("streams") is not None:
                body["streams"] = {
                    name: stream
                    and {
                        key: value
                        for key, value in stream.items()
                        if key in CHECKPOINT_STREAM_FIELDS
                    }
                    for name, stream in params["streams"].items()
                }
            expires = None
            if params.get("lease") is not None:
                expires = iso_utc(self.now() + timedelta(milliseconds=params["lease"]))
                body["lease_expires_at"] = expires
            if seq_no is not None:
                body |= {"if_seq_no": seq_no, "if_primary_term": primary_term}
            response = await self._request(
                "PUT", f"/_connector/_sync_job/{job_id}/_checkpoint", body=body
            )
        except ElasticNotFoundError as e:
            raise StreamingJobMissingError(job_id) from e
        return _result(True, response, {"lease_expires_at": expires})


async def _supported(index, method, path, capabilities):
    try:
        response = await index.client.perform_request(
            "GET",
            "/_capabilities",
            params={"method": method, "path": path, "capabilities": capabilities},
            headers={"accept": "application/json"},
        )
    except ApiError as e:
        # Serverless answers 410 for an API it does not offer.
        if e.status_code not in (400, 403, 404, 405, 410):
            raise
        return False
    return response.get("supported") is True


async def streaming_job_store(index):
    """The store for the Elasticsearch behind `index`: the API where it has the streaming job endpoints."""
    if not index.feature_use_connectors_api:
        return BridgeStreamingJobStore(index)
    for method, path, capabilities in CAPABILITIES:
        if not await _supported(index, method, path, capabilities):
            logger.debug(
                "Elasticsearch has no streaming job endpoints, writing the streaming job document directly"
            )
            return BridgeStreamingJobStore(index)
    logger.debug("Using the streaming job endpoints of the connector API")
    return ApiStreamingJobStore(index)
