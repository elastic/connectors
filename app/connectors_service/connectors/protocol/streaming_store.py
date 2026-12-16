#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Reads and writes the streaming job document of a connector.

Two implementations with the same semantics:

- `ApiStreamingJobStore` uses the `_connector` API of an Elasticsearch that has the
  streaming job endpoints
- `BridgeStreamingJobStore` writes the document in the sync jobs index, for an
  Elasticsearch without them

`streaming_job_store` picks one per Elasticsearch connection.

A write carries the sequence number and primary term its document was read with and
fails with `elasticsearch.ConflictError` if the document changed since. Its parameters:

- `doc` -- top level fields to set
- `streams` -- stream entries to merge by name, `None` removes an entry
- `event` -- appended to `events`, which keeps the last `max_events`
- `lease` -- milliseconds from now, on the clock of Elasticsearch, until another
  worker may claim the job. Also sets `last_seen`
- `claim` -- refuse the write while the lease of the job runs
- `owner` -- the `worker_id` and `write_epoch` of the worker that sends the write,
  which is refused unless the document has both

It returns `applied`, the new `_seq_no` and `_primary_term`, and the `last_seen` and
`lease_expires_at` Elasticsearch set.
"""

from functools import partial

from connectors_sdk.logger import logger
from connectors_sdk.utils import iso_utc
from elasticsearch import ApiError, ConflictError
from elasticsearch import NotFoundError as ElasticNotFoundError

from connectors.streaming_state import connector_snapshot, streaming_job_id

STREAMING_JOB_PATH = "/_connector/{connector_id}/_streaming_job"
JSON_HEADERS = {"accept": "application/json", "content-type": "application/json"}

_SCRIPT_NOW = "Instant.ofEpochMilli(ctx._now).toString()"
WRITE_SCRIPT = (
    "boolean apply = true;"
    " if (params.claim == true) {"
    " def status = ctx._source.status; def expires = ctx._source.lease_expires_at;"
    " if ((status == 'in_progress' || status == 'canceling') && expires != null"
    " && Instant.parse(expires).toEpochMilli() > ctx._now) { apply = false } }"
    " if (params.owner != null) {"
    " def epoch = ctx._source.write_epoch;"
    " if (ctx._source.worker_id != params.owner.worker_id || epoch == null"
    " || ((Number) epoch).longValue() != ((Number) params.owner.write_epoch).longValue()) { apply = false } }"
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

    async def create(self, connector):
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
      and says so with `created`
    - `GET _connector/_sync_job/{id}` returns it with `_seq_no` and `_primary_term`
    - `PUT _connector/_sync_job/{id}/_checkpoint` takes the fields to set at the top
      level of its body, with `streams`, `event`, `lease_timeout` in seconds, `claim`,
      the `worker_id` and `write_epoch` of the owner, `if_seq_no` and `if_primary_term`.
      It answers 409 when the document changed or names another owner, and
      `"result": "noop"` for a refused claim
    - `PUT _connector/_sync_job/{id}/_restart` takes the same body for a write that
      moves a job that ended back to `pending`
    """

    name = "api"

    def __init__(self, index):
        self._index = index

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

    async def write(self, job_id, seq_no, primary_term, params):
        doc = params.get("doc") or {}
        endpoint = "_restart" if doc.get("status") == "pending" else "_checkpoint"
        body = dict(doc) | (params.get("owner") or {})
        for name in ("streams", "event"):
            if params.get(name) is not None:
                body[name] = params[name]
        if params.get("lease") is not None:
            body["lease_timeout"] = params["lease"] / 1000
        if params.get("claim"):
            body["claim"] = True
        body |= {"if_seq_no": seq_no, "if_primary_term": primary_term}
        try:
            response = await self._request(
                "PUT", f"/_connector/_sync_job/{job_id}/{endpoint}", body=body
            )
        except ElasticNotFoundError as e:
            raise StreamingJobMissingError(job_id) from e
        return _result(response.get("result") != "noop", response, response)


async def streaming_job_store(index):
    """The store for the Elasticsearch behind `index`: the API where it has the streaming job endpoints."""
    if not index.feature_use_connectors_api:
        return BridgeStreamingJobStore(index)
    try:
        response = await index.client.perform_request(
            "GET",
            "/_capabilities",
            params={
                "method": "PUT",
                "path": STREAMING_JOB_PATH.format(connector_id="id"),
            },
            headers={"accept": "application/json"},
        )
        supported = response.get("supported") is True
    except ApiError as e:
        if e.status_code not in (400, 403, 404, 405):
            raise
        supported = False
    if supported:
        logger.debug("Using the streaming job endpoints of the connector API")
        return ApiStreamingJobStore(index)
    logger.debug(
        "Elasticsearch has no streaming job endpoints, writing the streaming job document directly"
    )
    return BridgeStreamingJobStore(index)
