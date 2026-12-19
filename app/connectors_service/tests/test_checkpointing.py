#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs sync jobs of a checkpointing source through the real job runner,
orchestrator, extractor and sink against an in-memory Elasticsearch."""

import asyncio
import copy
import json
import re
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.source import (
    STREAM_FIELD,
    BaseDataSource,
    Checkpoint,
    SnapshotRestartRequired,
)
from elasticsearch import ApiError, AuthorizationException, ConflictError, NotFoundError

from connectors.checkpoints import (
    CHECKPOINT_KEY,
    NO_SNAPSHOT,
    SNAPSHOT_FIELD,
    SyncCheckpoints,
    same_index,
)
from connectors.es.sink import (
    BULK_RESPONSES,
    DOCS_DROPPED_TOO_LARGE,
    END_DOCS,
    OP_DELETE,
    OP_INDEX,
    OP_UPDATE,
    RESULT_ERROR,
    Extractor,
    Sink,
)
from connectors.protocol import Connector, JobStatus, JobType, SyncJob
from connectors.protocol.connectors import (
    _CLAIM_SCRIPT,
    _FENCED_CURSOR_SCRIPT,
    _REGISTER_EPOCH_SCRIPT,
    _REPORT_SCRIPT,
    _RESERVE_EPOCH_SCRIPT,
    ProtocolError,
    StreamingJob,
    SyncJobIndex,
)
from connectors.protocol.streaming_store import (
    WRITE_SCRIPT,
    ApiStreamingJobStore,
    BridgeStreamingJobStore,
)
from connectors.streaming_state import (
    apply_write,
    connector_snapshot,
    parse_time,
    plan_refresh,
    streaming_job_id,
)
from connectors.sync_job_runner import SyncJobRunner
from tests.fake_sources import FakeCheckpointingSource

INDEX = "search-fake"
INDEX_UUID = "uuid-of-search-fake"
OTHER_INDEX = "search-other"
DESTINATION = "index/uuid"
COMPLETED = "completed_snapshot"
PREVIOUS_SNAPSHOT = "previous-snapshot"
CLUSTER_UUID = "Zt2nsaeoQ_qY3MvIzVPo8w"
BULK_OPTIONS = {
    "chunk_size": 4,
    "max_concurrency": 2,
    "retry_interval": 0,
    "checkpoint": {"interval": 0},
}

real_sleep = asyncio.sleep


async def until(condition):
    for _ in range(2000):
        if condition():
            return
        await real_sleep(0)
    msg = "Condition was never met"
    raise AssertionError(msg)


async def settle():
    for _ in range(200):
        await real_sleep(0)


def _matches(doc, query):
    ((kind, body),) = query.items()
    match kind:
        case "term":
            ((field, value),) = body.items()
            return doc.get(field) == value
        case "terms":
            ((field, values),) = body.items()
            return doc.get(field) in values
        case "exists":
            return body["field"] in doc
        case "bool":
            return all(_matches(doc, q) for q in body.get("filter", [])) and not any(
                _matches(doc, q) for q in body.get("must_not", [])
            )
    raise NotImplementedError(kind)


class FakeElasticsearch:
    """Stands in for `ESManagementClient` with an in-memory content index.

    Searches only see what was written before the last refresh. A test can hold
    the bulk requests that contain an id, reject an id or fail it with a 429.
    The retry of a 429 is slow, which gives later requests time to overtake it.
    """

    def __init__(self):
        self.indices = {INDEX: INDEX_UUID}
        self.aliases = {}
        self.docs = {}
        self.searchable = {}
        self.bulk_requests = []
        self.rejected = set()
        self.rejected_status = 400
        self.transient_failures = {}
        self.removed_fields = ()
        self.mappings = {}
        self.versions = {}
        self.before_bulk = None
        self.item_error = None
        self.gc_deletes = 60
        self.unmarked_ids = set()
        self._held = {}
        self._failed = []

    def seed(self, docs):
        self.docs.update(copy.deepcopy(docs))
        self.searchable = copy.deepcopy(self.docs)

    def replace_index(self, name):
        """Deletes the index and its documents, and creates an empty one under `name`."""
        self.indices = {name: uuid.uuid4().hex}
        self.docs = {}
        self.searchable = {}
        self.versions = {}

    def hold(self, doc_id):
        self._held[doc_id] = asyncio.get_running_loop().create_future()

    def fail_held(self):
        for held in self._held.values():
            held.set_exception(ConnectionError("Elasticsearch is gone"))
        self._held = {}

    def written_ids(self):
        return [doc_id for request in self.bulk_requests for _, doc_id in request]

    async def bulk_insert(self, operations, pipeline, before_send=None):
        if before_send is not None:
            await before_send()
        if self.before_bulk is not None:
            await self.before_bulk()
        actions = []
        lines = iter(operations)
        for line in lines:
            ((op, meta),) = line.items()
            body = None if op == OP_DELETE else next(lines)
            actions.append((op, meta["_id"], body, meta.get("version")))
        self.bulk_requests.append([(op, doc_id) for op, doc_id, _, _ in actions])

        for action in actions:
            if action[1] in self._held:
                await self._held[action[1]]
            if action in self._failed:
                await settle()

        return {"items": [{action[0]: self._apply(action)} for action in actions]}

    def _apply(self, action):
        op, doc_id, body, version = action
        item = {"_id": doc_id, "_index": INDEX}
        if self.item_error is not None:
            return item | self.item_error
        if version is not None:
            current = self.versions.get(doc_id, 0)
            if current > version:
                return item | {
                    "status": 409,
                    "error": {
                        "type": "version_conflict_engine_exception",
                        "reason": f"[{doc_id}]: version conflict, current version [{current}] is higher than the one provided [{version}]",
                    },
                }
        if self.transient_failures.get(doc_id):
            self.transient_failures[doc_id] -= 1
            self._failed.append(action)
            return item | {"status": 429, "error": {"type": "es_rejected_execution"}}
        if op == OP_DELETE:
            found = self.docs.pop(doc_id, None) is not None
            if version is not None:
                self.versions[doc_id] = version
            return item | {
                "status": 200 if found else 404,
                "result": "deleted" if found else "not_found",
            }
        if doc_id in self.rejected:
            return item | {
                "status": self.rejected_status,
                "error": {"type": "document_parsing_exception", "reason": "no"},
            }

        if version is not None:
            self.versions[doc_id] = version
        existed = doc_id in self.docs
        doc = body["doc"] if op == OP_UPDATE else body
        removed = self.removed_fields + (
            (SNAPSHOT_FIELD,) if doc_id in self.unmarked_ids else ()
        )
        doc = {k: v for k, v in doc.items() if k not in removed}
        self.docs[doc_id] = (self.docs.get(doc_id, {}) if op == OP_UPDATE else {}) | doc
        return item | {
            "status": 200 if existed else 201,
            "result": "updated" if existed else "created",
        }

    async def refresh(self, index):
        self.searchable = copy.deepcopy(self.docs)

    async def count_documents(self, index, query):
        return sum(_matches(doc, query) for doc in self.searchable.values())

    async def yield_document_ids(self, index, query):
        for doc_id, doc in list(self.searchable.items()):
            if _matches(doc, query):
                yield doc_id

    async def stream_markers(self, index, stream, limit=1000):
        markers = {
            doc[SNAPSHOT_FIELD]
            for doc in self.docs.values()
            if doc.get(STREAM_FIELD) == stream and SNAPSHOT_FIELD in doc
        }
        return None if len(markers) > limit else sorted(markers)

    async def yield_existing_documents_metadata(self, index):
        for doc_id, doc in list(self.docs.items()):
            yield doc_id, doc.get("_timestamp")

    async def get_index_or_alias(self, index, ignore_unavailable=False):
        return {"mappings": {}} if await self.get_index_uuids(index) else None

    async def get_index_uuids(self, index):
        name = self.aliases.get(index, index)
        return {name: self.indices[name]} if name in self.indices else {}

    async def create_content_index(self, index, language_code):
        self.indices[index] = uuid.uuid4().hex

    async def ensure_content_index_id_mapping(self, index):
        pass

    async def ensure_checkpoint_fields_mapping(self, index):
        pass

    async def ensure_gc_deletes(self, index, minimum):
        raised = self.gc_deletes < minimum
        self.gc_deletes = max(self.gc_deletes, minimum)
        return [index] if raised else []

    async def ensure_field_mappings(self, index, properties):
        missing = {k: v for k, v in properties.items() if k not in self.mappings}
        self.mappings.update(missing)
        return sorted(missing)

    async def close(self):
        pass


# What the streaming job endpoints of the Elasticsearch prototype accept, see `UpdateConnectorSyncJobCheckpointAction`.
API_CHECKPOINT_FIELDS = {
    "worker_id",
    "write_epoch",
    "position",
    "checkpointed_at",
    "status",
    "error",
    "lease_duration",
    "release_at",
    "sync_health",
    "restart",
    "streams",
    "if_seq_no",
    "if_primary_term",
    "rejected_document_count",
    "rejected_documents",
    "event",
    "indexed_document_count",
    "deleted_document_count",
    "indexed_document_volume",
    "total_document_count",
    "dead_letter_document_count",
    "dead_letter_failed_count",
    "dead_letter_withheld_count",
    "dead_letter_data_stream",
    "dead_letter_error",
    "worker_hostname",
    "started_at",
    "completed_at",
    "canceled_at",
}
API_STREAM_FIELDS = {
    "definition",
    "snapshot",
    "start_position",
    "status",
    "error",
    "indexed_document_count",
    "deleted_document_count",
    "rejected_document_count",
}
API_CLEARABLE_FIELDS = {
    "position",
    "checkpointed_at",
    "error",
    "release_at",
    "dead_letter_error",
}
API_MAX_REJECTED_DOCUMENTS = 100
API_MAX_ENTRY_BYTES = 8192
API_MAX_LEASE_MILLIS = 24 * 60 * 60 * 1000
API_MAX_EVENTS = 20
API_STREAMING_TRANSITIONS = {
    "pending": ("in_progress", "canceled"),
    "in_progress": ("canceling", "suspended", "error", "canceled"),
    "suspended": ("in_progress", "canceled"),
    "canceling": ("canceled", "error"),
    "canceled": ("pending",),
    "error": ("pending", "canceled"),
}


class FakeJobsServer:
    """The streaming job documents of an Elasticsearch, as the direct writes and the connector API see them.

    `api` decides which of the two the job indices of a test use. `now` replaces the clock of Elasticsearch.
    """

    def __init__(self, api=False):
        self.api = api
        self.docs = {}
        self.connectors = {}
        self.now = None
        self.requests = []
        self.before_write = None
        self.writes = []
        # The highest version of a document in the content index.
        self.highest_version = 0

    def clock(self):
        return self.now or datetime.now(timezone.utc)

    def put(self, job_id, source):
        self.docs[job_id] = {"_source": source, "_seq_no": 0, "_primary_term": 1}
        return source

    def _raw(self, job_id):
        doc = self.docs[job_id]
        return {"_id": job_id, "found": True} | copy.deepcopy(doc)

    def _missing(self):
        return NotFoundError("not found", Mock(status=404), {})

    async def get(self, index, id):  # noqa: A002
        if id not in self.docs:
            raise self._missing()
        return self._raw(id)

    async def mget(self, index, ids):
        return {
            "docs": [
                self._raw(job_id) if job_id in self.docs else {"found": False}
                for job_id in ids
            ]
        }

    async def create(self, index, id, document):  # noqa: A002
        await real_sleep(0)
        if id in self.docs:
            msg = "exists"
            raise ConflictError(msg, Mock(status=409), {})
        self.put(id, copy.deepcopy(document))
        return {"result": "created"}

    async def write(self, job_id, params, seq_no, primary_term):
        if self.before_write is not None:
            await self.before_write(job_id, params)
        if job_id not in self.docs:
            raise self._missing()
        doc = self.docs[job_id]
        if (seq_no, primary_term) != (doc["_seq_no"], doc["_primary_term"]):
            raise self._version_conflict()
        source = doc["_source"]
        expires = parse_time(source.get("lease_expires_at"))
        applied = not (
            params.get("claim")
            and source.get("status") in ("in_progress", "canceling")
            and expires is not None
            and expires > self.clock()
        )
        owner = params.get("owner")
        taken_with = (params.get("doc") or {}).get("write_epoch")
        if owner is not None:
            if (source.get("worker_id"), source.get("write_epoch")) != (
                owner["worker_id"],
                owner["write_epoch"],
            ):
                applied = False
        elif taken_with is not None and taken_with <= (source.get("write_epoch") or 0):
            applied = False
        if applied:
            apply_write(source, params, self.clock())
            doc["_seq_no"] += 1
            self.writes.append(copy.deepcopy(params))
        return {
            "result": "updated" if applied else "noop",
            "_seq_no": doc["_seq_no"],
            "_primary_term": doc["_primary_term"],
            "last_seen": source.get("last_seen"),
            "lease_expires_at": source.get("lease_expires_at"),
        }

    async def perform_request(self, method, path, headers=None, body=None, params=None):
        """The streaming job endpoints of the Elasticsearch prototype."""
        self.requests.append((method, path, copy.deepcopy(body)))
        parts = path.strip("/").split("/")
        if path == "/_capabilities":
            return {"supported": self.api}
        if parts[-1] == "_streaming_job" and method == "PUT":
            job_id = streaming_job_id(parts[1])
            created = True
            try:
                await self.create("jobs", job_id, self.new_job(parts[1]))
            except ConflictError:
                created = False
            return {"created": created} | self._seq(job_id)
        if parts[-2:] == ["_streaming_job", "_restart"] and method == "POST":
            return self._api_restart(parts[1])
        if method == "GET" and parts[:2] == ["_connector", "_sync_job"]:
            return self._api_get(await self.get("jobs", parts[2]))
        if method == "PUT" and parts[-1] == "_checkpoint":
            return await self._api_checkpoint(parts[2], dict(body))
        raise NotImplementedError(path)

    def _seq(self, job_id):
        doc = self.docs[job_id]
        return {"_seq_no": doc["_seq_no"], "_primary_term": doc["_primary_term"]}

    def _conflict(self, message, error_type="status_exception"):
        return ConflictError(
            message,
            Mock(status=409),
            {"error": {"type": error_type, "reason": message}, "status": 409},
        )

    def _version_conflict(self):
        return self._conflict("version conflict", "version_conflict_engine_exception")

    def _bad_request(self, message):
        return ApiError(message, Mock(status=400), {})

    def _api_time(self, moment):
        return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")

    def _api_now(self):
        """Elasticsearch stores the times of a checkpoint in milliseconds."""
        now = self.clock()
        return now.replace(microsecond=now.microsecond // 1000 * 1000)

    def _api_get(self, doc):
        job = doc["_source"] | {
            "_seq_no": doc["_seq_no"],
            "_primary_term": doc["_primary_term"],
        }
        expires = parse_time(job.get("lease_expires_at"))
        if expires is not None and job.get("job_type") == "streaming":
            job["_lease_expired"] = expires <= self._api_now()
        return job

    def _api_restart(self, connector_id):
        job_id = streaming_job_id(connector_id)
        if job_id not in self.docs:
            raise self._missing()
        connector = self.connectors[connector_id]
        streaming = (connector.get("scheduling") or {}).get("streaming") or {}
        doc = self.docs[job_id]
        source = doc["_source"]
        source["connector"] = self.new_job(connector_id)["connector"]
        source["generation"] = (source.get("generation") or 0) + 1
        # A job whose streaming is off keeps its status, the flag alone says whether the stream runs.
        if (
            source.get("status") in ("error", "canceled")
            and streaming.get("enabled") is not False
        ):
            source["status"] = "pending"
            for name in ("error", "canceled_at", "completed_at", "release_at"):
                source.pop(name, None)
        doc["_seq_no"] += 1
        self.writes.append({"restart": True})
        return self._seq(job_id) | {"sync_job": {"status": source["status"]}}

    async def _api_checkpoint(self, job_id, body):
        if self.before_write is not None:
            await self.before_write(job_id, body)
        if job_id not in self.docs:
            raise self._missing()
        unknown = set(body) - API_CHECKPOINT_FIELDS
        for stream in (body.get("streams") or {}).values():
            unknown |= set(stream or {}) - API_STREAM_FIELDS
        if unknown or "worker_id" not in body or "write_epoch" not in body:
            msg = f"unknown or missing fields: {sorted(unknown)}"
            raise self._bad_request(msg)
        cleared = {name for name, value in body.items() if value is None}
        if cleared - API_CLEARABLE_FIELDS:
            msg = f"{sorted(cleared - API_CLEARABLE_FIELDS)} cannot be null"
            raise self._bad_request(msg)
        rejected = body.get("rejected_documents")
        if rejected is not None and len(rejected) > API_MAX_REJECTED_DOCUMENTS:
            msg = f"[rejected_documents] has [{len(rejected)}] entries, at most [{API_MAX_REJECTED_DOCUMENTS}] are accepted."
            raise self._bad_request(msg)
        entries = list(rejected or [])
        if body.get("event") is not None:
            entries.append(body["event"])
        for entry in entries:
            size = len(
                json.dumps(entry, separators=(",", ":"), ensure_ascii=False).encode()
            )
            if not isinstance(entry, dict) or size > API_MAX_ENTRY_BYTES:
                msg = f"an entry takes [{size}] bytes as JSON, at most [{API_MAX_ENTRY_BYTES}] are accepted."
                raise self._bad_request(msg)
        lease = None
        if "lease_duration" in body:
            match = re.fullmatch(r"(\d+)ms", str(body["lease_duration"]))
            if match is None or int(match[1]) > API_MAX_LEASE_MILLIS:
                msg = "[lease_duration] must be between 0 and 1d."
                raise self._bad_request(msg)
            lease = int(match[1])
        doc = self.docs[job_id]
        source = doc["_source"]
        now = self._api_now()
        if "if_seq_no" in body and (body["if_seq_no"], body["if_primary_term"]) != (
            doc["_seq_no"],
            doc["_primary_term"],
        ):
            raise self._version_conflict()
        stored_worker = source.get("worker_id")
        stored_epoch = source.get("write_epoch")
        same_worker = stored_worker is None or stored_worker == body["worker_id"]
        if stored_epoch is not None and (
            body["write_epoch"] < stored_epoch
            if same_worker
            else body["write_epoch"] <= stored_epoch
        ):
            msg = f"The lease is held by worker [{stored_worker}] with write epoch [{stored_epoch}]."
            raise self._conflict(msg)
        expires = parse_time(source.get("lease_expires_at"))
        if (
            not same_worker
            and expires is not None
            and expires > now
            and source.get("status") in ("in_progress", "canceling")
        ):
            msg = f"The lease is held by worker [{stored_worker}] until [{expires}]."
            raise self._conflict(msg)
        status = body.get("status")
        previous = source.get("status")
        if status not in (None, previous, *API_STREAMING_TRANSITIONS.get(previous, ())):
            msg = f"Invalid transition attempt from [{previous}] to [{status}]."
            raise self._bad_request(msg)
        if status is not None:
            if status != "error":
                source["error"] = None
            if status != previous:
                if previous in ("error", "canceled") and status == "pending":
                    source["generation"] = (source.get("generation") or 0) + 1
                    source["release_at"] = None
        event = body.get("event")
        for name in ("if_seq_no", "if_primary_term", "lease_duration", "event"):
            body.pop(name, None)
        streams = body.pop("streams", None)
        for name in cleared:
            # The endpoint removes the field, which reads like the null the bridge stores.
            source[name] = None
            del body[name]
        if "position" in cleared and "checkpointed_at" not in cleared:
            source["checkpointed_at"] = self._api_time(now)
        elif "position" in body and "checkpointed_at" not in body:
            source["checkpointed_at"] = self._api_time(now)
        source.update(copy.deepcopy(body))
        for name, changes in (streams or {}).items():
            if changes is None:
                source.setdefault("streams", {}).pop(name, None)
                continue
            stream = source.setdefault("streams", {}).setdefault(name, {})
            if changes.get("status") not in (None, "error"):
                stream.pop("error", None)
            for key, value in changes.items():
                if value is None:
                    stream.pop(key, None)
                else:
                    stream[key] = copy.deepcopy(value)
        if lease is not None:
            source["lease_expires_at"] = self._api_time(
                now + timedelta(milliseconds=lease)
            )
            source["lease_timeout"] = (
                lease // 1000 if lease % 1000 == 0 else lease / 1000
            )
        if event is not None:
            events = source.get("events")
            events = list(events) if isinstance(events, list) else []
            events.append(copy.deepcopy(event) | {"at": self._api_time(now)})
            source["events"] = events[-API_MAX_EVENTS:]
        source["last_seen"] = self._api_time(now)
        doc["_seq_no"] += 1
        self.writes.append({"doc": copy.deepcopy(body), "streams": streams})
        return (
            {"result": "updated"}
            | self._seq(job_id)
            | {
                key: source[key]
                for key in ("last_seen", "lease_expires_at")
                if source.get(key) is not None
            }
        )

    def new_job(self, connector_id):
        connector = Connector(
            Mock(), {"_id": connector_id, "_source": self.connectors[connector_id]}
        )
        now = self._api_time(self._api_now())
        return {
            "connector": connector_snapshot(connector),
            "job_type": "streaming",
            "status": "pending",
            "trigger_method": "on_demand",
            "generation": 1,
            "created_at": now,
            "last_seen": now,
            "metadata": {},
            "total_document_count": 0,
            "indexed_document_count": 0,
            "indexed_document_volume": 0,
            "deleted_document_count": 0,
            # The endpoint creates the job without these, which reads the same.
            "position": None,
            "streams": {},
            "events": [],
        }


class _NoRetries:
    async def execute_with_retry(self, func):
        return await func()


class FakeIndex:
    """One document of a connectors index. Partial updates merge objects and replace everything else, like Elasticsearch does.

    The index of a job also reaches the streaming job documents in `jobs`.
    """

    feature_use_connectors_api = False
    serverless = True
    index_name = "jobs"
    streaming_job = SyncJobIndex.streaming_job
    streaming_jobs = SyncJobIndex.streaming_jobs
    create_streaming_job = SyncJobIndex.create_streaming_job

    def __init__(self, source, jobs=None):
        self.source = source
        self.updates = []
        self.reports = []
        self.jobs = jobs
        self._retrier = _NoRetries()
        self.client = Mock(count=AsyncMock(return_value={"count": 0}))
        self.client.search = self._highest_version
        if jobs is not None:
            self.client.get = jobs.get
            self.client.mget = jobs.mget
            self.client.create = jobs.create
            self.client.indices.exists = AsyncMock(return_value=True)
            self.client.perform_request = jobs.perform_request
        self.streaming_sync_running = AsyncMock(return_value=False)

    async def _highest_version(self, **_):
        version = 0 if self.jobs is None else self.jobs.highest_version
        return {"hits": {"hits": [{"_version": version}] if version else []}}

    async def streaming_store(self):
        if not self.jobs.api:
            return BridgeStreamingJobStore(self)
        store = ApiStreamingJobStore(self)
        store.now = self.jobs.clock
        return store

    async def cluster_uuid(self):
        return CLUSTER_UUID

    async def fetch_response_by_id(self, doc_id):
        return {
            "_id": doc_id,
            "_source": copy.deepcopy(self.source),
            "_seq_no": 1,
            "_primary_term": 1,
        }

    async def update(self, doc_id, doc, if_seq_no=None, if_primary_term=None):
        self.updates.append(copy.deepcopy(doc))
        self._merge(self.source, copy.deepcopy(doc))

    async def update_by_script(
        self,
        doc_id,
        script,
        if_seq_no=None,
        if_primary_term=None,
        source_includes=None,
        retry_on_conflict=None,
    ):
        """Runs the scripts of `connectors.protocol.connectors` the way Elasticsearch does."""
        code, params, source = script["source"], script["params"], self.source
        if code == WRITE_SCRIPT:
            response = await self.jobs.write(doc_id, params, if_seq_no, if_primary_term)
            return response | {
                "get": {"_source": {k: response[k] for k in source_includes or ()}}
            }
        applied = True
        if code == _CLAIM_SCRIPT:
            source.update(copy.deepcopy(params["doc"]), last_seen="now")
        elif code == _REPORT_SCRIPT:
            applied = (
                source.get("worker_id") == params["worker_id"]
                and source.get("status") in params["statuses"]
            )
            if applied:
                source.update(copy.deepcopy(params["doc"]), last_seen="now")
                self.reports.append(copy.deepcopy(params["doc"]))
        elif code == _RESERVE_EPOCH_SCRIPT:
            highest = max(
                source.get("write_epoch_counter") or 0, source.get("write_epoch") or 0
            )
            counter = max(highest, params["floor"]) + params["step"]
            if params["step"]:
                counter += counter % 2
            source["write_epoch_counter"] = counter
        elif code == _REGISTER_EPOCH_SCRIPT:
            applied = (source.get("write_epoch") or 0) < params["epoch"]
            if applied:
                source["write_epoch"] = params["epoch"]
        elif code == _FENCED_CURSOR_SCRIPT:
            applied = source.get("write_epoch") == params["epoch"]
            if applied:
                self.updates.append({"sync_cursor": copy.deepcopy(params["cursor"])})
                source["sync_cursor"] = copy.deepcopy(params["cursor"])
        else:
            raise NotImplementedError(code)
        return {
            "result": "updated" if applied else "noop",
            "get": {"_source": {k: source.get(k) for k in source_includes or ()}},
        }

    def _merge(self, target, doc):
        for key, value in doc.items():
            if isinstance(value, dict) and isinstance(target.get(key), dict):
                self._merge(target[key], value)
            else:
                target[key] = value

    def cursor_writes(self):
        return [update for update in self.updates if "sync_cursor" in update]


def rows(*keys, **fields):
    return {key: {"title": f"row {key}"} | fields for key in keys}


def previously_synced(table, *keys):
    return {
        f"{table}-{key}": {
            "id": f"{table}-{key}",
            "title": "old",
            STREAM_FIELD: table,
            SNAPSHOT_FIELD: PREVIOUS_SNAPSHOT,
        }
        for key in keys
    }


@pytest.fixture(autouse=True)
def no_waiting():
    async def _yield(*_):
        await real_sleep(0)

    with patch.object(asyncio, "sleep", _yield):
        yield


@pytest.fixture
def source(monkeypatch):
    for attribute, value in (("tables", {}), ("changes", []), ("unreadable", ())):
        monkeypatch.setattr(FakeCheckpointingSource, attribute, value)
    return FakeCheckpointingSource


@pytest.fixture
def es():
    fake = FakeElasticsearch()
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch("connectors.sync_job_runner.ESManagementClient", return_value=fake),
    ):
        yield fake


@pytest.fixture
def connector_index():
    return FakeIndex(
        {
            "index_name": INDEX,
            "service_type": "fake_checkpointing",
            "status": "connected",
            "last_sync_status": "completed",
            "features": {"incremental_sync": {"enabled": True}},
            "sync_cursor": None,
        }
    )


def connector_settings(connector_index, configuration, filtering):
    """A job is created with a copy of these settings of its connector."""
    connector_index.source.update(
        configuration=configuration,
        pipeline={"name": "pipeline"},
        filtering=[{"domain": "DEFAULT", "active": filtering}] if filtering else [],
    )


def jobs_of(connector_index):
    """The streaming job documents that belong to the Elasticsearch of a connector index."""
    if getattr(connector_index, "jobs", None) is None:
        connector_index.jobs = FakeJobsServer()
        connector_index.jobs.connectors["1"] = connector_index.source
    return connector_index.jobs


def streaming_job(connector_index):
    """The streaming job document of the connector, `None` if it has none."""
    doc = jobs_of(connector_index).docs.get(streaming_job_id("1"))
    return None if doc is None else doc["_source"]


def job_document(connector_index, job_type, connector):
    """The index and the job of a new sync, or of the one streaming job the connector has.

    `connector` is the copy of the connector's settings a new job is created with.
    """
    jobs = jobs_of(connector_index)
    if job_type == JobType.STREAMING:
        job_id = streaming_job_id("1")
        if job_id not in jobs.docs:
            jobs.put(job_id, jobs.new_job("1"))
        job_index = FakeIndex(jobs.docs[job_id]["_source"], jobs)
        return job_index, StreamingJob(job_index, jobs._raw(job_id))
    job_index = FakeIndex(
        {"job_type": job_type.value, "status": "pending", "connector": connector},
        jobs,
    )
    return job_index, SyncJob(job_index, {"_id": "job", "_source": job_index.source})


def take_snapshots(connector_index, source_klass):
    """Does what the next claim of the streaming job does with the snapshots of the last full sync, and returns the job document."""
    jobs = jobs_of(connector_index)
    job_id = streaming_job_id("1")
    if job_id not in jobs.docs:
        jobs.put(job_id, jobs.new_job("1"))
    doc = jobs.docs[job_id]
    refresh = plan_refresh(
        StreamingJob(FakeIndex(doc["_source"], jobs), jobs._raw(job_id)),
        Connector(connector_index, {"_id": "1", "_source": connector_index.source}),
        source_klass,
    )
    apply_write(
        doc["_source"],
        {"doc": refresh.doc, "streams": refresh.streams},
        jobs.clock(),
    )
    doc["_seq_no"] += 1
    return doc["_source"]


def streamed_states(connector_index):
    """The state every stream is continued from by the next claim of the streaming job, and the position of the job.

    A stream whose snapshot the job has not taken yet starts where the last full sync read it.
    """
    checkpoint = checkpoint_state_with_id(connector_index) or {}
    snapshot_id = checkpoint.get(COMPLETED)
    states = {
        stream["stream"]: stream["state"]
        for stream in checkpoint.get("streams") or []
        if stream["complete"] and isinstance(stream["state"], dict)
    }
    job = streaming_job(connector_index) or {}
    streams = job.get("streams") or {}
    seen = snapshot_id in {
        (entry.get("start_position") or {}).get("snapshot")
        for entry in streams.values()
    }
    result = {} if seen else dict(states)
    for name, entry in streams.items():
        start = entry.get("start_position") or {}
        if start.get("snapshot") == snapshot_id or name not in states:
            result[name] = start.get("state") if entry["snapshot"] == "done" else None
    return result, (job.get("position") if seen else None)


def checkpoint_state_with_id(connector_index):
    return (connector_index.source["sync_cursor"] or {}).get(CHECKPOINT_KEY)


def create_job(
    connector_index,
    job_type=JobType.FULL,
    source_klass=FakeCheckpointingSource,
    filtering=None,
    index_name=INDEX,
    **bulk_options,
):
    connector = Connector(
        connector_index, {"_id": "1", "_source": connector_index.source}
    )
    job_index, sync_job = job_document(
        connector_index,
        job_type,
        {
            "id": "1",
            "index_name": index_name,
            "service_type": source_klass.service_type,
            "configuration": {},
            "filtering": filtering or {},
            "pipeline": {"name": "pipeline"},
        },
    )
    runner = SyncJobRunner(
        source_klass=source_klass,
        sync_job=sync_job,
        connector=connector,
        es_config={
            "host": "http://nowhere.com:9200",
            "bulk": BULK_OPTIONS | bulk_options,
        },
        service_config={},
    )
    return runner, job_index


async def run_job(connector_index, **kwargs):
    runner, job_index = create_job(connector_index, **kwargs)
    await runner.execute()
    return runner, job_index


async def crash(task, connector_index, es):
    """Stops a job like a dying process does, nothing is written from here on."""
    persisted = copy.deepcopy(connector_index.source)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    es.fail_held()
    await settle()
    connector_index.source.clear()
    connector_index.source.update(persisted | {"last_sync_status": "error"})


def checkpoint_state(connector_index):
    """The checkpoints of the connector, without the id of the last completed full sync."""
    state = (connector_index.source["sync_cursor"] or {}).get(CHECKPOINT_KEY)
    if state is None:
        return None
    return {key: value for key, value in state.items() if key != COMPLETED}


def snapshot_streams(connector_index):
    snapshot = (checkpoint_state(connector_index) or {}).get("snapshot") or {}
    return {stream["stream"]: stream for stream in snapshot.get("streams", [])}


def streams(connector_index):
    return {
        stream["stream"]: stream
        for stream in checkpoint_state(connector_index)["streams"]
    }


def destination(es, index_name=INDEX):
    return f"{index_name}/{es.indices[es.aliases.get(index_name, index_name)]}"


def ids(table, *keys):
    return {f"{table}-{key}" for key in keys}


async def test_checkpoint_is_not_saved_past_an_unresolved_bulk_request(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2, 3, 4, 5, 6)}
    es.hold("t-3")

    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())

    # The third bulk request finished while the second one is still held.
    await until(lambda: "t-6" in es.docs and "t" in snapshot_streams(connector_index))
    await settle()
    assert snapshot_streams(connector_index)["t"]["state"] == {"key": 2}
    assert set(es.docs) == ids("t", 1, 2, 5, 6)

    await crash(job, connector_index, es)
    assert snapshot_streams(connector_index)["t"]["state"] == {"key": 2}

    es.bulk_requests.clear()
    _, job_index = await run_job(connector_index)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == ids("t", 1, 2, 3, 4, 5, 6)
    assert es.written_ids() == ["t-3", "t-4", "t-5", "t-6"]
    assert checkpoint_state(connector_index) == {
        "destination": destination(es),
        "streams": [{"stream": "t", "state": {"key": 6}, "complete": True}],
        "snapshot": None,
    }


@pytest.mark.parametrize("status", [409, 413, 507])
async def test_full_sync_fails_on_an_item_error_that_is_no_400(
    es, connector_index, source, status
):
    source.tables = {"t": rows(1, 2, 3)}
    es.seed(previously_synced("t", 9))
    es.rejected = {"t-2"}
    es.rejected_status = status

    runner, job_index = await run_job(connector_index, max_retries=2)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert f"status {status}" in job_index.source["error"]
    assert job_index.source["rejected_document_count"] == 0
    assert es.written_ids().count("t-2") == 3
    assert "t-9" in es.docs


async def test_rejected_update_keeps_the_previous_copy(es, connector_index, source):
    source.tables = {"t": rows(1, 2, 3)}
    es.seed(previously_synced("t", 2, 9))
    es.rejected = {"t-2"}

    runner, job_index = await run_job(connector_index)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == ids("t", 1, 2, 3)
    assert es.docs["t-2"]["title"] == "old"
    assert es.docs["t-2"][SNAPSHOT_FIELD] == PREVIOUS_SNAPSHOT

    stats = runner.sync_orchestrator.ingestion_stats()
    assert stats[f"{BULK_RESPONSES}.{RESULT_ERROR}"] == 1
    assert job_index.source["indexed_document_count"] == 2
    assert job_index.source["deleted_document_count"] == 1
    assert runner.sync_orchestrator.error_monitor.total_error_count == 1

    # The cursor moved past the rejected document.
    assert streams(connector_index)["t"] == {
        "stream": "t",
        "state": {"key": 3},
        "complete": True,
    }


async def test_rejected_update_keeps_the_previous_copy_after_a_resume(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2, 3, 4)}
    es.seed(previously_synced("t", 2, 9))
    es.rejected = {"t-2"}
    es.hold("t-3")

    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: "t" in snapshot_streams(connector_index))
    await crash(job, connector_index, es)

    snapshot = checkpoint_state(connector_index)["snapshot"]
    assert snapshot["streams"][0]["state"] == {"key": 2}
    assert snapshot["unwritten_ids"] == ["t-2"]

    await run_job(connector_index)

    assert set(es.docs) == ids("t", 1, 2, 3, 4)
    assert es.docs["t-2"]["title"] == "old"


async def test_resumed_snapshot_only_deletes_what_complete_streams_did_not_see(
    es, connector_index, source
):
    source.tables = {"a": rows(1, 2, 3, 4), "b": rows(1, 2, 3, 4)}
    es.seed(
        previously_synced("a", 1, 2, 3, 4, 99) | previously_synced("b", 1, 2, 3, 4, 99)
    )
    es.hold("a-3")

    runner, job_index = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: "a" in snapshot_streams(connector_index))
    job_index.source["status"] = JobStatus.CANCELING.value
    await job
    es.fail_held()
    await settle()

    assert job_index.source["status"] == JobStatus.CANCELED.value
    assert snapshot_streams(connector_index) == {
        "a": {"stream": "a", "state": {"key": 2}, "complete": False}
    }
    snapshot_id = es.docs["a-1"][SNAPSHOT_FIELD]
    assert snapshot_id != PREVIOUS_SNAPSHOT

    # The resumed job cannot read all of `b`.
    source.unreadable = ("b",)
    es.bulk_requests.clear()
    _, job_index = await run_job(connector_index)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert not {"a-1", "a-2"} & set(es.written_ids())
    assert set(es.docs) == ids("a", 1, 2, 3, 4) | ids("b", 1, 2, 3, 4, 99)
    assert {
        doc[SNAPSHOT_FIELD]
        for doc_id, doc in es.docs.items()
        if doc_id in ids("a", 1, 2, 3, 4)
    } == {snapshot_id}
    assert checkpoint_state(connector_index) == {
        "destination": destination(es),
        "streams": [
            {"stream": "a", "state": {"key": 4}, "complete": True},
            {"stream": "b", "state": {"key": 2}, "complete": False},
        ],
        "snapshot": None,
    }

    source.unreadable = ()
    await run_job(connector_index)

    assert set(es.docs) == ids("a", 1, 2, 3, 4) | ids("b", 1, 2, 3, 4)


@pytest.mark.parametrize("chunk_size", [2, 100], ids=["two requests", "one request"])
@pytest.mark.parametrize("second_operation", [OP_INDEX, OP_UPDATE, OP_DELETE])
async def test_operations_on_one_id_are_applied_in_emission_order(
    es, connector_index, source, second_operation, chunk_size
):
    source.tables = {"t": {}}
    source.changes = [
        ("t", 1, OP_INDEX, {"version": 1}),
        ("t", 1, second_operation, {"version": 2}),
        ("t", 2, OP_INDEX, {"version": 1}),
    ]
    es.transient_failures = {"t-1": 1}

    _, job_index = await run_job(
        connector_index, job_type=JobType.INCREMENTAL, chunk_size=chunk_size
    )

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert es.transient_failures == {"t-1": 0}
    if second_operation == OP_DELETE:
        assert "t-1" not in es.docs
    else:
        assert es.docs["t-1"]["version"] == 2
    assert streams(connector_index)["t"]["state"] == {"offset": 3}


class FakeSourceWithoutCheckpoints(BaseDataSource):
    name = "Fake without checkpoints"
    service_type = "fake"

    def __init__(self, configuration):
        super().__init__(configuration)
        self._sync_cursor = {"some": "cursor"}

    @classmethod
    def get_default_configuration(cls):
        return {}

    async def ping(self):
        pass

    async def get_docs(self, filtering=None):
        yield {"_id": "1"}, None


async def test_source_without_checkpoints_syncs_as_before(es, connector_index):
    es.seed({"gone": {"id": "gone"}})

    _, job_index = await run_job(
        connector_index, source_klass=FakeSourceWithoutCheckpoints
    )

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == {"1"}
    assert SNAPSHOT_FIELD not in es.docs["1"]
    assert [write["sync_cursor"] for write in connector_index.cursor_writes()] == [
        {"some": "cursor"}
    ]


async def test_incremental_sync_keeps_an_unfinished_snapshot_intact(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2, 3, 4)}
    es.hold("t-3")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: "t" in snapshot_streams(connector_index))
    await crash(job, connector_index, es)
    snapshot = copy.deepcopy(checkpoint_state(connector_index)["snapshot"])

    source.changes = [("t", 1, OP_INDEX, {"title": "changed"})]
    await run_job(connector_index, job_type=JobType.INCREMENTAL)

    # The new copy is stamped, otherwise the resumed snapshot would delete it.
    assert es.docs["t-1"] == es.docs["t-1"] | {
        "title": "changed",
        SNAPSHOT_FIELD: snapshot["id"],
    }
    assert checkpoint_state(connector_index) == {
        "destination": destination(es),
        "streams": [{"stream": "t", "state": {"offset": 1}, "complete": False}],
        "snapshot": snapshot,
    }

    await run_job(connector_index)

    assert set(es.docs) == ids("t", 1, 2, 3, 4)
    assert es.docs["t-1"]["title"] == "changed"


@pytest.mark.parametrize(
    "resumed_job",
    [{"filtering": {"rules": [{"id": "new"}]}}, {"checkpoint": {"resume": False}}],
    ids=["changed sync rules", "resume disabled"],
)
async def test_full_sync_starts_over(es, connector_index, source, resumed_job):
    source.tables = {"t": rows(1, 2, 3, 4)}
    es.seed(previously_synced("t", 9))
    es.hold("t-3")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: "t" in snapshot_streams(connector_index))
    await crash(job, connector_index, es)
    interrupted_snapshot = es.docs["t-1"][SNAPSHOT_FIELD]

    es.bulk_requests.clear()
    await run_job(connector_index, **resumed_job)

    assert es.written_ids() == ["t-1", "t-2", "t-3", "t-4", "t-9"]
    assert set(es.docs) == ids("t", 1, 2, 3, 4)
    assert interrupted_snapshot not in {doc[SNAPSHOT_FIELD] for doc in es.docs.values()}


class SourceThatCanNotContinue(FakeCheckpointingSource):
    async def get_docs(self, filtering=None):
        if self.checkpoint("t") is not None:
            msg = "the position of the first attempt is gone"
            raise SnapshotRestartRequired(msg)
        async for item in super().get_docs(filtering):
            yield item


async def test_full_sync_starts_over_after_its_source_could_not_continue(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2, 3, 4)}
    es.seed(previously_synced("t", 9))
    es.hold("t-3")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: "t" in snapshot_streams(connector_index))
    await crash(job, connector_index, es)
    interrupted_snapshot = es.docs["t-1"][SNAPSHOT_FIELD]

    _, job_index = await run_job(connector_index, source_klass=SourceThatCanNotContinue)

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "the position of the first attempt is gone" in job_index.source["error"]
    assert checkpoint_state(connector_index)["snapshot"] is None
    assert "t-9" in es.docs

    # A row the interrupted sync wrote is deleted before the next one starts.
    del source.tables["t"][1]
    await run_job(connector_index, source_klass=SourceThatCanNotContinue)

    assert set(es.docs) == ids("t", 2, 3, 4)
    assert interrupted_snapshot not in {doc[SNAPSHOT_FIELD] for doc in es.docs.values()}


async def test_nothing_is_deleted_when_the_pipeline_removes_the_snapshot_field(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2)}
    es.seed(previously_synced("t", 9))
    es.removed_fields = (SNAPSHOT_FIELD,)

    _, job_index = await run_job(connector_index)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == ids("t", 1, 2, 9)


async def test_nothing_is_deleted_without_a_complete_stream(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2, 3, 4)}
    source.unreadable = ("t",)
    es.seed(previously_synced("t", 9))

    _, job_index = await run_job(connector_index)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == ids("t", 1, 2, 9)
    assert job_index.source["deleted_document_count"] == 0


async def test_full_sync_that_reads_no_stream_deletes_nothing(
    es, connector_index, source, caplog
):
    source.tables = {}
    es.seed(previously_synced("t", 1, 2))

    with caplog.at_level("INFO"):
        _, job_index = await run_job(connector_index)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == ids("t", 1, 2)
    assert job_index.source["deleted_document_count"] == 0
    assert "Not deleting documents: the sync read no stream" in caplog.text


async def test_document_whose_marker_the_pipeline_removed_is_kept(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2)}
    es.seed(previously_synced("t", 9))
    es.unmarked_ids = {"t-2"}

    await run_job(connector_index)

    assert set(es.docs) == ids("t", 1, 2)


async def test_documents_without_a_marker_are_kept_and_counted(
    es, connector_index, source, caplog
):
    source.tables = {"t": rows(1)}
    es.seed(
        previously_synced("t", 9)
        | {
            "t-7": {"id": "t-7", STREAM_FIELD: "t"},
            "t-8": {"id": "t-8", STREAM_FIELD: "t"},
        }
    )

    with caplog.at_level("WARNING"):
        await run_job(connector_index)

    assert set(es.docs) == ids("t", 1, 7, 8)
    assert caplog.text.count(f"2 documents have no '{SNAPSHOT_FIELD}' field") == 1


async def test_full_sync_deletes_what_an_incremental_sync_wrote(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2)}
    await run_job(connector_index)
    source.changes = [("t", 3, OP_INDEX, {"title": "new"})]
    await run_job(connector_index, job_type=JobType.INCREMENTAL)
    assert es.docs["t-3"][SNAPSHOT_FIELD] == NO_SNAPSHOT

    await run_job(connector_index)

    assert set(es.docs) == ids("t", 1, 2)


async def test_emptied_source_deletes_everything(es, connector_index, source):
    source.tables = {"t": {}}
    es.seed(previously_synced("t", 1, 2))

    await run_job(connector_index)

    assert es.docs == {}


@pytest.mark.parametrize(
    "checkpoint_options, saved_during_job",
    [
        ({"interval": 3600, "max_docs": 1000}, False),
        ({"interval": 3600, "max_docs": 2}, True),
        ({"interval": 0, "max_docs": 1000}, True),
    ],
)
async def test_checkpoints_are_saved_when_due(
    es, connector_index, source, checkpoint_options, saved_during_job
):
    source.tables = {"t": rows(1, 2, 3, 4)}
    es.hold("t-3")

    runner, _ = create_job(connector_index, checkpoint=checkpoint_options)
    job = asyncio.create_task(runner.execute())
    await until(lambda: runner.checkpoints and runner.checkpoints.version == 1)
    await settle()

    assert bool(connector_index.cursor_writes()) == saved_during_job

    es._held.pop("t-3").set_result(None)
    await job
    assert streams(connector_index)["t"]["complete"] is True


async def test_failed_save_is_retried(es, connector_index, source):
    source.tables = {"t": rows(1, 2, 3, 4)}
    es.hold("t-3")
    runner, _ = create_job(connector_index)
    update = runner.connector.update_sync_cursor
    runner.connector.update_sync_cursor = AsyncMock(
        side_effect=[ProtocolError("unavailable"), ProtocolError("unavailable")]
    )

    job = asyncio.create_task(runner.execute())
    await until(lambda: runner.connector.update_sync_cursor.await_count == 2)
    runner.connector.update_sync_cursor = update
    await until(lambda: "t" in snapshot_streams(connector_index))

    es._held.pop("t-3").set_result(None)
    await job


async def test_skipped_sync_keeps_the_checkpoints(es, connector_index, source):
    source.tables = {"t": rows(1, 2)}
    await run_job(connector_index)
    saved = copy.deepcopy(checkpoint_state(connector_index))

    with patch.object(source, "changed", AsyncMock(return_value=False)):
        await run_job(connector_index)

    assert checkpoint_state(connector_index) == saved


def test_incremental_sync_starts_from_the_last_sync():
    cursor = {
        "own": "value",
        CHECKPOINT_KEY: {
            "destination": DESTINATION,
            "streams": [{"stream": "t", "state": 1, "complete": True}],
            "snapshot": None,
        },
    }
    checkpoints = SyncCheckpoints(
        cursor, JobType.INCREMENTAL, "fingerprint", DESTINATION
    )

    assert checkpoints.streams == {"t": Checkpoint("t", 1, True)}
    assert checkpoints.snapshot_id is None
    assert not checkpoints.is_snapshot

    checkpoints.acknowledge(Checkpoint("t", 2), operations=5)
    checkpoints.unwritten("ignored")

    assert checkpoints.unwritten_ids == set()
    assert checkpoints.cursor() == {
        "own": "value",
        CHECKPOINT_KEY: {
            "destination": DESTINATION,
            "streams": [{"stream": "t", "state": 2, "complete": False}],
            "snapshot": None,
        },
    }
    assert checkpoints.final_cursor(None) == {
        CHECKPOINT_KEY: checkpoints.cursor()[CHECKPOINT_KEY]
    }


def test_sweep_query_covers_complete_streams():
    checkpoints = SyncCheckpoints(None, JobType.FULL, "fingerprint", DESTINATION)
    stale = {"term": {SNAPSHOT_FIELD: checkpoints.snapshot_id}}
    marked = {"exists": {"field": SNAPSHOT_FIELD}}

    assert checkpoints.sweep_query() is None

    checkpoints.acknowledge(Checkpoint("a", 1), operations=1)
    assert checkpoints.sweep_query() is None

    checkpoints.acknowledge(Checkpoint("b", 1, complete=True), operations=2)
    assert checkpoints.sweep_query() == {
        "bool": {
            "filter": [marked, {"terms": {STREAM_FIELD: ["b"]}}],
            "must_not": [stale],
        }
    }

    checkpoints.acknowledge(Checkpoint("a", 2, complete=True), operations=3)
    assert checkpoints.sweep_query() == {
        "bool": {"filter": [marked], "must_not": [stale]}
    }


def test_nothing_is_swept_when_too_many_writes_failed():
    checkpoints = SyncCheckpoints(None, JobType.FULL, "fingerprint", DESTINATION)
    checkpoints.acknowledge(Checkpoint("t", 1, complete=True), operations=3)

    with patch("connectors.checkpoints.MAX_UNWRITTEN_IDS", 2):
        for doc_id in ("1", "2", "2"):
            checkpoints.unwritten(doc_id)
        assert checkpoints.sweep_query() is not None

        checkpoints.unwritten("3")

    assert checkpoints.unwritten_ids == {"1", "2"}
    assert checkpoints.sweep_query() is None
    assert checkpoints.cursor()[CHECKPOINT_KEY]["snapshot"]["sweepable"] is False

    resumed = SyncCheckpoints(
        checkpoints.cursor(), JobType.FULL, "fingerprint", DESTINATION
    )
    assert resumed.resumed
    assert resumed.sweep_query() is None


async def test_sink_records_dropped_and_noop_documents_as_unwritten():
    checkpoints = SyncCheckpoints(None, JobType.FULL, "fingerprint", DESTINATION)
    client = Mock()
    client.bulk_insert = AsyncMock(
        return_value={
            "items": [{"index": {"_id": "noop", "status": 200, "result": "noop"}}]
        }
    )
    queue = Mock()
    queue.get = AsyncMock(
        side_effect=[
            (
                1,
                {
                    "_op_type": OP_INDEX,
                    "_index": INDEX,
                    "_id": "big",
                    "doc": {"body": "x" * 2_000_000},
                },
            ),
            (1, {"_op_type": OP_INDEX, "_index": INDEX, "_id": "noop", "doc": {}}),
            (0, END_DOCS),
        ]
    )
    sink = Sink(
        client=client,
        queue=queue,
        chunk_size=100,
        pipeline={"name": "pipeline"},
        chunk_mem_size=100,
        max_concurrency=1,
        max_retries=0,
        retry_interval=0,
        error_monitor=Mock(),
        max_text_document_size=1,
        checkpoints=checkpoints,
    )

    await sink.run()

    assert sink.counters.get(DOCS_DROPPED_TOO_LARGE) == 1
    assert checkpoints.unwritten_ids == {"big", "noop"}
    assert not checkpoints.expects_snapshot_documents()


async def test_extractor_records_failed_downloads_as_unwritten():
    checkpoints = SyncCheckpoints(None, JobType.FULL, "fingerprint", DESTINATION)
    extractor = Extractor(None, Mock(), INDEX, checkpoints=checkpoints)

    await extractor._deferred_index(
        AsyncMock(side_effect=Exception("download failed")),
        "1",
        {"_timestamp": "now"},
        OP_INDEX,
    )

    assert checkpoints.unwritten_ids == {"1"}


async def test_checkpoint_is_queued_after_pending_downloads():
    checkpoints = SyncCheckpoints(None, JobType.INCREMENTAL, "fingerprint", DESTINATION)
    queued = []
    queue = Mock()
    queue.put = AsyncMock(side_effect=queued.append)
    extractor = Extractor(None, queue, INDEX, checkpoints=checkpoints)

    async def download(doit=True, timestamp=None):
        await settle()
        return {"body": "downloaded"}

    async def docs():
        yield {"_id": "1"}, download, OP_INDEX
        yield Checkpoint("t", 1)

    await extractor.run(docs(), JobType.INCREMENTAL)

    assert [
        item if isinstance(item, (str, Checkpoint)) else item["_id"] for item in queued
    ] == [
        "1",
        Checkpoint("t", 1),
        END_DOCS,
    ]


async def test_full_sync_is_told_the_streams_of_the_last_sync(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2)}
    runner, _ = await run_job(connector_index)
    assert runner.data_provider.synced_streams() == {}

    runner, _ = await run_job(connector_index)

    assert runner.data_provider.checkpoint("t") is None
    assert runner.data_provider.synced_streams() == {
        "t": Checkpoint("t", {"key": 2}, complete=True)
    }


EXCLUDE_SECRETS = {
    "rules": [
        {
            "id": "1",
            "policy": "exclude",
            "field": "title",
            "rule": "equals",
            "value": "secret",
            "order": 0,
        },
        {
            "id": "DEFAULT",
            "policy": "include",
            "field": "_",
            "rule": "regex",
            "value": ".*",
            "order": 1,
        },
    ],
    "advanced_snippet": {"value": {}},
    "validation": {"state": "valid", "errors": []},
}


async def test_incremental_sync_deletes_a_document_that_stopped_matching_the_basic_rules(
    es, connector_index, source
):
    connector_index.source["features"]["sync_rules"] = {"basic": {"enabled": True}}
    source.tables = {"t": rows(1, 2)}
    await run_job(connector_index, filtering=EXCLUDE_SECRETS)
    assert set(es.docs) == ids("t", 1, 2)

    # Document 3 never matched the rules, so there is nothing to delete for it.
    source.changes = [
        ("t", 1, OP_INDEX, {"title": "secret"}),
        ("t", 3, OP_INDEX, {"title": "secret"}),
    ]
    runner, job_index = await run_job(
        connector_index, job_type=JobType.INCREMENTAL, filtering=EXCLUDE_SECRETS
    )

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == ids("t", 2)
    assert job_index.source["deleted_document_count"] == 1
    assert runner.sync_orchestrator.error_monitor.total_error_count == 0
    assert streams(connector_index)["t"]["state"] == {"offset": 2}


async def test_full_sync_does_not_delete_filtered_documents_one_by_one(
    es, connector_index, source
):
    connector_index.source["features"]["sync_rules"] = {"basic": {"enabled": True}}
    source.tables = {"t": rows(1, 2)}
    await run_job(connector_index, filtering=EXCLUDE_SECRETS)

    source.tables = {"t": rows(1) | rows(2, title="secret")}
    es.bulk_requests.clear()
    await run_job(connector_index, filtering=EXCLUDE_SECRETS)

    assert set(es.docs) == ids("t", 1)
    assert es.bulk_requests == [[(OP_INDEX, "t-1")], [(OP_DELETE, "t-2")]]


class SourceThatReadsChangesNextToItsSnapshot(FakeCheckpointingSource):
    """A full sync that yields `changes` after the rows it read, like a source that follows a change stream while it reads."""

    async def get_docs(self, filtering=None):
        async for item in super().get_docs(filtering):
            if isinstance(item, Checkpoint) and item.complete:
                for table, key, operation, row in self.changes:
                    yield self._doc(table, key, row), None, operation
            yield item


async def test_full_sync_applies_the_changes_its_source_read_next_to_the_snapshot(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2, 3)}
    source.changes = [
        ("t", 1, OP_INDEX, {"title": "changed"}),
        ("t", 2, OP_DELETE, {}),
        ("t", 7, OP_INDEX, {"title": "new"}),
        ("t", 7, OP_DELETE, {}),
        ("t", 8, OP_INDEX, {"title": "new"}),
    ]
    es.seed(previously_synced("t", 9))

    runner, job_index = await run_job(
        connector_index, source_klass=SourceThatReadsChangesNextToItsSnapshot
    )

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == ids("t", 1, 3, 8)
    assert es.docs["t-1"]["title"] == "changed"
    # A document that a change wrote is part of the snapshot, the sweep keeps it.
    assert es.docs["t-8"][SNAPSHOT_FIELD] == es.docs["t-3"][SNAPSHOT_FIELD]
    assert runner.sync_orchestrator.error_monitor.total_error_count == 0


async def test_full_sync_deletes_a_document_that_a_change_made_stop_matching_the_basic_rules(
    es, connector_index, source
):
    connector_index.source["features"]["sync_rules"] = {"basic": {"enabled": True}}
    source.tables = {"t": rows(1, 2)}
    # Document 1 was written by this snapshot before the change, the sweep would keep it.
    source.changes = [
        ("t", 1, OP_INDEX, {"title": "secret"}),
        ("t", 2, OP_DELETE, {}),
    ]

    await run_job(
        connector_index,
        source_klass=SourceThatReadsChangesNextToItsSnapshot,
        filtering=EXCLUDE_SECRETS,
    )

    assert set(es.docs) == set()


async def test_full_sync_fails_when_its_last_bulk_request_fails(
    es, connector_index, source
):
    """The sweep waits for every write to settle, which a failed request never does."""
    source.tables = {"t": rows(*range(1, 16))}
    es.seed(previously_synced("t", 99))
    es.rejected = ids("t", *range(1, 16))

    _, job_index = await asyncio.wait_for(
        run_job(connector_index, error_monitor={"max_total_errors": 5}), timeout=10
    )

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "Elasticsearch rejected" in job_index.source["error"]
    assert set(es.docs) == ids("t", 99)


async def test_full_sync_starts_over_when_the_source_cannot_continue(
    es, connector_index, source, monkeypatch
):
    source.tables = {"t": rows(1, 2, 3, 4)}
    es.seed(previously_synced("t", 9))
    es.hold("t-3")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: "t" in snapshot_streams(connector_index))
    await crash(job, connector_index, es)
    interrupted_snapshot = es.docs["t-1"][SNAPSHOT_FIELD]
    given = []

    async def _cannot(self):
        given.append(dict(self._checkpoints))
        return False

    monkeypatch.setattr(source, "can_continue_full_sync", _cannot)
    es.bulk_requests.clear()
    await run_job(connector_index)

    assert list(given[0]) == ["t"]
    assert es.written_ids() == ["t-1", "t-2", "t-3", "t-4", "t-9"]
    assert set(es.docs) == ids("t", 1, 2, 3, 4)
    assert interrupted_snapshot not in {doc[SNAPSHOT_FIELD] for doc in es.docs.values()}


async def test_snapshot_ends_before_its_job_is_marked_as_completed(
    es, connector_index, source, monkeypatch
):
    source.tables = {"t": rows(1, 2)}
    seen = []
    done = SyncJob.done

    async def _done(self, *args, **kwargs):
        seen.append(checkpoint_state(connector_index))
        await done(self, *args, **kwargs)

    monkeypatch.setattr(SyncJob, "done", _done)
    await run_job(connector_index)

    assert seen == [
        {
            "destination": destination(es),
            "streams": [{"stream": "t", "state": {"key": 2}, "complete": True}],
            "snapshot": None,
        }
    ]


def _another_index(es):
    es.replace_index(OTHER_INDEX)
    return OTHER_INDEX


def _recreated_index(es):
    es.replace_index(INDEX)
    return INDEX


def _alias(es):
    es.indices = {"backing-1": uuid.uuid4().hex}
    es.aliases = {INDEX: "backing-1"}


def _repointed_alias(es):
    es.replace_index("backing-2")
    es.aliases = {INDEX: "backing-2"}
    return INDEX


def _no_index(es):
    es.indices = {}


DESTINATION_CHANGES = pytest.mark.parametrize(
    "prepare, change",
    [
        (None, _another_index),
        (None, _recreated_index),
        (_alias, _repointed_alias),
        (_no_index, _recreated_index),
    ],
    ids=[
        "another index",
        "recreated index",
        "repointed alias",
        "recreated index that the interrupted sync created",
    ],
)


async def interrupt_full_sync(es, connector_index, source):
    """Leaves a snapshot in which `a` is complete and `b` is half read."""
    source.tables = {"a": rows(1, 2), "b": rows(1, 2, 3, 4)}
    es.hold("b-3")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: "b" in snapshot_streams(connector_index))
    await crash(job, connector_index, es)

    assert snapshot_streams(connector_index) == {
        "a": {"stream": "a", "state": {"key": 2}, "complete": True},
        "b": {"stream": "b", "state": {"key": 2}, "complete": False},
    }
    es.bulk_requests.clear()


@DESTINATION_CHANGES
async def test_full_sync_reads_everything_into_a_changed_index(
    es, connector_index, source, prepare, change
):
    if prepare:
        prepare(es)
    await interrupt_full_sync(es, connector_index, source)

    index_name = change(es)
    runner, job_index = await run_job(connector_index, index_name=index_name)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert not runner.checkpoints.resumed
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2, 3, 4)
    assert checkpoint_state(connector_index) == {
        "destination": destination(es, index_name),
        "streams": [
            {"stream": "a", "state": {"key": 2}, "complete": True},
            {"stream": "b", "state": {"key": 4}, "complete": True},
        ],
        "snapshot": None,
    }


@pytest.mark.parametrize(
    "prepare", [None, _alias, _no_index], ids=["index", "alias", "created by the sync"]
)
async def test_full_sync_resumes_on_an_unchanged_index(
    es, connector_index, source, prepare
):
    if prepare:
        prepare(es)
    await interrupt_full_sync(es, connector_index, source)

    runner, job_index = await run_job(connector_index)

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert runner.checkpoints.resumed
    assert es.written_ids() == ["b-3", "b-4"]
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2, 3, 4)


async def test_full_sync_does_not_resume_on_an_index_it_cannot_identify(
    es, connector_index, source
):
    es.get_index_uuids = AsyncMock(return_value=None)
    await interrupt_full_sync(es, connector_index, source)

    runner, _ = await run_job(connector_index)

    assert not runner.checkpoints.resumed
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2, 3, 4)


@DESTINATION_CHANGES
async def test_incremental_sync_reads_everything_into_a_changed_index(
    es, connector_index, source, prepare, change
):
    if prepare:
        prepare(es)
    source.tables = {"t": rows(1, 2)}
    source.changes = [("t", 3, OP_INDEX, {}), ("t", 4, OP_INDEX, {})]
    await run_job(connector_index)
    await run_job(connector_index, job_type=JobType.INCREMENTAL)
    assert streams(connector_index)["t"]["state"] == {"offset": 2}

    index_name = change(es)
    _, job_index = await run_job(
        connector_index, job_type=JobType.INCREMENTAL, index_name=index_name
    )

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == ids("t", 3, 4)
    assert checkpoint_state(connector_index) == {
        "destination": destination(es, index_name),
        "streams": [{"stream": "t", "state": {"offset": 2}, "complete": False}],
        "snapshot": None,
    }


async def test_incremental_sync_continues_on_an_unchanged_index(
    es, connector_index, source
):
    source.tables = {"t": rows(1, 2)}
    source.changes = [("t", 3, OP_INDEX, {})]
    await run_job(connector_index)
    await run_job(connector_index, job_type=JobType.INCREMENTAL)

    source.changes.append(("t", 4, OP_INDEX, {}))
    es.bulk_requests.clear()
    await run_job(connector_index, job_type=JobType.INCREMENTAL)

    assert es.written_ids() == ["t-4"]


@pytest.mark.parametrize(
    "job_type", [JobType.FULL, JobType.INCREMENTAL, JobType.STREAMING]
)
def test_checkpoints_of_another_destination_are_dropped(job_type):
    cursor = {
        "own": "value",
        CHECKPOINT_KEY: {
            "destination": "another",
            "streams": [{"stream": "t", "state": 1, "complete": True}],
            "snapshot": {
                "id": "snapshot",
                "fingerprint": "fingerprint",
                "streams": [{"stream": "t", "state": 1, "complete": False}],
                "unwritten_ids": ["1"],
                "sweepable": True,
                "written": True,
            },
        },
    }
    checkpoints = SyncCheckpoints(cursor, job_type, "fingerprint", DESTINATION)

    assert checkpoints.invalidated
    assert not checkpoints.resumed
    assert checkpoints.streams == {}
    assert checkpoints.unwritten_ids == set()
    assert checkpoints.cursor() == {
        "own": "value",
        CHECKPOINT_KEY: {"destination": DESTINATION, "streams": [], "snapshot": None},
    }


@pytest.mark.parametrize("job_type", [JobType.FULL, JobType.INCREMENTAL])
def test_checkpoints_are_dropped_for_a_destination_without_uuids(job_type):
    saved = SyncCheckpoints(None, JobType.FULL, "fingerprint", "index")
    saved.acknowledge(Checkpoint("t", 1), operations=1)
    saved.destination_documents = 3

    checkpoints = SyncCheckpoints(
        saved.final_cursor({}), job_type, "fingerprint", "index"
    )

    assert checkpoints.invalidated
    assert checkpoints.streams == {}
    # What the last full sync counted in the index is kept for the streaming sync.
    assert checkpoints.cursor()[CHECKPOINT_KEY]["destination_documents"] == 3


def test_document_count_of_another_destination_is_dropped():
    saved = SyncCheckpoints(None, JobType.FULL, "fingerprint", "index")
    saved.destination_documents = 3

    checkpoints = SyncCheckpoints(
        saved.final_cursor({}), JobType.FULL, "fingerprint", "another"
    )

    assert "destination_documents" not in checkpoints.cursor()[CHECKPOINT_KEY]


@pytest.mark.parametrize(
    "stored, current, same",
    [
        ("index/a", "index/a", True),
        ("index/a", "index/b", False),
        ("index/a", "another/a", False),
        ("index/a", None, False),
        ("index", "index", True),
        ("index", "another", False),
        ("index", None, False),
        ("index", "index/a", True),
        ("index/a", "index", True),
        (None, "index", True),
        (None, "index/a", False),
        (None, None, False),
    ],
)
def test_destinations_are_compared_by_name_when_one_has_no_uuids(stored, current, same):
    assert same_index(stored, current) is same


def test_checkpoints_are_dropped_without_a_destination():
    saved = SyncCheckpoints(None, JobType.FULL, "fingerprint", None)
    saved.acknowledge(Checkpoint("t", 1), operations=1)

    checkpoints = SyncCheckpoints(saved.cursor(), JobType.FULL, "fingerprint", None)

    assert checkpoints.invalidated
    assert not checkpoints.resumed


async def test_interrupted_full_sync_on_a_changed_index_does_not_ask_the_source_to_continue(
    es, connector_index, source, monkeypatch
):
    await interrupt_full_sync(es, connector_index, source)
    asked = []

    async def _asked(self):
        asked.append(dict(self._checkpoints))
        return True

    monkeypatch.setattr(source, "can_continue_full_sync", _asked)
    es.replace_index(INDEX)
    seen = []
    set_checkpoints = source.set_checkpoints

    def _given(self, checkpoints, synced_streams=None):
        seen.append((dict(checkpoints), dict(synced_streams or {})))
        set_checkpoints(self, checkpoints, synced_streams=synced_streams)

    monkeypatch.setattr(source, "set_checkpoints", _given)
    await run_job(connector_index)

    assert asked == []
    assert seen == [({}, {})]


async def test_sync_fails_and_keeps_its_checkpoints_when_the_index_may_not_be_read(
    es, connector_index, source
):
    await interrupt_full_sync(es, connector_index, source)
    saved = copy.deepcopy(connector_index.source["sync_cursor"])
    es.get_index_uuids = AsyncMock(
        side_effect=AuthorizationException("no", Mock(status=403), {})
    )

    runner, job_index = await run_job(connector_index)

    assert runner.checkpoints is None
    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "not authorized to access index" in job_index.source["error"]
    assert connector_index.source["sync_cursor"] == saved
    assert es.bulk_requests == []
