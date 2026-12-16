#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""
Database for connectors - see docs/CONNECTOR_PROTOCOL.md indices.

Main classes are :

- ConnectorIndex: represents a document in `.elastic-connectors`
- SyncJob: represents a document in `.elastic-connectors-sync-jobs`

"""

import asyncio
import math
import socket
from collections import UserDict
from datetime import datetime, timezone
from enum import Enum
from functools import partial

from connectors_sdk.filtering.validation import (
    Filter,
    FilteringValidationState,
    InvalidFilteringError,
)
from connectors_sdk.logger import logger
from connectors_sdk.source import (
    DEFAULT_CONFIGURATION,
    DataSourceConfiguration,
)
from connectors_sdk.utils import Features, iso_utc, with_utc_tz
from elasticsearch import (
    ApiError,
    ConflictError,
)
from elasticsearch import (
    NotFoundError as ElasticNotFoundError,
)

from connectors.dead_letter import framework_configuration
from connectors.es import ESDocument, ESIndex
from connectors.es.client import with_concurrency_control
from connectors.es.index import DocumentNotFoundError
from connectors.fencing import StaleWorkerError
from connectors.protocol.streaming_store import (
    StreamingJobMissingError,
    streaming_job_store,
)
from connectors.streaming_state import (
    MAX_EVENTS,
    SNAPSHOT_DONE,
    apply_write,
    next_write_epoch,
    passed,
    streaming_job_id,
)
from connectors.utils import (
    ACCESS_CONTROL_INDEX_PREFIX,
    deep_merge_dicts,
    filter_nested_dict_by_keys,
    get_source_klass,
    next_run,
    parse_datetime_string,
)

__all__ = [
    "CONNECTORS_INDEX",
    "JOBS_INDEX",
    "CONCRETE_CONNECTORS_INDEX",
    "CONCRETE_JOBS_INDEX",
    "ConnectorIndex",
    "SyncJobIndex",
    "DataSourceError",
    "JobStatus",
    "Pipeline",
    "JobType",
    "JobTriggerMethod",
    "ServiceTypeNotConfiguredError",
    "ServiceTypeNotSupportedError",
    "Status",
    "IDLE_JOBS_THRESHOLD",
    "JOB_NOT_FOUND_ERROR",
    "Connector",
    "Filtering",
    "Sort",
    "SyncJob",
    "StreamingJob",
    "CONNECTORS_ACCESS_CONTROL_INDEX_PREFIX",
    "content_execution_wake_up_query",
    "job_execution_wake_up_query",
    "streaming_execution_wake_up_query",
    "scheduling_wake_up_query",
    "supported_connectors_query",
]


CONNECTORS_INDEX = ".elastic-connectors"
JOBS_INDEX = ".elastic-connectors-sync-jobs"
CONCRETE_CONNECTORS_INDEX = CONNECTORS_INDEX + "-v1"
CONCRETE_JOBS_INDEX = JOBS_INDEX + "-v1"
CONNECTORS_ACCESS_CONTROL_INDEX_PREFIX = ".search-acl-filter-"

JOB_NOT_FOUND_ERROR = "Couldn't find the job"
RUNNING_STATUSES = ("in_progress", "canceling")

# `ctx._now` is the clock of Elasticsearch, which also decides when a job is silent for too long.
_SCRIPT_NOW = "Instant.ofEpochMilli(ctx._now).toString()"
_CLAIM_SCRIPT = (
    f"ctx._source.putAll(params.doc); ctx._source.last_seen = {_SCRIPT_NOW};"
)
_REPORT_SCRIPT = (
    "if (ctx._source.worker_id == params.worker_id && params.statuses.contains(ctx._source.status)) {"
    f" ctx._source.putAll(params.doc); ctx._source.last_seen = {_SCRIPT_NOW};"
    " } else { ctx.op = 'none' }"
)
# Epochs reserved here are even, the claims of the streaming job take the odd ones from its own document.
_RESERVE_EPOCH_SCRIPT = (
    "long n = ((Number) params.floor).longValue();"
    " for (def v : [ctx._source.write_epoch_counter, ctx._source.write_epoch]) {"
    " if (v != null && ((Number) v).longValue() > n) { n = ((Number) v).longValue() } }"
    " long s = ((Number) params.step).longValue();"
    " n = n + s;"
    " if (s > 0 && n % 2 != 0) { n = n + 1 }"
    " ctx._source.write_epoch_counter = n;"
)
_REGISTER_EPOCH_SCRIPT = (
    "def e = ctx._source.write_epoch;"
    " if (e == null || ((Number) e).longValue() < params.epoch) { ctx._source.write_epoch = params.epoch }"
    " else { ctx.op = 'none' }"
)
_FENCED_CURSOR_SCRIPT = (
    "def e = ctx._source.write_epoch;"
    " if (e != null && ((Number) e).longValue() == params.epoch) { ctx._source.sync_cursor = params.cursor }"
    " else { ctx.op = 'none' }"
)
# The owner of the streaming job is its only regular writer, so a conflict is rare and one reread settles it.
OWNER_WRITE_ATTEMPTS = 5


# Other processes update these documents too, a scripted update that meets one of them is run again.
SCRIPT_RETRIES = 5


def _painless(source, **params):
    return {"lang": "painless", "source": source, "params": params}


UNKNOWN_ERROR = "unknown error"

INDEXED_DOCUMENT_COUNT = "indexed_document_count"
INDEXED_DOCUMENT_VOLUME = "indexed_document_volume"
DELETED_DOCUMENT_COUNT = "deleted_document_count"
TOTAL_DOCUMENT_COUNT = "total_document_count"
ALLOWED_INGESTION_STATS_KEYS = (
    INDEXED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_VOLUME,
    DELETED_DOCUMENT_COUNT,
    TOTAL_DOCUMENT_COUNT,
)


class Status(Enum):
    CREATED = "created"
    NEEDS_CONFIGURATION = "needs_configuration"
    CONFIGURED = "configured"
    CONNECTED = "connected"
    ERROR = "error"
    UNSET = None


class JobStatus(Enum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    CANCELING = "canceling"
    CANCELED = "canceled"
    SUSPENDED = "suspended"
    COMPLETED = "completed"
    ERROR = "error"
    UNSET = None


class JobType(Enum):
    FULL = "full"
    INCREMENTAL = "incremental"
    ACCESS_CONTROL = "access_control"
    STREAMING = "streaming"
    UNSET = None


class JobTriggerMethod(Enum):
    ON_DEMAND = "on_demand"
    SCHEDULED = "scheduled"
    UNSET = None


class Sort(Enum):
    ASC = "asc"
    DESC = "desc"


class ServiceTypeNotSupportedError(Exception):
    pass


class ServiceTypeNotConfiguredError(Exception):
    pass


class DataSourceError(Exception):
    pass


class InvalidConnectorSetupError(Exception):
    pass


class ProtocolError(Exception):
    pass


def supported_connectors_query(native_service_types=None, connector_ids=None):
    if native_service_types is None:
        native_service_types = []
    if connector_ids is None:
        connector_ids = []

    if len(native_service_types) == 0 and len(connector_ids) == 0:
        return None

    native_connectors_query = {
        "bool": {
            "must_not": [{"term": {"deleted": True}}],
            "filter": [
                {"terms": {"service_type": native_service_types}},
                {"term": {"is_native": False}},
            ],
        }
    }

    custom_connectors_query = {
        "bool": {
            "must_not": [{"term": {"deleted": True}}],
            "filter": [
                {"terms": {"_id": connector_ids}},
            ],
        }
    }
    if len(native_service_types) > 0 and len(connector_ids) > 0:
        return {"bool": {"should": [native_connectors_query, custom_connectors_query]}}
    if len(native_service_types) > 0:
        return native_connectors_query
    return custom_connectors_query


def scheduling_wake_up_query(native_service_types=None, connector_ids=None):
    """Matches the connectors the scheduler has something to do for right away.

    These are new connectors, connectors whose configuration changed and connectors
    with edited sync rules. Handling them moves them out of that state.
    """
    supported = supported_connectors_query(native_service_types, connector_ids)
    if supported is None:
        return None

    return {
        "bool": {
            "filter": [
                supported,
                {
                    "bool": {
                        "should": [
                            {
                                "terms": {
                                    "status": [
                                        Status.CREATED.value,
                                        Status.CONFIGURED.value,
                                    ]
                                }
                            },
                            {
                                "term": {
                                    "filtering.draft.validation.state": FilteringValidationState.EDITED.value
                                }
                            },
                        ],
                        "minimum_should_match": 1,
                    }
                },
            ]
        }
    }


def job_execution_wake_up_query(
    job_types, native_service_types=None, connector_ids=None
):
    """Matches the jobs that can be started and the ones that ended, which frees their connector and a slot."""
    if not isinstance(job_types, list):
        job_types = [str(job_types)]

    connectors = []
    if native_service_types:
        connectors.append({"terms": {"connector.service_type": native_service_types}})
    if connector_ids:
        connectors.append({"terms": {"connector.id": connector_ids}})
    if not connectors:
        return None

    return {
        "bool": {
            "filter": [
                {"terms": {"job_type": job_types}},
                {"bool": {"should": connectors, "minimum_should_match": 1}},
            ],
            "must_not": [
                {
                    "terms": {
                        "status": [
                            JobStatus.IN_PROGRESS.value,
                            JobStatus.CANCELING.value,
                        ]
                    }
                }
            ],
        }
    }


def _jobs_of_connectors(native_service_types, connector_ids):
    connectors = []
    if native_service_types:
        connectors.append({"terms": {"connector.service_type": native_service_types}})
    if connector_ids:
        connectors.append({"terms": {"connector.id": connector_ids}})
    if not connectors:
        return None
    return {"bool": {"should": connectors, "minimum_should_match": 1}}


def _jobs_in(job_types, statuses):
    return {
        "bool": {
            "filter": [
                {"terms": {"job_type": [job_type.value for job_type in job_types]}},
                {"terms": {"status": [status.value for status in statuses]}},
            ]
        }
    }


def content_execution_wake_up_query(native_service_types=None, connector_ids=None):
    """Adds the streaming jobs that stopped, which lets a waiting content sync of their connector start."""
    query = job_execution_wake_up_query(
        [JobType.FULL.value, JobType.INCREMENTAL.value],
        native_service_types,
        connector_ids,
    )
    if query is None:
        return None

    stopped_streaming = _jobs_in(
        [JobType.STREAMING],
        [JobStatus.SUSPENDED, JobStatus.CANCELED, JobStatus.ERROR],
    )
    return {
        "bool": {
            "should": [
                query,
                {
                    "bool": {
                        "filter": [
                            _jobs_of_connectors(native_service_types, connector_ids),
                            stopped_streaming,
                        ]
                    }
                },
            ],
            "minimum_should_match": 1,
        }
    }


def streaming_execution_wake_up_query(
    native_service_types=None, connector_ids=None, takeover_timeout=None
):
    """Matches the streaming jobs that can be claimed and the content jobs that ended, which a streaming job waits for.

    A job that is canceled after its worker stopped reporting for `takeover_timeout` seconds is claimed to end it.
    """
    connectors = _jobs_of_connectors(native_service_types, connector_ids)
    if connectors is None:
        return None

    canceled_without_worker = []
    if takeover_timeout is not None:
        silent_since = f"now-{math.ceil(takeover_timeout)}s"
        canceled_without_worker.append(
            {
                "bool": {
                    "filter": [
                        _jobs_in([JobType.STREAMING], [JobStatus.CANCELING]),
                        {"range": {"last_seen": {"lte": silent_since}}},
                    ]
                }
            }
        )

    return {
        "bool": {
            "filter": [
                connectors,
                {
                    "bool": {
                        "should": [
                            _jobs_in(
                                [JobType.STREAMING],
                                [JobStatus.PENDING, JobStatus.SUSPENDED],
                            ),
                            _jobs_in(
                                [JobType.FULL, JobType.INCREMENTAL],
                                [
                                    JobStatus.COMPLETED,
                                    JobStatus.CANCELED,
                                    JobStatus.ERROR,
                                ],
                            ),
                            *canceled_without_worker,
                        ],
                        "minimum_should_match": 1,
                    }
                },
            ]
        }
    }


class ConnectorIndex(ESIndex):
    def __init__(self, elastic_config):
        logger.debug(f"ConnectorIndex connecting to {elastic_config['host']}")
        # initialize ESIndex instance
        super().__init__(index_name=CONNECTORS_INDEX, elastic_config=elastic_config)

    async def heartbeat(self, doc_id):
        if self.feature_use_connectors_api:
            await self.api.connector_check_in(doc_id)
        else:
            await self.update(doc_id=doc_id, doc={"last_seen": iso_utc()})

    async def connector_put(
        self,
        connector_id,
        service_type,
        connector_name=None,
        index_name=None,
        is_native=False,
    ):
        await self.api.connector_put(
            connector_id=connector_id,
            service_type=service_type,
            connector_name=connector_name,
            index_name=index_name,
            is_native=is_native,
        )

    async def connector_exists(self, connector_id, include_deleted=False):
        try:
            doc = await self.api.connector_get(
                connector_id=connector_id, include_deleted=include_deleted
            )
            return doc is not None
        except ElasticNotFoundError:
            return False
        except Exception as e:
            logger.error(
                f"Error while checking existence of connector '{connector_id}': {e}"
            )
            raise e

    async def connector_update_scheduling(
        self, connector_id, full=None, incremental=None, access_control=None
    ):
        scheduling = {}

        if full is not None:
            scheduling["full"] = full

        if incremental is not None:
            scheduling["incremental"] = incremental

        if access_control is not None:
            scheduling["access_control"] = access_control

        await self.api.connector_update_scheduling(
            connector_id=connector_id, scheduling=scheduling
        )

    async def connector_update_configuration(
        self, connector_id, schema=None, values=None
    ):
        await self.api.connector_update_configuration(
            connector_id=connector_id, configuration=schema, values=values
        )

    async def supported_connectors(self, native_service_types=None, connector_ids=None):
        query = supported_connectors_query(native_service_types, connector_ids)
        if query is None:
            return

        async for connector in self.get_all_docs(query=query):
            yield connector

    def _create_object(self, doc_source):  # pyright: ignore[reportIncompatibleMethodOverride]
        return Connector(
            self,
            doc_source,
        )

    async def get_connector_by_index(self, index_name):
        connectors = [
            connector
            async for connector in self.get_all_docs(
                {"match": {"index_name": index_name}}
            )
        ]
        if len(connectors) > 1:
            msg = f"Multiple connectors exist for index {index_name}"
            raise InvalidConnectorSetupError(msg)
        elif len(connectors) == 0:
            return None
        else:
            return connectors[0]

    async def all_connectors(self):
        async for connector in self.get_all_docs():
            yield connector


def error_message(error):
    if isinstance(error, str):
        return error
    if isinstance(error, Exception):
        message = f"{error.__class__.__name__}"
        if str(error):
            message += f": {str(error)}"
        return message
    return str(error)


def filter_ingestion_stats(ingestion_stats):
    if ingestion_stats is None:
        return {}

    return {
        k: v for (k, v) in ingestion_stats.items() if k in ALLOWED_INGESTION_STATS_KEYS
    }


class SyncJob(ESDocument):
    @property
    def status(self):
        return JobStatus(self.get("status"))

    @property
    def error(self):
        return self.get("error")

    @property
    def connector_id(self):
        return self.get("connector", "id")

    @property
    def index_name(self):
        return self.get("connector", "index_name")

    @property
    def language(self):
        return self.get("connector", "language")

    @property
    def service_type(self):
        return self.get("connector", "service_type")

    @property
    def configuration(self):
        return DataSourceConfiguration(self.get("connector", "configuration"))

    @property
    def filtering(self):
        return Filter(self.get("connector", "filtering", default={}))

    @property
    def pipeline(self):
        return Pipeline(self.get("connector", "pipeline"))

    @property
    def sync_cursor(self):
        return self.get("connector", "sync_cursor")

    @property
    def terminated(self):
        return self.status in (JobStatus.ERROR, JobStatus.COMPLETED, JobStatus.CANCELED)

    @property
    def indexed_document_count(self):
        return self.get(INDEXED_DOCUMENT_COUNT, default=0)

    @property
    def indexed_document_volume(self):
        return self.get(INDEXED_DOCUMENT_VOLUME, default=0)

    @property
    def deleted_document_count(self):
        return self.get(DELETED_DOCUMENT_COUNT, default=0)

    @property
    def total_document_count(self):
        return self.get(TOTAL_DOCUMENT_COUNT, default=0)

    @property
    def job_type(self):
        return JobType(self.get("job_type"))

    def is_content_sync(self):
        return self.job_type in (JobType.FULL, JobType.INCREMENTAL, JobType.STREAMING)

    async def validate_filtering(self, validator):
        validation_result = await validator.validate_filtering(self.filtering)

        if validation_result.state != FilteringValidationState.VALID:
            msg = f"Filtering in state {validation_result.state}, errors: {validation_result.errors}."
            raise InvalidFilteringError(msg)

    def _wrap_errors(self, operation_name, e):
        if isinstance(e, ApiError):
            reason = None
            if e.info is not None and "error" in e.info and "reason" in e.info["error"]:
                reason = e.info["error"]["reason"]
            msg = f"Failed to {operation_name} for job {self.id} because Elasticsearch responded with status {e.status_code}.{f' Reason: {reason}' if reason else ''}"
            raise ProtocolError(msg) from e
        else:
            msg = f"Failed to {operation_name} for job {self.id} because of {e.__class__.__name__}: {str(e)}"
            raise ProtocolError(msg) from e

    async def claim(self, sync_cursor=None):
        try:
            if self.index.feature_use_connectors_api:
                await self.index.api.connector_sync_job_claim(
                    sync_job_id=self.id,
                    worker_hostname=socket.gethostname(),
                    sync_cursor=sync_cursor,
                )
            else:
                doc = {
                    "status": JobStatus.IN_PROGRESS.value,
                    "started_at": iso_utc(),
                    "last_seen": iso_utc(),
                    "worker_hostname": socket.gethostname(),
                    "connector.sync_cursor": sync_cursor,
                }
                await self.index.update(doc_id=self.id, doc=doc)
        except Exception as e:
            self._wrap_errors("claim job", e)

    @property
    def worker_id(self):
        return self.get("worker_id")

    @property
    def lease_timeout(self):
        return self.get("lease_timeout", default=0) or 0

    def abandoned(self, threshold):
        """Whether the job is silent for longer than `threshold` and than the timeout its worker declared."""
        last_seen = self.get("last_seen")
        if last_seen is None:
            return True
        silent = datetime.now(timezone.utc) - with_utc_tz(
            parse_datetime_string(last_seen)
        )
        return silent.total_seconds() >= max(threshold, self.lease_timeout)

    async def adopt(self, worker_id, write_epoch, lease_timeout):
        """Marks a job that was claimed through the connector API as run by this worker."""
        doc = {
            "worker_id": worker_id,
            "write_epoch": write_epoch,
            "lease_timeout": lease_timeout,
        }
        await self.index.update_by_script(
            doc_id=self.id,
            script=_painless(_CLAIM_SCRIPT, doc=doc),
            retry_on_conflict=SCRIPT_RETRIES,
        )

    async def report(self, worker_id, doc):
        """Updates the job and its `last_seen` if this worker still runs it, returns `False` otherwise."""
        response = await self.index.update_by_script(
            doc_id=self.id,
            script=_painless(
                _REPORT_SCRIPT,
                worker_id=worker_id,
                statuses=list(RUNNING_STATUSES),
                doc=doc,
            ),
            retry_on_conflict=SCRIPT_RETRIES,
        )
        return response["result"] != "noop"

    async def update_metadata(self, ingestion_stats=None, connector_metadata=None):
        try:
            ingestion_stats = filter_ingestion_stats(ingestion_stats)
            if self.index.feature_use_connectors_api:
                await self.index.api.connector_sync_job_update_stats(
                    sync_job_id=self.id,
                    ingestion_stats=ingestion_stats,
                    metadata=connector_metadata,
                )
            else:
                if connector_metadata is None:
                    connector_metadata = {}

                doc = {
                    "last_seen": iso_utc(),
                }
                doc.update(ingestion_stats)
                if len(connector_metadata) > 0:
                    doc["metadata"] = connector_metadata
                await self.index.update(doc_id=self.id, doc=doc)
        except Exception as e:
            self._wrap_errors("update metadata and stats", e)

    async def update_stream_checkpoint(self, stream, **fields):
        """Stores the state of one stream on the job, returns `False` if Elasticsearch has no checkpoint endpoint."""
        try:
            await self.index.api.connector_sync_job_checkpoint(
                sync_job_id=self.id, checkpoint={"stream": stream} | fields
            )
        except ApiError as e:
            if e.status_code in (400, 404, 405) and "no handler found" in str(e):
                return False
            self._wrap_errors("update stream checkpoint", e)
        return True

    async def done(self, ingestion_stats=None, connector_metadata=None, fields=None):
        try:
            await self._terminate(
                JobStatus.COMPLETED, None, ingestion_stats, connector_metadata, fields
            )
        except Exception as e:
            self._wrap_errors("terminate as completed", e)

    async def fail(
        self, error, ingestion_stats=None, connector_metadata=None, fields=None
    ):
        try:
            await self._terminate(
                JobStatus.ERROR,
                error_message(error),
                ingestion_stats,
                connector_metadata,
                fields,
            )
        except Exception as e:
            self._wrap_errors("terminate as failed", e)

    async def cancel(self, ingestion_stats=None, connector_metadata=None, fields=None):
        try:
            await self._terminate(
                JobStatus.CANCELED, None, ingestion_stats, connector_metadata, fields
            )
        except Exception as e:
            self._wrap_errors("terminate as canceled", e)

    async def suspend(self, ingestion_stats=None, connector_metadata=None, fields=None):
        try:
            await self._terminate(
                JobStatus.SUSPENDED, None, ingestion_stats, connector_metadata, fields
            )
        except Exception as e:
            self._wrap_errors("terminate as suspended", e)

    async def _terminate(
        self,
        status,
        error=None,
        ingestion_stats=None,
        connector_metadata=None,
        fields=None,
    ):
        ingestion_stats = filter_ingestion_stats(ingestion_stats)
        if connector_metadata is None:
            connector_metadata = {}

        doc = {
            "last_seen": iso_utc(),
            "status": status.value,
            "error": error,
        }
        if status in (JobStatus.ERROR, JobStatus.COMPLETED, JobStatus.CANCELED):
            doc["completed_at"] = iso_utc()
        if status == JobStatus.CANCELED:
            doc["canceled_at"] = iso_utc()
        doc.update(ingestion_stats)
        doc.update(fields or {})
        if len(connector_metadata) > 0:
            doc["metadata"] = connector_metadata
        await self.index.update(doc_id=self.id, doc=doc)

    def _prefix(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        return f"[Connector id: {self.connector_id}, index name: {self.index_name}, Sync job id: {self.id}]"

    def _extra(self):
        return {
            "labels.sync_job_id": self.id,
            "labels.connector_id": self.connector_id,
            "labels.index_name": self.index_name,
            "labels.service_type": self.service_type,
        }


class StreamingJobLostError(StaleWorkerError):
    """The streaming job document is gone, the scheduler creates a new one without a position."""


class StreamingJob(SyncJob):
    """The one streaming job of a connector, see `connectors.streaming_state`.

    Every write is sent with the sequence number of the copy in memory, so it only
    applies to the document that copy was read from.
    """

    def __init__(self, elastic_index, doc_source):
        super().__init__(elastic_index, doc_source)
        self._lock = asyncio.Lock()

    @property
    def position(self):
        return self.get("position")

    @property
    def generation(self):
        return int(self.get("generation") or 0)

    @property
    def write_epoch(self):
        return int(self.get("write_epoch") or 0)

    @property
    def streams(self):
        streams = self.get("streams", default={})
        return streams if isinstance(streams, dict) else {}

    @property
    def restart(self):
        return self.get("restart", default={})

    @property
    def release_at(self):
        return self.get("release_at")

    def started_streams(self):
        """The start position of every stream whose snapshot is done."""
        return {
            name: (stream.get("start_position") or {}).get("state")
            for name, stream in self.streams.items()
            if stream.get("snapshot") == SNAPSHOT_DONE
        }

    def held_by(self, worker_id, write_epoch):
        """Whether the claim a worker made with `write_epoch` is the one that runs the job."""
        return (
            self.worker_id == worker_id
            and self.write_epoch == write_epoch
            and self.status.value in RUNNING_STATUSES
        )

    def lease_expired(self):
        """By the clock of this host, which is only a hint: the store decides whether a claim applies."""
        expires = self.get("lease_expires_at")
        return expires is None or passed(expires)

    async def reload(self):
        async with self._lock:
            store = await self.index.streaming_store()
            doc_source = await store.fetch(self.id)
            if doc_source is None:
                msg = f"Couldn't find the streaming job {self.id}"
                raise DocumentNotFoundError(msg)
            self._seq_no = doc_source.get("_seq_no")
            self._primary_term = doc_source.get("_primary_term")
            self._source = doc_source.get("_source", {})

    async def write(
        self,
        doc=None,
        streams=None,
        event=None,
        lease_timeout=None,
        claim=False,
        check=None,
        owner=None,
    ):
        """Updates the document if it is still the one in memory, raises `elasticsearch.ConflictError` otherwise.

        Returns `False` for a claim while the lease of another worker runs, and for a write that
        takes the job with a write epoch that is not higher than the one of the document.
        `lease_timeout` are the seconds after which another worker may claim the job.
        `check` is called with the copy in memory right before the write is sent.
        `owner` is the id of the worker and the write epoch of its claim, which the document has to name.
        """
        params = {
            "doc": doc,
            "streams": streams,
            "event": event,
            "max_events": MAX_EVENTS,
            "lease": None if lease_timeout is None else int(lease_timeout * 1000),
            "claim": claim,
        }
        async with self._lock:
            store = await self.index.streaming_store()
            if check is not None:
                # Another task can have read the document again while this one waited for the lock.
                check()
            if owner is not None:
                params["owner"] = dict(
                    zip(("worker_id", "write_epoch"), owner, strict=True)
                )
            try:
                result = await store.write(
                    self.id, self._seq_no, self._primary_term, params
                )
            except StreamingJobMissingError as e:
                msg = f"The streaming job document {self.id} does not exist anymore"
                raise StreamingJobLostError(msg) from e
            if not result["applied"]:
                if owner is not None:
                    msg = "The streaming job names another worker or another claim."
                    raise StaleWorkerError(msg)
                return False
            apply_write(self._source, params, datetime.now(timezone.utc))
            for key in ("last_seen", "lease_expires_at"):
                if result[key] is not None:
                    self._source[key] = result[key]
            self._seq_no = result["_seq_no"]
            self._primary_term = result["_primary_term"]
        return True

    def _check_owner(self, owner):
        if not self.held_by(*owner):
            msg = "Another worker took the streaming job over or another process ended it."
            raise StaleWorkerError(msg)

    async def take(self, worker_id, floor=0, doc=None, **changes):
        """A write that makes `worker_id` the one the job names, with a higher write epoch than every writer before.

        `floor` is an epoch the new one has to be above as well. Returns the epoch, or `None`
        when the write did not apply.
        """
        write_epoch = next_write_epoch(self.write_epoch, floor)
        doc = (doc or {}) | {"worker_id": worker_id, "write_epoch": write_epoch}
        return write_epoch if await self.write(doc=doc, **changes) else None

    async def owner_write(self, owner, **changes):
        """A write of the worker that holds the lease, which is checked on the document the write applies to.

        `owner` is the id of the worker and the write epoch of its claim. Raises `StaleWorkerError`
        when that claim no longer runs the job.
        """
        for attempt in range(OWNER_WRITE_ATTEMPTS):
            try:
                await self.write(
                    **changes,
                    check=partial(self._check_owner, owner),
                    owner=owner,
                )
                return
            except ConflictError:
                if attempt == OWNER_WRITE_ATTEMPTS - 1:
                    raise
                try:
                    await self.reload()
                except DocumentNotFoundError as e:
                    raise StreamingJobLostError(str(e)) from e


class Filtering:
    DEFAULT_DOMAIN = "DEFAULT"

    def __init__(self, filtering=None):
        if filtering is None:
            filtering = []

        self.filtering = filtering

    def get_active_filter(self, domain=DEFAULT_DOMAIN):
        return self.get_filter(filter_state="active", domain=domain)

    def get_draft_filter(self, domain=DEFAULT_DOMAIN):
        return self.get_filter(filter_state="draft", domain=domain)

    def get_filter(self, filter_state="active", domain=DEFAULT_DOMAIN):
        return next(
            (
                Filter(filter_[filter_state])
                for filter_ in self.filtering
                if filter_["domain"] == domain
            ),
            Filter(),
        )

    def to_list(self):
        return list(self.filtering)


PIPELINE_DEFAULT = {
    "name": "search-default-ingestion",
    "extract_binary_content": True,
    "reduce_whitespace": True,
    "run_ml_inference": True,
}


class Pipeline(UserDict):
    def __init__(self, data):
        if data is None:
            data = {}
        default = PIPELINE_DEFAULT.copy()
        default.update(data)
        super().__init__(default)


class Connector(ESDocument):
    @property
    def status(self):
        return Status(self.get("status"))

    @property
    def service_type(self):
        return self.get("service_type")

    @property
    def last_seen(self):
        return self._property_as_datetime("last_seen")

    @property
    def native(self):
        return self.get("is_native", default=False)

    @property
    def full_sync_scheduling(self):
        return self.get("scheduling", "full", default={})

    @property
    def incremental_sync_scheduling(self):
        return self.get("scheduling", "incremental", default={})

    @property
    def access_control_sync_scheduling(self):
        return self.get("scheduling", "access_control", default={})

    @property
    def streaming_sync_scheduling(self):
        return self.get("scheduling", "streaming", default={})

    @property
    def configuration(self):
        return DataSourceConfiguration(self.get("configuration"))

    @property
    def index_name(self):
        return self.get("index_name")

    @property
    def language(self):
        return self.get("language")

    @property
    def filtering(self):
        return Filtering(self.get("filtering"))

    @property
    def pipeline(self):
        return Pipeline(self.get("pipeline"))

    @property
    def features(self):
        return Features(self.get("features"))

    @property
    def last_sync_status(self):
        return JobStatus(self.get("last_sync_status"))

    @property
    def last_access_control_sync_status(self):
        return JobStatus(self.get("last_access_control_sync_status"))

    def _property_as_datetime(self, key):
        value = self.get(key)
        if value is not None:
            value = parse_datetime_string(value)  # pyright: ignore
            # Ensure the datetime is in UTC for backward compatibility with historically naive timestamps.
            # This guarantees that job scheduling logic with offset-aware timestamps works correctly.
            value = with_utc_tz(value)
        return value

    @property
    def last_sync_scheduled_at(self):
        return self._property_as_datetime("last_sync_scheduled_at")

    @property
    def last_incremental_sync_scheduled_at(self):
        return self._property_as_datetime("last_incremental_sync_scheduled_at")

    @property
    def last_access_control_sync_scheduled_at(self):
        return self._property_as_datetime("last_access_control_sync_scheduled_at")

    def last_sync_scheduled_at_by_job_type(self, job_type):
        match job_type:
            case JobType.ACCESS_CONTROL:
                return self.last_access_control_sync_scheduled_at
            case JobType.INCREMENTAL:
                return self.last_incremental_sync_scheduled_at
            case JobType.FULL:
                return self.last_sync_scheduled_at
            case _:
                msg = f"Unknown job type: {job_type}"
                raise ValueError(msg)

    @property
    def sync_cursor(self):
        return self.get("sync_cursor")

    @property
    def catalog(self):
        return self.get("catalog")

    @property
    def selected_streams(self):
        return self.get("selected_streams")

    async def heartbeat(self, interval, force=False):
        if (
            force
            or self.last_seen is None
            or (datetime.now(timezone.utc) - self.last_seen).total_seconds() > interval
        ):
            self.log_debug("Sending heartbeat")
            await self.index.heartbeat(doc_id=self.id)

    def next_sync(self, job_type, now):
        """Returns the datetime in UTC timezone when the next sync for a given job type will run, return None if it's disabled."""

        match job_type:
            case JobType.ACCESS_CONTROL:
                scheduling_property = self.access_control_sync_scheduling
            case JobType.INCREMENTAL:
                scheduling_property = self.incremental_sync_scheduling
            case JobType.FULL:
                scheduling_property = self.full_sync_scheduling
            case _:
                msg = f"Unknown job type: {job_type}"
                raise ValueError(msg)

        if not scheduling_property.get("enabled", False):
            return None
        return next_run(scheduling_property.get("interval"), now)

    async def _update_datetime(self, field, new_ts):
        await self.index.update(
            doc_id=self.id,
            doc={field: iso_utc(new_ts)},
            if_seq_no=self._seq_no,
            if_primary_term=self._primary_term,
        )

    async def update_last_sync_scheduled_at_by_job_type(self, job_type, new_ts):
        match job_type:
            case JobType.ACCESS_CONTROL:
                await self._update_datetime(
                    "last_access_control_sync_scheduled_at", new_ts
                )
            case JobType.INCREMENTAL:
                await self._update_datetime(
                    "last_incremental_sync_scheduled_at", new_ts
                )
            case JobType.FULL:
                await self._update_datetime("last_sync_scheduled_at", new_ts)
            case _:
                msg = f"Unknown job type: {job_type}"
                raise ValueError(msg)

    async def sync_starts(self, job_type):
        if job_type == JobType.ACCESS_CONTROL:
            last_sync_information = {
                "last_access_control_sync_status": JobStatus.IN_PROGRESS.value,
                "last_access_control_sync_error": None,
            }
        elif job_type in [JobType.INCREMENTAL, JobType.FULL]:
            last_sync_information = {
                "last_sync_status": JobStatus.IN_PROGRESS.value,
                "last_sync_error": None,
            }
        else:
            msg = f"Unknown job type: {job_type}"
            raise ValueError(msg)

        doc = {
            "status": Status.CONNECTED.value,
            "error": None,
        } | last_sync_information

        await self.index.update(
            doc_id=self.id,
            doc=doc,
            if_seq_no=self._seq_no,
            if_primary_term=self._primary_term,
        )

    async def error(self, error):
        doc = {
            "status": Status.ERROR.value,
            "error": str(error),
        }
        await self.index.update(doc_id=self.id, doc=doc)

    async def connected(self):
        doc = {"status": Status.CONNECTED.value, "error": None}
        await self.index.update(doc_id=self.id, doc=doc)

    @property
    def write_epoch(self):
        return self.get("write_epoch")

    async def reserve_write_epoch(self, floor=0, step=1):
        """Returns an epoch that is higher than every epoch reserved for the connector before."""
        response = await self.index.update_by_script(
            doc_id=self.id,
            script=_painless(_RESERVE_EPOCH_SCRIPT, floor=floor, step=step),
            source_includes=["write_epoch_counter"],
            retry_on_conflict=SCRIPT_RETRIES,
        )
        return response["get"]["_source"]["write_epoch_counter"]

    async def register_write_epoch(self, write_epoch):
        """Makes `write_epoch` the one that may save sync cursors, returns `False` if a higher one is registered."""
        response = await self.index.update_by_script(
            doc_id=self.id,
            script=_painless(_REGISTER_EPOCH_SCRIPT, epoch=write_epoch),
            retry_on_conflict=SCRIPT_RETRIES,
        )
        return response["result"] != "noop"

    async def update_sync_cursor(self, cursor, write_epoch=None):
        """With `write_epoch`, saves the cursor only while that epoch is registered and returns whether it did."""
        if write_epoch is None:
            await self.index.update(doc_id=self.id, doc={"sync_cursor": cursor})
            return True
        response = await self.index.update_by_script(
            doc_id=self.id,
            script=_painless(_FENCED_CURSOR_SCRIPT, epoch=write_epoch, cursor=cursor),
            retry_on_conflict=SCRIPT_RETRIES,
        )
        return response["result"] != "noop"

    async def disable_streaming(self):
        """A canceled streaming sync stays off until the user turns it on again."""
        await self.index.update(
            doc_id=self.id, doc={"scheduling": {"streaming": {"enabled": False}}}
        )

    async def sync_done(self, job, cursor=None):
        job_status = JobStatus.ERROR if job is None else job.status
        job_error = JOB_NOT_FOUND_ERROR if job is None else job.error
        job_type = job.job_type if job is not None else None

        if job_error is None and job_status == JobStatus.ERROR:
            job_error = UNKNOWN_ERROR
        connector_status = (
            Status.ERROR if job_status == JobStatus.ERROR else Status.CONNECTED
        )

        if job_type == JobType.ACCESS_CONTROL:
            last_sync_information = {
                "last_access_control_sync_status": job_status.value,
                "last_access_control_sync_error": job_error,
            }
        elif job_type in [JobType.INCREMENTAL, JobType.FULL]:
            last_sync_information = {
                "last_sync_status": job_status.value,
                "last_sync_error": job_error,
            }
        elif job_type is None:
            # If we don't know the job type we'll reset all sync jobs,
            # so we don't run into the risk of staying "in progress" forever

            last_sync_information = {
                "last_access_control_sync_status": job_status.value,
                "last_access_control_sync_error": job_error,
                "last_sync_status": job_status.value,
                "last_sync_error": job_error,
            }
        else:
            msg = f"Unknown job type: {job_type}"
            raise ValueError(msg)

        doc = {
            "last_synced": iso_utc(),
            "status": connector_status.value,
            "error": job_error,
        } | last_sync_information

        # only update sync cursor after a successful content sync job
        if job_type != JobType.ACCESS_CONTROL and job_status == JobStatus.COMPLETED:
            doc["sync_cursor"] = cursor

        if job is not None and job.terminated:
            doc["last_indexed_document_count"] = job.indexed_document_count
            doc["last_deleted_document_count"] = job.deleted_document_count

        await self.index.update(doc_id=self.id, doc=doc)

    @with_concurrency_control()
    async def prepare(self, config, sources):
        """Prepares the connector, given a configuration
        If the connector id and the service type is in the config, we want to
        populate the service type and then sets the default configuration.

        Also checks that the configuration structure is correct.
        If a field is missing, raises an error. If a property is missing, add it.

        This method will also populate the features available for the data source
        if it's different from the features in the connector document
        """
        await self.reload()

        configured_connector_id = config.get("connector_id", "")
        configured_service_type = config.get("service_type", "")
        is_main_connector = self.id == configured_connector_id

        if is_main_connector:
            if not configured_service_type:
                self.log_error("Service type is not configured")
                msg = "Service type is not configured."
                raise ServiceTypeNotConfiguredError(msg)

            if configured_service_type not in sources:
                raise ServiceTypeNotSupportedError(configured_service_type)
        else:
            if self.service_type not in sources:
                self.log_debug(
                    f"Peripheral connector has invalid service type {self.service_type}, cannot check configuration formatting."
                )
                return

        fqn = (
            sources[configured_service_type]
            if is_main_connector
            else sources[self.service_type]
        )
        try:
            source_klass = get_source_klass(fqn)
        except Exception as e:
            self.log_error(e, exc_info=True)
            msg = f"Could not instantiate {fqn} for {configured_service_type}"
            raise DataSourceError(msg) from e

        doc = self.validated_doc(source_klass)
        if is_main_connector and self.service_type is None:
            doc["service_type"] = configured_service_type
            self.log_debug(f"Populated service type {configured_service_type}")

        if is_main_connector and self.features.features != source_klass.features():
            doc["features"] = source_klass.features()
            self.log_debug("Populated features")
        elif (
            self.native
            and self.features.features.keys() != source_klass.features().keys()
        ):
            missing_features = (
                source_klass.features().keys() - self.features.features.keys()
            )
            doc["features"] = source_klass.features() | self.features.features
            self.log_debug(
                f"Added missing features [{', '.join(missing_features)}] from Native definitions"
            )

        if not doc:
            return

        await self.index.update(
            doc_id=self.id,
            doc=doc,
            if_seq_no=self._seq_no,
            if_primary_term=self._primary_term,
        )
        await self.reload()

    def validated_doc(self, source_klass):
        simple_config = source_klass.get_simple_configuration()
        source_fields = set(simple_config)
        for name, field in framework_configuration(source_klass).items():
            simple_config.setdefault(name, DEFAULT_CONFIGURATION | field)
        current_config = self.configuration.to_dict()

        if self.configuration.is_empty():
            # sets the defaults and the flag to NEEDS_CONFIGURATION
            self.log_debug("Populated configuration")
            return {
                "configuration": simple_config,
                "status": Status.NEEDS_CONFIGURATION.value,
            }

        missing_fields = simple_config.keys() - current_config.keys()
        fields_missing_properties = filter_nested_dict_by_keys(
            DEFAULT_CONFIGURATION.keys(), current_config
        )
        if not missing_fields and not fields_missing_properties:
            return {}

        doc = {"configuration": {}}
        if missing_fields:
            doc["configuration"] = self.updated_configuration_fields(
                missing_fields, current_config, simple_config
            )
            # A configuration with none of the fields of the source was not written for it, so the connector is new.
            existing = bool(source_fields & current_config.keys())
            for name, value in source_klass.existing_connector_values().items():
                if existing and name in missing_fields:
                    doc["configuration"][name] = doc["configuration"][name] | {
                        "value": value
                    }
        if fields_missing_properties:
            updated_config = self.updated_configuration_field_properties(
                fields_missing_properties, simple_config
            )
            doc["configuration"] = deep_merge_dicts(
                doc["configuration"], updated_config
            )

        return doc

    def updated_configuration_fields(
        self, missing_keys, current_config, simple_default_config
    ):
        self.log_warning(
            f"Detected an existing connector: {self.id} ({self.service_type}) that was previously {Status.CONNECTED.value} but is now missing configuration: {missing_keys}. Values for the new fields will be automatically set. Please review these configuration values as part of your upgrade."
        )
        draft_config = {
            k: simple_default_config[k] for k in missing_keys
        }  # add missing configs as they exist in the simple default

        # copy any differences (excluding differences in "value") to the draft
        # the contents of simple_default_config are used unless they are missing
        for config_name, config_obj in current_config.items():
            for k, v in config_obj.items():
                simple_default_value = simple_default_config.get(config_name, {}).get(k)
                if k != "value" and simple_default_value != v:
                    draft_config_obj = draft_config.get(config_name, {})
                    draft_config_obj[k] = simple_default_value or v
                    draft_config[config_name] = draft_config_obj
        return draft_config

    def updated_configuration_field_properties(
        self, fields_missing_properties, simple_config
    ):
        """Checks the field properties for every field in a configuration.
        If a field is missing field properties, add those field properties
        with default values.
        """
        self.log_info(
            f"Connector {self.id} ({self.service_type}) is missing configuration field properties. Generating defaults."
        )

        # filter the default config by what fields we want to update, then merge the actual config into it
        filtered_simple_config = {
            key: value
            for key, value in simple_config.items()
            if key in fields_missing_properties.keys()
        }
        return deep_merge_dicts(filtered_simple_config, fields_missing_properties)

    @with_concurrency_control()
    async def validate_filtering(self, validator):
        await self.reload()
        draft_filter = self.filtering.get_draft_filter()
        if not draft_filter.has_validation_state(FilteringValidationState.EDITED):
            self.log_debug(
                f"Filtering is in state {draft_filter.validation['state']}, skipping..."
            )
            return

        self.log_info(
            f"Filtering is in state {FilteringValidationState.EDITED.value}, validating...)"
        )
        validation_result = await validator.validate_filtering(draft_filter)
        self.log_info(f"Filtering validation result: {validation_result.state.value}")

        if self.index.feature_use_connectors_api:
            await self.index.api.connector_update_filtering_draft_validation(
                connector_id=self.id, validation_result=validation_result.to_dict()
            )
            if validation_result.state == FilteringValidationState.VALID:
                await self.index.api.connector_activate_filtering_draft(
                    connector_id=self.id
                )
        else:
            filtering = self.filtering.to_list()
            for filter_ in filtering:
                if filter_.get("domain", "") == Filtering.DEFAULT_DOMAIN:
                    filter_.get("draft", {"validation": {}})["validation"] = (
                        validation_result.to_dict()
                    )
                    if validation_result.state == FilteringValidationState.VALID:
                        filter_["active"] = filter_.get("draft")

            await self.index.update(
                doc_id=self.id,
                doc={"filtering": filtering},
                if_seq_no=self._seq_no,
                if_primary_term=self._primary_term,
            )
        await self.reload()

    async def document_count(self):
        if not self.index.serverless:
            await self.index.client.indices.refresh(
                index=self.index_name, ignore_unavailable=True
            )
        result = await self.index.client.count(
            index=self.index_name, ignore_unavailable=True
        )
        return result["count"]

    def _prefix(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        return f"[Connector id: {self.id}, index name: {self.index_name}]"

    def _extra(self):
        return {
            "labels.connector_id": self.id,
            "labels.index_name": self.index_name,
            "labels.service_type": self.service_type,
        }


IDLE_JOBS_THRESHOLD = 60 * 5  # 5 minutes
# A streaming job reports every few seconds, after this long without a report its worker is gone.
STALE_STREAMING_JOB_THRESHOLD = 60


def _seconds(threshold):
    """Elasticsearch date math takes whole seconds."""
    return f"{math.ceil(threshold)}s"


class SyncJobIndex(ESIndex):
    """
    Represents Elasticsearch index for sync jobs

    Args:
        elastic_config (dict): Elasticsearch configuration and credentials
    """

    def __init__(self, elastic_config):
        super().__init__(index_name=JOBS_INDEX, elastic_config=elastic_config)
        self._streaming_store = None

    async def streaming_store(self):
        """Decided once per connection, so a streaming job is never written both ways."""
        if self._streaming_store is None:
            self._streaming_store = await streaming_job_store(self)
        return self._streaming_store

    def _create_object(self, doc_source):  # pyright: ignore[reportIncompatibleMethodOverride]
        """
        Args:
            doc_source (dict): A raw Elasticsearch document
        Returns:
            SyncJob
        """
        klass = (
            StreamingJob
            if doc_source.get("_source", {}).get("job_type") == JobType.STREAMING.value
            else SyncJob
        )
        return klass(self, doc_source=doc_source)

    async def streaming_job(self, connector_id):
        """The streaming job of a connector, `None` if it has none."""
        store = await self.streaming_store()
        doc = await store.fetch(streaming_job_id(connector_id))
        return None if doc is None else StreamingJob(self, doc)

    async def streaming_jobs(self, connector_ids):
        """The streaming jobs of the connectors, read by id so they are current."""
        if not connector_ids:
            return
        store = await self.streaming_store()
        for doc in await store.fetch_many(
            [streaming_job_id(connector_id) for connector_id in connector_ids]
        ):
            yield StreamingJob(self, doc)

    async def create_streaming_job(self, connector):
        """Creates the streaming job of the connector unless it exists. Returns the job and whether this call created it."""
        store = await self.streaming_store()
        created = await store.create(connector)
        job = await self.streaming_job(connector.id)
        if job is None:
            msg = f"The streaming job of connector {connector.id} was deleted right after it was created"
            raise DocumentNotFoundError(msg)
        return job, created

    async def create(self, connector, trigger_method, job_type):
        if self.feature_use_connectors_api:
            response = await self.api.connector_sync_job_create(
                connector_id=connector.id,
                trigger_method=trigger_method.value,
                job_type=job_type.value,
            )
            return response["id"]
        else:
            filtering = connector.filtering.get_active_filter().transform_filtering()
            index_name = connector.index_name

            if job_type == JobType.ACCESS_CONTROL:
                index_name = f"{ACCESS_CONTROL_INDEX_PREFIX}{index_name}"

            job_def = {
                "connector": {
                    "id": connector.id,
                    "filtering": filtering,
                    "index_name": index_name,
                    "language": connector.language,
                    "pipeline": connector.pipeline.data,
                    "service_type": connector.service_type,
                    "configuration": connector.configuration.to_dict(),
                },
                "trigger_method": trigger_method.value,
                "job_type": job_type.value,
                "status": JobStatus.PENDING.value,
                INDEXED_DOCUMENT_COUNT: 0,
                INDEXED_DOCUMENT_VOLUME: 0,
                DELETED_DOCUMENT_COUNT: 0,
                "created_at": iso_utc(),
                "last_seen": iso_utc(),
            }
            api_response = await self.index(job_def)

            return api_response["_id"]

    async def pending_jobs(self, connector_ids, job_types):
        if not job_types:
            return
        if not isinstance(job_types, list):
            job_types = [str(job_types)]
        query = {
            "bool": {
                "must": [
                    {
                        "terms": {
                            "status": [
                                JobStatus.PENDING.value,
                                JobStatus.SUSPENDED.value,
                            ]
                        }
                    },
                    {"terms": {"connector.id": connector_ids}},
                    {"terms": {"job_type": job_types}},
                ]
            }
        }
        sort = [{"created_at": Sort.ASC.value}]
        async for job in self.get_all_docs(query=query, sort=sort):
            yield job

    async def orphaned_idle_jobs(self, connector_ids):
        query = {
            "bool": {
                "must_not": {"terms": {"connector.id": connector_ids}},
                "filter": [
                    {
                        "terms": {
                            "status": [
                                JobStatus.IN_PROGRESS.value,
                                JobStatus.CANCELING.value,
                            ]
                        }
                    }
                ],
            }
        }
        async for job in self.get_all_docs(query=query):
            yield job

    async def idle_jobs(self, connector_ids, threshold=IDLE_JOBS_THRESHOLD):
        query = {
            "bool": {
                "filter": [
                    {"terms": {"connector.id": connector_ids}},
                    {
                        "terms": {
                            "status": [
                                JobStatus.IN_PROGRESS.value,
                                JobStatus.CANCELING.value,
                            ]
                        }
                    },
                    {"range": {"last_seen": {"lte": f"now-{_seconds(threshold)}"}}},
                ],
                # A streaming job without a worker is taken over when its lease has run out.
                "must_not": [{"term": {"job_type": JobType.STREAMING.value}}],
            }
        }

        async for job in self.get_all_docs(query=query):
            if job.lease_timeout <= threshold or job.abandoned(threshold):
                yield job

    async def _has_jobs(self, connector_id, job_types, statuses, extra_filters=()):
        # The answer decides whether two jobs may write at the same time, so it can't come from a stale search.
        await self.client.indices.refresh(
            index=self.index_name, expand_wildcards="hidden"
        )
        query = {
            "bool": {
                "filter": [
                    {"term": {"connector.id": connector_id}},
                    {"terms": {"job_type": [t.value for t in job_types]}},
                    {"terms": {"status": [s.value for s in statuses]}},
                    *extra_filters,
                ]
            }
        }
        async for _ in self.get_all_docs(query=query, page_size=1):
            return True
        return False

    async def content_sync_waiting_or_running(self, connector_id):
        return await self._has_jobs(
            connector_id,
            (JobType.FULL, JobType.INCREMENTAL),
            (
                JobStatus.PENDING,
                JobStatus.SUSPENDED,
                JobStatus.IN_PROGRESS,
                JobStatus.CANCELING,
            ),
        )

    async def streaming_sync_running(
        self, connector_id, threshold=STALE_STREAMING_JOB_THRESHOLD
    ):
        statuses = (JobStatus.IN_PROGRESS, JobStatus.CANCELING)
        if await self._has_jobs(
            connector_id,
            (JobType.STREAMING,),
            statuses,
            [{"range": {"last_seen": {"gt": f"now-{_seconds(threshold)}"}}}],
        ):
            return True
        # A worker that declared a longer timeout than this service uses still holds its lease.
        query = {
            "bool": {
                "filter": [
                    {"term": {"connector.id": connector_id}},
                    {"term": {"job_type": JobType.STREAMING.value}},
                    {"terms": {"status": [s.value for s in statuses]}},
                ]
            }
        }
        async for job in self.get_all_docs(query=query):
            if job.lease_timeout > threshold and not job.abandoned(threshold):
                return True
        return False
