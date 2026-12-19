#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""
`SyncOrchestrator` is orchestrating a sync by:

- creating a queue
- launching a `Extractor`, a wrapper on the top of the documents' generator
- launching a `Sink`, a class that aggregates documents and run the bulk API


                  SyncOrchestrator.async_bulk(generator)
                               |
                               |
Elasticsearch <== Sink <== queue <== Extractor <== generator

"""

import asyncio
import copy
import functools
import logging
import re
import time
from collections import deque

from connectors_sdk.filtering.basic_rule import BasicRuleEngine, parse
from connectors_sdk.filtering.validation import Filter
from connectors_sdk.logger import logger, tracer
from connectors_sdk.source import STREAM_FIELD, Checkpoint, StreamTruncated
from connectors_sdk.utils import (
    iso_utc,
)
from elastic_transport import JsonSerializer

from connectors.checkpoints import SNAPSHOT_FIELD
from connectors.config import (
    DEFAULT_CHUNK_MAX_MEM_SIZE,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_CONCURRENT_DOWNLOADS,
    DEFAULT_DISPLAY_EVERY,
    DEFAULT_ELASTICSEARCH_MAX_RETRIES,
    DEFAULT_ELASTICSEARCH_RETRY_INTERVAL,
    DEFAULT_MAX_CONCURRENCY,
    DEFAULT_MAX_TEXT_DOCUMENT_SIZE,
    DEFAULT_QUEUE_MAX_MEM_SIZE,
    DEFAULT_QUEUE_MAX_SIZE,
    DEFAULT_QUEUE_REFRESH_INTERVAL,
    DEFAULT_QUEUE_REFRESH_TIMEOUT,
)
from connectors.es import TIMESTAMP_FIELD
from connectors.es.management_client import ESManagementClient
from connectors.fencing import VERSION_CONFLICT, VERSION_TYPE, StaleWriteError
from connectors.protocol import JobType
from connectors.protocol.connectors import (
    DELETED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_VOLUME,
)
from connectors.rejections import DOCUMENT_TOO_LARGE
from connectors.utils import (
    ConcurrentTasks,
    Counters,
    ErrorMonitor,
    MemQueue,
    RetryStrategy,
    WindowedErrorMonitor,
    aenumerate,
    get_size,
    sanitize,
    time_to_sleep_between_retries,
)

__all__ = ["SyncOrchestrator"]
EXTRACTOR_ERROR = "EXTRACTOR_ERROR"
END_DOCS = "END_DOCS"

OP_INDEX = "index"
OP_DELETE = "delete"
OP_CREATE = "create"
OP_UPDATE = "update"
OP_UNKNOWN = "operation_unknown"
CANCELATION_TIMEOUT = 5

# counter keys
BIN_DOCS_DOWNLOADED = "binary_docs_downloaded"
BULK_OPERATIONS = "bulk_operations"
BULK_RESPONSES = "bulk_item_responses"
CREATES_QUEUED = "doc_creates_queued"
UPDATES_QUEUED = "doc_updates_queued"
DELETES_QUEUED = "doc_deletes_queued"
DOCS_EXTRACTED = "docs_extracted"
DOCS_FILTERED = "docs_filtered"
DOCS_SKIPPED = "docs_skipped"
DOCS_DROPPED = "docs_dropped"
DOCS_DROPPED_TOO_LARGE = "docs_dropped_too_large"
ID_MISSING = "_ids_missing"
RESULT_ERROR = "result_errors"
RESULT_SUCCESS = "result_successes"
RESULT_UNDEFINED = "results_undefined"
ID_CHANGED_AFTER_REQUEST = "_ids_changed_after_request"
ID_DUPLICATE = "_id_duplicates"

# Successful results according to the docs: https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-bulk.html#bulk-api-response-body
SUCCESSFUL_RESULTS = ("created", "deleted", "updated", "noop")

# Per-item bulk failures that should be retried (aligned with TransientElasticsearchRetrier).
TRANSIENT_ITEM_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
# The per-item bulk failure that says the document is at fault, and skipping it is right.
REJECTED_ITEM_STATUS_CODE = 400
# Per-item bulk failures that say the index can't be written, which skipping documents does not fix.
INDEX_NOT_WRITABLE_STATUS_CODES = frozenset({401, 403, 404})
# The same, answered with another status.
INDEX_NOT_WRITABLE_ERROR_TYPES = frozenset(
    {
        "index_closed_exception",
        "index_not_found_exception",
        "security_exception",
        "cluster_block_exception",
    }
)
MISSING_PIPELINE_REASON = re.compile(r"pipeline with id \[.*\] does not exist")
# Seconds between two progress lines of a streaming sync.
STREAMING_PROGRESS_INTERVAL = 60

# Reuse the same serializer the elasticsearch client uses to send bulk
# requests, so the cap check below sees byte-for-byte the wire payload
# (incl. its `default()` handling for `datetime`/`UUID`/`Decimal`).
_BULK_JSON_SERIALIZER = JsonSerializer()


def get_mib_size(obj):
    """Returns the size of ob in MiB"""
    return round(get_size(obj) / (1024 * 1024), 2)


class UnsupportedJobType(Exception):
    pass


class ForceCanceledError(Exception):
    pass


class ContentIndexDoesNotExistError(Exception):
    pass


class ElasticsearchOverloadedError(Exception):
    def __init__(self, cause=None):
        msg = "Connector was unable to ingest data into overloaded Elasticsearch. Make sure Elasticsearch instance is healthy, has enough resources and content index is healthy."
        super().__init__(msg)
        self.__cause__ = cause


class BulkItemsFailedError(Exception):
    """Operations still failed after the retries with a status that does not say the document is at fault."""


class DocumentIngestionError(Exception):
    pass


class IndexNotWritableError(Exception):
    pass


class IndexFieldLimitExceededError(DocumentIngestionError):
    pass


# Elasticsearch rejects any document that would add a new field once the index
# reached `index.mapping.total_fields.limit`, e.g. "Limit of total fields [1000]
# has been exceeded while adding new fields [2]".
FIELD_LIMIT_ERROR_REASON = "Limit of total fields"


def is_destination_error(status, error):
    """Checks whether a bulk item failed for a reason every other document of the sync would fail for too."""
    if status in INDEX_NOT_WRITABLE_STATUS_CODES:
        return True
    if not isinstance(error, dict):
        return False
    return error.get("type") in INDEX_NOT_WRITABLE_ERROR_TYPES or bool(
        MISSING_PIPELINE_REASON.search(str(error.get("reason", "")))
    )


def is_field_limit_error(error):
    """Checks whether a bulk item error (or any of its causes) was raised because
    the index reached its mapping total fields limit."""
    while isinstance(error, dict):
        if FIELD_LIMIT_ERROR_REASON in str(error.get("reason", "")):
            return True
        error = error.get("caused_by")
    return False


class Sink:
    """Send bulk operations in batches by consuming a queue.

    This class runs a coroutine that gets operations out of a `queue` and collects them to
    build and send bulk requests using a `client`

    Arguments:

    - `client` -- an instance of `connectors.es.ESManagementClient`
    - `queue` -- an instance of `asyncio.Queue` to pull docs from
    - `chunk_size` -- a maximum number of operations to send per request
    - `pipeline` -- ingest pipeline settings to pass to the bulk API
    - `chunk_mem_size` -- a maximum size in MiB for each bulk request
    - `max_concurrency` -- a maximum number of concurrent bulk requests
    - `max_text_document_size` -- hard per-document cap in MiB for docs
      whose `doc` body has no `_attachment` key, measured against the
      serialized bulk-op JSON. Must be ``>= 0``; ``0`` and ``None`` disable
      the cap. Binary attachments (any doc carrying an `_attachment` key)
      are governed by ``service.max_file_download_size``.
    - `checkpoints` -- a `SyncCheckpoints` that is told about checkpoints
      taken from the queue once every operation queued before them has a
      final outcome -- default: `None`
    - `streaming` -- the source never ends, so the open batch is sent at
      every checkpoint -- default: `False`
    - `fence` -- a `WriteFence` that is checked before every bulk request and
      versions the operations -- default: `None`
    - `rejected` -- a `RejectedDocuments` that records the documents Elasticsearch
      rejects, which are skipped. Without it they only count for the error
      monitor -- default: `None`
    """

    def __init__(
        self,
        client,
        queue,
        chunk_size,
        pipeline,
        chunk_mem_size,
        max_concurrency,
        max_retries,
        retry_interval,
        error_monitor,
        logger_=None,
        enable_bulk_operations_logging=False,
        max_text_document_size=None,
        checkpoints=None,
        streaming=False,
        fence=None,
        rejected=None,
    ):
        self.client = client
        self.queue = queue
        self.checkpoints = checkpoints
        self.streaming = streaming
        self.fence = fence
        self.rejected = rejected
        self._batch_num = 0
        self._operations = 0
        # ids of every dispatched batch whose bulk request has no final outcome yet, by batch number
        self._unresolved = {}
        # checkpoints and futures waiting for the batches before them, as (batch number, operations, mark)
        self._marks = deque()
        self.chunk_size = chunk_size
        self.pipeline = pipeline
        self.chunk_mem_size = chunk_mem_size * 1024 * 1024
        self.bulk_tasks = ConcurrentTasks(max_concurrency=max_concurrency)
        self.error_monitor = error_monitor
        self.max_retries = max_retries
        self.retry_interval = retry_interval
        self.error = None
        self._logger = logger_ or logger
        self._canceled = False
        self._enable_bulk_operations_logging = enable_bulk_operations_logging
        if max_text_document_size is not None and max_text_document_size < 0:
            msg = (
                "elasticsearch.bulk.max_text_document_size must be >= 0 "
                f"(got {max_text_document_size}); use 0 to disable the cap."
            )
            raise ValueError(msg)
        self.max_text_document_size = (
            max_text_document_size * 1024 * 1024
            if max_text_document_size
            else max_text_document_size
        )
        self.counters = Counters()

    def _bulk_op(self, doc, operation=OP_INDEX):
        doc_id = doc["_id"]
        index = doc["_index"]
        action = {"_index": index, "_id": doc_id}

        if operation == OP_UPDATE:
            return [
                {operation: action},
                {"doc": doc["doc"], "doc_as_upsert": True},
            ]
        if self.fence is not None:
            # The version is set when the batch is sent, see `_version_batch`.
            action["version_type"] = VERSION_TYPE
        if operation == OP_INDEX:
            return [{operation: action}, doc["doc"]]
        if operation == OP_DELETE:
            return [{operation: action}]

        raise TypeError(operation)

    @tracer.start_as_current_span("_bulk API call", slow_log=1.0)
    async def _batch_bulk(self, operations, stats):
        task_num = len(self.bulk_tasks)

        if self._logger.isEnabledFor(logging.DEBUG):
            self._logger.debug(
                f"Task {task_num} - Sending a batch of {len(operations)} ops -- {get_mib_size(operations)}MiB"
            )

        res = await self._bulk_insert_with_transient_item_retries(
            operations, self.pipeline["name"]
        )
        ids_to_ops = self._map_id_to_op(operations)
        # `_process_bulk_response` can raise mid-response, so log failures and
        # populate stats in `finally` to still count already-accepted docs.
        try:
            await self._process_bulk_response(
                res,
                ids_to_ops,
                do_log=self._enable_bulk_operations_logging,
                operations=operations,
            )
        finally:
            # Recorded rejections are logged by the record.
            if res.get("errors") and self.rejected is None:
                for item in res["items"]:
                    for op, data in item.items():
                        if "error" in data:
                            self._logger.error(
                                f"operation {op} failed for doc {data['_id']}, {data['error']}"
                            )
            self._populate_stats(stats, res)

        return res

    def _version_batch(self, batch):
        """Gives the operations of a batch one version, so a retry of some of them is not older than the rest."""
        if self.fence is None:
            return
        version = self.fence.version()
        for line in batch:
            if len(line) != 1:
                continue
            (action,) = line.values()
            if isinstance(action, dict) and action.get("version_type") == VERSION_TYPE:
                action["version"] = version

    def _map_id_to_op(self, operations):
        """
        Takes operations like: [{operation: {"_index": index, "_id": doc_id}}, doc["doc"]]
        and turns them into { doc_id : operation }
        """
        result = {}
        for entry in operations:
            if len(entry.keys()) == 1:  # only looking at "operation" entries
                for op, doc in entry.items():
                    if (
                        isinstance(doc, dict)
                        and "_id" in doc.keys()
                        and "_index" in doc.keys()
                    ):  # avoiding update bulk extra entries
                        result[doc["_id"]] = op
        return result

    def _split_operations(self, operations):
        """Groups flat bulk lines into one entry per action (delete: 1 line,
        index/update: 2 lines), in request order."""
        entries = []
        i = 0
        while i < len(operations):
            size = 1 if OP_DELETE in operations[i] else 2
            entries.append(operations[i : i + size])
            i += size
        return entries

    def _bulk_item_doc_id(self, item):
        for action in (OP_INDEX, OP_DELETE, OP_CREATE, OP_UPDATE):
            if action in item:
                return item[action].get("_id")
        return None

    def _retry_positions(self, entries, failed):
        """Adds later operations on the failed ids, so that a retry cannot overwrite a newer operation."""
        first_failure = {}
        for i in failed:
            first_failure.setdefault(self._bulk_item_doc_id(entries[i][0]), i)
        return [
            i
            for i, entry in enumerate(entries)
            if first_failure.get(self._bulk_item_doc_id(entry[0]), len(entries)) <= i
        ]

    def _is_transient_item_failure(self, item):
        for action in (OP_INDEX, OP_DELETE, OP_CREATE, OP_UPDATE):
            if action not in item:
                continue
            status = item[action].get("status")
            if status in TRANSIENT_ITEM_STATUS_CODES:
                return True
            error = item[action].get("error")
            if (
                self.rejected is not None
                and error is not None
                and status != REJECTED_ITEM_STATUS_CODE
                and not is_destination_error(status, error)
            ):
                return True
        return False

    def _failed_items_error(self, items):
        """What fails the sync for operations that still fail after the retries."""
        failures = [
            result
            for item in items
            if self._is_transient_item_failure(item)
            for result in item.values()
        ]
        statuses = sorted({str(result.get("status")) for result in failures})
        msg = (
            f"{len(failures)} operations still failed after {self.max_retries} retries "
            f"with status {', '.join(statuses)}. Last error: {failures[-1].get('error')}"
        )
        if all(
            result.get("status") in TRANSIENT_ITEM_STATUS_CODES for result in failures
        ):
            return ElasticsearchOverloadedError(RuntimeError(msg))
        return BulkItemsFailedError(msg)

    def _bulk_response_from_items(self, items):
        errors = False
        for item in items:
            for action in (OP_INDEX, OP_DELETE, OP_CREATE, OP_UPDATE):
                if action in item and "error" in item[action]:
                    errors = True
                    break
            if errors:
                break
        return {"items": items, "errors": errors}

    async def _bulk_insert(self, operations, pipeline_name):
        if self.fence is None:
            return await self.client.bulk_insert(operations, pipeline_name)
        res = await self.client.bulk_insert(
            operations, pipeline_name, before_send=self.fence.check
        )
        for item in res.get("items", []):
            for op, result in item.items():
                error = result.get("error")
                if (
                    op in (OP_INDEX, OP_DELETE)
                    and result.get("status") == 409
                    and isinstance(error, dict)
                    and error.get("type") == VERSION_CONFLICT
                ):
                    raise StaleWriteError(result.get("_id"), error.get("reason"))
        return res

    def _document_of(self, entries, position, doc_id):
        """The document an item of a bulk response answers. An id can repeat in a request, so the item is matched by its place."""
        if position < len(entries):
            entry = entries[position]
            action = entry[0].get(OP_INDEX) if len(entry) == 2 else None
            if isinstance(action, dict) and action.get("_id") == doc_id:
                return entry[1]
        return None

    async def _bulk_insert_with_transient_item_retries(self, operations, pipeline_name):
        res = await self._bulk_insert(operations, pipeline_name)
        items = list(res.get("items", []))
        entries = self._split_operations(operations)

        # Bulk response items are returned in request order, so items are
        # correlated by position (document ids may repeat within a batch).
        if len(entries) == len(items):
            for attempt in range(1, self.max_retries + 1):
                failed = [
                    i
                    for i, item in enumerate(items)
                    if self._is_transient_item_failure(item)
                ]
                if not failed:
                    break

                self._logger.warning(
                    f"Retrying {len(failed)} document(s) with transient bulk item failures "
                    f"(attempt {attempt}/{self.max_retries})"
                )
                await asyncio.sleep(
                    time_to_sleep_between_retries(
                        RetryStrategy.LINEAR_BACKOFF, self.retry_interval, attempt
                    )
                )

                retried = self._retry_positions(entries, failed)
                retry_ops = [line for i in retried for line in entries[i]]
                retry_items = (await self._bulk_insert(retry_ops, pipeline_name)).get(
                    "items", []
                )
                if len(retry_items) != len(retried):
                    break
                for i, item in zip(retried, retry_items, strict=True):
                    items[i] = item

            still_failing = [
                self._bulk_item_doc_id(item)
                for item in items
                if self._is_transient_item_failure(item)
            ]
            if still_failing and (
                self.checkpoints is not None or self.rejected is not None
            ):
                # Dropping them would move the checkpoint past changes that were never applied.
                raise self._failed_items_error(items)
            if still_failing:
                self._logger.warning(
                    f"Dropping {len(still_failing)} document(s) after transient bulk item "
                    f"retries were exhausted: {still_failing}"
                )

        return self._bulk_response_from_items(items)

    async def _process_bulk_response(
        self, res, ids_to_ops, do_log=False, operations=None
    ):
        entries = self._split_operations(operations or [])
        for position, item in enumerate(res.get("items", [])):
            if OP_INDEX in item:
                action_item = OP_INDEX
            elif OP_DELETE in item:
                action_item = OP_DELETE
            elif OP_CREATE in item:
                action_item = OP_CREATE
            elif OP_UPDATE in item:
                action_item = OP_UPDATE
            else:
                # Should only happen, if the _bulk API changes
                # Unlikely, but as this functionality could be used for audits we want to detect changes fast
                if do_log:
                    self._logger.error(
                        f"Unknown action item returned from _bulk API for item {item}"
                    )
                self.counters.increment(OP_UNKNOWN, namespace=BULK_RESPONSES)
                continue

            self.counters.increment(action_item, namespace=BULK_RESPONSES)
            doc_id = item[action_item].get("_id")
            if doc_id is None:
                # Should only happen, if the _bulk API changes
                # Unlikely, but as this functionality could be used for audits we want to detect changes fast
                if do_log:
                    self._logger.error(f"Could not retrieve '_id' for document {item}")
                self.counters.increment(ID_MISSING, namespace=BULK_RESPONSES)
                continue

            result = item[action_item].get("result")

            requested_op = ids_to_ops.get(doc_id, None)
            if requested_op is None:
                # This ID wasn't in the request we sent, meaning that the ID was changed (probably via pipeline).
                self.counters.increment(
                    ID_CHANGED_AFTER_REQUEST, namespace=BULK_RESPONSES
                )
            elif action_item != OP_UPDATE and result == "updated":
                # This means we sent an `index` op, but didn't create a new doc. This could mean that there was a
                # doc with this ID in the index before this sync, OR that this ID showed up more than once during
                # this sync.
                self.counters.increment(ID_DUPLICATE, namespace=BULK_RESPONSES)

            if result == "noop":
                # This means that whatever the requested op was, nothing happened. This is most likely to mean
                # that the document was dropped during the ingest pipeline
                self.counters.increment(DOCS_DROPPED, namespace=BULK_RESPONSES)

            successful_result = result in SUCCESSFUL_RESULTS or (
                # A checkpointing source deletes by id without knowing whether the document exists.
                self.checkpoints is not None
                and action_item == OP_DELETE
                and result == "not_found"
            )
            if self.checkpoints is not None and action_item != OP_DELETE:
                if successful_result and result != "noop":
                    self.checkpoints.written()
                else:
                    self.checkpoints.unwritten(doc_id)
            if not successful_result:
                if "error" in item[action_item]:
                    error = item[action_item].get("error")
                    message = f"Failed to execute '{action_item}' on document with id '{doc_id}'. Error: {error}"
                    if self.error_monitor.enabled and is_field_limit_error(error):
                        # Every following document that adds a new field would be
                        # dropped as well, so fail the sync instead of letting it
                        # complete with silently missing documents. Like the error
                        # monitor thresholds, this is skipped when the monitor is disabled.
                        self.counters.increment(RESULT_ERROR, namespace=BULK_RESPONSES)
                        msg = (
                            f"Index '{item[action_item].get('_index')}' reached its mapping total fields limit, "
                            "so documents adding new fields are being rejected. Reduce the number of synced fields "
                            "(e.g. with sync rules or an ingest pipeline) or increase the "
                            f"'index.mapping.total_fields.limit' index setting. {message}"
                        )
                        raise IndexFieldLimitExceededError(msg)
                    if self.rejected is not None:
                        status = item[action_item].get("status")
                        if is_destination_error(status, error):
                            msg = f"Index '{item[action_item].get('_index')}' can't be written. {message}"
                            raise IndexNotWritableError(msg)
                        if status != REJECTED_ITEM_STATUS_CODE:
                            raise self._failed_items_error([item])
                        document = self._document_of(entries, position, doc_id)
                        self.rejected.add(
                            doc_id,
                            action_item,
                            (document or {}).get(STREAM_FIELD),
                            error,
                            status,
                            document=document,
                        )
                    self.error_monitor.track_error(DocumentIngestionError(message))
                    if do_log:
                        self._logger.debug(message)
                    self.counters.increment(RESULT_ERROR, namespace=BULK_RESPONSES)
                else:
                    message = f"Executed '{action_item}' on document with id '{doc_id}', but got non-successful result: {result}"
                    self.error_monitor.track_error(DocumentIngestionError(message))
                    if do_log:
                        self._logger.debug(message)
                    self.counters.increment(RESULT_UNDEFINED, namespace=BULK_RESPONSES)
            else:
                self.error_monitor.track_success()
                if do_log:
                    self._logger.debug(
                        f"Successfully executed '{action_item}' on document with id '{doc_id}'. Result: {result}"
                    )
                self.counters.increment(RESULT_SUCCESS)

    def _populate_stats(self, stats, res):
        for item in res["items"]:
            for op, data in item.items():
                # "result" is only present in successful operations
                if "result" not in data or (
                    op == OP_DELETE and data["result"] == "not_found"
                ):
                    if data["_id"] in stats[op]:
                        del stats[op][data["_id"]]
                    else:
                        self._logger.debug(
                            f"Document {data['_id']} not in stats for operation: {op}"
                        )

        self.counters.increment(
            INDEXED_DOCUMENT_COUNT, len(stats[OP_INDEX]) + len(stats[OP_UPDATE])
        )
        self.counters.increment(
            INDEXED_DOCUMENT_VOLUME,
            sum(stats[OP_INDEX].values()) + sum(stats[OP_UPDATE].values()),
        )
        self.counters.increment(DELETED_DOCUMENT_COUNT, len(stats[OP_DELETE]))

        self._logger.debug(
            f"Sink stats - no. of docs indexed: {self.counters.get(INDEXED_DOCUMENT_COUNT)}, volume of docs indexed: {round(self.counters.get(INDEXED_DOCUMENT_VOLUME))} bytes, no. of docs deleted: {self.counters.get(DELETED_DOCUMENT_COUNT)}"
        )

    def force_cancel(self):
        self._canceled = True

    async def fetch_doc(self):
        if self._canceled:
            raise ForceCanceledError

        return await self.queue.get()

    async def _wait_for_ids(self, ids):
        """Holds a batch back while an earlier batch still works on one of its ids, so that operations on an id are applied in emission order."""
        while any(not ids.isdisjoint(other) for other in self._unresolved.values()):
            self.bulk_tasks.raise_any_exception()
            await asyncio.wait(
                self.bulk_tasks.tasks, return_when=asyncio.FIRST_COMPLETED
            )

    async def _resolve_batch(self, batch_num, operations, stats):
        # A batch that raises stays unresolved, which keeps every later mark unacknowledged.
        try:
            res = await self._batch_bulk(operations, stats)
        except Exception as e:
            self._fail_waiters(e)
            raise
        del self._unresolved[batch_num]
        self._acknowledge()
        return res

    def _fail_waiters(self, error):
        """Whoever waits for the queue to settle would wait forever once a batch failed."""
        for _, _, mark in self._marks:
            if isinstance(mark, asyncio.Future) and not mark.done():
                mark.set_exception(error)

    def _acknowledge(self):
        resolved = min(self._unresolved, default=self._batch_num + 1) - 1
        while self._marks and self._marks[0][0] <= resolved:
            _, operations, mark = self._marks.popleft()
            if isinstance(mark, Checkpoint):
                self.checkpoints.acknowledge(mark, operations)
            elif not mark.done():
                mark.set_result(None)

    async def run(self):
        try:
            await self._run()
        except asyncio.CancelledError:
            self._logger.info("Task is canceled, stop Sink...")
            raise
        except asyncio.QueueFull as e:
            raise ElasticsearchOverloadedError from e
        except Exception as e:
            if isinstance(e, ForceCanceledError) or self._canceled:
                self._logger.warning(
                    f"Sink did not stop within {CANCELATION_TIMEOUT} seconds of cancelation, force-canceling the task."
                )
                return
            raise

    async def _run(self):
        """Creates batches of bulk calls given a queue of items.

        An item is a (size, object) tuple. Exits when the
        item is the `END_DOCS` or `EXTRACTOR_ERROR` string.

        Bulk calls are executed concurrently with a maximum number of concurrent
        requests.
        """
        try:
            batch = []
            batch_ids = set()
            # stats is a dictionary containing stats for 3 operations. In each sub-dictionary, it is a doc id to size map.
            stats = {OP_INDEX: {}, OP_UPDATE: {}, OP_DELETE: {}}
            bulk_size = 0
            overhead_size = None

            async def _dispatch_batch():
                nonlocal batch_ids, stats, bulk_size
                await self._wait_for_ids(batch_ids)
                self._version_batch(batch)
                self._batch_num += 1
                self._unresolved[self._batch_num] = batch_ids
                await self.bulk_tasks.put(
                    functools.partial(
                        self._resolve_batch,
                        self._batch_num,
                        copy.copy(batch),
                        copy.copy(stats),
                    ),
                    name=f"Elasticsearch Sink: _bulk batch #{self._batch_num}",
                )
                batch.clear()
                batch_ids = set()
                stats = {OP_INDEX: {}, OP_UPDATE: {}, OP_DELETE: {}}
                bulk_size = 0

            while True:
                doc_size, doc = await self.fetch_doc()
                if isinstance(doc, (Checkpoint, asyncio.Future)):
                    # Whoever awaits a future needs the open batch to be sent, a checkpoint can wait for it to fill up.
                    if batch and (isinstance(doc, asyncio.Future) or self.streaming):
                        await _dispatch_batch()
                    self._marks.append(
                        (self._batch_num + bool(batch), self._operations, doc)
                    )
                    self._acknowledge()
                    # Marks can be all that arrives for a long time, a failed batch has to end the sync anyway.
                    await asyncio.sleep(0)
                    self.bulk_tasks.raise_any_exception()
                    continue
                if doc in (END_DOCS, EXTRACTOR_ERROR):
                    break
                operation = doc["_op_type"]
                doc_id = doc["_id"]
                if not doc_id:
                    self._logger.warning(f"Skip document {doc} as '_id' is missing.")
                    continue
                ops = self._bulk_op(doc, operation)
                if (
                    self.max_text_document_size
                    and operation != OP_DELETE
                    and "_attachment" not in doc["doc"]
                ):
                    # Reuse the elasticsearch client's own JSON serializer so
                    # the measured size matches the actual bulk payload on the
                    # wire, including its `default()` handling for non-JSON
                    # native types like `datetime`/`UUID`/`Decimal`.
                    serialized_size = sum(
                        len(_BULK_JSON_SERIALIZER.json_dumps(op)) for op in ops
                    )
                    if serialized_size > self.max_text_document_size:
                        self._logger.warning(
                            f"Dropping doc id={doc_id} index={doc['_index']} op={operation}: "
                            f"serialized text size {serialized_size}B exceeds "
                            f"elasticsearch.bulk.max_text_document_size "
                            f"({self.max_text_document_size}B)"
                        )
                        self.counters.increment(DOCS_DROPPED_TOO_LARGE)
                        if self.checkpoints is not None:
                            self.checkpoints.unwritten(doc_id)
                        if self.rejected is not None:
                            self.rejected.add(
                                doc_id,
                                operation,
                                doc["doc"].get(STREAM_FIELD),
                                {
                                    "type": DOCUMENT_TOO_LARGE,
                                    "reason": f"{serialized_size} bytes serialized, above elasticsearch.bulk.max_text_document_size",
                                },
                                document=doc["doc"],
                            )
                        continue
                # Flush before adding if this doc would overflow either cap.
                # `len(ops)` matches `_bulk_op`'s output (1 entry for delete,
                # 2 for index/update), so we compare prospective entry count.
                if batch and (
                    len(batch) + len(ops) > self.chunk_size
                    or bulk_size + doc_size > self.chunk_mem_size
                ):
                    await _dispatch_batch()

                if operation == OP_DELETE:
                    stats[operation][doc_id] = 0
                else:
                    # the doc_size also includes _op_type, _index and _id,
                    # which we want to exclude when calculating the size.
                    if overhead_size is None:
                        overhead = {
                            "_op_type": operation,
                            "_index": doc["_index"],
                            "_id": doc_id,
                        }
                        overhead_size = get_size(overhead)
                    stats[operation][doc_id] = max(doc_size - overhead_size, 0)
                self.counters.increment(operation, namespace=BULK_OPERATIONS)
                batch.extend(ops)
                batch_ids.add(doc_id)
                self._operations += 1
                bulk_size += doc_size

                # Also flush when this doc fills the batch up to (or past) the
                # cap, so a full batch isn't held waiting for the next doc.
                if len(batch) >= self.chunk_size or bulk_size >= self.chunk_mem_size:
                    await _dispatch_batch()

                await asyncio.sleep(0)
                self.bulk_tasks.raise_any_exception()

            await self.bulk_tasks.join(raise_on_error=True)
            if len(batch) > 0:
                self._version_batch(batch)
                self._batch_num += 1
                self._unresolved[self._batch_num] = batch_ids
                await self._resolve_batch(self._batch_num, batch, stats)
        except Exception as e:
            self.error = e
            raise


class Extractor:
    """Grabs data and adds them in the queue for the bulker.

    This class runs a coroutine that puts docs in `queue`, given a document generator.

    Arguments:
    - client: an instance of `connectors.es.ESManagementClient`
    - queue: an `asyncio.Queue` to put docs in
    - index: the target Elasticsearch index
    - filter_: an instance of `Filter` to apply on the fetched document -- default: `None`
    - sync_rules_enabled: if `True`, we apply rules -- default: `False`
    - content_extraction_enabled: if `True`, download content -- default `True`
    - display_every -- display a log every `display_every` doc -- default: `DEFAULT_DISPLAY_EVERY`
    - concurrent_downloads: -- concurrency level for downloads -- default: `DEFAULT_CONCURRENT_DOWNLOADS`
    - checkpoints: the `SyncCheckpoints` of a data source that yields checkpoints -- default: `None`
    """

    def __init__(
        self,
        client,
        queue,
        index,
        filter_=None,
        sync_rules_enabled=False,
        content_extraction_enabled=True,
        display_every=DEFAULT_DISPLAY_EVERY,
        concurrent_downloads=DEFAULT_CONCURRENT_DOWNLOADS,
        logger_=None,
        skip_unchanged_documents=False,
        checkpoints=None,
    ):
        if filter_ is None:
            filter_ = Filter()
        self.checkpoints = checkpoints
        self.client = client
        self.queue = queue
        self.index = index
        self.loop = asyncio.get_event_loop()
        self.counters = Counters()
        self.error = None
        self.filter_ = filter_
        self.basic_rule_engine = (
            BasicRuleEngine(parse(filter_.basic_rules)) if sync_rules_enabled else None
        )
        self.content_extraction_enabled = content_extraction_enabled
        self.display_every = display_every
        self.concurrent_downloads = concurrent_downloads
        self._logger = logger_ or logger
        self._canceled = False
        self.skip_unchanged_documents = skip_unchanged_documents
        self._streaming = False
        self._progress_logged_at = time.monotonic()

    async def _deferred_index(self, lazy_download, doc_id, doc, operation):
        try:
            data = await lazy_download(doit=True, timestamp=doc[TIMESTAMP_FIELD])

            if data is not None:
                self.counters.increment(BIN_DOCS_DOWNLOADED)
                data.pop("_id", None)
                data.pop(TIMESTAMP_FIELD, None)
                doc.update(data)

            doc.pop("_original_filename", None)

            await self.put_doc(
                {
                    "_op_type": operation,
                    "_index": self.index,
                    "_id": doc_id,
                    "doc": doc,
                }
            )
        except ForceCanceledError:
            raise
        except Exception as ex:
            self._logger.error(
                f"Failed to do deferred index operation for doc {doc_id}: {ex}"
            )
            if self.checkpoints is not None:
                self.checkpoints.unwritten(doc_id)

    def force_cancel(self):
        self._canceled = True

    async def put_doc(self, doc):
        if self._canceled:
            raise ForceCanceledError

        await self.queue.put(doc)

    async def _sanitize(self, generator):
        async for item in generator:
            if isinstance(item, (Checkpoint, StreamTruncated)):
                yield item
            else:
                doc, *other = item
                yield (sanitize(doc), *other)

    async def run(self, generator, job_type):
        sanitized_generator = self._sanitize(generator)
        try:
            match job_type:
                case JobType.FULL | JobType.INCREMENTAL if self.checkpoints is not None:
                    await self.get_docs_incrementally(sanitized_generator)
                case JobType.STREAMING:
                    self._streaming = True
                    await self.get_docs_incrementally(sanitized_generator)
                case JobType.FULL:
                    await self.get_docs(sanitized_generator)
                case JobType.INCREMENTAL:
                    if self.skip_unchanged_documents:
                        await self.get_docs(
                            sanitized_generator, skip_unchanged_documents=True
                        )
                    else:
                        await self.get_docs_incrementally(sanitized_generator)
                case JobType.ACCESS_CONTROL:
                    await self.get_access_control_docs(sanitized_generator)
                case _:
                    raise UnsupportedJobType
        except asyncio.CancelledError:
            self._logger.info("Task is canceled, stop Extractor...")
            raise
        except asyncio.QueueFull as e:
            self._logger.error("Sync was throttled by Elasticsearch")
            # We clear the queue as we could not actually ingest anything.
            # After that we indicate that we've encountered an error
            self.queue.clear()
            await self.put_doc(EXTRACTOR_ERROR)
            self.error = ElasticsearchOverloadedError(e)
        except Exception as e:
            if isinstance(e, ForceCanceledError) or self._canceled:
                self._logger.warning(
                    f"Extractor did not stop within {CANCELATION_TIMEOUT} seconds of cancelation, force-canceling the task."
                )
                return

            self._logger.error("Document extractor failed", exc_info=True)
            await self.put_doc(EXTRACTOR_ERROR)
            self.error = e

    @tracer.start_as_current_span("get_doc call", slow_log=1.0)
    async def _decorate_with_metrics_span(self, generator):
        """Wrapper for metrics"""
        async for doc in generator:
            yield doc

    async def get_docs(self, generator, skip_unchanged_documents=False):
        """Iterate on a generator of documents to fill a queue of bulk operations for the `Sink` to consume.
        Extraction happens in a separate task, when a document contains files.

        Args:
           generator (generator): BaseDataSource child get_docs or get_docs_incrementally
           skip_unchanged_documents (bool): if True, will skip documents that have not changed since last sync
        """
        generator = self._decorate_with_metrics_span(generator)
        existing_ids = await self._load_existing_docs()

        self._logger.info("Iterating on remote documents")
        lazy_downloads = ConcurrentTasks(self.concurrent_downloads)
        download_num = 0
        try:
            async for count, doc in aenumerate(generator):
                self.counters.increment(DOCS_EXTRACTED)
                doc, lazy_download, operation = doc
                if count % self.display_every == 0:
                    self._log_progress()

                doc_id = doc.pop("_id")
                doc["id"] = doc_id

                if self.basic_rule_engine and not self.basic_rule_engine.should_ingest(
                    doc
                ):
                    self.counters.increment((DOCS_FILTERED))
                    continue

                if doc_id in existing_ids:
                    # pop out of existing_ids, so they do not get deleted
                    ts = existing_ids.pop(doc_id)

                    if (
                        skip_unchanged_documents
                        and TIMESTAMP_FIELD in doc
                        and ts == doc[TIMESTAMP_FIELD]
                    ):
                        # cancel the download
                        if (
                            self.content_extraction_enabled
                            and lazy_download is not None
                        ):
                            await lazy_download(doit=False)

                        self._logger.debug(
                            f"Skipping document with id '{doc_id}' because field '{TIMESTAMP_FIELD}' has not changed since last sync"
                        )
                        self.counters.increment(DOCS_SKIPPED)
                        continue

                    self.counters.increment(UPDATES_QUEUED)

                else:
                    self.counters.increment(CREATES_QUEUED)
                    if TIMESTAMP_FIELD not in doc:
                        doc[TIMESTAMP_FIELD] = iso_utc()

                # if we need to call lazy_download we push it in lazy_downloads
                if self.content_extraction_enabled and lazy_download is not None:
                    download_num += 1
                    await lazy_downloads.put(
                        functools.partial(
                            self._deferred_index, lazy_download, doc_id, doc, operation
                        ),
                        name=f"Extractor download #{download_num}",
                    )

                else:
                    # we can push into the queue right away
                    await self.put_doc(
                        {
                            "_op_type": operation,
                            "_index": self.index,
                            "_id": doc_id,
                            "doc": doc,
                        }
                    )
                # We try raising every loop to not miss a moment when
                # too many errors happened when downloading
                lazy_downloads.raise_any_exception()

                await asyncio.sleep(0)

            # Sit and wait until an error happens
            await lazy_downloads.join(raise_on_error=True)
        except Exception as ex:
            self._logger.error(f"Extractor failed with an error: {ex}")
            lazy_downloads.cancel()
            raise
        finally:
            # wait for all downloads to be finished
            # even if we errored out
            await lazy_downloads.join()

        await self.enqueue_docs_to_delete(existing_ids)
        await self.put_doc(END_DOCS)

    async def _load_existing_docs(self):
        start = time.time()
        self._logger.info("Collecting local document ids")

        existing_ids = {
            k: v
            async for (k, v) in self.client.yield_existing_documents_metadata(
                self.index
            )
        }

        self._logger.debug(
            f"Found {len(existing_ids)} docs in {self.index} (duration "
            f"{int(time.time() - start)} seconds) "
        )

        if self._logger.isEnabledFor(logging.DEBUG):
            self._logger.debug(
                f"Size of ids in memory is {get_mib_size(existing_ids)}MiB"
            )

        return existing_ids

    async def get_docs_incrementally(self, generator):
        """Iterate on a generator of documents to fill a queue with bulk operations for the `Sink` to consume.

        A document might be discarded if its timestamp has not changed.
        Extraction happens in a separate task, when a document contains files.
        """
        generator = self._decorate_with_metrics_span(generator)

        self._logger.info("Iterating on remote documents incrementally when possible")
        lazy_downloads = ConcurrentTasks(self.concurrent_downloads)
        num_downloads = 0
        try:
            async for count, doc in aenumerate(generator):
                if isinstance(doc, Checkpoint):
                    # Downloads queue their documents when they finish, the checkpoint has to come after them.
                    await lazy_downloads.join()
                    if doc.complete and doc.stream in self.checkpoints.stream_markers:
                        await self._delete_stale_stream_docs(doc.stream)
                    await self.put_doc(doc)
                    continue

                if isinstance(doc, StreamTruncated):
                    await lazy_downloads.join()
                    await self._delete_stream_docs(doc.stream)
                    continue

                self.counters.increment(DOCS_EXTRACTED)
                # A snapshot marks the changes it read next to its rows.
                change = len(doc) > 3 and doc[3]
                doc, lazy_download, operation = doc[:3]
                if self._progress_due(count):
                    self._log_progress()

                doc_id = doc.pop("_id")
                doc["id"] = doc_id

                if self.basic_rule_engine and not self.basic_rule_engine.should_ingest(
                    doc
                ):
                    self.counters.increment(DOCS_FILTERED)
                    if self.checkpoints is not None and (
                        not self.checkpoints.is_snapshot or change
                    ):
                        # No sweep deletes the copy from before the document stopped matching the rules: a snapshot wrote it itself, an incremental sync has none.
                        await self.put_doc(
                            {"_op_type": OP_DELETE, "_index": self.index, "_id": doc_id}
                        )
                        self.counters.increment(DELETES_QUEUED)
                    continue

                if operation == OP_INDEX:
                    self.counters.increment(CREATES_QUEUED)
                elif operation == OP_UPDATE:
                    self.counters.increment(UPDATES_QUEUED)
                elif operation == OP_DELETE:
                    self.counters.increment(DELETES_QUEUED)
                else:
                    self._logger.error(
                        f"unsupported operation {operation} for doc {doc_id}"
                    )

                if TIMESTAMP_FIELD not in doc:
                    doc[TIMESTAMP_FIELD] = iso_utc()

                if self.checkpoints is not None:
                    doc[SNAPSHOT_FIELD] = self.checkpoints.marker_of(
                        doc.get(STREAM_FIELD)
                    )

                # if we need to call lazy_download we push it in lazy_downloads
                if self.content_extraction_enabled and lazy_download is not None:
                    num_downloads += 1
                    await lazy_downloads.put(
                        functools.partial(
                            self._deferred_index, lazy_download, doc_id, doc, operation
                        ),
                        name=f"Extractor download #{num_downloads}",
                    )

                else:
                    # we can push into the queue right away
                    item = {
                        "_op_type": operation,
                        "_index": self.index,
                        "_id": doc_id,
                    }
                    if operation in (OP_INDEX, OP_UPDATE):
                        item["doc"] = doc
                    await self.put_doc(item)

                await asyncio.sleep(0)
        finally:
            # wait for all downloads to be finished
            await lazy_downloads.join()

        if self.checkpoints is not None and self.checkpoints.is_snapshot:
            await self._delete_stale_snapshot_docs()
        await self.put_doc(END_DOCS)

    async def _settled(self):
        # The sink resolves the future when everything queued so far has a final outcome.
        settled = asyncio.get_running_loop().create_future()
        await self.put_doc(settled)
        await settled

    async def _delete_stream_docs(self, stream):
        """Deletes every document of a stream the source reported as emptied."""
        await self._settled()
        # Without a refresh the search does not return the documents that were just written.
        await self.client.refresh(self.index)
        self._logger.info(f"Deleting the documents of stream '{stream}'")
        async for doc_id in self.client.yield_document_ids(
            self.index, {"term": {STREAM_FIELD: stream}}
        ):
            await self.put_doc(
                {"_op_type": OP_DELETE, "_index": self.index, "_id": doc_id}
            )
            self.counters.increment(DELETES_QUEUED)

    async def _delete_stale_stream_docs(self, stream):
        """Deletes what the snapshot the streaming job took of a stream did not see:
        documents from before it whose rows are gone."""
        query = self.checkpoints.stream_sweep_query(stream)
        if query is None:
            return
        await self._settled()
        if self.checkpoints.stream_rejected(stream):
            self._logger.warning(
                f"Not deleting documents of stream '{stream}' from before its snapshot: documents of the stream were rejected "
                "while it was taken, and an older copy can be the only one. A full sync deletes them."
            )
            return
        # Without a refresh the search still returns the old copy of a document the snapshot rewrote.
        await self.client.refresh(self.index)
        deleted = 0
        async for doc_id in self.client.yield_document_ids(self.index, query):
            await self.put_doc(
                {"_op_type": OP_DELETE, "_index": self.index, "_id": doc_id}
            )
            self.counters.increment(DELETES_QUEUED)
            deleted += 1
        self._logger.info(
            f"The snapshot of stream '{stream}' is complete, deleting {deleted} documents from before it whose rows are gone"
        )

    async def _delete_stale_snapshot_docs(self):
        """Deletes what a finished snapshot did not see: documents of completely
        enumerated streams that were not written during the snapshot."""
        await self._settled()

        if self.checkpoints.wrote_nothing():
            self._logger.warning(
                "Not deleting documents: none of the documents this sync tried to write was written"
            )
            return

        query = self.checkpoints.sweep_query()
        if query is None:
            reason = (
                "no stream was enumerated completely or too many writes failed"
                if self.checkpoints.streams
                else "the sync read no stream, check which tables or collections are selected"
            )
            self._logger.info(f"Not deleting documents: {reason}")
            return

        # Without a refresh the search still returns the old copy of a document this sync rewrote.
        await self.client.refresh(self.index)
        unmarked = await self.client.count_documents(
            self.index, {"bool": {"must_not": [{"exists": {"field": SNAPSHOT_FIELD}}]}}
        )
        if unmarked:
            self._logger.warning(
                f"{unmarked} documents have no '{SNAPSHOT_FIELD}' field and are never deleted by a full sync. "
                "They were written before the field existed or by an ingest pipeline that removes it"
            )
        snapshot_id = self.checkpoints.snapshot_id
        if (
            self.checkpoints.expects_snapshot_documents()
            and await self.client.count_documents(
                self.index, {"term": {SNAPSHOT_FIELD: snapshot_id}}
            )
            == 0
        ):
            self._logger.error(
                f"Not deleting documents: none of them has '{SNAPSHOT_FIELD}' set to '{snapshot_id}', "
                "check that the ingest pipeline keeps this field"
            )
            return

        kept = self.checkpoints.unwritten_ids
        async for doc_id in self.client.yield_document_ids(self.index, query):
            if doc_id in kept:
                continue
            await self.put_doc(
                {"_op_type": OP_DELETE, "_index": self.index, "_id": doc_id}
            )
            self.counters.increment(DELETES_QUEUED)

    async def get_access_control_docs(self, generator):
        """Iterate on a generator of access control documents to fill a queue with bulk operations for the `Sink` to consume.

        A document might be discarded if its timestamp has not changed.
        """
        self._logger.info("Starting access control doc lookups")
        generator = self._decorate_with_metrics_span(generator)

        existing_ids = await self._load_existing_docs()

        if self._logger.isEnabledFor(logging.DEBUG):
            self._logger.debug(
                f"Size of {len(existing_ids)} access control document ids  in memory is {get_mib_size(existing_ids)}MiB"
            )

        async for doc in generator:
            self.counters.increment(DOCS_EXTRACTED)
            doc, _, _ = doc
            if self.counters.get(DOCS_EXTRACTED) % self.display_every == 0:
                self._log_progress()

            doc_id = str(doc.pop("_id")).lower()
            doc["id"] = doc_id
            doc_exists = doc_id in existing_ids

            if doc_exists:
                last_update_timestamp = existing_ids.pop(doc_id)
                doc_not_updated = (
                    TIMESTAMP_FIELD in doc
                    and last_update_timestamp == doc[TIMESTAMP_FIELD]
                )

                if doc_not_updated:
                    self.counters.increment(DOCS_SKIPPED)
                    continue

                self.counters.increment(UPDATES_QUEUED)

                operation = OP_UPDATE
            else:
                self.counters.increment(CREATES_QUEUED)

                if TIMESTAMP_FIELD not in doc:
                    doc[TIMESTAMP_FIELD] = iso_utc()

                operation = OP_INDEX

            await self.put_doc(
                {
                    "_op_type": operation,
                    "_index": self.index,
                    "_id": doc_id,
                    "doc": doc,
                }
            )
            await asyncio.sleep(0)

        await self.enqueue_docs_to_delete(existing_ids)
        await self.put_doc(END_DOCS)

    async def enqueue_docs_to_delete(self, existing_ids):
        self._logger.debug(f"Delete {len(existing_ids)} docs from index '{self.index}'")
        for doc_id in existing_ids.keys():
            await self.put_doc(
                {
                    "_op_type": OP_DELETE,
                    "_index": self.index,
                    "_id": doc_id,
                }
            )
            self.counters.increment(DELETES_QUEUED)

    def _progress_due(self, count):
        if not self._streaming:
            return count % self.display_every == 0
        # A streaming sync never ends, a line per `display_every` documents would never end either.
        now = time.monotonic()
        if now - self._progress_logged_at < STREAMING_PROGRESS_INTERVAL:
            return False
        self._progress_logged_at = now
        return True

    def _log_progress(
        self,
    ):
        self._logger.info(
            "Sync progress -- "
            f"extracted: {self.counters.get(DOCS_EXTRACTED)} | "
            f"filtered: {self.counters.get(DOCS_FILTERED)} | "
            f"skipped: {self.counters.get(DOCS_SKIPPED)} | "
            f"created: {self.counters.get(CREATES_QUEUED)} | "
            f"updated: {self.counters.get(UPDATES_QUEUED)} | "
            f"deleted: {self.counters.get(DELETES_QUEUED)}"
        )


class ContentIndexNameInvalid(Exception):
    pass


class AsyncBulkRunningError(Exception):
    pass


class SyncOrchestrator:
    """This class is the sync orchestrator.

    It does the following in `async_bulk`

    - grabs all ids on Elasticsearch for the index
    - creates a MemQueue to hold documents to stream
    - runs a `Extractor` (producer) and a `Sink` (consumer) against the queue
    - once they are both over, returns totals
    """

    def __init__(self, elastic_config, logger_=None):
        self._logger = logger_ or logger
        self._logger.debug(f"SyncOrchestrator connecting to {elastic_config['host']}")
        self.es_management_client = ESManagementClient(elastic_config)
        self.loop = asyncio.get_event_loop()
        self._extractor = None
        self._extractor_task = None
        self._sink = None
        self._sink_task = None
        self.error = None
        self.canceled = False
        self._error_monitor_config = elastic_config.get("bulk", {}).get(
            "error_monitor", {}
        )
        # Unpack as kwargs; passing the dict positionally would bind it to
        # `enabled` and silently default every threshold.
        self.error_monitor = ErrorMonitor(
            **{
                key: value
                for key, value in self._error_monitor_config.items()
                if key != "error_window_seconds"
            }
        )

    async def close(self):
        await self.es_management_client.close()
        await self.cancel()

    async def has_active_license_enabled(self, license_):
        # TODO: think how to make it not a proxy method to the client
        return await self.es_management_client.has_active_license_enabled(license_)

    def extract_index_or_alias(self, get_index_response, expected_index_name):
        return None

    async def prepare_content_index(self, index_name, language_code=None):
        """Creates the index, given a mapping/settings if it does not exist."""
        self._logger.debug(f"Checking index {index_name}")

        index = await self.es_management_client.get_index_or_alias(
            index_name, ignore_unavailable=True
        )

        if index:
            self._logger.debug(f"{index_name} exists")
            await self.es_management_client.ensure_content_index_id_mapping(index_name)
        else:
            # Create a new index
            self._logger.info(f"Creating content index: {index_name}")
            await self.es_management_client.create_content_index(
                index_name, language_code
            )
            self._logger.info(f"Content index successfully created:  {index_name}")

    async def prepare_checkpoint_fields(self, index_name):
        await self.es_management_client.ensure_checkpoint_fields_mapping(index_name)

    async def keep_delete_versions(self, index_name, seconds):
        """A write of a worker that lost its job is rejected on a deleted document for as long as the index keeps the version of the delete."""
        try:
            raised = await self.es_management_client.ensure_gc_deletes(
                index_name, seconds
            )
        except Exception as e:
            self._logger.warning(
                f"Could not raise index.gc_deletes of '{index_name}' to {seconds} seconds: {e}"
            )
            return
        if raised:
            self._logger.info(
                f"Raised index.gc_deletes of {', '.join(raised)} to {seconds} seconds"
            )

    def done(self):
        """
        An async task (which this mimics) should be "done" if:
         - it was canceled
         - it errored
         - it completed successfully
        :return: True if the orchestrator is "done", else False
        """
        if self.get_error() is not None:
            return True

        extractor_done = (
            True
            if self._extractor_task is None or self._extractor_task.done()
            else False
        )
        sink_done = True if self._sink_task is None or self._sink_task.done() else False
        return extractor_done and sink_done

    def _sink_task_running(self):
        return self._sink_task is not None and not self._sink_task.done()

    def _extractor_task_running(self):
        return self._extractor_task is not None and not self._extractor_task.done()

    async def cancel(self):
        if self._sink_task_running():
            self._logger.info(
                f"Canceling the Sink task: {self._sink_task.get_name()}"  # pyright: ignore
            )
            self._sink_task.cancel()
        else:
            self._logger.debug(
                "Orchestrator cancel() called, but sink task is not running"
            )

        if self._extractor_task_running():
            self._logger.info(
                f"Canceling the Extractor task: {self._extractor_task.get_name()}"
            )
            self._extractor_task.cancel()
        else:
            self._logger.debug(
                "Orchestrator cancel() called, but extractor task is not running"
            )

        self.canceled = True

        cancelation_timeout = CANCELATION_TIMEOUT
        self._logger.debug(
            f"Allowing {cancelation_timeout} seconds for the orchestrator tasks to finish..."
        )
        while cancelation_timeout > 0:
            await asyncio.sleep(1)
            cancelation_timeout -= 1
            if not self._sink_task_running() and not self._extractor_task_running():
                self._logger.info(
                    "Both Extractor and Sink tasks are successfully stopped."
                )
                return
            self._logger.debug(f"Sink task running? {self._sink_task_running()}")
            self._logger.debug(
                f"Extractor task running? {self._extractor_task_running()}"
            )

        self._logger.error(
            f"Sync job did not stop within {CANCELATION_TIMEOUT} seconds of canceling. Force-canceling."
        )
        self._sink.force_cancel()
        self._extractor.force_cancel()

    def ingestion_stats(self):
        stats = {}
        if self._extractor is not None:
            stats.update(self._extractor.counters.to_dict())
        if self._sink is not None:
            stats.update(self._sink.counters.to_dict())
            stats[INDEXED_DOCUMENT_VOLUME] = round(
                self._sink.counters.get(INDEXED_DOCUMENT_VOLUME) / (1024 * 1024)
            )  # return indexed_document_volume in number of MiB
        return stats

    def get_error(self):
        return (
            None
            if self._extractor is None
            else (self._extractor.error or self._sink.error or self.error)
        )

    async def async_bulk(
        self,
        index,
        generator,
        pipeline,
        job_type,
        filter_=None,
        sync_rules_enabled=False,
        content_extraction_enabled=True,
        options=None,
        skip_unchanged_documents=False,
        enable_bulk_operations_logging=False,
        checkpoints=None,
        fence=None,
        rejected=None,
    ):
        """Performs a batch of `_bulk` calls, given a generator of documents

        Arguments:
        - index: target index
        - generator: documents generator
        - pipeline: ingest pipeline settings to pass to the bulk API
        - job_type: the job type of the sync job
        - filter_: an instance of `Filter` to apply on the fetched document  -- default: `None`
        - sync_rules_enabled: if enabled, applies rules -- default: `False`
        - content_extraction_enabled: if enabled, will download content -- default: `True`
        - options: dict of options (from `elasticsearch.bulk` in the config file)
        - checkpoints: the `SyncCheckpoints` of a data source that yields checkpoints -- default: `None`
        - fence: the `WriteFence` of the job -- default: `None`
        - rejected: a `RejectedDocuments`, rejected documents are skipped and recorded in it -- default: `None`
        """
        if self._extractor_task is not None or self._sink_task is not None:
            msg = "Async bulk task has already started."
            raise AsyncBulkRunningError(msg)
        if filter_ is None:
            filter_ = Filter()
        if options is None:
            options = {}
        queue_size = options.get("queue_max_size", DEFAULT_QUEUE_MAX_SIZE)
        display_every = options.get("display_every", DEFAULT_DISPLAY_EVERY)
        queue_mem_size = options.get("queue_max_mem_size", DEFAULT_QUEUE_MAX_MEM_SIZE)
        chunk_mem_size = options.get("chunk_max_mem_size", DEFAULT_CHUNK_MAX_MEM_SIZE)
        max_concurrency = options.get("max_concurrency", DEFAULT_MAX_CONCURRENCY)
        chunk_size = options.get("chunk_size", DEFAULT_CHUNK_SIZE)
        concurrent_downloads = options.get(
            "concurrent_downloads", DEFAULT_CONCURRENT_DOWNLOADS
        )
        max_bulk_retries = options.get("max_retries", DEFAULT_ELASTICSEARCH_MAX_RETRIES)
        retry_interval = options.get(
            "retry_interval", DEFAULT_ELASTICSEARCH_RETRY_INTERVAL
        )
        mem_queue_refresh_timeout = options.get(
            "queue_refresh_timeout", DEFAULT_QUEUE_REFRESH_TIMEOUT
        )
        mem_queue_refresh_interval = options.get(
            "queue_refresh_interval", DEFAULT_QUEUE_REFRESH_INTERVAL
        )
        max_text_document_size = options.get(
            "max_text_document_size", DEFAULT_MAX_TEXT_DOCUMENT_SIZE
        )

        stream = MemQueue(
            maxsize=queue_size,
            maxmemsize=queue_mem_size * 1024 * 1024,
            refresh_timeout=mem_queue_refresh_timeout,
            refresh_interval=mem_queue_refresh_interval,
        )

        if rejected is not None:
            self.error_monitor = WindowedErrorMonitor(**self._error_monitor_config)

        # start the fetcher
        self._extractor = Extractor(
            self.es_management_client,
            stream,
            index,
            filter_=filter_,
            sync_rules_enabled=sync_rules_enabled,
            content_extraction_enabled=content_extraction_enabled,
            display_every=display_every,
            concurrent_downloads=concurrent_downloads,
            logger_=self._logger,
            skip_unchanged_documents=skip_unchanged_documents,
            checkpoints=checkpoints,
        )
        self._extractor_task = asyncio.create_task(
            self._extractor.run(generator, job_type),
            name=f"Extractor for {job_type} sync to {index}",
        )
        self._extractor_task.add_done_callback(
            functools.partial(self.extractor_task_callback)
        )

        # start the bulker
        self._sink = Sink(
            self.es_management_client,
            stream,
            chunk_size,
            pipeline,
            chunk_mem_size=chunk_mem_size,
            max_concurrency=max_concurrency,
            max_retries=max_bulk_retries,
            retry_interval=retry_interval,
            error_monitor=self.error_monitor,
            logger_=self._logger,
            enable_bulk_operations_logging=enable_bulk_operations_logging,
            max_text_document_size=max_text_document_size,
            checkpoints=checkpoints,
            streaming=job_type == JobType.STREAMING,
            fence=fence,
            rejected=rejected,
        )
        self._sink_task = asyncio.create_task(
            self._sink.run(), name=f"Sink for {job_type} sync to {index}"
        )
        self._sink_task.add_done_callback(functools.partial(self.sink_task_callback))

    def sink_task_callback(self, task):
        if task.cancelled():
            self._logger.warning(
                f"{type(self._sink).__name__}: {task.get_name()} was cancelled before completion"
            )
        elif task.exception():
            self._logger.error(
                f"Encountered an error in the sync's {type(self._sink).__name__}: {task.get_name()}",
                exc_info=task.exception(),
            )
            self.error = task.exception()

    def extractor_task_callback(self, task):
        if task.cancelled():
            self._logger.warning(
                f"{type(self._extractor).__name__}: {task.get_name()} was cancelled before completion"
            )
        elif task.exception():
            self._logger.error(
                f"Encountered an error in the sync's {type(self._extractor).__name__}: {task.get_name()}",
                exc_info=task.exception(),
            )
            self.error = task.exception()
