#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""An opt-in data stream per connector that keeps every document Elasticsearch rejected."""

import asyncio
import hashlib
import json
import time
from collections import deque

from elastic_transport import JsonSerializer, SerializationError, TransportError
from elasticsearch import ApiError, BadRequestError, NotFoundError

from connectors.access_control import ACCESS_CONTROL
from connectors.es.client import ESClient

DEAD_LETTER_ENABLED = "dead_letter_enabled"
DEAD_LETTER_DATA_STREAM = "dead_letter_data_stream"
DEAD_LETTER_RETENTION = "dead_letter_retention"
DEAD_LETTER_MAX_DOCUMENT_SIZE = "dead_letter_max_document_size"

DEAD_LETTER_DOCUMENT_COUNT = "dead_letter_document_count"
DEAD_LETTER_FAILED_COUNT = "dead_letter_failed_count"
DEAD_LETTER_WITHHELD_COUNT = "dead_letter_withheld_count"
DEAD_LETTER_ERROR = "dead_letter_error"

DEFAULT_NAME_SUFFIX = "-dlq"
TEMPLATE_PREFIX = "connectors-dlq-"
# Above the templates of Fleet and of the built-in data streams, so a broader pattern of a user does not win.
TEMPLATE_PRIORITY = 1000
TEMPLATE_VERSION = 2
MAX_NAME_BYTES = 255 - len(TEMPLATE_PREFIX)
INVALID_NAME_CHARACTERS = set('\\/*?"<>| ,#:')

WRITE_PRIVILEGES = ["create_doc", "view_index_metadata"]
CREATE_PRIVILEGE = "create_index"
RETENTION_PRIVILEGE = "manage_data_stream_lifecycle"
TEMPLATE_PRIVILEGE = "manage_index_templates"
INDEX_PRIVILEGES = [*WRITE_PRIVILEGES, CREATE_PRIVILEGE, RETENTION_PRIVILEGE]

DEFAULT_RETENTION = "7d"
MAX_REASON_LENGTH = 2000
DEFAULT_MAX_DOCUMENT_SIZE = 100_000
MIN_DOCUMENT_BUDGET = 64

DEFAULT_QUEUE_MAX_MEM_SIZE = 10
DEFAULT_BATCH_SIZE = 500
DEFAULT_BATCH_MAX_MEM_SIZE = 5
DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_INTERVAL = 2
DEFAULT_REQUEST_TIMEOUT = 10
DEFAULT_CLOSE_TIMEOUT = 30
# Elasticsearch refuses a keyword value above this many bytes.
MAX_ACCESS_CONTROL_VALUE_SIZE = 32_766
# Well below a bulk request of the queue, so one entry with its access control always fits in one.
MAX_ACCESS_CONTROL_SIZE = 1024 * 1024
# No source names an identity like this, so only a reader without document level security sees the entry.
NO_READER = "dead_letter:withheld"
WITHHELD_ACCESS_CONTROL_TOO_LARGE = "access_control_too_large"
WITHHELD_ACCESS_CONTROL_INVALID = "access_control_invalid"
WITHHELD_NO_DOCUMENT = "no_document"
MAX_RETRY_DELAY = 30
SETUP_RETRY_INTERVAL = 60
FAILURE_LOG_INTERVAL = 60

TRANSIENT_STATUS_CODES = (429, 500, 502, 503, 504)
# The time of the read differs between two reads of the same change.
VOLATILE_FIELDS = ("_timestamp",)
NON_JSON_COST = 32

_ACTION = b'{"create":{}}'
_SERIALIZER = JsonSerializer()


class AccessControlNotStorableError(Exception):
    """The reason is what `document_withheld` says."""


class DeadLetterUnavailableError(Exception):
    """The data stream can't be used until someone changes a setting, a privilege or the cluster."""


def framework_configuration(source_klass):
    """The configuration fields the framework adds to every source that records rejected documents."""
    if getattr(source_klass, "checkpointing_enabled", False) is not True:
        return {}
    depends_on = [{"field": DEAD_LETTER_ENABLED, "value": True}]
    return {
        DEAD_LETTER_ENABLED: {
            "display": "toggle",
            "label": "Keep rejected documents in a dead letter data stream",
            "order": 1000,
            "tooltip": "Appends every document Elasticsearch rejects to a data stream. The API key of the connector needs privileges on it.",
            "type": "bool",
            "ui_restrictions": ["advanced"],
            "value": False,
        },
        DEAD_LETTER_DATA_STREAM: {
            "depends_on": depends_on,
            "label": "Dead letter data stream",
            "order": 1001,
            "required": False,
            "tooltip": f"Leave empty for the name of the content index followed by {DEFAULT_NAME_SUFFIX}.",
            "type": "str",
            "ui_restrictions": ["advanced"],
            "value": "",
        },
        DEAD_LETTER_RETENTION: {
            "depends_on": depends_on,
            "label": "Dead letter retention",
            "order": 1002,
            "required": False,
            "tooltip": "How long rejected documents are kept, as an Elasticsearch time value like 7d or 12h.",
            "type": "str",
            "ui_restrictions": ["advanced"],
            "value": DEFAULT_RETENTION,
        },
        DEAD_LETTER_MAX_DOCUMENT_SIZE: {
            "depends_on": depends_on,
            "display": "numeric",
            "label": "Dead letter maximum document size in bytes",
            "order": 1003,
            "required": False,
            "tooltip": "A rejected document above this size is stored truncated.",
            "type": "int",
            "ui_restrictions": ["advanced"],
            "value": DEFAULT_MAX_DOCUMENT_SIZE,
        },
    }


def default_data_stream_name(index_name):
    return f"{index_name}{DEFAULT_NAME_SUFFIX}"


def invalid_name_reason(name, index_name):
    """Says why `name` can't be the dead letter data stream of the connector that writes `index_name`, or returns `None`."""
    if not name:
        return "it is empty"
    if name == index_name:
        return "it is the content index of the connector"
    if name.startswith("."):
        return "names that start with a dot are kept for system and hidden indices, like '.elastic-connectors*' and '.search-acl-filter-*'"
    if name[0] in "-_+":
        return "it starts with '-', '_' or '+'"
    if name != name.lower():
        return "it has upper case letters"
    if INVALID_NAME_CHARACTERS & set(name):
        return 'it has one of the characters \\ / * ? " < > | , # : or a space'
    if len(name.encode("utf-8")) > MAX_NAME_BYTES:
        return f"it is longer than {MAX_NAME_BYTES} bytes"
    return None


def template_name(data_stream):
    return f"{TEMPLATE_PREFIX}{data_stream}"


def index_template(data_stream):
    """Matches one name only, so it never decides how another index of a user is created."""
    return {
        "index_patterns": [data_stream],
        "priority": TEMPLATE_PRIORITY,
        "version": TEMPLATE_VERSION,
        "data_stream": {},
        # A write never creates the data stream, the queue does.
        "allow_auto_create": False,
        "meta": {
            "description": "Documents that Elasticsearch rejected during the syncs of a connector",
            "managed_by": "elastic-connectors",
        },
        "template": {
            "settings": {"number_of_shards": 1, "auto_expand_replicas": "0-1"},
            "lifecycle": {"data_retention": DEFAULT_RETENTION},
            "mappings": {
                "dynamic": False,
                "properties": {
                    "@timestamp": {"type": "date"},
                    "connector_id": {"type": "keyword"},
                    "sync_job_id": {"type": "keyword"},
                    "index_name": {"type": "keyword"},
                    "stream": {"type": "keyword"},
                    "document_id": {"type": "keyword"},
                    "operation": {"type": "keyword"},
                    "status": {"type": "short"},
                    "reason_type": {"type": "keyword"},
                    "reason": {"type": "text"},
                    "write_epoch": {"type": "long"},
                    "dedupe_key": {"type": "keyword"},
                    "document_size": {"type": "long"},
                    "document_truncated": {"type": "boolean"},
                    "document_withheld": {"type": "keyword"},
                    ACCESS_CONTROL: {
                        "type": "keyword",
                        "fields": {"keyword": {"type": "keyword"}},
                    },
                    "document": {"type": "object", "enabled": False},
                },
            },
        },
    }


def role_descriptor_lines(data_stream, privileges):
    return f'"index": [{{"names": ["{data_stream}"], "privileges": {json.dumps(privileges)}}}]'


def _json_default(value):
    try:
        return _SERIALIZER.default(value)
    except (TypeError, SerializationError):
        return str(value)[:100]


def _dumps(value, sort_keys=False):
    return json.dumps(
        value,
        default=_json_default,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=sort_keys,
    ).encode("utf-8", "replace")


def full_reason(error):
    """The reason of the record on the job can lose its cause behind a long preview of the value."""
    if not isinstance(error, dict):
        return None
    reason = str(error.get("reason") or "")
    cause = error.get("caused_by")
    cause = str(cause.get("reason") or "") if isinstance(cause, dict) else ""
    if not cause:
        return reason[:MAX_REASON_LENGTH]
    cause = cause[: MAX_REASON_LENGTH // 2]
    return f"{reason[: MAX_REASON_LENGTH - len(cause) - 2]}: {cause}"


def approximate_size(document):
    """Characters of the keys and values of a document, counted without copying any of them."""
    size = 0
    pending = [document]
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            size += sum(len(str(key)) for key in value)
            pending.extend(value.values())
        elif isinstance(value, list | tuple):
            pending.extend(value)
        elif isinstance(value, str | bytes | bytearray | memoryview):
            size += len(value)
        else:
            size += 8
    return size


class _Clip:
    """Copies a document until `budget` bytes of keys and values are used, and cuts what is left."""

    def __init__(self, budget):
        self.left = budget
        self.cut = False

    def _text(self, text):
        if len(text) > self.left:
            text = text[: max(self.left, 0)]
            self.cut = True
        size = len(text.encode("utf-8", "replace"))
        if size > self.left:
            text = text.encode("utf-8", "replace")[: self.left].decode(
                "utf-8", "ignore"
            )
            size = self.left
            self.cut = True
        self.left -= size
        return text

    def mapping(self, value):
        copied = {}
        for key, item in value.items():
            if self.left <= 0:
                self.cut = True
                break
            name = str(key)
            size = len(name.encode("utf-8", "replace"))
            if size > self.left:
                # Half a field name could be the name of another field.
                self.cut = True
                break
            self.left -= size
            copied[name] = self.copy(item)
        return copied

    def copy(self, value):
        if isinstance(value, str):
            return self._text(value)
        if isinstance(value, bytes | bytearray | memoryview):
            return self._text(bytes(value[: max(self.left, 0)]).hex())
        if isinstance(value, dict):
            return self.mapping(value)
        if isinstance(value, list | tuple):
            copied = []
            for item in value:
                if self.left <= 0:
                    self.cut = True
                    break
                copied.append(self.copy(item))
            return copied
        self.left -= 8 if isinstance(value, int | float | type(None)) else NON_JSON_COST
        return value


def access_control_of(document):
    """Returns the identities that may read the document, `None` when it has none, or raises when they can't be stored whole."""
    if ACCESS_CONTROL not in document:
        return None
    identities = document[ACCESS_CONTROL]
    if identities is None:
        return None
    if isinstance(identities, str):
        identities = [identities]
    if not isinstance(identities, list | tuple) or not all(
        isinstance(identity, str) for identity in identities
    ):
        raise AccessControlNotStorableError(WITHHELD_ACCESS_CONTROL_INVALID)
    total = 0
    for identity in identities:
        size = len(identity.encode("utf-8", "replace"))
        total += size
        if size > MAX_ACCESS_CONTROL_VALUE_SIZE or total > MAX_ACCESS_CONTROL_SIZE:
            raise AccessControlNotStorableError(WITHHELD_ACCESS_CONTROL_TOO_LARGE)
    return list(identities)


def clip_document(document, max_size):
    """Returns the document as JSON of at most `max_size` bytes, the document that JSON holds, and whether it was cut."""
    budget = max_size
    truncated = False
    while True:
        clip = _Clip(budget)
        clipped = clip.mapping(document)
        serialized = _dumps(clipped)
        truncated = truncated or clip.cut
        if len(serialized) <= max_size or budget <= MIN_DOCUMENT_BUDGET:
            return serialized, clipped, truncated
        # Punctuation and escaping are not part of the budget.
        budget = int(budget * max_size / len(serialized) * 0.95)
        truncated = True


class DeadLetterSettings:
    def __init__(self, enabled, retention, max_document_size, data_stream=None):
        self.enabled = enabled
        self.retention = retention
        self.max_document_size = max_document_size
        self.data_stream = data_stream

    @classmethod
    def from_configuration(cls, configuration):
        retention = configuration.get(DEAD_LETTER_RETENTION)
        max_document_size = configuration.get(DEAD_LETTER_MAX_DOCUMENT_SIZE)
        data_stream = configuration.get(DEAD_LETTER_DATA_STREAM)
        return cls(
            enabled=configuration.get(DEAD_LETTER_ENABLED) is True,
            retention=str(retention).strip() if retention else DEFAULT_RETENTION,
            max_document_size=max_document_size
            if isinstance(max_document_size, int) and max_document_size > 0
            else DEFAULT_MAX_DOCUMENT_SIZE,
            data_stream=str(data_stream).strip() if data_stream else None,
        )


class DeadLetterQueue:
    """Appends rejected documents to the dead letter data stream of a connector, in the background.

    `offer` never waits and never raises. A document that can't be buffered or written
    is counted in `failed_count`, logged and dropped. `error` says what keeps the data
    stream from being written.

    Arguments:
    - `es_config` -- the Elasticsearch configuration of the job. `dead_letter` in it tunes the queue
    - `stored` -- the sync job document of a job that continues, which may hold earlier counts
    """

    def __init__(
        self,
        es_config,
        connector_id,
        sync_job_id,
        index_name,
        settings,
        logger_,
        write_epoch=None,
        stored=None,
        client=None,
    ):
        options = es_config.get("dead_letter") or {}
        stored = stored or {}
        self.name = settings.data_stream or default_data_stream_name(index_name)
        self.settings = settings
        self.written_count = stored.get(DEAD_LETTER_DOCUMENT_COUNT) or 0
        self.failed_count = stored.get(DEAD_LETTER_FAILED_COUNT) or 0
        self.withheld_count = stored.get(DEAD_LETTER_WITHHELD_COUNT) or 0
        self.error = None
        self.on_change = None
        self._es_config = es_config
        self._client = client
        self._connector_id = connector_id
        self._sync_job_id = sync_job_id
        self._index_name = index_name
        self._write_epoch = write_epoch
        self._logger = logger_
        self._queue_max_size = (
            options.get("queue_max_mem_size", DEFAULT_QUEUE_MAX_MEM_SIZE) * 1024 * 1024
        )
        self._batch_size = options.get("batch_size", DEFAULT_BATCH_SIZE)
        self._batch_max_size = (
            options.get("batch_max_mem_size", DEFAULT_BATCH_MAX_MEM_SIZE) * 1024 * 1024
        )
        self._max_retries = options.get("max_retries", DEFAULT_MAX_RETRIES)
        self._retry_interval = options.get("retry_interval", DEFAULT_RETRY_INTERVAL)
        self._request_timeout = options.get("request_timeout", DEFAULT_REQUEST_TIMEOUT)
        self._close_timeout = options.get("close_timeout", DEFAULT_CLOSE_TIMEOUT)
        self._offered = 0
        self._settled = 0
        self._progress = asyncio.Event()
        self._buffer = deque()
        self._buffered_size = 0
        self._in_flight = 0
        self._wake = asyncio.Event()
        self._idle = asyncio.Event()
        self._idle.set()
        self._task = None
        self._closing = False
        self._closed = False
        self._prepared = False
        self._prepare_after = 0.0
        self._failure_logged_at = None
        self._failures_not_logged = 0

    def to_doc(self):
        return {
            DEAD_LETTER_DATA_STREAM: self.name,
            DEAD_LETTER_DOCUMENT_COUNT: self.written_count,
            DEAD_LETTER_FAILED_COUNT: self.failed_count,
            DEAD_LETTER_WITHHELD_COUNT: self.withheld_count,
            DEAD_LETTER_ERROR: self.error,
        }

    def offer(self, entry, document=None, error=None):
        """Buffers one rejection. `entry` is its record on the sync job, `error` what Elasticsearch answered."""
        try:
            line = self._line(entry, document, error)
        except Exception as e:
            self._failed(1, f"it could not be serialized: {e}")
            return
        if self._closed or self._buffered_size + len(line) > self._queue_max_size:
            self._failed(
                1,
                "the queue is closed"
                if self._closed
                else f"more than {self._queue_max_size} bytes wait to be written",
            )
            return
        self._buffer.append(line)
        self._offered += 1
        self._idle.clear()
        self._buffered_size += len(line)
        self.start()
        self._wake.set()

    def _line(self, entry, document, error):
        """An entry is readable by who could read the rejected document, and by nobody with restricted access when that is not known."""
        doc = {
            "@timestamp": entry.get("at"),
            "connector_id": self._connector_id,
            "sync_job_id": self._sync_job_id,
            "index_name": self._index_name,
            "stream": entry.get("stream"),
            "document_id": entry.get("id"),
            "operation": entry.get("operation"),
            "status": entry.get("status"),
            "reason_type": entry.get("type"),
            "write_epoch": self._write_epoch,
        }
        digest = hashlib.sha256(
            _dumps([self._sync_job_id, doc["operation"], doc["document_id"]])
        )
        withheld = None
        access_control = None
        if not isinstance(document, dict):
            withheld = WITHHELD_NO_DOCUMENT
        else:
            try:
                access_control = access_control_of(document)
            except AccessControlNotStorableError as e:
                withheld = str(e)
                self.withheld_count += 1
                self._logger.warning(
                    f"Withholding the rejected document '{doc['document_id']}' from the dead letter data stream '{self.name}': "
                    f"its '{ACCESS_CONTROL}' can't be stored whole ({withheld})"
                )

        if withheld is not None:
            if isinstance(document, dict):
                digest.update(str(approximate_size(document)).encode("utf-8"))
                doc["document_size"] = approximate_size(document)
            doc["dedupe_key"] = digest.hexdigest()
            # The text of Elasticsearch can quote values of a document this entry does not show.
            doc["reason"] = None
            doc["document_withheld"] = withheld
            doc[ACCESS_CONTROL] = [NO_READER]
            return _dumps(doc)

        body = {key: value for key, value in document.items() if key != ACCESS_CONTROL}
        serialized, clipped, truncated = clip_document(
            body, self.settings.max_document_size
        )
        digest.update(
            _dumps(
                {
                    key: value
                    for key, value in clipped.items()
                    if key not in VOLATILE_FIELDS
                },
                sort_keys=True,
            )
        )
        if access_control is not None:
            digest.update(_dumps(access_control))
            doc[ACCESS_CONTROL] = access_control
            # The identities are stored whole, on top of the size of the document.
            serialized = _dumps({ACCESS_CONTROL: access_control})[:-1] + (
                b"," + serialized[1:] if clipped else b"}"
            )
        doc["reason"] = full_reason(error) or entry.get("reason")
        doc["dedupe_key"] = digest.hexdigest()
        doc["document_size"] = approximate_size(document)
        doc["document_truncated"] = truncated
        return _dumps(doc)[:-1] + b',"document":' + serialized + b"}"

    def _failed(self, count, reason):
        self.failed_count += count
        self._failures_not_logged += count
        now = time.monotonic()
        if (
            self._failure_logged_at is None
            or now - self._failure_logged_at >= FAILURE_LOG_INTERVAL
        ):
            self._logger.warning(
                f"Could not write {self._failures_not_logged} rejected documents to the dead letter data stream '{self.name}' "
                f"({self.failed_count} in this sync so far), they are only recorded on the sync job: {reason}"
            )
            self._failure_logged_at = now
            self._failures_not_logged = 0
        self._changed()

    def _changed(self):
        if self.on_change is not None:
            self.on_change()

    def start(self):
        """Sets the data stream up before the first rejection, so a job says early what is missing."""
        if self._task is None and not self._closed:
            self._idle.clear()
            self._task = asyncio.create_task(
                self._run(), name=f"Dead letter queue of sync job {self._sync_job_id}"
            )

    async def _run(self):
        await self._ready()
        if not self._buffer:
            self._idle.set()
        while True:
            await self._wake.wait()
            self._wake.clear()
            while self._buffer:
                batch, size = self._take_batch()
                self._in_flight = len(batch)
                try:
                    await self._send(batch)
                except Exception as e:
                    self._failed(self._in_flight, e)
                self._in_flight = 0
                self._settle(len(batch))
                self._buffered_size -= size
            self._idle.set()

    def _take_batch(self):
        batch = []
        size = 0
        while self._buffer and len(batch) < self._batch_size:
            if batch and size + len(self._buffer[0]) > self._batch_max_size:
                break
            line = self._buffer.popleft()
            batch.append(line)
            size += len(line)
        return batch, size

    def _options(self):
        return self._client.client.options(
            max_retries=0, retry_on_timeout=False, request_timeout=self._request_timeout
        )

    async def _send(self, batch):
        if not await self._ready():
            self._failed(len(batch), self.error or "the data stream is not available")
            return

        client = self._options()
        pending = batch
        reason = None
        refused = False
        for attempt in range(self._max_retries + 1):
            self._in_flight = len(pending)
            if attempt:
                if self._closing:
                    break
                await asyncio.sleep(
                    min(self._retry_interval * 2 ** (attempt - 1), MAX_RETRY_DELAY)
                )
            try:
                response = await client.bulk(
                    index=self.name,
                    body=[part for line in pending for part in (_ACTION, line)],  # pyright: ignore[reportArgumentType]
                    require_data_stream=True,
                )
            except ApiError as e:
                reason = e
                if e.status_code in TRANSIENT_STATUS_CODES:
                    continue
                self._prepared = False
                refused = True
                break
            except (TransportError, asyncio.TimeoutError, OSError) as e:
                reason = e
                continue

            items = response.get("items") or []
            if len(items) != len(pending):
                reason = "the bulk response does not match the request"
                refused = True
                break
            retry = []
            dropped = 0
            for line, item in zip(pending, items, strict=True):
                result = item.get("create") or {}
                status = result.get("status") or 0
                if 200 <= status < 300:
                    self.written_count += 1
                    continue
                reason = result.get("error")
                if status in TRANSIENT_STATUS_CODES:
                    retry.append(line)
                else:
                    dropped += 1
                    if status in (401, 403, 404):
                        self._prepared = False
            if dropped:
                self._failed(dropped, reason)
            pending = retry
            if not pending:
                break

        self._in_flight = 0
        if pending and not refused:
            # The entries behind this request fail at once, so nothing that waits for them waits for retries of its own.
            self._prepared = False
            self._prepare_after = time.monotonic() + SETUP_RETRY_INTERVAL
            self.error = f"The dead letter data stream '{self.name}' did not take entries after {self._max_retries} retries, trying again in {SETUP_RETRY_INTERVAL} seconds: {reason}"
        if pending:
            self._failed(len(pending), reason)
        self._changed()

    async def _ready(self):
        if self._prepared:
            return True
        if time.monotonic() < self._prepare_after:
            return False
        try:
            if self._client is None:
                self._client = ESClient(self._es_config)
            warning = await self._prepare()
        except Exception as e:
            self._prepare_after = time.monotonic() + SETUP_RETRY_INTERVAL
            self.error = f"The dead letter data stream '{self.name}' can't be used: {e}"
            self._logger.error(
                f"{self.error} Rejected documents are only recorded on the sync job. Trying again in {SETUP_RETRY_INTERVAL} seconds."
            )
            self._changed()
            return False
        self._prepared = True
        self.error = warning
        self._changed()
        return True

    async def _privileges(self):
        """Returns the privileges the credentials lack, or `None` when Elasticsearch does not say."""
        try:
            response = await self._options().security.has_privileges(
                cluster=[TEMPLATE_PRIVILEGE],
                index=[{"names": [self.name], "privileges": INDEX_PRIVILEGES}],
            )
        except ApiError as e:
            self._logger.debug(f"Could not check the privileges on '{self.name}': {e}")
            return None
        granted = dict((response.get("index") or {}).get(self.name) or {})
        granted |= response.get("cluster") or {}
        return {
            name
            for name in [*INDEX_PRIVILEGES, TEMPLATE_PRIVILEGE]
            if not granted.get(name)
        }

    def _grant(self, privileges):
        return (
            f"The credentials of the connector lack {', '.join(repr(p) for p in privileges)} on it. "
            f"Add to the role descriptor of its API key: {role_descriptor_lines(self.name, INDEX_PRIVILEGES)}"
        )

    async def _prepare(self):
        """Returns what an operator should know although the data stream can be written."""
        invalid = invalid_name_reason(self.name, self._index_name)
        if invalid:
            msg = f"{invalid}. Set '{DEAD_LETTER_DATA_STREAM}' in the configuration of the connector to another name."
            raise DeadLetterUnavailableError(msg)

        missing = await self._privileges() or set()
        lacking = [name for name in WRITE_PRIVILEGES if name in missing]
        if lacking:
            raise DeadLetterUnavailableError(self._grant(lacking))

        indices = self._options().indices
        manages_templates = TEMPLATE_PRIVILEGE not in missing
        stream = await self._stream(indices)
        if stream is None:
            if CREATE_PRIVILEGE in missing:
                raise DeadLetterUnavailableError(self._grant([CREATE_PRIVILEGE]))
            await self._create(indices, manages_templates)
            stream = await self._stream(indices) or {}
        elif manages_templates:
            await self._install_template(indices, only_outdated=True)

        template = template_name(self.name)
        if stream.get("template") != template:
            msg = (
                f"it was created from the index template '{stream.get('template')}' and not from '{template}', so it may not have the mappings of a dead letter data stream. "
                f"Set '{DEAD_LETTER_DATA_STREAM}' in the configuration of the connector to another name, or remove the data stream and the template that matches its name with a higher priority than {TEMPLATE_PRIORITY}."
            )
            raise DeadLetterUnavailableError(msg)

        retention = (stream.get("lifecycle") or {}).get("data_retention")
        if retention == self.settings.retention:
            return None
        problem = None
        if RETENTION_PRIVILEGE in missing:
            problem = self._grant([RETENTION_PRIVILEGE])
        else:
            try:
                await indices.put_data_lifecycle(
                    name=self.name,
                    data_retention=self.settings.retention,
                    expand_wildcards="all",
                )
                self._logger.info(
                    f"Set the retention of the dead letter data stream '{self.name}' to {self.settings.retention}"
                )
            except ApiError as e:
                problem = str(e)
        if problem is None:
            return None
        warning = f"The retention of the dead letter data stream '{self.name}' stays at {retention}, it could not be set to {self.settings.retention}. {problem}"
        self._logger.warning(warning)
        return warning

    def _name_taken(self, error):
        return DeadLetterUnavailableError(
            f"Elasticsearch has no data stream of this name and does not create one, an index or alias may have it ({error}). "
            f"Set '{DEAD_LETTER_DATA_STREAM}' in the configuration of the connector to another name."
        )

    async def _stream(self, indices):
        try:
            found = await indices.get_data_stream(
                name=self.name, expand_wildcards="all"
            )
        except NotFoundError:
            return None
        except BadRequestError as e:
            raise self._name_taken(e) from e
        streams = found.get("data_streams") or []
        return streams[0] if streams else None

    def _template_missing(self, detail=None):
        return DeadLetterUnavailableError(
            f'The index template \'{template_name(self.name)}\' is missing. Add "{TEMPLATE_PRIVILEGE}" to "cluster" in the role descriptor of the connector\'s API key, '
            "or let an administrator install the template once, see 'Dead letter data stream' in docs/cdc/operations.md."
            + (f" ({detail})" if detail else "")
        )

    async def _install_template(self, indices, only_outdated=False):
        name = template_name(self.name)
        wanted = index_template(self.name)
        if only_outdated:
            try:
                found = await indices.get_index_template(name=name)
                current = (found.get("index_templates") or [{}])[0].get(
                    "index_template"
                ) or {}
            except ApiError:
                return
            if all(
                current.get(key) == wanted[key]
                for key in ("index_patterns", "priority", "version")
            ):
                return
        await indices.put_index_template(name=name, **wanted)
        self._logger.info(f"Installed the index template '{name}'")

    async def _shadowed(self, indices):
        """Another template with a higher priority that matches the name would decide what the data stream looks like."""
        try:
            simulated = await indices.simulate_index_template(name=self.name)
        except ApiError as e:
            self._logger.debug(f"Could not simulate the index template: {e}")
            return False
        return any(
            template.get("name") == template_name(self.name)
            for template in simulated.get("overlapping") or []
        )

    async def _create(self, indices, manages_templates):
        """The data stream is created explicitly, its template refuses to create it for a document that is written."""
        template = template_name(self.name)
        if manages_templates:
            try:
                await self._install_template(indices)
            except ApiError as e:
                raise self._template_missing(e) from e
            if await self._shadowed(indices):
                msg = (
                    f"another index template matches the name with a higher priority than the {TEMPLATE_PRIORITY} of '{template}'. "
                    f"Set '{DEAD_LETTER_DATA_STREAM}' in the configuration of the connector to a name that template does not match, or change the template."
                )
                raise DeadLetterUnavailableError(msg)
        try:
            await indices.create_data_stream(name=self.name)
        except ApiError as e:
            if e.status_code in (401, 403):
                raise
            if "resource_already_exists_exception" in str(e) and "data_stream" in str(
                e
            ):
                return
            if "no matching index template" in str(e):
                raise self._template_missing() from e
            raise self._name_taken(e) from e
        self._logger.info(f"Created the dead letter data stream '{self.name}'")

    async def drain(self):
        """Returns once every entry offered before the call is written or counted as failed.

        It has no timeout of its own: an entry is given up after the retries of its request,
        and after that the queue fails entries at once until it sets the data stream up again.
        """
        target = self._offered
        while self._settled < target and not self._closed:
            self._progress.clear()
            await self._progress.wait()

    def _settle(self, count):
        self._settled += count
        self._progress.set()

    async def close(self):
        """Writes what is buffered, for at most `close_timeout` seconds."""
        if self._closed:
            return
        self._closing = True
        task = self._task
        if task is not None:
            try:
                await asyncio.wait_for(self._idle.wait(), self._close_timeout)
            except asyncio.TimeoutError:
                pass
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as e:
                self._logger.warning(f"The dead letter queue failed: {e}")
        self._closed = True
        self._progress.set()
        left = len(self._buffer) + self._in_flight
        if left:
            self._buffer.clear()
            self._in_flight = 0
            self._failed(left, "the sync job ended before they were written")
        self._buffered_size = 0
        if self._client is not None:
            try:
                await self._client.close()
            except Exception as e:
                self._logger.warning(
                    f"Failed to close the client of the dead letter queue: {e}"
                )
        self._changed()


def dead_letter_queue(
    sync_job, connector, es_config, write_epoch=None, continues=False
):
    """Returns the queue of a sync job, or `None` when the connector does not keep rejected documents."""
    settings = DeadLetterSettings.from_configuration(sync_job.configuration)
    if not settings.enabled:
        return None
    queue = DeadLetterQueue(
        es_config,
        connector.id,
        sync_job.id,
        sync_job.index_name,
        settings,
        sync_job.logger,
        write_epoch=write_epoch,
        stored={
            key: sync_job.get(key)
            for key in (
                DEAD_LETTER_DOCUMENT_COUNT,
                DEAD_LETTER_FAILED_COUNT,
                DEAD_LETTER_WITHHELD_COUNT,
            )
        }
        if continues
        else None,
    )
    queue.start()
    return queue
