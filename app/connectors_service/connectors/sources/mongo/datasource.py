#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import base64
import math
import os
import time
import urllib.parse
from collections.abc import AsyncIterator
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
from tempfile import NamedTemporaryFile
from typing import Any
from uuid import UUID

import bson
import pymongo
from bson import (
    OLD_UUID_SUBTYPE,
    Binary,
    DatetimeConversion,
    DatetimeMS,
    DBRef,
    Decimal128,
    MaxKey,
    MinKey,
    ObjectId,
    Regex,
    Timestamp,
)
from bson.binary import UUID_SUBTYPE, UuidRepresentation
from bson.codec_options import CodecOptions
from bson.int64 import Int64
from connectors_sdk.catalog import (
    SYNC_MODE_FULL,
    SYNC_MODE_STREAMING,
    Catalog,
    Field,
    Stream,
)
from connectors_sdk.source import (
    STREAM_FIELD,
    BaseDataSource,
    Checkpoint,
    ConfigurableFieldValueError,
    MalformedConfigurationError,
    SnapshotRestartRequired,
    StreamingResyncRequired,
    StreamPosition,
)
from pymongo import AsyncMongoClient
from pymongo.errors import (
    ConfigurationError,
    ConnectionFailure,
    CursorNotFound,
    ExecutionTimeout,
    OperationFailure,
    PyMongoError,
)
from pymongo.read_concern import ReadConcern

from connectors.sources.mongo.ids import (
    decode_position,
    document_id,
    encode_position,
    released_document_id,
)
from connectors.sources.mongo.oplog import (
    change_stream_can_start,
    duration,
    oplog_window,
)
from connectors.sources.mongo.validator import (
    MongoAdvancedRulesValidator,
    check_find_options,
)
from connectors.utils import get_pem_format

DATETIME_CONVERSION_OPTIONS = dict(DatetimeConversion.__members__)
DEFAULT_DATETIME_CONVERSION = DatetimeConversion.DATETIME.name
# With these the driver hands out the epoch milliseconds of a date outside the years 1 to 9999, the others get the nearest date.
EPOCH_MILLISECOND_CONVERSIONS = (
    DatetimeConversion.DATETIME_AUTO.name,
    DatetimeConversion.DATETIME_MS.name,
)
CLAMP_DATES = CodecOptions(datetime_conversion=DatetimeConversion.DATETIME_CLAMP)
OUT_OF_RANGE_DATE_WARNINGS = 100
AMBIGUOUS_ID_WARNINGS = 10
# What the driver puts in place of bytes that are no UTF-8.
REPLACEMENT_CHARACTER = "\ufffd"

# A full sync reads the collection in chunks of this many documents and yields a checkpoint after each.
FULL_SYNC_CHECKPOINT_DOCUMENTS = 1000
# How long a full sync that reads in `_id` order tries to continue a read that lost its server.
FULL_SYNC_RETRY_SECONDS = 300
FULL_SYNC_RETRY_MAX_INTERVAL_SECONDS = 30
# `find` options of an advanced rule that leave the read of the whole collection in `_id` order possible.
RESUMABLE_FIND_OPTIONS = frozenset(
    (
        "filter",
        "projection",
        "batch_size",
        "no_cursor_timeout",
        "max_time_ms",
        "allow_disk_use",
    )
)
OPLOG_CHECK_SECONDS = 60
# Without access to the oplog the server is asked this often whether a change stream can still start at the position.
OPLOG_PROBE_SECONDS = 300
OPLOG_WARNING_SECONDS = 600
# A full sync that is expected to end later than this share of the oplog window after its start gets a warning.
OPLOG_WINDOW_SHARE = 0.8
# The read rate of an attempt is trusted after this many seconds.
OPLOG_RATE_SECONDS = 30

CHANGE_STREAM_MAX_AWAIT_MS = 500
# How long the server may take to answer one read of the change stream or of a full sync.
# The driver only watches what the server sends, so it never notices a connection whose requests no longer arrive.
READ_TIMEOUT_SECONDS = 120
# A full sync reads its change stream between two chunks and does not wait there for changes.
TAIL_MAX_AWAIT_MS = 1
# How long the change stream is read after a chunk: this many times the time the chunk took, and at least the minimum.
TAIL_SHARE = 3
TAIL_MIN_SECONDS = 0.5
# How long a full sync that read the collection waits for the change stream to reach the time the read ended.
TAIL_END_SECONDS = 60
TAIL_END_POLL_SECONDS = 0.05
# A checkpoint follows this many changes at the latest, and an idle stream yields one this often.
CHANGE_STREAM_CHECKPOINT_CHANGES = 500
CHANGE_STREAM_IDLE_CHECKPOINT_SECONDS = 2
# How long a change stream that keeps failing is opened again before the job fails.
CHANGE_STREAM_RETRY_SECONDS = 300
CHANGE_STREAM_RETRY_MAX_INTERVAL_SECONDS = 30
# ChangeStreamFatalError and ChangeStreamHistoryLost
CHANGE_STREAM_UNRESUMABLE_CODES = (280, 286)
UNAUTHORIZED_CODE = 13
AUTHENTICATION_FAILED_CODE = 18
READ_CONCERN_MAJORITY_NOT_ENABLED = 148
CHANGE_STREAM_WRITES = ("insert", "update", "replace")
# An update event carries the changed fields next to the document, which can push it over the 16 MB an event may have.
CHANGE_STREAM_PIPELINE = [
    {"$project": {"operationType": 1, "documentKey": 1, "fullDocument": 1}}
]
JSON_TYPES = (str, int, float, bool, type(None), Decimal, UUID)
CHANGE_STREAM_INVALIDATIONS = ("drop", "rename", "dropDatabase", "invalidate")
# MongoDB opens no change stream on these databases and on `system.` collections.
INTERNAL_DATABASES = ("admin", "config", "local")
SYSTEM_COLLECTION_PREFIX = "system."
DISCOVER_SAMPLE_DOCUMENTS = 100
# The order matters: `bool` is an `int`, `Int64` is an `int` and `Binary` is `bytes`.
BSON_TYPE_NAMES = (
    (bool, "bool"),
    (Int64, "long"),
    (int, "int"),
    (float, "double"),
    (str, "string"),
    (ObjectId, "objectId"),
    ((datetime, DatetimeMS), "date"),
    (Decimal128, "decimal"),
    (Timestamp, "timestamp"),
    ((Binary, bytes), "binData"),
    (dict, "object"),
    (list, "array"),
    (type(None), "null"),
)


# A connection to a server that is starting supports no sessions, which the driver reports as a configuration error.
CHUNK_RETRY_ERRORS = (
    ConnectionFailure,
    CursorNotFound,
    ExecutionTimeout,
    ConfigurationError,
)
NO_ID = object()
ID_ORDER = [("_id", 1)]
NATURAL_ORDER = [("$natural", 1)]
READ_ORDER_ID = "_id"
READ_ORDER_NATURAL = "natural"
READ_ORDERS = (READ_ORDER_ID, READ_ORDER_NATURAL)
TYPED_IDS = "typed_document_ids"
TYPED_IDS_LABEL = "Document ids with the BSON type"
FIELDS_ADDED_LATER = {"read_order", TYPED_IDS}


class StreamNotSelectedError(Exception):
    pass


class MissingPrivilegeError(Exception):
    pass


def _iso(cluster_time):
    return datetime.fromtimestamp(cluster_time.time, tz=timezone.utc).isoformat()


class OplogGuard:
    """Watches whether a change stream can still start at the position a full sync took before its first read.

    For full syncs that do not read the change stream themselves. When the position is lost the sync goes on and stores none.
    """

    def __init__(self, collection, stream, position, total, logger):
        self.collection = collection
        self.stream = stream
        self.position = Timestamp(*position)
        self.total = total
        self.lost = False
        self._logger = logger
        self._checked = None
        self._probed = None
        self._warned = None
        self._oplog_readable = True
        self._can_probe = True
        self._estimated = False
        self._started = time.monotonic()
        self._read_at_start = None

    async def check(self, read, force=False):
        """`read` is the number of documents the sync read so far, over all its attempts."""
        now = time.monotonic()
        if self._read_at_start is None:
            self._read_at_start = read
        if self.lost or (
            not force
            and self._checked is not None
            and now - self._checked < OPLOG_CHECK_SECONDS
        ):
            return
        first_check = not self._estimated
        self._checked = now

        try:
            window = await self._window()
            if window is None:
                if (
                    force
                    or self._probed is None
                    or now - self._probed >= OPLOG_PROBE_SECONDS
                ):
                    await self._probe(None)
                return
            if window.first > self.position:
                # The server decides, the comparison only says when to ask.
                await self._probe(window)
                if self.lost:
                    return
        except PyMongoError as e:
            # The read of the collection deals with a server that is away, the next check asks again.
            self._logger.debug(f"Could not check the oplog: {e}")
            return
        self._estimated = True
        self._estimate(window, read, first_check)

    async def _window(self):
        if not self._oplog_readable:
            return None
        try:
            return await oplog_window(self.collection.database.client)
        except OperationFailure as e:
            self._oplog_readable = False
            self._logger.info(
                f"Not estimating whether the oplog covers this full sync, local.oplog.rs can't be read: {e}. "
                "It needs a replica set member and the 'find' privilege on 'local.oplog.rs'. "
                f"The server is asked every {duration(OPLOG_PROBE_SECONDS)} whether the start position is still in the oplog."
            )
            return None

    async def _probe(self, window):
        if not self._can_probe:
            return
        self._probed = time.monotonic()
        try:
            if await change_stream_can_start(self.collection, self.position):
                return
        except OperationFailure as e:
            self._can_probe = False
            self._logger.info(
                f"Can't check whether a change stream of '{self.stream}' can start at the position of this full sync: {e}"
            )
            return

        age = (window.last.time if window else time.time()) - self.position.time
        covers = (
            f" The oplog covers {duration(window.seconds)}, from {_iso(window.first)} to {_iso(window.last)}."
            if window
            else ""
        )
        self.lost = True
        self._logger.warning(
            f"The oplog no longer has the position this full sync of '{self.stream}' started at "
            f"({_iso(self.position)}, {duration(age)} ago), so a change stream can't continue from it.{covers} "
            "This sync goes on and stores no position. To start streaming, select the stream with the sync mode 'streaming' and run a full sync: "
            "it then reads the change stream while it runs and does not depend on the size of the oplog."
        )

    def _remaining_seconds(self, read):
        elapsed = time.monotonic() - self._started
        read_now = read - self._read_at_start
        if not self.total or elapsed < OPLOG_RATE_SECONDS or read_now <= 0:
            return None
        return max(self.total - read, 0) / (read_now / elapsed)

    def _estimate(self, window, read, first_check):
        if not window.truncated:
            if first_check:
                self._logger.info(
                    f"The oplog holds {duration(window.seconds)} of history and has not removed an entry yet, "
                    "so how much it keeps once it is full is not known."
                )
            return

        age = window.last.time - self.position.time
        if first_check:
            self._logger.info(
                f"The oplog covers {duration(window.seconds)}, from {_iso(window.first)} to {_iso(window.last)}. "
                f"This full sync of '{self.stream}' started {duration(age)} ago and has to end within that time "
                "for streaming to continue from it."
            )
        remaining = self._remaining_seconds(read)
        needed = age + (remaining or 0)
        now = time.monotonic()
        if needed <= OPLOG_WINDOW_SHARE * window.seconds or (
            self._warned is not None and now - self._warned < OPLOG_WARNING_SECONDS
        ):
            return
        self._warned = now
        progress = f"has read {read} documents"
        if self.total:
            progress = f"has read {read} of about {self.total} documents"
        if remaining is not None:
            progress += f" and needs about {duration(remaining)} more"
        self._logger.warning(
            f"The oplog covers {duration(window.seconds)}, from {_iso(window.first)} to {_iso(window.last)}. "
            f"This full sync of '{self.stream}' started {duration(age)} ago, {progress}. "
            "Its start position is likely to leave the oplog before streaming can continue from it, "
            "which then needs another full sync. "
            "Select the stream with the sync mode 'streaming' before the full sync, "
            f"or make the oplog cover at least {duration(needed / OPLOG_WINDOW_SHARE)}: "
            "replSetResizeOplog with a larger size or with minRetentionHours."
        )


def bson_type_name(value):
    return next(
        (name for types, name in BSON_TYPE_NAMES if isinstance(value, types)),
        type(value).__name__,
    )


BINARY_KEY = "$binary"


def _stored_token(token):
    """A resume token as JSON, for the position that is saved.

    The token of a change to a document whose `_id` is a number has the type of that number as binary `_typeBits`.
    """
    if not isinstance(token, dict):
        return token
    return {
        key: {BINARY_KEY: base64.b64encode(value).decode("ascii")}
        if isinstance(value, bytes)
        else value
        for key, value in token.items()
    }


def _resume_token(stored):
    """The token as the server gave it, from what `_stored_token` made of it."""
    if not isinstance(stored, dict):
        return stored
    return {
        key: base64.b64decode(value[BINARY_KEY])
        if isinstance(value, dict) and set(value) == {BINARY_KEY}
        else value
        for key, value in stored.items()
    }


def _token_timestamp(token):
    """The cluster time a resume token stands for.

    A version 1 or 2 token starts with the type byte of a timestamp, its seconds and its increment.
    Without changes the server returns the token of the newest oplog entry it scanned.
    """
    data = token.get("_data") if isinstance(token, dict) else None
    if not isinstance(data, str) or not data.startswith("82") or len(data) < 18:
        return None
    try:
        return Timestamp(int(data[2:10], 16), int(data[10:18], 16))
    except ValueError:
        return None


def _token_time(token):
    """The cluster time of a resume token in seconds since the epoch."""
    timestamp = _token_timestamp(token)
    return None if timestamp is None else timestamp.time


class MajorityReadConcernUnavailable(Exception):
    def __init__(self):
        super().__init__(
            "The MongoDB server does not support majority read concern, which a full sync reads with "
            "so that it does not index writes a failover rolls back. "
            "Use a server with the WiredTiger storage engine and without 'enableMajorityReadConcern: false'."
        )


class SessionRead:
    """The collection and the causally consistent session a full sync reads with."""

    def __init__(self, source):
        self._source = source
        self.collection = None
        self.session = None

    async def open(self):
        client = self._source.get_client()
        configuration = self._source.configuration
        # A write read with a weaker read concern can be rolled back by a failover, and no change event takes it out of the index.
        self.collection = client[configuration["database"]].get_collection(
            configuration["collection"], read_concern=ReadConcern("majority")
        )
        self.session = client.start_session(causal_consistency=True)

    async def reopen(self):
        """Replaces the client and its connections, and continues the session at the time the old one had reached.

        The driver keeps a connection that it opened while the server was starting, and such a connection never supports sessions.
        """
        operation_time = self.session.operation_time
        cluster_time = self.session.cluster_time
        await self._source.close()
        await self.open()
        if cluster_time is not None:
            self.session.advance_cluster_time(cluster_time)
        if operation_time is not None:
            self.session.advance_operation_time(operation_time)


class ChangeTail:
    """The change stream a full sync reads between the chunks of its read.

    Its position moves with the sync, so the oplog only has to cover the time between two saved positions.
    """

    def __init__(self, source, read, start):
        self._source = source
        self._read = read
        self._start = start
        self._changes = None
        self._failing_since = None
        self.token = start.get("resume_after")

    @property
    def time(self):
        return _token_timestamp(self.token)

    def reached(self, cluster_time):
        return cluster_time is None or (
            self.time is not None and self.time >= cluster_time
        )

    async def close(self):
        if self._changes is not None:
            changes, self._changes = self._changes, None
            await changes.close()

    async def changes(self, seconds, until=None) -> AsyncIterator[tuple]:
        """Yields the operations of the changes the stream has now, for at most `seconds`.

        With `until` it reads on, also through an idle stream, until the stream is at that cluster time.
        """
        stream = self._source._stream_name()
        deadline = time.monotonic() + seconds
        try:
            if self._changes is None:
                start = (
                    {"resume_after": self.token}
                    if self.token is not None
                    else self._start
                )
                with pymongo.timeout(READ_TIMEOUT_SECONDS):
                    self._changes = await self._read.collection.watch(
                        CHANGE_STREAM_PIPELINE,
                        full_document="updateLookup",
                        max_await_time_ms=TAIL_MAX_AWAIT_MS,
                        session=self._read.session,
                        **start,
                    )
            while True:
                with pymongo.timeout(READ_TIMEOUT_SECONDS):
                    change = await self._changes.try_next()
                self._failing_since = None
                token = self._changes.resume_token
                if change is not None:
                    operation_type = change["operationType"]
                    if operation_type in CHANGE_STREAM_INVALIDATIONS:
                        msg = (
                            f"The collection of '{stream}' was changed by '{operation_type}' while its full sync ran. "
                            "This sync stops, the next full sync starts from the beginning."
                        )
                        raise SnapshotRestartRequired(msg)
                    operation = self._source._change_operation(change)
                    if operation is not None:
                        yield operation
                if token is not None:
                    self.token = token
                if until is None:
                    if change is None:
                        return
                elif self.reached(until):
                    return
                if time.monotonic() >= deadline:
                    return
                if change is None:
                    await asyncio.sleep(TAIL_END_POLL_SECONDS)
        except PyMongoError as e:
            await self.close()
            if isinstance(e, OperationFailure):
                if e.code in CHANGE_STREAM_UNRESUMABLE_CODES:
                    msg = (
                        f"The oplog no longer has the position up to which this full sync of '{stream}' read the change stream ({e}). "
                        "Make the oplog cover the time a sync can be interrupted for (replSetResizeOplog with a larger size or with minRetentionHours). "
                        "This sync stops, the next full sync starts from the beginning."
                    )
                    raise SnapshotRestartRequired(msg) from e
                if e.code == UNAUTHORIZED_CODE:
                    raise MissingPrivilegeError(
                        self._source._change_stream_privilege_message(e)
                    ) from e
                if e.code == AUTHENTICATION_FAILED_CODE:
                    raise
            now = time.monotonic()
            self._failing_since = self._failing_since or now
            if now - self._failing_since >= FULL_SYNC_RETRY_SECONDS:
                raise
            self._source._logger.warning(
                f"The change stream of '{stream}' failed during the full sync, opening it again: {e}"
            )
            if isinstance(e, ConfigurationError):
                await self._read.reopen()


class MongoDataSource(BaseDataSource):
    """MongoDB"""

    name = "MongoDB"
    service_type = "mongodb"
    advanced_rules_enabled = True
    checkpointing_enabled = True
    streaming_sync_enabled = True
    position_safe_fields = ("password",)

    def __init__(self, configuration):
        super().__init__(configuration=configuration)

        self.client = None
        self.host = self.configuration["host"]
        self.ssl_enabled = self.configuration["ssl_enabled"]
        self.ssl_ca = self.configuration["ssl_ca"]
        self.user = self.configuration["user"]
        self.password = self.configuration["password"]
        self.datetime_conversion = self.configuration["datetime_conversion"]
        self.tls_insecure = self.configuration["tls_insecure"]
        self.read_order = self.configuration.get("read_order", READ_ORDER_ID)
        # A configuration without the field was stored before the field existed, and reading it would return the default of new connectors.
        self.typed_ids = self.configuration.has_field(TYPED_IDS) and bool(
            self.configuration[TYPED_IDS]
        )
        self.collection = None
        self._out_of_range_dates = 0
        self._out_of_range_documents = 0
        self._ambiguous_ids = 0
        self._certfile = None

    @classmethod
    def get_default_configuration(cls):
        return {
            "host": {
                "label": "Server hostname",
                "order": 1,
                "type": "str",
            },
            "user": {
                "label": "Username",
                "order": 2,
                "required": False,
                "type": "str",
            },
            "password": {
                "label": "Password",
                "order": 3,
                "required": False,
                "sensitive": True,
                "type": "str",
            },
            "database": {"label": "Database", "order": 4, "type": "str"},
            "collection": {
                "label": "Collection",
                "order": 5,
                "type": "str",
            },
            "direct_connection": {
                "display": "toggle",
                "label": "Direct connection",
                "order": 6,
                "type": "bool",
                "value": False,
            },
            "ssl_enabled": {
                "display": "toggle",
                "label": "SSL/TLS Connection",
                "order": 7,
                "tooltip": "This option establishes a secure connection to the MongoDB server using SSL/TLS encryption. Ensure that your MongoDB deployment supports SSL/TLS connections. Enable if MongoDB cluster uses DNS SRV records.",
                "type": "bool",
                "value": False,
            },
            "ssl_ca": {
                "depends_on": [{"field": "ssl_enabled", "value": True}],
                "label": "Certificate Authority (.pem)",
                "order": 8,
                "required": False,
                "tooltip": "Specifies the root certificate from the Certificate Authority. The value of the certificate is used to validate the certificate presented by the MongoDB instance.",
                "type": "str",
            },
            "tls_insecure": {
                "display": "toggle",
                "depends_on": [{"field": "ssl_enabled", "value": True}],
                "label": "Skip certificate verification",
                "order": 9,
                "tooltip": "This option skips certificate validation for TLS/SSL connections to your MongoDB server. We strongly recommend setting this option to 'disable'.",
                "type": "bool",
                "ui_restrictions": ["advanced"],
                "value": False,
            },
            "datetime_conversion": {
                "display": "dropdown",
                "label": "Out-of-range date handling",
                "options": [
                    {
                        "label": "Clamp to the min/max date and log a warning",
                        "value": "DATETIME",
                    },
                    {"label": "Clamp to the min/max date", "value": "DATETIME_CLAMP"},
                    {
                        "label": "Out-of-range dates as epoch milliseconds",
                        "value": "DATETIME_AUTO",
                    },
                    {
                        "label": "All dates as epoch milliseconds",
                        "value": "DATETIME_MS",
                    },
                ],
                "order": 10,
                "required": False,
                "tooltip": (
                    "How to index MongoDB dates outside the supported range "
                    "(years 1-9999): as the nearest supported date, with or without "
                    "a warning that names the document, or as raw epoch milliseconds."
                ),
                "type": "str",
                "ui_restrictions": ["advanced"],
                "value": DEFAULT_DATETIME_CONVERSION,
            },
            "read_order": {
                "display": "dropdown",
                "label": "Full sync read order",
                "options": [
                    {"label": "By _id, resumable", "value": READ_ORDER_ID},
                    {
                        "label": "As stored, starts again when interrupted",
                        "value": READ_ORDER_NATURAL,
                    },
                ],
                "order": 11,
                "required": False,
                "tooltip": (
                    "A full sync that reads by _id continues where it stopped when it is interrupted. "
                    "For a collection with random _id values that does not fit into the memory of the server, "
                    "that read is very slow. Reading the documents as they are stored is not."
                ),
                "type": "str",
                "ui_restrictions": ["advanced"],
                "value": READ_ORDER_ID,
            },
            TYPED_IDS: {
                "display": "toggle",
                "label": TYPED_IDS_LABEL,
                "order": 12,
                "tooltip": (
                    "On: the Elasticsearch _id of a document whose _id is not an ObjectId or a plain string carries its type, "
                    "such as int:1, and two documents never share an id. Streaming needs this. "
                    'Off: the ids of earlier versions, where 1 and "1" share one Elasticsearch document. '
                    "Changing this setting changes the Elasticsearch _id of those documents: the next full sync writes them "
                    "under their new ids and deletes the old ones when it ends, searches return them twice until then, "
                    "and streaming stops until that full sync completed."
                ),
                "type": "bool",
                "ui_restrictions": ["advanced"],
                "value": True,
            },
        }

    @classmethod
    def existing_connector_values(cls):
        return {TYPED_IDS: False}

    def validate_config_fields(self):
        # A sync job that was created before the service added a field to its connector runs with the default of that field.
        missing = (
            set(self.get_simple_configuration())
            - set(self.configuration.to_dict())
            - FIELDS_ADDED_LATER
        )
        if missing:
            msg = f"Connector has missing configuration fields: {', '.join(sorted(missing))}"
            raise MalformedConfigurationError(msg)

    def get_client(self):
        if self.client is None:
            self.client = self._create_client()
        return self.client

    def _create_client(self):
        try:
            client_params = {}

            # A date the driver can't represent would fail the read of its whole batch, `serialize` applies the configured handling.
            client_params["datetime_conversion"] = (
                DatetimeConversion.DATETIME_MS
                if self.datetime_conversion == DatetimeConversion.DATETIME_MS.name
                else DatetimeConversion.DATETIME_AUTO
            )
            # A string that is no UTF-8 would fail the read of its whole batch.
            client_params["unicode_decode_error_handler"] = "replace"

            if self.configuration["direct_connection"]:
                client_params["directConnection"] = True

            if len(self.user) > 0 or len(self.password) > 0:
                client_params["username"] = self.user
                client_params["password"] = self.password

            if self.configuration["ssl_enabled"]:
                client_params["tls"] = True
                if self.ssl_ca:
                    pem_certificates = get_pem_format(key=self.ssl_ca)
                    with NamedTemporaryFile(
                        mode="w", suffix=".pem", delete=False
                    ) as cert:
                        cert.write(pem_certificates)
                        self._certfile = cert.name
                    client_params["tlsCAFile"] = self._certfile
                client_params["tlsInsecure"] = self.tls_insecure
            else:
                client_params["tls"] = False

            return AsyncMongoClient(self.host, **client_params)
        except Exception:
            self._remove_certfile()
            raise

    def _remove_certfile(self):
        certfile, self._certfile = self._certfile, None
        if certfile:
            self.remove_temp_file(certfile)

    def advanced_rules_validators(self):
        return [MongoAdvancedRulesValidator()]

    async def ping(self):
        await self.get_client().admin.command("ping")

    async def close(self):
        if self.client is not None:
            client, self.client = self.client, None
            try:
                await client.close()
            finally:
                # With a `mongodb+srv` host the client reads the file again when it first connects.
                self._remove_certfile()

    def remove_temp_file(self, temp_file):  # pyright: ignore[reportIncompatibleMethodOverride]
        if os.path.exists(temp_file):
            try:
                os.remove(temp_file)
            except Exception as exception:
                self._logger.warning(
                    f"Something went wrong while removing temporary certificate file. Exception: {exception}",
                    exc_info=True,
                )

    # TODO: That's a lot of work. Find a better way
    def serialize(self, doc):
        out_of_range_dates = 0

        def _serialize(value):
            nonlocal out_of_range_dates

            if isinstance(value, ObjectId):
                value = str(value)
            elif isinstance(value, (list, tuple)):
                value = [_serialize(item) for item in value]
            elif isinstance(value, dict):
                for key, svalue in value.items():
                    value[key] = _serialize(svalue)
            elif isinstance(value, datetime):
                value = value.isoformat()
            elif isinstance(value, Decimal128):
                value = value.to_decimal()
                # Elasticsearch indexes it as a double and rejects a document with NaN or Infinity.
                if not math.isfinite(float(value)):
                    value = None
            elif isinstance(value, float):
                if not math.isfinite(value):
                    value = None
            elif isinstance(value, Regex):
                value = value.pattern
            elif isinstance(value, (MinKey, MaxKey)):
                value = None
            elif isinstance(value, DBRef):
                value = _serialize(value.as_doc().to_dict())
            elif isinstance(value, DatetimeMS):
                if self.datetime_conversion in EPOCH_MILLISECOND_CONVERSIONS:
                    value = int(value)
                else:
                    clamped = value.as_datetime(CLAMP_DATES)
                    if DatetimeMS(clamped) != value:
                        out_of_range_dates += 1
                    value = clamped.isoformat()
            elif isinstance(value, Binary):
                # UUID_SUBTYPE is guaranteed to properly be serialized cross-platform and cross-driver
                if value.subtype == UUID_SUBTYPE:
                    value = value.as_uuid()
                # OLD_UUID_SUBTYPE is platform-specific. If Java writes old UUID and Python reads it they won't match
                elif value.subtype == OLD_UUID_SUBTYPE:
                    self._logger.warning(
                        f"Unexpected uuid subtype, skipping serialization of a field {value}. Please provide uuidRepresentation=VALUE with correct value in connection string"
                    )
                    return None
                # Any other subtype (MD5, encrypted, user-defined, ...) is raw binary data
                else:
                    value = base64.b64encode(value).decode("ascii")
            elif isinstance(value, bytes):
                # Generic binary data (subtype 0) is decoded by pymongo as plain bytes
                value = base64.b64encode(value).decode("ascii")
            elif isinstance(value, Timestamp):
                value = value.as_datetime().isoformat()
            elif not isinstance(value, JSON_TYPES):
                # One value the bulk request can't serialize would fail the whole sync.
                value = str(value)
            return value

        for key, value in doc.items():
            doc[key] = _serialize(value)

        self._out_of_range_dates = out_of_range_dates
        return doc

    def _stream_name(self):
        return f"{self.configuration['database']}.{self.configuration['collection']}"

    def _document_id(self, value):
        if self.typed_ids:
            return document_id(value)
        return released_document_id(
            value, self.datetime_conversion in EPOCH_MILLISECOND_CONVERSIONS
        )

    def _stream_doc(self, doc):
        has_id = "_id" in doc
        doc_id = self._document_id(doc["_id"]) if has_id else None
        if (
            isinstance(doc.get("_id"), str)
            and REPLACEMENT_CHARACTER in doc["_id"]
            and self._ambiguous_ids < AMBIGUOUS_ID_WARNINGS
        ):
            self._ambiguous_ids += 1
            self._logger.warning(
                f"The _id '{doc_id}' of a document of '{self._stream_name()}' contains U+FFFD, which also stands for bytes that are no UTF-8. "
                "Documents whose _id only differs in such bytes share one Elasticsearch document."
            )
        doc = self.serialize(doc)
        if has_id:
            doc["_id"] = doc_id
        doc[STREAM_FIELD] = self._stream_name()
        if (
            self._out_of_range_dates
            and self.datetime_conversion == DatetimeConversion.DATETIME.name
        ):
            self._warn_about_out_of_range_dates(doc_id)
        return doc

    def _warn_about_out_of_range_dates(self, doc_id):
        self._out_of_range_documents += 1
        if self._out_of_range_documents > OUT_OF_RANGE_DATE_WARNINGS:
            return
        self._logger.warning(
            f"Document '{doc_id}' of '{self._stream_name()}' has {self._out_of_range_dates} date(s) outside the years 1 to 9999, "
            "indexed as the nearest supported date. 'Out-of-range date handling' can index them as epoch milliseconds."
        )
        if self._out_of_range_documents == OUT_OF_RANGE_DATE_WARNINGS:
            self._logger.warning(
                "Not logging further documents with dates outside the years 1 to 9999."
            )

    async def _is_collection(self):
        """Views, time series collections and internal collections have no change stream."""
        database = self.configuration["database"]
        collection = self.configuration["collection"]
        if database in INTERNAL_DATABASES or collection.startswith(
            SYSTEM_COLLECTION_PREFIX
        ):
            return False
        db = self.get_client()[database]
        try:
            async with await db.list_collections(
                filter={"name": collection},
                authorizedCollections=True,
                nameOnly=True,
            ) as found:
                return all(
                    [
                        info.get("type", "collection") == "collection"
                        async for info in found
                    ]
                )
        except OperationFailure:
            return True

    async def _operation_time(self, session=None):
        """The cluster time of the server, `None` when it is no replica set member."""
        response = await self.get_client().admin.command("ping", session=session)
        operation_time = response.get("operationTime")
        if operation_time is None:
            return None
        return [operation_time.time, operation_time.inc]

    async def _change_stream_start(self, session=None):
        """The position a change stream has to start from to see every write that a read started now can miss."""
        operation_time = await self._operation_time(session)
        if operation_time is None or not await self._is_collection():
            return None
        return {"cluster_time": operation_time}

    def _later_token(self, token):
        """The token a full sync that continues reads its change stream from.

        A streaming sync that ran since the full sync was interrupted applied the changes up to its position.
        Changes from before it would be written over newer documents, with the higher write epoch of this sync.
        """
        streamed = (self.streaming_position() or {}).get("resume_token")
        if token is None or streamed is None:
            return token
        ours, theirs = token.get("_data"), streamed.get("_data")
        if (
            _token_timestamp(token) is not None
            and _token_timestamp(streamed) is not None
            and theirs > ours
        ):
            return streamed
        return token

    def _streaming_in_use(self):
        """Whether the stream is selected for streaming or a streaming sync stored the last position."""
        stream = self._stream_name()
        selected = (self.selected_streams() or {}).get(stream)
        if selected is not None and selected.sync_mode == SYNC_MODE_STREAMING:
            return True
        if self.streaming_position() is not None:
            return True
        last = self.synced_streams().get(stream)
        return (
            last is not None
            and isinstance(last.state, dict)
            and "resume_token" in last.state
        )

    def _ordered_find_options(self, filtering):
        """The `find` options of a read that can go through the collection in `_id` order, `None` when advanced rules rule that out."""
        if filtering is None or not filtering.has_advanced_rules():
            return {}
        find = filtering.get_advanced_rules().get("find")
        if (
            find is None
            or find.get("filter")
            or not set(find) <= RESUMABLE_FIND_OPTIONS
        ):
            return None
        projection = find.get("projection")
        if isinstance(projection, dict) and not projection.get("_id", True):
            return None
        return {name: value for name, value in find.items() if name != "filter"}

    async def _unordered_docs(self, collection, filtering, session):
        if filtering is not None and filtering.has_advanced_rules():
            advanced_rules = filtering.get_advanced_rules()
            if "find" in advanced_rules:
                find_kwargs = advanced_rules.get("find", {})
                async with collection.find(**find_kwargs, session=session) as cursor:
                    async for doc in cursor:
                        yield doc  # noqa: ASYNC119
            elif "aggregate" in advanced_rules:
                aggregate_kwargs = deepcopy(advanced_rules.get("aggregate", {}))
                pipeline = aggregate_kwargs.pop("pipeline", [])
                async with await collection.aggregate(
                    pipeline=pipeline, **aggregate_kwargs, session=session
                ) as cursor:
                    async for doc in cursor:
                        yield doc  # noqa: ASYNC119
        else:
            async with collection.find(session=session) as cursor:
                async for doc in cursor:
                    yield doc  # noqa: ASYNC119

    async def _chunk_after(self, collection, session, find_options, after, size):
        """Reads up to `size` documents in `_id` order, the ones after the `_id` `after` if it is not `NO_ID`.

        Returns them and whether the collection may have more. It stops at the first answer of the server that holds such a document, so a chunk never holds more than 16 MB.
        """
        if isinstance(after, MaxKey):
            return [], False

        bounded = after is not NO_ID
        # The scan starts at the bound, which is there unless the document was deleted since.
        limit = size + 1 if bounded else size
        options = {"batch_size": limit} | find_options
        if bounded:
            # The bounds of an index scan follow the order of the index over all BSON types, `$gt` only compares within a type.
            options["min"] = {"_id": after}
        cursor = collection.find_raw_batches(
            **options, sort=ID_ORDER, hint=ID_ORDER, limit=limit, session=session
        )
        bound = bson.encode({"_id": after}) if bounded else None
        docs = []
        fetched = 0
        try:
            with pymongo.timeout(READ_TIMEOUT_SECONDS):
                # An answer can hold the bound alone, when that document is large.
                async for raw in cursor:
                    batch = bson.decode_all(raw, collection.codec_options)
                    if (
                        fetched == 0
                        and batch
                        and bson.encode({"_id": batch[0]["_id"]}) == bound
                    ):
                        docs = batch[1:]
                    else:
                        docs.extend(batch)
                    fetched += len(batch)
                    if docs:
                        break
                more = cursor.alive or fetched >= limit
        finally:
            await cursor.close()

        if more or not bounded or (docs and isinstance(docs[-1]["_id"], MaxKey)):
            return docs, more
        # A scan of the `_id` index from a lower bound ends before MaxKey, one of a clustered collection includes it.
        async with collection.find(
            {"_id": MaxKey()}, **find_options, session=session
        ) as last:
            async for doc in last:
                docs.append(doc)
        return docs, False

    async def _chunks(self, read, find_options, after):
        """Yields the collection in `_id` order as chunks of documents with the `_id` of their last one, and reads a chunk again when the read loses its server."""
        failing_since = None
        attempt = 0
        more = True
        while more:
            try:
                docs, more = await self._chunk_after(
                    read.collection,
                    read.session,
                    find_options,
                    after,
                    FULL_SYNC_CHECKPOINT_DOCUMENTS,
                )
            except CHUNK_RETRY_ERRORS as e:
                now = time.monotonic()
                failing_since = failing_since or now
                if now - failing_since >= FULL_SYNC_RETRY_SECONDS:
                    raise
                self._logger.warning(
                    f"Reading '{self._stream_name()}' failed, continuing after the last document read: {e}"
                )
                await asyncio.sleep(
                    min(2**attempt, FULL_SYNC_RETRY_MAX_INTERVAL_SECONDS)
                )
                attempt += 1
                if isinstance(e, ConfigurationError):
                    await read.reopen()
                continue
            failing_since = None
            attempt = 0
            if docs:
                # `serialize` changes the values of an embedded document in place.
                after = deepcopy(docs[-1]["_id"])
                yield docs, after

    async def get_docs(self, filtering=None):  # type: ignore
        try:
            async for item in self._full_sync(filtering):
                yield item
        except OperationFailure as e:
            if e.code == READ_CONCERN_MAJORITY_NOT_ENABLED:
                raise MajorityReadConcernUnavailable from e
            if e.code != UNAUTHORIZED_CODE:
                raise
            msg = (
                f"The user '{self.user}' is not allowed to read '{self._stream_name()}'. A full sync needs the 'find' action on the collection, "
                f"which the built-in role 'read' on its database grants. ({e})"
            )
            raise MissingPrivilegeError(msg) from e

    async def _full_sync(self, filtering) -> AsyncIterator:
        if filtering is not None and filtering.has_advanced_rules():
            # A rule saved before the validator rejected partial results is still stored as valid.
            check_find_options(filtering.get_advanced_rules().get("find") or {})

        stream = self._stream_name()

        checkpoint = self.checkpoint(stream)
        if checkpoint is not None and checkpoint.complete:
            self._logger.info(
                f"Not reading '{stream}', the interrupted sync read all of it"
            )
            yield checkpoint
            return

        # In a causally consistent session a secondary that is behind waits until it has caught up with the start position.
        read = SessionRead(self)
        await read.open()
        tail = None
        try:
            operation_time = await self._operation_time(read.session)
            is_collection = await self._is_collection()
            find_options = self._ordered_find_options(filtering)

            # A view has no `_id` index to read along, and a query or pipeline of an advanced rule decides its own order.
            if not is_collection or find_options is None:
                async for doc in self._unordered_docs(
                    read.collection, filtering, read.session
                ):
                    yield self._stream_doc(doc), None
                yield Checkpoint(stream, None, complete=True)
                return

            if self.read_order == READ_ORDER_NATURAL:
                async for item in self._natural_order_sync(
                    read.collection,
                    read.session,
                    find_options,
                    filtering,
                    operation_time,
                ):
                    yield item
                return

            state = checkpoint.state if checkpoint is not None else None
            uuid_representation = read.collection.codec_options.uuid_representation
            if uuid_representation not in (
                UuidRepresentation.UNSPECIFIED,
                UuidRepresentation.STANDARD,
            ):
                self._logger.warning(
                    "With a legacy 'uuidRepresentation' in the connection string, a legacy UUID (binary subtype 3) and a UUID (subtype 4) "
                    "with the same value as _id share one Elasticsearch document."
                )
            token = None
            if isinstance(state, dict) and "after" in state:
                # The position stays the one from before the first read, a change stream from there has what every attempt missed.
                position = state["cluster_time"]
                token = _resume_token(self._later_token(state.get("resume_token")))
                after = decode_position(state["after"], uuid_representation)
                count = state["read"]
                self._logger.info(
                    f"Continuing the full sync of '{stream}' after {count} documents, after the _id {state['after']}"
                )
            else:
                position = operation_time
                after = NO_ID
                count = 0
            if filtering is not None and filtering.has_advanced_rules():
                # The change stream has every change of the collection, which can't continue a snapshot of what a rule selects.
                position = None
            if not self.typed_ids:
                # Without a position no stream starts on ids that two documents can share.
                position = None

            guard = None
            # A change stream that is read along with the collection needs someone who continues it.
            if position is not None and (token is not None or self._streaming_in_use()):
                tail = ChangeTail(
                    self,
                    read,
                    {"resume_after": token}
                    if token is not None
                    else {"start_at_operation_time": Timestamp(*position)},
                )
            elif position is not None:
                try:
                    total = await read.collection.estimated_document_count()
                except PyMongoError:
                    total = None
                guard = OplogGuard(
                    read.collection, stream, position, total, self._logger
                )
                await guard.check(count)
                if guard.lost:
                    position = guard = None

            chunk_started = time.monotonic()
            async for docs, last_id in self._chunks(read, find_options, after):
                for doc in docs:
                    yield self._stream_doc(doc), None
                count += len(docs)
                state = {
                    "cluster_time": position,
                    "after": encode_position(last_id, uuid_representation),
                    "read": count,
                }
                if tail is not None:
                    # Every chunk that was read before one of these changes is already yielded, so a change never precedes an older copy of its document.
                    seconds = max(
                        TAIL_MIN_SECONDS,
                        TAIL_SHARE * (time.monotonic() - chunk_started),
                    )
                    async for operation in tail.changes(seconds):
                        yield operation
                    self._advance_session(read.session, tail.time)
                    state["resume_token"] = _stored_token(tail.token)
                yield Checkpoint(stream, state)
                if guard is not None:
                    guard.collection = read.collection
                    await guard.check(count)
                    if guard.lost:
                        position = guard = None
                chunk_started = time.monotonic()

            final_state = {"cluster_time": position} if position is not None else None
            if tail is not None:
                # The read saw writes up to here, the index has all of them once the stream is past it.
                read_until = read.session.operation_time
                async for operation in tail.changes(TAIL_END_SECONDS, read_until):
                    yield operation
                if not tail.reached(read_until):
                    self._logger.warning(
                        f"The change stream of '{stream}' did not reach the end of this full sync within {duration(TAIL_END_SECONDS)}. "
                        "A streaming sync applies the changes that are left."
                    )
                if tail.token is not None:
                    final_state = {"resume_token": _stored_token(tail.token)}
            elif guard is not None:
                guard.collection = read.collection
                await guard.check(count, force=True)
                if guard.lost:
                    final_state = None
        finally:
            if tail is not None:
                await tail.close()
            await read.session.end_session()

        yield Checkpoint(stream, final_state, complete=True)

    async def _natural_order_sync(
        self, collection, session, find_options, filtering, operation_time
    ):
        """Reads the collection as it is stored, with one cursor.

        Nothing marks a place in that order, so the sync saves no progress and does not read the change stream: the oplog has to cover it.
        """
        stream = self._stream_name()
        position = operation_time
        if (
            filtering is not None and filtering.has_advanced_rules()
        ) or not self.typed_ids:
            position = None
        guard = None
        if position is not None:
            try:
                total = await collection.estimated_document_count()
            except PyMongoError:
                total = None
            guard = OplogGuard(collection, stream, position, total, self._logger)
            await guard.check(0)
        read = 0
        cursor = collection.find_raw_batches(
            **find_options, hint=NATURAL_ORDER, session=session
        )
        try:
            answers = aiter(cursor)
            while True:
                with pymongo.timeout(READ_TIMEOUT_SECONDS):
                    raw = await anext(answers, None)
                if raw is None:
                    break
                for doc in bson.decode_all(raw, collection.codec_options):
                    yield self._stream_doc(doc), None
                    read += 1
                if guard is not None:
                    await guard.check(read)
        finally:
            await cursor.close()
        if guard is not None:
            await guard.check(read, force=True)
            if guard.lost:
                position = None
        yield Checkpoint(
            stream,
            {"cluster_time": position} if position is not None else None,
            complete=True,
        )

    @staticmethod
    def _advance_session(session, cluster_time):
        """Makes the next read of a causally consistent session wait for a secondary that does not have the changes yet that the stream returned."""
        if cluster_time is not None:
            session.advance_operation_time(cluster_time)

    def _change_stream_privilege_message(self, error):
        return (
            f"The user '{self.user}' is not allowed to open a change stream on '{self._stream_name()}'. Streaming needs the 'find' and 'changeStream' "
            f"actions on the collection, which the built-in role 'read' on its database grants. ({error})"
        )

    async def discover(self):
        """The configured collection is the one stream, with the top-level fields of its first documents."""
        client = self.get_client()
        collection = client[self.configuration["database"]][
            self.configuration["collection"]
        ]
        # Only the types are read, so a date the configured conversion refuses must not fail the discovery.
        collection = collection.with_options(
            codec_options=collection.codec_options.with_options(
                datetime_conversion=DatetimeConversion.DATETIME_AUTO
            )
        )
        types = {}
        async with collection.find(limit=DISCOVER_SAMPLE_DOCUMENTS) as cursor:
            async for doc in cursor:
                for name, value in doc.items():
                    types.setdefault(name, set()).add(bson_type_name(value))

        modes = [SYNC_MODE_FULL]
        # Change streams need a replica set.
        if self.typed_ids and await self._change_stream_start() is not None:
            modes.append(SYNC_MODE_STREAMING)
        return Catalog(
            [
                Stream(
                    name=self._stream_name(),
                    fields=[
                        Field(name, " | ".join(sorted(names)))
                        for name, names in types.items()
                    ],
                    primary_key=["_id"],
                    supported_sync_modes=modes,
                )
            ]
        )

    def _streaming_selected(self):
        """Full syncs read the collection whatever is selected, a selection only decides whether it is streamed."""
        selected = self.selected_streams()
        if selected is None:
            return True
        stream = selected.get(self._stream_name())
        return stream is not None and stream.sync_mode == SYNC_MODE_STREAMING

    def _change_operation(self, change):
        """Maps a change event to the operation on its document, `None` if there is nothing to do."""
        stream = self._stream_name()
        operation_type = change["operationType"]

        if operation_type in CHANGE_STREAM_WRITES:
            doc = change.get("fullDocument")
            # The document was deleted after this change, its delete event follows.
            if doc is None:
                return None
            return self._stream_doc(doc), None, "index"

        if operation_type == "delete":
            return (
                self._stream_doc({"_id": change["documentKey"]["_id"]}),
                None,
                "delete",
            )

        if operation_type in CHANGE_STREAM_INVALIDATIONS:
            raise StreamingResyncRequired(
                stream, f"the collection was changed by '{operation_type}'"
            )

        return None

    def streaming_unavailable(self):
        """Why no stream of this configuration starts, which the scheduler puts on a streaming job that waits."""
        if self.typed_ids:
            return None
        return (
            f"streaming needs the setting '{TYPED_IDS_LABEL}', which is off. "
            "With the ids of earlier versions two documents can share one Elasticsearch document, and deleting one would remove the other. "
            "Turn the setting on"
        )

    async def get_docs_streaming(self, filtering=None):
        stream = self._stream_name()
        unavailable = self.streaming_unavailable()
        if unavailable is not None:
            raise StreamingResyncRequired(stream, unavailable)
        if filtering is not None and filtering.has_advanced_rules():
            raise StreamingResyncRequired(
                stream,
                "streaming does not support advanced sync rules, a full sync applies them",
            )

        if not self._streaming_selected():
            msg = f"Stream '{stream}' is not selected with the sync mode 'streaming'."
            raise StreamNotSelectedError(msg)
        if not await self._is_collection():
            raise StreamingResyncRequired(
                stream,
                "MongoDB opens no change stream on a view, a time series collection or an internal collection",
            )
        checkpoint = self.checkpoint(stream)
        state = checkpoint.state if checkpoint is not None else None
        if not state:
            raise StreamingResyncRequired(
                stream,
                "no full sync stored a change stream position, which needs a collection on a replica set or a sharded cluster",
            )
        # Without a saved position the stream starts where the full sync read the collection.
        state = self.streaming_position() or state
        cluster_time = state.get("cluster_time")
        position: dict[str, Any] = {
            "resume_after": _resume_token(state.get("resume_token")),
            "start_at_operation_time": Timestamp(*cluster_time)
            if cluster_time
            else None,
        }
        db = self.get_client()[self.configuration["database"]]
        collection = db[self.configuration["collection"]]
        unsaved_changes = 0
        last_checkpoint = time.monotonic()
        failing_since = None
        attempt = 0
        while True:
            changes = None
            try:
                with pymongo.timeout(READ_TIMEOUT_SECONDS):
                    changes = await collection.watch(
                        CHANGE_STREAM_PIPELINE,
                        full_document="updateLookup",
                        max_await_time_ms=CHANGE_STREAM_MAX_AWAIT_MS,
                        **position,
                    )
                while changes.alive:
                    with pymongo.timeout(READ_TIMEOUT_SECONDS):
                        change = await changes.try_next()
                    failing_since = None
                    attempt = 0
                    if change is not None:
                        operation = self._change_operation(change)
                        if operation is not None:
                            yield operation
                        unsaved_changes += 1

                    # Without changes this is the token of the server's last batch, so the position also advances on an idle collection.
                    token = changes.resume_token
                    if token is None:
                        continue
                    # Everything up to this token was yielded, a stream that is opened again continues after it.
                    position = {"resume_after": token}
                    idle = change is None and (
                        unsaved_changes > 0
                        or time.monotonic() - last_checkpoint
                        >= CHANGE_STREAM_IDLE_CHECKPOINT_SECONDS
                    )
                    if idle or unsaved_changes >= CHANGE_STREAM_CHECKPOINT_CHANGES:
                        yield StreamPosition(
                            {"resume_token": _stored_token(token)},
                            source_time=_token_time(token),
                            # An empty batch is the server saying that it scanned the oplog to this token.
                            caught_up=change is None,
                        )
                        unsaved_changes = 0
                        last_checkpoint = time.monotonic()
                break
            except PyMongoError as e:
                if (
                    isinstance(e, OperationFailure)
                    and e.code in CHANGE_STREAM_UNRESUMABLE_CODES
                ):
                    raise StreamingResyncRequired(
                        stream, f"the change stream can't be resumed ({e})"
                    ) from e
                if isinstance(e, OperationFailure) and e.code == UNAUTHORIZED_CODE:
                    raise MissingPrivilegeError(
                        self._change_stream_privilege_message(e)
                    ) from e
                if (
                    isinstance(e, OperationFailure)
                    and e.code == AUTHENTICATION_FAILED_CODE
                ):
                    raise
                # The driver resumes once by itself. An election, a restart of a shard or of mongos can take longer.
                now = time.monotonic()
                failing_since = failing_since or now
                if now - failing_since >= CHANGE_STREAM_RETRY_SECONDS:
                    raise
                self._logger.warning(
                    f"The change stream of '{stream}' failed, opening it again: {e}"
                )
                await asyncio.sleep(
                    min(2**attempt, CHANGE_STREAM_RETRY_MAX_INTERVAL_SECONDS)
                )
                attempt += 1
            finally:
                if changes is not None:
                    await changes.close()

        raise StreamingResyncRequired(stream, "the change stream was closed")

    def check_conflicting_values(self, value):
        if value == "true":
            value = True
        elif value == "false":
            value = False
        else:
            value = None

        if value != self.ssl_enabled:
            msg = "The value of SSL/TLS must be the same in the hostname and configuration field."
            raise ConfigurableFieldValueError(msg)

    async def validate_config(self):
        await super().validate_config()

        if self.datetime_conversion not in DATETIME_CONVERSION_OPTIONS:
            msg = (
                f"Invalid 'Out-of-range date handling' value '{self.datetime_conversion}'. "
                f"Must be one of: {', '.join(DATETIME_CONVERSION_OPTIONS)}."
            )
            raise ConfigurableFieldValueError(msg)

        if self.read_order not in READ_ORDERS:
            msg = f"Invalid 'Full sync read order' value '{self.read_order}'. Must be one of: {', '.join(READ_ORDERS)}."
            raise ConfigurableFieldValueError(msg)

        parsed_url = urllib.parse.urlparse(self.host)
        query_params = urllib.parse.parse_qs(parsed_url.query)

        if "ssl" in query_params:
            ssl_value = query_params.get("ssl", ["None"])[0]
            self.check_conflicting_values(ssl_value)

        if "tls" in query_params:
            ssl_value = query_params.get("tls", ["None"])[0]
            self.check_conflicting_values(ssl_value)

        user = self.configuration["user"]
        configured_database_name = self.configuration["database"]
        configured_collection_name = self.configuration["collection"]

        client = self.get_client()
        # First check if collection is accessible
        try:
            # authorizedCollections lets a user with access to just this collection look it up
            found_collection_names = await client[
                configured_database_name
            ].list_collection_names(
                filter={"name": configured_collection_name},
                authorizedCollections=True,
            )
            if configured_collection_name in found_collection_names:
                return
        except OperationFailure:
            self._logger.debug(
                f"Unable to look up '{configured_database_name}.{configured_collection_name}' as user '{user}'"
            )

        # If it's not accessible, try to make a good user-friendly error message
        try:
            # We will try to access some databases/collections to give a friendly message
            # That will suggest the name of existing collection - but only if the user
            # that we use to log in into MongoDB has access to it
            existing_database_names = await client.list_database_names()

            self._logger.debug(f"Existing databases: {existing_database_names}")

            if configured_database_name not in existing_database_names:
                msg = (
                    f"Database '{configured_database_name}' does not exist or user '{user}' has no privilege on it: a sync needs the 'find' action "
                    f"on the collection. Databases the user can see: {', '.join(existing_database_names)}"
                )
                raise ConfigurableFieldValueError(msg)

            database = client[configured_database_name]

            existing_collection_names = await database.list_collection_names()
            self._logger.debug(
                f"Existing collections in {configured_database_name}: {existing_collection_names}"
            )

            if configured_collection_name not in existing_collection_names:
                msg = (
                    f"Collection '{configured_collection_name}' does not exist within database '{configured_database_name}' or user '{user}' has no privilege "
                    f"on it: a sync needs the 'find' action on the collection. Collections the user can see: {', '.join(existing_collection_names)}"
                )
                raise ConfigurableFieldValueError(msg)
            else:
                self._logger.debug(
                    f"Found {configured_database_name}.{configured_collection_name} as user {user}"
                )
        except OperationFailure as e:
            # This happens if the user has no access to operations to list collection/database names
            # Managed MongoDB never gets here, but if we're running against a standalone mongo
            # Then this code can trigger
            msg = f"Database '{configured_database_name}' or collection '{configured_collection_name}' is not accessible by user '{user}'. Verify that these database and collection exist, and specified user has access to it ({e})"
            raise ConfigurableFieldValueError(msg) from e
