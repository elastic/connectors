#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import base64
import os
import time
import urllib.parse
from copy import deepcopy
from datetime import datetime
from tempfile import NamedTemporaryFile

from bson import (
    OLD_UUID_SUBTYPE,
    Binary,
    DatetimeConversion,
    DatetimeMS,
    DBRef,
    Decimal128,
    ObjectId,
    Timestamp,
)
from bson.binary import UUID_SUBTYPE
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
    StreamingResyncRequired,
    StreamPosition,
)
from pymongo import AsyncMongoClient
from pymongo.errors import OperationFailure
from pymongo.read_concern import ReadConcern

from connectors.sources.mongo.validator import (
    MongoAdvancedRulesValidator,
    check_find_options,
)
from connectors.utils import get_pem_format

# Config value name -> pymongo enum. "DATETIME" is the legacy default (raises).
DATETIME_CONVERSION_OPTIONS = dict(DatetimeConversion.__members__)
DEFAULT_DATETIME_CONVERSION = DatetimeConversion.DATETIME.name

CHANGE_STREAM_MAX_AWAIT_MS = 500
# A checkpoint follows this many changes at the latest, and an idle stream yields one this often.
CHANGE_STREAM_CHECKPOINT_CHANGES = 500
CHANGE_STREAM_IDLE_CHECKPOINT_SECONDS = 2
# ChangeStreamFatalError and ChangeStreamHistoryLost
CHANGE_STREAM_UNRESUMABLE_CODES = (280, 286)
READ_CONCERN_MAJORITY_NOT_ENABLED = 148
CHANGE_STREAM_WRITES = ("insert", "update", "replace")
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


class StreamNotSelectedError(Exception):
    pass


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
        self.collection = None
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
                    {"label": "Raise an error (legacy)", "value": "DATETIME"},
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
                    "How to handle MongoDB dates outside the supported range "
                    "(years 1-9999). 'Raise an error' is the legacy behavior; "
                    "the other options let the sync continue by clamping or "
                    "storing raw epoch milliseconds."
                ),
                "type": "str",
                "ui_restrictions": ["advanced"],
                "value": DEFAULT_DATETIME_CONVERSION,
            },
        }

    def get_client(self):
        if self.client is None:
            self.client = self._create_client()
        return self.client

    def _create_client(self):
        try:
            client_params = {}

            # How to decode out-of-range dates; defaults to legacy (raise).
            client_params["datetime_conversion"] = DATETIME_CONVERSION_OPTIONS.get(
                self.datetime_conversion, DatetimeConversion.DATETIME
            )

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
        def _serialize(value):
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
            elif isinstance(value, DBRef):
                value = _serialize(value.as_doc().to_dict())
            elif isinstance(value, DatetimeMS):
                # Out-of-range date (DATETIME_AUTO/MS mode); keep raw epoch ms.
                value = int(value)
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
            return value

        for key, value in doc.items():
            doc[key] = _serialize(value)

        return doc

    def _stream_name(self):
        return f"{self.configuration['database']}.{self.configuration['collection']}"

    def _stream_doc(self, doc):
        doc = self.serialize(doc)
        doc[STREAM_FIELD] = self._stream_name()
        return doc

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

    async def _change_stream_start(self, session=None):
        """The position a change stream has to start from to see every write that a read started now can miss."""
        response = await self.get_client().admin.command("ping", session=session)
        operation_time = response.get("operationTime")
        # Only replica set members report an operation time.
        if operation_time is None or not await self._is_collection():
            return None
        return {"cluster_time": [operation_time.time, operation_time.inc]}

    async def get_docs(self, filtering=None):  # type: ignore
        client = self.get_client()
        db = client[self.configuration["database"]]
        # A write read with a weaker read concern can be rolled back by a failover, and no change event takes it out of the index.
        collection = db.get_collection(
            self.configuration["collection"], read_concern=ReadConcern("majority")
        )

        # In a causally consistent session a secondary that is behind waits until it has caught up with the start position.
        session = client.start_session(causal_consistency=True)
        try:
            change_stream_start = await self._change_stream_start(session)

            if filtering and filtering.has_advanced_rules():
                advanced_rules = filtering.get_advanced_rules()

                if "find" in advanced_rules:
                    find_kwargs = advanced_rules.get("find", {})
                    check_find_options(find_kwargs)

                    async with collection.find(
                        **find_kwargs, session=session
                    ) as cursor:
                        async for doc in cursor:
                            yield self._stream_doc(doc), None  # noqa: ASYNC119

                elif "aggregate" in advanced_rules:
                    aggregate_kwargs = deepcopy(advanced_rules.get("aggregate", {}))
                    pipeline = aggregate_kwargs.pop("pipeline", [])

                    async with await collection.aggregate(
                        pipeline=pipeline, **aggregate_kwargs, session=session
                    ) as cursor:
                        async for doc in cursor:
                            yield self._stream_doc(doc), None  # noqa: ASYNC119
            else:
                async with collection.find(session=session) as cursor:
                    async for doc in cursor:
                        yield self._stream_doc(doc), None  # noqa: ASYNC119
        except OperationFailure as e:
            if e.code == READ_CONCERN_MAJORITY_NOT_ENABLED:
                raise MajorityReadConcernUnavailable from e
            raise
        finally:
            await session.end_session()

        yield Checkpoint(self._stream_name(), change_stream_start, complete=True)

    async def discover(self):
        """The configured collection is the one stream, with the top-level fields of its first documents."""
        client = self.get_client()
        collection = client[self.configuration["database"]][
            self.configuration["collection"]
        ]
        types = {}
        async with collection.find(limit=DISCOVER_SAMPLE_DOCUMENTS) as cursor:
            async for doc in cursor:
                for name, value in doc.items():
                    types.setdefault(name, set()).add(bson_type_name(value))

        modes = [SYNC_MODE_FULL]
        # Change streams need a replica set.
        if await self._change_stream_start() is not None:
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

    async def get_docs_streaming(self, filtering=None):
        if filtering is not None and filtering.has_advanced_rules():
            msg = "Streaming sync does not support advanced sync rules."
            raise NotImplementedError(msg)

        stream = self._stream_name()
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
        db = self.get_client()[self.configuration["database"]]
        collection = db[self.configuration["collection"]]
        changes = None
        unsaved_changes = 0
        last_checkpoint = time.monotonic()
        try:
            changes = await collection.watch(
                full_document="updateLookup",
                max_await_time_ms=CHANGE_STREAM_MAX_AWAIT_MS,
                resume_after=_resume_token(state.get("resume_token")),
                start_at_operation_time=Timestamp(*cluster_time)
                if cluster_time
                else None,
            )
            while changes.alive:
                change = await changes.try_next()
                if change is not None:
                    operation = self._change_operation(change)
                    if operation is not None:
                        yield operation
                    unsaved_changes += 1

                # Without changes this is the token of the server's last batch, so the position also advances on an idle collection.
                token = changes.resume_token
                if token is None:
                    continue
                idle = change is None and (
                    unsaved_changes > 0
                    or time.monotonic() - last_checkpoint
                    >= CHANGE_STREAM_IDLE_CHECKPOINT_SECONDS
                )
                if idle or unsaved_changes >= CHANGE_STREAM_CHECKPOINT_CHANGES:
                    yield StreamPosition(
                        {"resume_token": _stored_token(token)},
                        source_time=_token_time(token),
                    )
                    unsaved_changes = 0
                    last_checkpoint = time.monotonic()
        except OperationFailure as e:
            if e.code in CHANGE_STREAM_UNRESUMABLE_CODES:
                raise StreamingResyncRequired(
                    stream, f"the change stream can't be resumed ({e})"
                ) from e
            raise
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
                msg = f"Database '{configured_database_name}' does not exist. Existing databases: {', '.join(existing_database_names)}"
                raise ConfigurableFieldValueError(msg)

            database = client[configured_database_name]

            existing_collection_names = await database.list_collection_names()
            self._logger.debug(
                f"Existing collections in {configured_database_name}: {existing_collection_names}"
            )

            if configured_collection_name not in existing_collection_names:
                msg = f"Collection '{configured_collection_name}' does not exist within database '{configured_database_name}'. Existing collections: {', '.join(existing_collection_names)}"
                raise ConfigurableFieldValueError(msg)
            else:
                self._logger.debug(
                    f"Found {configured_database_name}.{configured_collection_name} as user {user}"
                )
        except OperationFailure as e:
            # This happens if the user has no access to operations to list collection/database names
            # Managed MongoDB never gets here, but if we're running against a standalone mongo
            # Then this code can trigger
            msg = f"Database '{configured_database_name}' or collection '{configured_collection_name}' is not accessible by user '{user}'. Verify that these database and collection exist, and specified user has access to it"
            raise ConfigurableFieldValueError(msg) from e
