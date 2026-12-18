#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import copy
import hashlib
import itertools
import json
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime
from decimal import Decimal
from unittest import mock
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID

import aiofiles.os
import bson
import pytest
from bson import (
    Binary,
    DatetimeConversion,
    DatetimeMS,
    DBRef,
    MaxKey,
    MinKey,
    ObjectId,
    Regex,
    Timestamp,
)
from bson.binary import UuidRepresentation
from bson.code import Code
from bson.codec_options import CodecOptions
from bson.decimal128 import Decimal128
from bson.int64 import Int64
from connectors_sdk.catalog import Field, SelectedStream, Stream
from connectors_sdk.filtering.validation import Filter, InvalidFilteringError
from connectors_sdk.source import (
    DEFAULT_CONFIGURATION,
    STREAM_FIELD,
    Checkpoint,
    ConfigurableFieldValueError,
    DataSourceConfiguration,
    MalformedConfigurationError,
    SnapshotRestartRequired,
    StreamingResyncRequired,
    StreamPosition,
)
from connectors_sdk.utils import hash_id
from elastic_transport import JsonSerializer
from pymongo import AsyncMongoClient
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import (
    AutoReconnect,
    ConfigurationError,
    CursorNotFound,
    ExecutionTimeout,
    OperationFailure,
)
from pymongo.read_preferences import ReadPreference

from connectors.catalog import CatalogPublisher
from connectors.dead_letter import framework_configuration
from connectors.protocol import Connector
from connectors.sources.mongo import MongoAdvancedRulesValidator, MongoDataSource
from connectors.sources.mongo.datasource import (
    CHANGE_STREAM_PIPELINE,
    CHANGE_STREAM_RETRY_SECONDS,
    DISCOVER_SAMPLE_DOCUMENTS,
    FULL_SYNC_CHECKPOINT_DOCUMENTS,
    FULL_SYNC_RETRY_SECONDS,
    ID_ORDER,
    OUT_OF_RANGE_DATE_WARNINGS,
    READ_TIMEOUT_SECONDS,
    TAIL_END_SECONDS,
    TAIL_MAX_AWAIT_MS,
    MissingPrivilegeError,
    OplogGuard,
    StreamNotSelectedError,
    _stored_token,
    _token_time,
    _token_timestamp,
    bson_type_name,
)
from connectors.sources.mongo.ids import (
    decode_position,
    document_id,
    encode_position,
    released_document_id,
)
from connectors.sources.mongo.oplog import (
    OplogWindow,
    change_stream_can_start,
    oplog_window,
)
from connectors.sync_job_runner import ES_ID_SIZE_LIMIT
from tests.commons import AsyncIterator
from tests.sources.support import create_source

DEFAULT_DATABASE = "db"
DEFAULT_COLLECTION = "col"
STREAM = f"{DEFAULT_DATABASE}.{DEFAULT_COLLECTION}"
DATASOURCE = "connectors.sources.mongo.datasource"


@pytest.fixture
def read_timeouts():
    """The seconds of every `pymongo.timeout` block a read ran in."""
    seconds = []
    active = []

    @contextmanager
    def timeout(limit):
        active.append(limit)
        try:
            yield
        finally:
            active.pop()

    def running():
        seconds.append(active[-1] if active else None)

    with mock.patch(f"{DATASOURCE}.pymongo.timeout", timeout):
        yield seconds, running


class AsyncCursorMock(AsyncIterator):
    def __init__(self, items, reusable=False):
        super().__init__(items=items, reusable=reusable)
        self.closed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        self.closed = True


@asynccontextmanager
async def create_mongo_source(
    host="mongodb://127.0.0.1:27021",
    database=DEFAULT_DATABASE,
    collection=DEFAULT_COLLECTION,
    ssl_enabled=False,
    ssl_ca="",
    tls_insecure=False,
    datetime_conversion="DATETIME",
    read_order="_id",
    typed_document_ids=True,
):
    async with create_source(
        MongoDataSource,
        host=host,
        user="foo",
        password="bar",
        direct_connection=True,
        database=database,
        collection=collection,
        ssl_enabled=ssl_enabled,
        ssl_ca=ssl_ca,
        tls_insecure=tls_insecure,
        datetime_conversion=datetime_conversion,
        read_order=read_order,
        typed_document_ids=typed_document_ids,
    ) as source:
        yield source


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "advanced_rules, is_valid",
    [
        (
            # empty advanced rules
            {},
            True,
        ),
        (
            # valid aggregate
            {
                "aggregate": {
                    "allowDiskUse": True,
                    "maxTimeMS": 1,
                    "batchSize": 1,
                    "let": {"key": "value"},
                    "pipeline": [{"$project": {"name": {"$toUpper": "$name"}}}],
                }
            },
            True,
        ),
        (
            # unknown field in aggregate
            {"aggregate": {"unknown": True}},
            False,
        ),
        (
            # empty pipeline
            {"aggregate": {"pipeline": []}},
            False,
        ),
        (
            # wrong type
            {"aggregate": {"batchSize": 1.5}},
            False,
        ),
        (
            # valid find
            {
                "find": {
                    "filter": {"key": "value"},
                    "projection": ["field"],
                    "skip": 1,
                    "limit": 10,
                    "no_cursor_timeout": True,
                    "allow_partial_results": False,
                    "batch_size": 5,
                    "return_key": True,
                    "show_record_id": False,
                    "max_time_ms": 10,
                    "allow_disk_use": True,
                }
            },
            True,
        ),
        (
            # partial results would leave out documents, which are then deleted
            {"find": {"allow_partial_results": True}},
            False,
        ),
        (
            # projection as object
            {"find": {"projection": {"key": "value"}}},
            True,
        ),
        (
            # empty projection
            {"find": {"projection": []}},
            False,
        ),
        (
            # wrong type
            {"find": {"skip": 1.5}},
            False,
        ),
        (
            # unknown field in find
            {"find": {"unknown": 42}},
            False,
        ),
        (
            # unknown top level field
            {"filter": {}},
            False,
        ),
        (
            # aggregate and find present
            {"aggregate": {}, "find": {}},
            False,
        ),
    ],
)
async def test_advanced_rules_validator(advanced_rules, is_valid):
    validation_result = await MongoAdvancedRulesValidator().validate(advanced_rules)
    assert validation_result.is_valid == is_valid


@pytest.mark.asyncio
async def test_advanced_rules_validator_rejects_allow_partial_results():
    validation_result = await MongoAdvancedRulesValidator().validate(
        {"find": {"filter": {"key": "value"}, "allow_partial_results": True}}
    )

    assert not validation_result.is_valid
    assert "allow_partial_results" in validation_result.validation_message
    assert "deleted from the index" in validation_result.validation_message


@pytest.mark.parametrize(
    "pipeline, write_stage",
    [
        ([{"$match": {"a": 1}}, {"$out": "copy"}], "$out"),
        ([{"$out": {"db": "other", "coll": "copy"}}], "$out"),
        ([{"$match": {"a": 1}}, {"$merge": {"into": "copy"}}], "$merge"),
        ([{"$facet": {"read": [{"$count": "n"}], "write": [{"$out": "c"}]}}], "$out"),
        (
            [{"$lookup": {"from": "b", "as": "b", "pipeline": [{"$merge": "c"}]}}],
            "$merge",
        ),
        ([{"$unionWith": {"coll": "b", "pipeline": [{"$out": "c"}]}}], "$out"),
        (
            [
                {
                    "$facet": {
                        "nested": [
                            {
                                "$unionWith": {
                                    "coll": "b",
                                    "pipeline": [
                                        {
                                            "$lookup": {
                                                "from": "c",
                                                "as": "c",
                                                "pipeline": [{"$merge": "d"}],
                                            }
                                        }
                                    ],
                                }
                            }
                        ]
                    }
                }
            ],
            "$merge",
        ),
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validator_rejects_pipelines_that_write(
    pipeline, write_stage
):
    validation_result = await MongoAdvancedRulesValidator().validate(
        {"aggregate": {"pipeline": pipeline}}
    )

    assert not validation_result.is_valid
    assert (
        validation_result.validation_message
        == f"'{write_stage}' is not supported in an 'aggregate' pipeline: it writes to the source database."
    )


@pytest.mark.parametrize(
    "pipeline",
    [
        [{"$replaceRoot": {"newRoot": {"$mergeObjects": ["$a", "$b"]}}}],
        [{"$project": {"out": "$out", "merge": "$merge"}}],
        [{"$match": {"field": {"$in": ["$out", "$merge"]}}}],
        [{"$lookup": {"from": "b", "localField": "a", "foreignField": "a", "as": "b"}}],
        [{"$lookup": {"from": "b", "as": "b", "pipeline": [{"$match": {"a": 1}}]}}],
        [{"$unionWith": "b"}],
        [{"$unionWith": {"coll": "b", "pipeline": [{"$project": {"a": 1}}]}}],
        [{"$facet": {"count": [{"$count": "n"}], "top": [{"$limit": 5}]}}],
        ["not a stage"],
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validator_accepts_pipelines_that_only_read(pipeline):
    validation_result = await MongoAdvancedRulesValidator().validate(
        {"aggregate": {"pipeline": pipeline}}
    )

    assert validation_result.is_valid


def build_resp():
    doc1 = {"_id": "one", "tuple": (1, 2, 3), "date": datetime.now()}
    doc2 = {"_id": "two", "dict": {"a": "b"}, "decimal": Decimal128("0.0005")}

    class Docs(dict):
        def __init__(self):
            self["cursor"] = self
            self["id"] = 0
            self["firstBatch"] = [doc1, doc2]
            self["nextBatch"] = []

    resp = mock.MagicMock()
    resp.docs = [Docs()]
    return resp


@pytest.mark.asyncio
async def test_get_docs():
    docs = [
        {"_id": "one", "list": [1, 2, 3], "date": datetime.now()},
        {"_id": "two", "dict": {"a": "b"}, "decimal": Decimal128("0.0005")},
    ]
    async with full_sync_source(docs, ping_response={"ok": 1}) as (source, _):
        items = [item async for item in source.get_docs()]

    assert [doc["_id"] for doc, _ in items[:-2]] == ["one", "two"]
    assert all(doc["_sync_stream"] == STREAM for doc, _ in items[:-2])
    assert items[-1] == Checkpoint(STREAM, None, complete=True)


@pytest.mark.asyncio
async def test_ping_when_called_then_does_not_raise():
    admin_mock = Mock()
    command_mock = AsyncMock()
    admin_mock.command = command_mock

    class MockedClient:
        @property
        def admin(self):
            return admin_mock

    async with create_mongo_source() as source:
        with mock.patch.object(source, "get_client", return_value=MockedClient()):
            await source.ping()

        command_mock.assert_awaited_once_with("ping")


@pytest.mark.asyncio
async def test_mongo_data_source_get_docs_when_advanced_rules_find_present():
    async with create_mongo_source() as source:
        filtering = Filter(
            {
                "advanced_snippet": {
                    "value": {
                        "find": {
                            "filter": {"key": "value"},
                            "projection": ["field"],
                            "skip": 1,
                            "limit": 10,
                            "no_cursor_timeout": True,
                            "allow_partial_results": False,
                            "batch_size": 5,
                            "return_key": True,
                            "show_record_id": False,
                            "max_time_ms": 10,
                            "allow_disk_use": True,
                        }
                    }
                }
            }
        )

        with mock.patch.object(source, "get_client") as mock_client:
            client_mock = mock_client.return_value = mongo_client()
            database_mock = client_mock.__getitem__.return_value

            collection_mock = database_mock.__getitem__.return_value
            collection_mock.find = AsyncCursorMock(items=[{"_id": 1}])

            async for _ in source.get_docs(filtering):
                pass

            find_call_kwargs = collection_mock.find.call_kwargs
            assert find_call_kwargs[0] == filtering.get_advanced_rules().get("find") | {
                "session": client_mock.start_session.return_value
            }
            assert collection_mock.find.closed


@pytest.mark.asyncio
async def test_get_docs_rejects_saved_partial_results_rule_without_prior_validation():
    filtering = Filter(
        {"advanced_snippet": {"value": {"find": {"allow_partial_results": True}}}}
    )
    async with create_mongo_source() as source:
        with mock.patch.object(source, "get_client") as mock_client:
            client_mock = mock_client.return_value = mongo_client()
            collection_mock = MagicMock()
            collection_mock.find = AsyncIterator(items=[{"_id": 1}])
            client_mock.__getitem__.return_value.__getitem__.return_value = (
                collection_mock
            )

            with pytest.raises(InvalidFilteringError, match="allow_partial_results"):
                async for _ in source.get_docs(filtering):
                    pass

            assert collection_mock.find.call_kwargs == []


@pytest.mark.asyncio
async def test_mongo_data_source_get_docs_when_advanced_rules_aggregate_present():
    async with create_mongo_source() as source:
        filtering = Filter(
            {
                "advanced_snippet": {
                    "value": {
                        "aggregate": {
                            "allowDiskUse": True,
                            "maxTimeMS": 10,
                            "batchSize": 1,
                            "let": {"key": "value"},
                            "pipeline": [
                                {"$match": {"field1": "value1"}},
                                {"$group": {"_id": "$field2", "count": {"$sum": 1}}},
                            ],
                        }
                    }
                }
            }
        )

        with mock.patch.object(source, "get_client") as mock_client:
            client_mock = mock_client.return_value = mongo_client()
            database_mock = client_mock.__getitem__.return_value

            cursor_mock = AsyncCursorMock(items=[{"_id": 1}])
            collection_mock = database_mock.__getitem__.return_value
            collection_mock.aggregate.return_value = cursor_mock

            async for _ in source.get_docs(filtering):
                pass

            collection_mock.aggregate.assert_awaited_once_with(
                **filtering.get_advanced_rules().get("aggregate"),
                session=client_mock.start_session.return_value,
            )
            assert cursor_mock.closed


class Unserializable:
    def __str__(self):
        return "unserializable"


def mongo_client(ping_response=None, collection_type="collection"):
    """A client with the methods of `AsyncMongoClient`, so awaiting one that is no coroutine fails and so does a missing `await`."""
    client = MagicMock(spec=AsyncMongoClient)
    client.admin = MagicMock(spec=AsyncDatabase)
    client.admin.command.return_value = ping_response or {}
    database = client.__getitem__.return_value = MagicMock(spec=AsyncDatabase)
    database.__getitem__.return_value = MagicMock(spec=AsyncCollection)
    database.list_collections.return_value = AsyncCursorMock(
        items=[{"name": DEFAULT_COLLECTION, "type": collection_type}],
        reusable=True,
    )
    # Tests replace the collection after the client is made.
    database.get_collection.side_effect = lambda name, **options: database[name]
    client.start_session.return_value = MagicMock(spec=AsyncClientSession)
    return client


def patch_async(target, **kwargs):
    return mock.patch(target, new_callable=AsyncMock, **kwargs)


LIST_DATABASE_NAMES = (
    "pymongo.asynchronous.mongo_client.AsyncMongoClient.list_database_names"
)
LIST_COLLECTION_NAMES = (
    "pymongo.asynchronous.database.AsyncDatabase.list_collection_names"
)
VALIDATE_COLLECTION = "pymongo.asynchronous.database.AsyncDatabase.validate_collection"
CLIENT_CLASS = "connectors.sources.mongo.datasource.AsyncMongoClient"


@pytest.mark.asyncio
async def test_validate_config_when_database_name_invalid_then_raises_exception():
    server_database_names = ["hello", "world"]
    configured_database_name = "something"

    with (
        patch_async(LIST_COLLECTION_NAMES, return_value=[]),
        patch_async(LIST_DATABASE_NAMES, return_value=server_database_names),
    ):
        async with create_mongo_source(
            database=configured_database_name,
            collection="something",
        ) as source:
            with pytest.raises(ConfigurableFieldValueError) as e:
                await source.validate_config()
            # assert that message contains database name from config
            assert e.match(configured_database_name)
            # assert that message contains database names from the server too
            for database_name in server_database_names:
                assert e.match(database_name)
            # A user without privileges sees no database, which reads like a missing one.
            assert e.match("or user 'foo' has no privilege on it")
            assert e.match("'find' action")


@pytest.mark.asyncio
async def test_validate_config_when_collection_name_invalid_then_raises_exception():
    server_database_names = ["hello"]
    server_collection_names = ["first", "second"]
    configured_database_name = "hello"
    configured_collection_name = "third"

    with (
        patch_async(LIST_DATABASE_NAMES, return_value=server_database_names),
        patch_async(
            LIST_COLLECTION_NAMES,
            side_effect=[
                [],
                server_collection_names,
            ],
        ),
    ):
        async with create_mongo_source(
            database=configured_database_name,
            collection=configured_collection_name,
        ) as source:
            with pytest.raises(ConfigurableFieldValueError) as e:
                await source.validate_config()
            # assert that message contains database name from config
            assert e.match(configured_collection_name)
            # assert that message contains database names from the server too
            for collection_name in server_collection_names:
                assert e.match(collection_name)


@pytest.mark.asyncio
async def test_validate_config_when_collection_lookup_unauthorized_and_collection_not_listed():
    with (
        patch_async(
            LIST_COLLECTION_NAMES,
            side_effect=[
                OperationFailure("Unauthorized"),
                ["first"],
            ],
        ),
        patch_async(LIST_DATABASE_NAMES, return_value=["hello"]),
    ):
        async with create_mongo_source(database="hello", collection="second") as source:
            with pytest.raises(ConfigurableFieldValueError) as e:
                await source.validate_config()

    assert e.match("Collection 'second' does not exist within database 'hello'")
    assert e.match("or user 'foo' has no privilege on it")


@pytest.mark.asyncio
async def test_validate_config_when_collection_lookup_unauthorized_and_collection_listed():
    with (
        patch_async(
            LIST_COLLECTION_NAMES,
            side_effect=[
                OperationFailure("Unauthorized"),
                ["first", "second"],
            ],
        ),
        patch_async(LIST_DATABASE_NAMES, return_value=["hello"]),
    ):
        async with create_mongo_source(database="hello", collection="second") as source:
            await source.validate_config()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "list_database_names, list_collection_names",
    [
        pytest.param(
            [OperationFailure("Unauthorized")],
            [OperationFailure("Unauthorized")],
            id="databases-not-listable",
        ),
        pytest.param(
            [["hello"]],
            [OperationFailure("Unauthorized"), OperationFailure("Unauthorized")],
            id="collections-not-listable",
        ),
    ],
)
async def test_validate_config_when_collection_access_unauthorized(
    list_database_names, list_collection_names
):
    with (
        patch_async(LIST_COLLECTION_NAMES, side_effect=list_collection_names),
        patch_async(LIST_DATABASE_NAMES, side_effect=list_database_names),
    ):
        async with create_mongo_source(database="hello", collection="second") as source:
            with pytest.raises(ConfigurableFieldValueError) as e:
                await source.validate_config()

    assert e.match("Database 'hello' or collection 'second' is not accessible by user")
    # The answer of the server tells a wrong password from a missing privilege.
    assert e.match("Unauthorized")


@pytest.mark.asyncio
async def test_validate_config_when_configuration_valid_then_does_not_raise():
    configured_database_name = "hello"
    configured_collection_name = "second"

    with (
        patch_async(
            LIST_COLLECTION_NAMES,
            return_value=[configured_collection_name],
        ) as list_collection_names,
        patch_async(LIST_DATABASE_NAMES) as list_database_names,
        patch_async(VALIDATE_COLLECTION) as validate_collection,
    ):
        async with create_mongo_source(
            database=configured_database_name,
            collection=configured_collection_name,
        ) as source:
            await source.validate_config()

    list_collection_names.assert_called_once_with(
        filter={"name": configured_collection_name}, authorizedCollections=True
    )
    list_database_names.assert_not_called()
    # `validate` scans the whole collection and its indexes, and can lock it
    validate_collection.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw, output",
    [
        ({"ref": DBRef("foo", "bar")}, {"ref": {"$ref": "foo", "$id": "bar"}}),
        ({"dec": Decimal128("1.25")}, {"dec": 1.25}),
        (
            {"id": ObjectId("507f1f77bcf86cd799439011")},
            {"id": "507f1f77bcf86cd799439011"},
        ),
        (
            {"some_real_uuid": UUID("abddda2e-96f9-4f51-a512-f1225b0717c0")},
            {"some_real_uuid": UUID("abddda2e-96f9-4f51-a512-f1225b0717c0")},
        ),
        (
            {
                "some_binary_uuid": Binary(
                    b'\xab\xdd\xda.\x96\xf9OQ\xa5\x12\xf1"[\x07\x17\xc0', 4
                )
            },
            {"some_binary_uuid": UUID("abddda2e-96f9-4f51-a512-f1225b0717c0")},
        ),
        (
            {
                "some_binary_uuid": Binary(
                    b'\xab\xdd\xda.\x96\xf9OQ\xa5\x12\xf1"[\x07\x17\xc0', 3
                )
            },
            {"some_binary_uuid": None},
        ),
        (
            # in-range date -> ISO string
            {"created": datetime(2020, 1, 1, 12, 30, 0)},
            {"created": "2020-01-01T12:30:00"},
        ),
        (
            # clamped dates -> ISO string
            {"clamped_max": datetime.max},
            {"clamped_max": datetime.max.isoformat()},
        ),
        (
            {"clamped_min": datetime.min},
            {"clamped_min": datetime.min.isoformat()},
        ),
        (
            # a date the driver could not represent -> the nearest date
            {"ms": DatetimeMS(2**62)},
            {"ms": "9999-12-31T23:59:59.999000"},
        ),
        (
            {"ms_zero": DatetimeMS(0)},
            {"ms_zero": "1970-01-01T00:00:00"},
        ),
        (
            {"nested": {"ms": DatetimeMS(5)}, "list": [DatetimeMS(-(2**62))]},
            {
                "nested": {"ms": "1970-01-01T00:00:00.005000"},
                "list": ["0001-01-01T00:00:00"],
            },
        ),
        (
            # generic binary data is decoded by pymongo as bytes -> base64
            {"blob": b"\x00\x01\xff"},
            {"blob": "AAH/"},
        ),
        (
            # non-UUID Binary subtypes (here MD5) -> base64
            {"md5": Binary(b"\x00\x01\xff", 5)},
            {"md5": "AAH/"},
        ),
        (
            {"files": [{"data": b"ab"}], "nested": {"data": Binary(b"ab", 128)}},
            {"files": [{"data": "YWI="}], "nested": {"data": "YWI="}},
        ),
        (
            # BSON Timestamp -> ISO string of its time part
            {"ts": Timestamp(1700000000, 1)},
            {"ts": "2023-11-14T22:13:20+00:00"},
        ),
    ],
)
async def test_serialize(raw, output):
    async with create_mongo_source() as source:
        assert source.serialize(raw) == output


@pytest.mark.asyncio
async def test_serialize_output_is_accepted_by_the_bulk_serializer():
    doc = {
        "_id": ObjectId("507f1f77bcf86cd799439011"),
        "blob": b"\x00\x01\xff",
        "md5": Binary(b"\x00\x01\xff", 5),
        "uuid": Binary(b'\xab\xdd\xda.\x96\xf9OQ\xa5\x12\xf1"[\x07\x17\xc0', 4),
        "ts": Timestamp(1700000000, 1),
        "nested": {"chunks": [b"ab", Binary(b"cd", 128)]},
    }
    async with create_mongo_source() as source:
        # The elasticsearch client serializes bulk bodies with this serializer;
        # a value it cannot encode fails the whole bulk request.
        JsonSerializer().dumps(source.serialize(doc))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conversion, driver_conversion",
    [
        ("DATETIME", DatetimeConversion.DATETIME_AUTO),
        ("DATETIME_CLAMP", DatetimeConversion.DATETIME_AUTO),
        ("DATETIME_AUTO", DatetimeConversion.DATETIME_AUTO),
        ("DATETIME_MS", DatetimeConversion.DATETIME_MS),
    ],
)
async def test_driver_never_fails_a_read_on_a_date_or_a_string(
    conversion, driver_conversion
):
    async with create_mongo_source(datetime_conversion=conversion) as source:
        codec = source.get_client().codec_options

    assert codec.datetime_conversion == driver_conversion
    assert codec.unicode_decode_error_handler == "replace"
    bson.decode(_encode_out_of_range_date(), codec_options=codec)
    assert bson.decode(
        b"\x10\x00\x00\x00\x02s\x00\x04\x00\x00\x00a\xffb\x00\x00", codec_options=codec
    ) == {"s": "a\ufffdb"}


def _encode_out_of_range_date():
    return bson.encode(
        {"date": DatetimeMS(2**62)},
        codec_options=CodecOptions(datetime_conversion=DatetimeConversion.DATETIME_MS),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conversion, expected",
    [
        ("DATETIME", "9999-12-31T23:59:59.999000"),
        ("DATETIME_CLAMP", "9999-12-31T23:59:59.999000"),
        ("DATETIME_AUTO", 2**62),
        ("DATETIME_MS", 2**62),
    ],
)
async def test_out_of_range_date_conversion_and_serialization(conversion, expected):
    async with create_mongo_source(datetime_conversion=conversion) as source:
        client = source.get_client()
        codec = client.codec_options

        decoded = bson.decode(_encode_out_of_range_date(), codec_options=codec)
        serialized = source.serialize(dict(decoded))

        assert serialized["date"] == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conversion, warnings",
    [("DATETIME", 1), ("DATETIME_CLAMP", 0), ("DATETIME_AUTO", 0)],
)
async def test_out_of_range_date_is_indexed_with_a_warning_that_names_the_document(
    conversion, warnings
):
    doc = {"_id": 7, "at": DatetimeMS(2**62), "nested": [{"at": DatetimeMS(-(2**62))}]}
    in_range = {"_id": 8, "at": datetime(2026, 1, 2)}
    async with create_mongo_source(datetime_conversion=conversion) as source:
        source._logger = Mock()
        indexed = source._stream_doc(doc)
        source._stream_doc(in_range)

    assert indexed["_id"] == "int:7"
    assert source._logger.warning.call_count == warnings
    if warnings:
        message = source._logger.warning.call_args.args[0]
        assert "'int:7'" in message
        assert "2 date(s)" in message
        assert indexed["at"] == "9999-12-31T23:59:59.999000"
        assert indexed["nested"] == [{"at": "0001-01-01T00:00:00"}]


@pytest.mark.asyncio
async def test_warnings_about_out_of_range_dates_stop():
    async with create_mongo_source() as source:
        source._logger = Mock()
        for i in range(OUT_OF_RANGE_DATE_WARNINGS + 50):
            source._stream_doc({"_id": i, "at": DatetimeMS(2**62)})

    assert source._logger.warning.call_count == OUT_OF_RANGE_DATE_WARNINGS + 1
    assert "Not logging further" in source._logger.warning.call_args.args[0]


@pytest.mark.asyncio
async def test_validate_config_rejects_unknown_datetime_conversion():
    async with create_mongo_source(datetime_conversion="NOT_A_REAL_OPTION") as source:
        with pytest.raises(ConfigurableFieldValueError) as e:
            await source.validate_config()
        assert e.match("NOT_A_REAL_OPTION")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "certificate_value, tls_insecure",
    [
        (
            # Connection Successful: Certificate: Valid, tls_insecure: False
            "-----BEGIN CERTIFICATE----- Valid-Certificate -----END CERTIFICATE-----",
            False,
        ),
        (
            # Insecure Connection Successful: Certificate: Invalid, tls_insecure: True
            "-----BEGIN CERTIFICATE----- Invalid-Certificate -----END CERTIFICATE-----",
            True,
        ),
    ],
)
@mock.patch("ssl.SSLContext.load_verify_locations")
async def test_ssl_successful_connection(mock_ssl, certificate_value, tls_insecure):
    mock_ssl.return_value = True
    async with create_mongo_source(
        ssl_enabled=True, ssl_ca=certificate_value, tls_insecure=tls_insecure
    ) as source:
        with (
            patch_async(LIST_DATABASE_NAMES, return_value=["db"]),
            patch_async(LIST_COLLECTION_NAMES, return_value=["col"]),
        ):
            await source.validate_config()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "host_value, ssl_value",
    [
        ("mongodb://127.0.0.1:27021/?ssl=true", False),
        ("mongodb://127.0.0.1:27021/?ssl=false", True),
    ],
)
async def test_get_client_when_pass_conflicting_values(host_value, ssl_value):
    async with create_mongo_source(host=host_value, ssl_enabled=ssl_value) as source:
        with pytest.raises(ConfigurableFieldValueError):
            await source.validate_config()


@pytest.mark.asyncio
async def test_one_client_serves_ping_validate_config_and_get_docs():
    client = mongo_client()
    database = client.__getitem__.return_value
    database.list_collection_names = AsyncMock(return_value=[DEFAULT_COLLECTION])
    database.__getitem__.return_value = FakeCollection([{"_id": "one"}])

    with mock.patch(CLIENT_CLASS, return_value=client) as client_class:
        async with create_mongo_source() as source:
            await source.ping()
            await source.validate_config()
            docs = [
                item[0]
                async for item in source.get_docs()
                if not isinstance(item, Checkpoint)
            ]

            client_class.assert_called_once()
            client.close.assert_not_called()

    assert docs == [{"_id": "one", "_sync_stream": STREAM}]
    client.close.assert_called_once()


@pytest.mark.asyncio
async def test_close_closes_the_client_once():
    client = mongo_client()

    with mock.patch(CLIENT_CLASS, return_value=client):
        async with create_mongo_source() as source:
            await source.ping()
            await source.close()
            await source.close()

    client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_close_creates_no_client():
    with mock.patch(CLIENT_CLASS) as client_class:
        async with create_mongo_source() as source:
            await source.close()

    client_class.assert_not_called()


class FakeChangeStream:
    """Returns `polls` one by one, `None` being a poll without a change, then fails or closes."""

    def __init__(self, polls, error=None):
        self.polls = list(polls)
        self.error = error
        self.alive = True
        self.resume_token = None
        self.closed = False

    async def try_next(self):
        if not self.polls:
            if self.error is not None:
                raise self.error
            self.alive = False
            return None
        change = self.polls.pop(0)
        position = change["_id"] if change else f"idle-{len(self.polls)}"
        self.resume_token = {"_data": position}
        return change


def change(operation_type, key, document=None, position=None):
    event = {
        "_id": position or f"{operation_type}-{key}",
        "operationType": operation_type,
        "documentKey": {"_id": key},
    }
    if document is not None:
        event["fullDocument"] = {"_id": key} | document
    return event


@asynccontextmanager
async def streaming_source(polls, state, error=None, collection_type="collection"):
    changes = FakeChangeStream(polls, error)
    changes.close = AsyncMock()
    client = mongo_client(collection_type=collection_type)
    collection = client.__getitem__.return_value.__getitem__.return_value
    collection.watch.return_value = changes

    async with create_mongo_source() as source:
        source.client = client
        source.set_checkpoints(
            {} if state is None else {STREAM: Checkpoint(STREAM, state, complete=True)}
        )
        yield source, collection, changes


@pytest.mark.asyncio
async def test_change_stream_events_become_operations_with_the_ids_of_a_full_sync():
    object_id = ObjectId("65f0c0ffee0000000000abcd")
    polls = [
        change("insert", object_id, {"title": "new", "at": datetime(2026, 1, 2)}),
        change("update", 2, {"title": "changed"}),
        change("replace", "three", {"title": "replaced"}),
        # The document was deleted after this update, so there is nothing to look up.
        change("update", 4),
        change("delete", object_id),
        change("createIndexes", 5),
        None,
    ]
    async with streaming_source(polls, {"resume_token": {"_data": "start"}}) as (
        source,
        collection,
        changes,
    ):
        with pytest.raises(StreamingResyncRequired, match="was closed"):
            items = []
            async for item in source.get_docs_streaming():
                items.append(item)

    assert items == [
        (
            {
                "_id": str(object_id),
                "title": "new",
                "at": "2026-01-02T00:00:00",
                "_sync_stream": STREAM,
            },
            None,
            "index",
        ),
        ({"_id": "int:2", "title": "changed", "_sync_stream": STREAM}, None, "index"),
        ({"_id": "three", "title": "replaced", "_sync_stream": STREAM}, None, "index"),
        ({"_id": str(object_id), "_sync_stream": STREAM}, None, "delete"),
        StreamPosition({"resume_token": {"_data": "idle-0"}}),
    ]
    collection.watch.assert_called_once_with(
        CHANGE_STREAM_PIPELINE,
        full_document="updateLookup",
        max_await_time_ms=500,
        resume_after={"_data": "start"},
        start_at_operation_time=None,
    )
    changes.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_change_stream_starts_at_the_cluster_time_of_the_full_sync():
    async with streaming_source([], {"cluster_time": [1700000000, 7]}) as (
        source,
        collection,
        _,
    ):
        with pytest.raises(StreamingResyncRequired):
            async for _ in source.get_docs_streaming():
                pass

    assert collection.watch.call_args.kwargs["resume_after"] is None
    assert collection.watch.call_args.kwargs["start_at_operation_time"] == Timestamp(
        1700000000, 7
    )


@pytest.mark.asyncio
async def test_change_stream_yields_a_checkpoint_when_idle_and_during_a_burst():
    burst = [change("insert", i, {"n": i}) for i in range(501)]
    async with streaming_source(
        [None, *burst, None], {"resume_token": {"_data": "start"}}
    ) as (source, _, _):
        with (
            mock.patch("connectors.sources.mongo.datasource.time") as time,
            pytest.raises(StreamingResyncRequired),
        ):
            time.monotonic.side_effect = range(0, 100_000, 10)
            checkpoints = []
            async for item in source.get_docs_streaming():
                if isinstance(item, StreamPosition):
                    checkpoints.append(item.state["resume_token"]["_data"])

    # The last one is the poll that finds the fake stream closed.
    assert checkpoints == ["idle-502", "insert-499", "idle-0", "idle-0"]


@pytest.mark.asyncio
@pytest.mark.parametrize("operation_type", ["drop", "rename", "invalidate"])
async def test_change_stream_needs_a_resync_when_the_collection_is_gone(operation_type):
    polls = [change("insert", 1, {"n": 1}), change(operation_type, None)]
    async with streaming_source(polls, {"resume_token": {"_data": "start"}}) as (
        source,
        _,
        _,
    ):
        with pytest.raises(StreamingResyncRequired, match=operation_type) as e:
            items = []
            async for item in source.get_docs_streaming():
                items.append(item)

    assert len(items) == 1
    assert e.value.stream == STREAM


@pytest.mark.asyncio
async def test_change_stream_needs_a_resync_when_its_history_is_lost():
    failure = OperationFailure("Resume of change stream was not possible", 286)
    async with streaming_source([], {"resume_token": {"_data": "start"}}, failure) as (
        source,
        collection,
        changes,
    ):
        with pytest.raises(StreamingResyncRequired):
            async for _ in source.get_docs_streaming():
                pass

    collection.watch.assert_called_once()
    changes.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_change_stream_is_opened_again_where_it_failed():
    failed = FakeChangeStream(
        [change("insert", 1, {}), change("insert", 2, {})],
        AutoReconnect("connection closed"),
    )
    failed.close = AsyncMock()
    async with streaming_source(
        [change("insert", 3, {}), None], {"resume_token": {"_data": "start"}}
    ) as (source, collection, reopened):
        collection.watch.side_effect = [failed, reopened]
        with (
            mock.patch(f"{DATASOURCE}.asyncio.sleep", AsyncMock()) as sleep,
            pytest.raises(StreamingResyncRequired, match="was closed"),
        ):
            items = []
            async for item in source.get_docs_streaming():
                items.append(item)

    assert [
        item[0]["_id"] for item in items if not isinstance(item, StreamPosition)
    ] == [
        "int:1",
        "int:2",
        "int:3",
    ]
    assert [
        call.kwargs["resume_after"] for call in collection.watch.call_args_list
    ] == [
        {"_data": "start"},
        {"_data": "insert-2"},
    ]
    sleep.assert_awaited_once_with(1)
    failed.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_change_stream_that_keeps_failing_fails_the_sync(read_timeouts):
    failure = OperationFailure("Could not find host matching read preference", 133)
    async with streaming_source([], {"resume_token": {"_data": "start"}}, failure) as (
        source,
        collection,
        _,
    ):
        with (
            mock.patch(f"{DATASOURCE}.asyncio.sleep", AsyncMock()) as sleep,
            # Patching `time.monotonic` itself would hand ticks of this clock to the event loop.
            mock.patch(f"{DATASOURCE}.time") as time,
            pytest.raises(OperationFailure),
        ):
            time.monotonic.side_effect = itertools.count(
                0, CHANGE_STREAM_RETRY_SECONDS / 4
            )
            async for _ in source.get_docs_streaming():
                pass

    assert [call.args[0] for call in sleep.await_args_list] == [1, 2, 4, 8]
    assert {
        call.kwargs["resume_after"]["_data"] for call in collection.watch.call_args_list
    } == {"start"}


@pytest.mark.asyncio
async def test_change_stream_needs_a_position_and_no_advanced_rules():
    async with streaming_source([], None) as (source, collection, _):
        with pytest.raises(StreamingResyncRequired, match="replica set"):
            async for _ in source.get_docs_streaming():
                pass

        filtering = Filter({"advanced_snippet": {"value": {"find": {}}}})
        with pytest.raises(StreamingResyncRequired, match="advanced sync rules"):
            async for _ in source.get_docs_streaming(filtering):
                pass

    collection.watch.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ping_response, position",
    [
        (
            {"operationTime": Timestamp(1700000000, 7)},
            {"cluster_time": [1700000000, 7]},
        ),
        ({"ok": 1}, None),
    ],
)
async def test_full_sync_ends_with_the_position_it_started_at(ping_response, position):
    client = mongo_client(ping_response)
    collection = FakeCollection([{"_id": 1}])
    client.__getitem__.return_value.__getitem__.return_value = collection

    async with create_mongo_source() as source:
        source.client = client
        with mock.patch.object(OplogGuard, "check", AsyncMock()):
            items = [item async for item in source.get_docs()]

    assert items == [
        ({"_id": "int:1", "_sync_stream": STREAM}, None),
        Checkpoint(
            STREAM,
            {
                "cluster_time": position and position["cluster_time"],
                "after": position_of(1),
                "read": 1,
            },
        ),
        Checkpoint(STREAM, position, complete=True),
    ]
    # The read waits for the start position on a secondary that is behind.
    client.start_session.assert_called_once_with(causal_consistency=True)
    session = client.start_session.return_value
    client.admin.command.assert_awaited_once_with("ping", session=session)
    assert collection.find_calls == [
        {
            "batch_size": FULL_SYNC_CHECKPOINT_DOCUMENTS,
            "sort": ID_ORDER,
            "hint": ID_ORDER,
            "limit": FULL_SYNC_CHECKPOINT_DOCUMENTS,
            "session": session,
        }
    ]
    session.end_session.assert_awaited_once()
    assert MongoDataSource.features()["streaming_sync"] == {"enabled": True}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ping_response, modes",
    [
        ({"operationTime": Timestamp(1700000000, 7)}, ["full", "streaming"]),
        ({"ok": 1}, ["full"]),
    ],
)
async def test_discover_returns_the_collection_as_one_stream(ping_response, modes):
    client = mongo_client(ping_response)
    collection = client.__getitem__.return_value.__getitem__.return_value
    collection.with_options.return_value = collection
    collection.find = AsyncCursorMock(
        items=[
            {"_id": ObjectId(), "title": "a", "views": 1, "tags": ["x"]},
            {"_id": ObjectId(), "title": None, "views": 1.5, "meta": {"a": True}},
        ]
    )

    async with create_mongo_source() as source:
        source.client = client
        catalog = await source.discover()

    assert catalog.streams == [
        Stream(
            name=STREAM,
            fields=[
                Field("_id", "objectId"),
                Field("title", "null | string"),
                Field("views", "double | int"),
                Field("tags", "array"),
                Field("meta", "object"),
            ],
            primary_key=["_id"],
            supported_sync_modes=modes,
        )
    ]
    assert collection.find.call_kwargs == [{"limit": DISCOVER_SAMPLE_DOCUMENTS}]


@pytest.mark.asyncio
async def test_collection_that_cannot_be_read_keeps_its_published_catalog():
    client = mongo_client({"operationTime": Timestamp(1700000000, 7)})
    collection = client.__getitem__.return_value.__getitem__.return_value
    collection.with_options.return_value = collection
    collection.find = Mock(side_effect=OperationFailure("not authorized", code=13))
    stream = {"name": STREAM, "primary_key": ["_id"]}
    connector = Mock()
    connector.id = "1"
    connector.catalog = {"discovered_at": "earlier", "streams": [stream]}
    connector.selected_streams = [{"name": STREAM, "sync_mode": "streaming"}]
    connector.index.api.connector_update_catalog = AsyncMock()
    connector.index.update = AsyncMock()

    async with create_mongo_source() as source:
        source.client = client
        connector.configuration = source.configuration
        assert not await CatalogPublisher(interval=0).publish(connector, source)

    collection.find.assert_called_once()
    connector.index.api.connector_update_catalog.assert_not_awaited()
    connector.index.update.assert_not_awaited()
    assert connector.catalog["streams"] == [stream]


@pytest.mark.parametrize(
    "value, name",
    [
        (True, "bool"),
        (Int64(1), "long"),
        (datetime(2026, 1, 1), "date"),
        (Decimal128("1.5"), "decimal"),
        (b"raw", "binData"),
        (DBRef("col", 1), "DBRef"),
    ],
)
def test_bson_type_name(value, name):
    assert bson_type_name(value) == name


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "selected, streamed",
    [
        (None, True),
        ([], False),
        ([{"name": STREAM, "sync_mode": "streaming"}], True),
        ([{"name": STREAM, "sync_mode": "full"}], False),
        ([{"name": "other.col", "sync_mode": "streaming"}], False),
    ],
)
async def test_selection_decides_whether_the_collection_is_streamed(selected, streamed):
    polls = [change("insert", 1, {"a": 1})]
    async with streaming_source(polls, {"resume_token": {"_data": "start"}}) as (
        source,
        collection,
        _,
    ):
        source.set_selected_streams(selected)
        if streamed:
            docs = source.get_docs_streaming()
            assert (await anext(docs))[2] == "index"
            await docs.aclose()
        else:
            with pytest.raises(StreamNotSelectedError):
                async for _ in source.get_docs_streaming():
                    pass
            collection.watch.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("collection_type", ["view", "timeseries"])
async def test_change_stream_is_not_opened_on_a_view_or_time_series_collection(
    collection_type,
):
    async with streaming_source(
        [], {"cluster_time": [1700000000, 7]}, collection_type=collection_type
    ) as (source, collection, _):
        with pytest.raises(StreamingResyncRequired, match="opens no change stream"):
            async for _ in source.get_docs_streaming():
                pass

    collection.watch.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "database, collection_name",
    [
        (DEFAULT_DATABASE, "system.views"),
        (DEFAULT_DATABASE, "system.buckets.col"),
        ("admin", DEFAULT_COLLECTION),
        ("config", DEFAULT_COLLECTION),
        ("local", "oplog.rs"),
    ],
)
async def test_internal_collections_are_not_streamed(database, collection_name):
    client = mongo_client({"operationTime": Timestamp(1700000000, 7)})
    collection = client.__getitem__.return_value.__getitem__.return_value
    collection.with_options.return_value = collection
    collection.find = AsyncCursorMock(items=[{"_id": 1}], reusable=True)

    async with create_mongo_source(
        database=database, collection=collection_name
    ) as source:
        source.client = client
        source.set_checkpoints(
            {
                f"{database}.{collection_name}": Checkpoint(
                    f"{database}.{collection_name}",
                    {"cluster_time": [1700000000, 7]},
                    complete=True,
                )
            }
        )
        with pytest.raises(StreamingResyncRequired, match="opens no change stream"):
            async for _ in source.get_docs_streaming():
                pass
        source.set_checkpoints({})
        items = [item async for item in source.get_docs()]
        catalog = await source.discover()

    assert items[-1] == Checkpoint(f"{database}.{collection_name}", None, complete=True)
    assert catalog.streams[0].supported_sync_modes == ["full"]
    collection.watch.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("collection_type", ["view", "timeseries"])
async def test_views_and_time_series_collections_are_not_streamed(collection_type):
    client = mongo_client({"operationTime": Timestamp(1700000000, 7)}, collection_type)
    collection = client.__getitem__.return_value.__getitem__.return_value
    collection.with_options.return_value = collection
    collection.find = AsyncCursorMock(items=[{"_id": 1}], reusable=True)

    async with create_mongo_source() as source:
        source.client = client
        items = [item async for item in source.get_docs()]
        catalog = await source.discover()

    assert items[-1] == Checkpoint(STREAM, None, complete=True)
    assert catalog.streams[0].supported_sync_modes == ["full"]


@pytest.mark.asyncio
async def test_discover_reads_dates_the_configured_conversion_refuses():
    client = mongo_client()
    collection = client.__getitem__.return_value.__getitem__.return_value
    collection.with_options.return_value.find = AsyncCursorMock(items=[])

    async with create_mongo_source() as source:
        source.client = client
        await source.discover()

    codec_options = collection.codec_options.with_options
    codec_options.assert_called_once_with(
        datetime_conversion=DatetimeConversion.DATETIME_AUTO
    )
    collection.with_options.assert_called_once_with(
        codec_options=codec_options.return_value
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value, serialized",
    [
        (Regex("^a.*", "i"), "^a.*"),
        (MinKey(), None),
        (MaxKey(), None),
        (float("nan"), None),
        (float("-inf"), None),
        (1.5, 1.5),
        (Decimal128("NaN"), None),
        (Decimal128("Infinity"), None),
        (Decimal128("1E+400"), None),
        (Decimal128("1.5"), Decimal("1.5")),
        ([float("inf"), {"deep": MinKey()}], [None, {"deep": None}]),
        (Unserializable(), "unserializable"),
    ],
)
async def test_serialize_leaves_nothing_a_bulk_request_fails_on(value, serialized):
    async with create_mongo_source() as source:
        doc = source.serialize({"key": value})

    assert doc == {"key": serialized}
    JsonSerializer().dumps(doc)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mongo_id, index_id",
    [
        (0, "int:0"),
        (False, "bool:false"),
        (None, "null:"),
        ("", "string:"),
        (7, "int:7"),
        ("text", "text"),
        (ObjectId("65f0c0ffee0000000000abcd"), "65f0c0ffee0000000000abcd"),
        ({"a": 1, "b": "x"}, 'object:{"a":{"$numberInt":"1"},"b":"x"}'),
    ],
)
async def test_change_stream_and_full_sync_give_a_document_the_same_id(
    mongo_id, index_id
):
    polls = [change("insert", mongo_id, {}), change("delete", mongo_id), None]
    async with streaming_source(polls, {"resume_token": {"_data": "start"}}) as (
        source,
        _,
        _,
    ):
        items = []
        with pytest.raises(StreamingResyncRequired):
            async for item in source.get_docs_streaming():
                items.append(item)
        full_sync_id = source._stream_doc({"_id": mongo_id})["_id"]

    assert [(doc["_id"], operation) for doc, _, operation in items[:2]] == [
        (index_id, "index"),
        (index_id, "delete"),
    ]
    assert full_sync_id == index_id


@pytest.mark.asyncio
async def test_full_sync_with_advanced_rules_stores_no_position():
    client = mongo_client({"operationTime": Timestamp(1700000000, 7)})
    client.__getitem__.return_value.__getitem__.return_value = FakeCollection(
        [{"_id": 1}]
    )
    filtering = Filter({"advanced_snippet": {"value": {"find": {"filter": {}}}}})

    async with create_mongo_source() as source:
        source.client = client
        items = [item async for item in source.get_docs(filtering)]

    assert items[-1] == Checkpoint(STREAM, None, complete=True)


ID_COLLISION_GROUPS = [
    [1, "1", 1.0, Decimal128("1"), True, "True", "true"],
    [ObjectId("65f0c0ffee0000000000abcd"), "65f0c0ffee0000000000abcd"],
    [datetime(2020, 1, 1), "2020-01-01T00:00:00", 1577836800000, "1577836800000"],
    [{"a": 1}, "{'a': 1}", {"a": "1"}, {"a": Int64(2**40)}, {"a": 2**40 + 0.5}],
    [{"a": 1, "b": 2}, {"b": 2, "a": 1}],
    [None, "None", "null", "", 0, False, MinKey(), MaxKey()],
    [b"ab", Binary(b"ab", 128), "YWI=", Binary(b"ab", 5)],
    [
        Binary.from_uuid(UUID("abddda2e-96f9-4f51-a512-f1225b0717c0")),
        "abddda2e-96f9-4f51-a512-f1225b0717c0",
        Binary(UUID("abddda2e-96f9-4f51-a512-f1225b0717c0").bytes, 3),
    ],
    [
        Timestamp(1700000000, 1),
        "2023-11-14T22:13:20+00:00",
        datetime(2023, 11, 14, 22, 13, 20),
    ],
    [DatetimeMS(2**62), 2**62, "9999-12-31T23:59:59.999000", DatetimeMS(2**61)],
    [Code("x"), "x", "javascript:x"],
    ["int:1", "string:int:1", "string:", "date:0", "null:", "object:{}", {}],
]


def test_ids_of_different_values_differ():
    values = [value for group in ID_COLLISION_GROUPS for value in group]
    ids = [document_id(value) for value in values]

    assert len(set(ids)) == len(ids), sorted(i for i in ids if ids.count(i) > 1)


@pytest.mark.parametrize(
    "value, index_id",
    [
        (ObjectId("65f0c0ffee0000000000abcd"), "65f0c0ffee0000000000abcd"),
        ("text", "text"),
        ("123", "123"),
        ("user:123", "user:123"),
        ("2020-01-01", "2020-01-01"),
        ("65F0C0FFEE0000000000ABCD", "65F0C0FFEE0000000000ABCD"),
        ("65f0c0ffee0000000000abcd", "string:65f0c0ffee0000000000abcd"),
        ("65f0c0ffee0000000000abcd\n", "65f0c0ffee0000000000abcd\n"),
        ("int:1", "string:int:1"),
        ("string:x", "string:string:x"),
        ("", "string:"),
        (1, "int:1"),
        (Int64(2**40), "int:1099511627776"),
        (1.5, "double:1.5"),
        (float("nan"), "double:nan"),
        (Decimal128("1.50"), "decimal:1.50"),
        (True, "bool:true"),
        (None, "null:"),
        (datetime(2020, 1, 1), "date:1577836800000"),
        (DatetimeMS(2**62), f"date:{2**62}"),
        (
            UUID("abddda2e-96f9-4f51-a512-f1225b0717c0"),
            "uuid:abddda2e-96f9-4f51-a512-f1225b0717c0",
        ),
        (
            Binary.from_uuid(UUID("abddda2e-96f9-4f51-a512-f1225b0717c0")),
            "uuid:abddda2e-96f9-4f51-a512-f1225b0717c0",
        ),
        (b"ab", 'binData:{"$binary":{"base64":"YWI=","subType":"00"}}'),
        (Timestamp(5, 1), 'timestamp:{"$timestamp":{"t":5,"i":1}}'),
        (MaxKey(), 'maxKey:{"$maxKey":1}'),
        (
            {"b": datetime(2020, 1, 1), "a": [1, "é"]},
            'object:{"b":{"$date":{"$numberLong":"1577836800000"}},"a":[{"$numberInt":"1"},"é"]}',
        ),
    ],
)
def test_document_id(value, index_id):
    assert document_id(value) == index_id


@pytest.mark.parametrize(
    "value",
    [
        1,
        Int64(1),
        1.0,
        float("nan"),
        Decimal128("1.0"),
        "1",
        "",
        None,
        True,
        ObjectId("65f0c0ffee0000000000abcd"),
        datetime(2020, 1, 1, 0, 0, 0, 123000),
        DatetimeMS(2**62),
        DatetimeMS(-(2**62)),
        Timestamp(5, 1),
        b"ab",
        Binary(b"ab", 128),
        Binary.from_uuid(UUID("abddda2e-96f9-4f51-a512-f1225b0717c0")),
        MinKey(),
        MaxKey(),
        {"b": Int64(1), "a": {"c": [1.5, None, datetime(1960, 1, 1)]}},
    ],
)
def test_position_keeps_the_bson_type_of_an_id(value):
    text = encode_position(value, UuidRepresentation.UNSPECIFIED)
    decoded = decode_position(text, UuidRepresentation.UNSPECIFIED)

    assert bson.encode({"_id": decoded}) == bson.encode({"_id": value})
    assert JsonSerializer().dumps({"state": text})


class FakeRawCursor:
    """The answers of the server to a `find`, as `find_raw_batches` returns them."""

    def __init__(self, docs, limit, batch_size, failure):
        self._docs = docs[:limit]
        self._batch_size = batch_size
        self._failure = failure
        self.alive = True
        self.batches = 0
        self.close = AsyncMock()

    async def __aiter__(self):
        if self._failure is not None:
            raise self._failure
        position = 0
        while self.alive:
            batch = self._docs[position : position + self._batch_size]
            position += len(batch)
            self.batches += 1
            # The server closes a cursor that reached its limit or the end of the scan.
            self.alive = position < len(self._docs)
            yield b"".join(bson.encode(doc) for doc in batch)


class FakeCollection:
    """A collection whose reads follow `sort`, `min` and an `_id` filter. `failures` are what the chunks of a full sync raise in order, `None` for a chunk that is read."""

    name = DEFAULT_COLLECTION
    # The scan of a clustered collection from a lower bound includes the MaxKey document, one of the `_id` index ends before it.
    clustered = False

    def __init__(self, docs, failures=()):
        self.docs = docs
        self.failures = list(failures)
        self.find_calls = []
        self.cursors = []
        self.find_cursors = []
        self.codec_options = CodecOptions()
        self.estimated_document_count = AsyncMock(return_value=len(docs))
        self.database = MagicMock(spec=AsyncDatabase)
        self.aggregate = AsyncMock(return_value=AsyncCursorMock(items=[]))
        self.watch = AsyncMock(spec=AsyncCollection.watch)

    def _scan(self, query, kwargs):
        docs = [copy.deepcopy(doc) for doc in self.docs]
        if query and "_id" in query:
            return [doc for doc in docs if doc["_id"] == query["_id"]]
        if "min" in kwargs:
            bound = kwargs["min"]["_id"]
            return [
                doc
                for doc in docs
                if (self.clustered and isinstance(doc["_id"], MaxKey))
                or (not isinstance(doc["_id"], MaxKey) and doc["_id"] >= bound)
            ]
        return docs

    def find(self, query=None, **kwargs):
        query = query or kwargs.get("filter")
        self.find_calls.append({"filter": query} | kwargs if query else kwargs)
        cursor = AsyncCursorMock(items=self._scan(query, kwargs))
        self.find_cursors.append(cursor)
        return cursor

    def find_raw_batches(self, **kwargs):
        self.find_calls.append(kwargs)
        failure = self.failures.pop(0) if self.failures else None
        docs = self._scan(None, kwargs)
        cursor = FakeRawCursor(
            docs,
            kwargs.get("limit", len(docs)),
            kwargs.get("batch_size", 2),
            failure,
        )
        self.cursors.append(cursor)
        return cursor


@asynccontextmanager
async def full_sync_source(
    docs, checkpoint=None, ping_response=None, failures=(), synced=None, **config
):
    client = mongo_client(
        ping_response
        if ping_response is not None
        else {"operationTime": Timestamp(1700000000, 7)}
    )
    collection = FakeCollection(docs, failures)
    client.__getitem__.return_value.__getitem__.return_value = collection
    async with create_mongo_source(**config) as source:
        source.client = client
        source.set_checkpoints(
            {} if checkpoint is None else {STREAM: checkpoint}, synced_streams=synced
        )
        with (
            mock.patch(f"{DATASOURCE}.FULL_SYNC_CHECKPOINT_DOCUMENTS", 2),
            mock.patch.object(OplogGuard, "check", AsyncMock()),
            mock.patch.object(source, "_create_client", Mock(return_value=client)),
        ):
            yield source, collection


def position_of(value):
    return encode_position(value, UuidRepresentation.UNSPECIFIED)


def doc_ids(items):
    return [item[0]["_id"] for item in items if not isinstance(item, Checkpoint)]


def checkpoints_of(items):
    return [item for item in items if isinstance(item, Checkpoint)]


@pytest.mark.asyncio
async def test_full_sync_saves_the_last_id_and_its_start_position_as_it_reads():
    docs = [{"_id": i} for i in range(1, 6)]
    async with full_sync_source(docs) as (source, collection):
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:1", "int:2", "int:3", "int:4", "int:5"]
    position = [1700000000, 7]
    assert checkpoints_of(items) == [
        Checkpoint(
            STREAM, {"cluster_time": position, "after": position_of(2), "read": 2}
        ),
        Checkpoint(
            STREAM, {"cluster_time": position, "after": position_of(4), "read": 4}
        ),
        Checkpoint(
            STREAM, {"cluster_time": position, "after": position_of(5), "read": 5}
        ),
        Checkpoint(STREAM, {"cluster_time": position}, complete=True),
    ]
    # A checkpoint follows the documents it covers.
    assert isinstance(items[2], Checkpoint) and isinstance(items[5], Checkpoint)


@pytest.mark.asyncio
async def test_interrupted_full_sync_continues_after_the_saved_id_from_the_first_position():
    docs = [{"_id": i} for i in range(1, 6)]
    saved = Checkpoint(
        STREAM, {"cluster_time": [1600000000, 1], "after": position_of(2), "read": 2}
    )
    async with full_sync_source(docs, saved) as (source, collection):
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:3", "int:4", "int:5"]
    assert collection.find_calls[0]["min"] == {"_id": 2}
    assert collection.find_calls[0]["hint"] == ID_ORDER
    assert collection.find_calls[0]["sort"] == ID_ORDER
    # The saved document is where the scan starts, so the chunk asks for one more.
    assert collection.find_calls[0]["limit"] == 3
    assert collection.find_calls[1]["min"] == {"_id": 4}
    assert checkpoints_of(items) == [
        Checkpoint(
            STREAM,
            {"cluster_time": [1600000000, 1], "after": position_of(4), "read": 4},
        ),
        Checkpoint(
            STREAM,
            {"cluster_time": [1600000000, 1], "after": position_of(5), "read": 5},
        ),
        Checkpoint(STREAM, {"cluster_time": [1600000000, 1]}, complete=True),
    ]


@pytest.mark.asyncio
async def test_resume_does_not_skip_the_first_document_when_the_saved_one_is_gone():
    docs = [{"_id": 1}, {"_id": 3}, {"_id": 4}]
    saved = Checkpoint(
        STREAM, {"cluster_time": [1600000000, 1], "after": position_of(2), "read": 2}
    )
    async with full_sync_source(docs, saved) as (source, _):
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:3", "int:4"]


@pytest.mark.asyncio
async def test_resume_does_not_skip_a_document_whose_id_only_compares_equal():
    # 2.0 was deleted and 2 inserted: the same key of the index, another document.
    docs = [{"_id": 1}, {"_id": 2}, {"_id": 3}]
    saved = Checkpoint(
        STREAM, {"cluster_time": None, "after": position_of(2.0), "read": 2}
    )
    async with full_sync_source(docs, saved, ping_response={"ok": 1}) as (source, _):
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:2", "int:3"]
    assert items[-1] == Checkpoint(STREAM, None, complete=True)


@pytest.mark.asyncio
async def test_resume_reads_the_max_key_document_the_index_scan_ends_before():
    docs = [{"_id": "a"}, {"_id": "b"}, {"_id": MaxKey()}]
    saved = Checkpoint(
        STREAM, {"cluster_time": None, "after": position_of("a"), "read": 1}
    )
    async with full_sync_source(docs, saved) as (source, collection):
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["b", 'maxKey:{"$maxKey":1}']
    assert collection.find_calls[1]["filter"] == {"_id": MaxKey()}


@pytest.mark.asyncio
async def test_resume_reads_the_max_key_document_of_a_clustered_collection_once():
    docs = [{"_id": "a"}, {"_id": "b"}, {"_id": MaxKey()}]
    saved = Checkpoint(
        STREAM, {"cluster_time": None, "after": position_of("a"), "read": 1}
    )
    async with full_sync_source(docs, saved) as (source, collection):
        collection.clustered = True
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["b", 'maxKey:{"$maxKey":1}']
    assert len(collection.find_calls) == 1


@pytest.mark.asyncio
async def test_resume_after_the_max_key_document_reads_nothing():
    saved = Checkpoint(
        STREAM, {"cluster_time": None, "after": position_of(MaxKey()), "read": 3}
    )
    async with full_sync_source([{"_id": MaxKey()}], saved) as (source, collection):
        items = [item async for item in source.get_docs()]

    assert items == [Checkpoint(STREAM, None, complete=True)]
    assert collection.find_calls == []


@pytest.mark.asyncio
async def test_resume_position_is_the_id_as_it_was_read():
    docs = [{"_id": {"at": datetime(2020, 1, 1), "n": Int64(1)}, "x": 1}]
    async with full_sync_source(docs) as (source, _):
        items = [item async for item in source.get_docs()]

    after = decode_position(
        checkpoints_of(items)[0].state["after"], UuidRepresentation.UNSPECIFIED
    )
    assert after == {"at": datetime(2020, 1, 1), "n": Int64(1)}
    assert isinstance(after["n"], Int64)


@pytest.mark.asyncio
@pytest.mark.parametrize("selected", [None, []])
async def test_full_sync_reads_the_collection_whatever_is_selected(selected):
    async with full_sync_source([{"_id": 1}, {"_id": 2}]) as (source, _):
        source.set_selected_streams(selected)
        items = [item async for item in source.get_docs()]

    assert len(doc_ids(items)) == 2
    assert items[-1].complete


@pytest.mark.asyncio
async def test_full_sync_that_was_read_completely_is_not_read_again():
    done = Checkpoint(STREAM, {"cluster_time": [1600000000, 1]}, complete=True)
    async with full_sync_source([{"_id": 1}], done) as (source, collection):
        items = [item async for item in source.get_docs()]

    assert items == [done]
    assert collection.find_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rule, ordered",
    [
        ({"find": {"projection": ["title"], "batch_size": 10}}, True),
        ({"find": {"filter": {}, "projection": {"big": 0}}}, True),
        ({"find": {"filter": {"a": 1}}}, False),
        ({"find": {"projection": {"_id": 0}}}, False),
        ({"find": {"limit": 5}}, False),
        ({"find": {"skip": 1}}, False),
        ({"aggregate": {"pipeline": [{"$match": {"a": 1}}]}}, False),
    ],
)
async def test_advanced_rules_are_resumed_when_they_read_the_whole_collection(
    rule, ordered
):
    docs = [{"_id": i} for i in range(1, 6)]
    filtering = Filter({"advanced_snippet": {"value": rule}})
    async with full_sync_source(docs) as (source, collection):
        collection.aggregate.return_value = AsyncCursorMock(items=copy.deepcopy(docs))
        session = source.client.start_session.return_value
        items = [item async for item in source.get_docs(filtering)]

    assert doc_ids(items) == ["int:1", "int:2", "int:3", "int:4", "int:5"]
    # A change stream can't continue what a rule selects.
    assert items[-1] == Checkpoint(STREAM, None, complete=True)
    saved = [checkpoint.state for checkpoint in checkpoints_of(items)[:-1]]
    if not ordered:
        assert saved == []
        assert all("hint" not in call for call in collection.find_calls)
        return
    assert [state["after"] for state in saved] == [
        position_of(2),
        position_of(4),
        position_of(5),
    ]
    assert {state["cluster_time"] for state in saved} == {None}
    options = {k: v for k, v in rule["find"].items() if k != "filter"}
    assert collection.find_calls[0] == {"batch_size": 2} | options | {
        "sort": ID_ORDER,
        "hint": ID_ORDER,
        "limit": 2,
        "session": session,
    }


@pytest.mark.asyncio
async def test_chunk_is_read_on_when_the_first_answer_only_holds_the_saved_document():
    # The server ends an answer at 16 MB, here at one document.
    docs = [{"_id": i} for i in range(1, 5)]
    filtering = Filter({"advanced_snippet": {"value": {"find": {"batch_size": 1}}}})
    async with full_sync_source(docs) as (source, collection):
        items = [item async for item in source.get_docs(filtering)]

    assert doc_ids(items) == ["int:1", "int:2", "int:3", "int:4"]
    assert [state.state["read"] for state in checkpoints_of(items)[:-1]] == [1, 2, 3, 4]
    assert [cursor.batches for cursor in collection.cursors] == [1, 2, 2, 2]
    for cursor in collection.cursors:
        cursor.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_natural_order_reads_with_one_cursor_and_saves_no_progress():
    docs = [{"_id": i} for i in (3, 1, 2)]
    async with full_sync_source(docs, synced=STREAMED, read_order="natural") as (
        source,
        collection,
    ):
        session = source.client.start_session.return_value
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:3", "int:1", "int:2"]
    # The place in this order can't be saved, and the change stream is not read without it.
    assert checkpoints_of(items) == [
        Checkpoint(STREAM, {"cluster_time": [1700000000, 7]}, complete=True)
    ]
    assert collection.find_calls == [{"hint": [("$natural", 1)], "session": session}]
    assert collection.cursors[0].batches == 2
    collection.cursors[0].close.assert_awaited_once()


@pytest.mark.asyncio
async def test_natural_order_stores_no_position_when_it_left_the_oplog():
    async with full_sync_source([{"_id": 1}], read_order="natural") as (source, _):
        with mock.patch(f"{DATASOURCE}.OplogGuard") as guard_class:
            guard_class.return_value.check = AsyncMock()
            guard_class.return_value.lost = True
            items = [item async for item in source.get_docs()]

    assert items[-1] == Checkpoint(STREAM, None, complete=True)
    assert guard_class.return_value.check.await_args.kwargs == {"force": True}


@pytest.mark.asyncio
async def test_natural_order_keeps_the_options_of_an_advanced_rule():
    filtering = Filter(
        {"advanced_snippet": {"value": {"find": {"projection": ["title"]}}}}
    )
    async with full_sync_source([{"_id": 1}], read_order="natural") as (source, c):
        items = [item async for item in source.get_docs(filtering)]

    assert c.find_calls[0]["projection"] == ["title"]
    assert c.find_calls[0]["hint"] == [("$natural", 1)]
    assert items[-1] == Checkpoint(STREAM, None, complete=True)


def test_job_from_before_the_read_order_setting_runs_with_the_default():
    configuration = MongoDataSource.get_default_configuration()
    del configuration["read_order"]

    source = MongoDataSource(DataSourceConfiguration(configuration))
    source.validate_config_fields()

    assert source.read_order == "_id"

    del configuration["collection"]
    with pytest.raises(MalformedConfigurationError, match="collection"):
        MongoDataSource(DataSourceConfiguration(configuration)).validate_config_fields()


@pytest.mark.asyncio
async def test_validate_config_rejects_an_unknown_read_order():
    async with create_mongo_source(read_order="random") as source:
        with pytest.raises(ConfigurableFieldValueError, match="Full sync read order"):
            await source.validate_config()


@pytest.mark.asyncio
@pytest.mark.parametrize("read_order", ["_id", "natural"])
async def test_every_read_of_a_full_sync_has_a_time_limit(read_timeouts, read_order):
    seconds, running = read_timeouts
    docs = [{"_id": i} for i in range(1, 6)]
    polls = [change("update", 1, {"n": 1}), None, None, None, None]
    changes = fake_changes(polls)
    poll = changes.try_next

    async def try_next():
        running()
        return await poll()

    changes.try_next = try_next
    async with tailing_source(docs, [changes], read_order=read_order) as (
        source,
        collection,
        _,
    ):
        answer = FakeRawCursor.__aiter__

        async def answers(cursor):
            async for raw in answer(cursor):
                running()
                yield raw

        # `watch` of the async client is the read that opens the stream.
        async def watch(*args, **kwargs):
            running()
            return changes

        collection.watch.side_effect = watch
        with mock.patch.object(FakeRawCursor, "__aiter__", answers):
            async for _ in source.get_docs():
                pass

    assert collection.watch.await_count == (1 if read_order == "_id" else 0)
    assert len(seconds) >= 3
    assert set(seconds) == {READ_TIMEOUT_SECONDS}


@pytest.mark.asyncio
async def test_every_read_of_a_change_stream_has_a_time_limit(read_timeouts):
    seconds, running = read_timeouts
    async with streaming_source(
        [change("insert", 1, {"n": 1}), None], {"resume_token": {"_data": "s"}}
    ) as (source, collection, changes):
        poll = changes.try_next

        async def try_next():
            running()
            return await poll()

        # `watch` of the async client is the read that opens the stream.
        async def watch(*args, **kwargs):
            running()
            return changes

        changes.try_next = try_next
        collection.watch.side_effect = watch
        docs = source.get_docs_streaming()
        async for item in docs:
            if isinstance(item, StreamPosition):
                break
        await docs.aclose()

    assert seconds == [READ_TIMEOUT_SECONDS] * 3


@pytest.mark.asyncio
async def test_chunk_that_runs_into_its_time_limit_is_read_again():
    docs = [{"_id": i} for i in range(1, 4)]
    failures = [None, ExecutionTimeout("operation exceeded time limit", 50)]
    async with full_sync_source(docs, failures=failures) as (source, collection):
        with mock.patch(f"{DATASOURCE}.asyncio.sleep", AsyncMock()):
            items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:1", "int:2", "int:3"]
    assert [call.get("min") for call in collection.find_calls[:3]] == [
        None,
        {"_id": 2},
        {"_id": 2},
    ]


@pytest.mark.asyncio
async def test_view_is_read_without_an_order_and_without_checkpoints():
    docs = [{"_id": i} for i in range(1, 6)]
    async with full_sync_source(docs) as (source, collection):
        database = source.client.__getitem__.return_value
        database.list_collections.return_value = AsyncCursorMock(
            items=[{"name": "col", "type": "view"}]
        )
        items = [item async for item in source.get_docs()]

    assert len(doc_ids(items)) == 5
    assert checkpoints_of(items) == [Checkpoint(STREAM, None, complete=True)]
    assert "hint" not in collection.find_calls[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [AutoReconnect("connection closed"), CursorNotFound("cursor id 5 not found", 43)],
)
async def test_read_that_loses_its_server_continues_after_the_last_document(failure):
    docs = [{"_id": i} for i in range(1, 6)]
    async with full_sync_source(docs, failures=[None, failure]) as (source, collection):
        with mock.patch(f"{DATASOURCE}.asyncio.sleep", AsyncMock()) as sleep:
            items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:1", "int:2", "int:3", "int:4", "int:5"]
    assert "min" not in collection.find_calls[0]
    assert collection.find_calls[1]["min"] == {"_id": 2}
    assert collection.find_calls[2]["min"] == {"_id": 2}
    sleep.assert_awaited_once_with(1)
    assert items[-1] == Checkpoint(
        STREAM, {"cluster_time": [1700000000, 7]}, complete=True
    )


NO_SESSIONS = ConfigurationError(
    "Sessions are not supported by this MongoDB deployment"
)


@pytest.mark.asyncio
async def test_read_on_a_connection_without_sessions_continues_with_a_new_client():
    docs = [{"_id": i} for i in range(1, 6)]
    async with full_sync_source(docs, failures=[None, NO_SESSIONS]) as (
        source,
        collection,
    ):
        client = source.client
        session = client.start_session.return_value
        session.operation_time = Timestamp(1700000050, 2)
        session.cluster_time = {"clusterTime": Timestamp(1700000050, 3)}
        with mock.patch(f"{DATASOURCE}.asyncio.sleep", AsyncMock()):
            items = [item async for item in source.get_docs()]
        closed = client.close.call_count
        created = source._create_client.call_count

    assert doc_ids(items) == ["int:1", "int:2", "int:3", "int:4", "int:5"]
    assert collection.find_calls[2]["min"] == {"_id": 2}
    # The driver keeps the connection it opened while the server was starting, only a new client has others.
    assert (closed, created) == (1, 1)
    assert client.start_session.call_count == 2
    # The new session waits for what the old one had read.
    session.advance_operation_time.assert_called_once_with(Timestamp(1700000050, 2))
    session.advance_cluster_time.assert_called_once_with(
        {"clusterTime": Timestamp(1700000050, 3)}
    )


@pytest.mark.asyncio
async def test_change_stream_on_a_connection_without_sessions_continues_with_a_new_client():
    docs = [{"_id": i} for i in range(1, 4)]
    first = fake_changes([change("update", 1, {"n": 1})], NO_SESSIONS)
    second = fake_changes([None, None])
    async with tailing_source(docs, [first, second]) as (source, collection, session):
        client = source.client
        session.cluster_time = None
        items = [item async for item in source.get_docs()]
        closed = client.close.call_count

    assert doc_ids(items) == ["int:1", "int:2", "int:1", "int:3"]
    assert closed == 1
    assert collection.watch.call_args_list[1].kwargs["resume_after"] == {
        "_data": "update-1"
    }


@pytest.mark.asyncio
async def test_read_that_keeps_failing_fails_the_sync_without_a_final_checkpoint(
    read_timeouts,
):
    docs = [{"_id": i} for i in range(1, 6)]
    failures = [None] + [AutoReconnect("down")] * 20
    async with full_sync_source(docs, failures=failures) as (source, _):
        session = source.client.start_session.return_value
        clock = itertools.count(0, FULL_SYNC_RETRY_SECONDS / 4)
        items = []
        with (
            mock.patch(f"{DATASOURCE}.asyncio.sleep", AsyncMock()) as sleep,
            mock.patch(f"{DATASOURCE}.time.monotonic", lambda: next(clock)),
            pytest.raises(AutoReconnect),
        ):
            async for item in source.get_docs():
                items.append(item)

    assert doc_ids(items) == ["int:1", "int:2"]
    assert [call.args[0] for call in sleep.await_args_list] == [1, 2, 4, 8]
    assert not any(checkpoint.complete for checkpoint in checkpoints_of(items))
    session.end_session.assert_awaited_once()


@pytest.mark.asyncio
async def test_read_error_of_the_server_is_not_retried():
    failure = OperationFailure("Executor error during find command", 96)
    async with full_sync_source([{"_id": 1}], failures=[failure]) as (source, c):
        with pytest.raises(OperationFailure):
            async for _ in source.get_docs():
                pass

    assert len(c.find_calls) == 1


@pytest.mark.asyncio
async def test_full_sync_names_the_privilege_its_user_is_missing():
    failure = OperationFailure("not authorized on db to execute command", 13)
    async with full_sync_source([{"_id": 1}], failures=[failure]) as (source, c):
        items = []
        with pytest.raises(MissingPrivilegeError, match="'find' action") as e:
            async for item in source.get_docs():
                items.append(item)

    assert "user 'foo'" in str(e.value)
    assert "not authorized on db" in str(e.value)
    # Without a final checkpoint nothing is deleted.
    assert items == []
    assert len(c.find_calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure, error, message",
    [
        (
            OperationFailure("not authorized on db to execute command", 13),
            MissingPrivilegeError,
            "'find' and 'changeStream' actions",
        ),
        (OperationFailure("Authentication failed.", 18), OperationFailure, "failed"),
    ],
)
async def test_change_stream_without_the_privilege_fails_at_once(
    failure, error, message
):
    async with streaming_source([], {"resume_token": {"_data": "start"}}, failure) as (
        source,
        collection,
        _,
    ):
        with (
            mock.patch(f"{DATASOURCE}.asyncio.sleep", AsyncMock()) as sleep,
            pytest.raises(error, match=message),
        ):
            async for _ in source.get_docs_streaming():
                pass

    sleep.assert_not_awaited()
    collection.watch.assert_called_once()


def oplog_guard(
    first,
    last,
    total=1000,
    initiating=False,
    probe=None,
    position=1000,
):
    """A guard of a full sync that started at the cluster time `position`, on an oplog from `first` to `last`."""
    collection = FakeCollection([])
    oplog = collection.database.client.__getitem__.return_value.__getitem__.return_value
    first_entry = {"ts": Timestamp(first, 1)}
    if initiating:
        first_entry["o"] = {"msg": "initiating set"}
    oplog.find_one = AsyncMock(
        side_effect=[first_entry, {"ts": Timestamp(last, 1)}] * 9
    )
    collection.database.command = AsyncMock(
        side_effect=probe or [{"cursor": {"id": 0, "firstBatch": []}}] * 9
    )
    logger = Mock()
    guard = OplogGuard(collection, STREAM, [position, 5], total, logger)
    return guard, collection, logger


HISTORY_LOST = OperationFailure("Resume of change stream was not possible", 286)


@pytest.mark.asyncio
async def test_full_sync_goes_on_without_a_position_when_streaming_is_not_in_use():
    guard, collection, logger = oplog_guard(1500, 5000, probe=[HISTORY_LOST])

    await guard.check(read=400)
    await guard.check(read=500, force=True)

    assert guard.lost
    assert logger.warning.call_count == 1
    message = logger.warning.call_args.args[0]
    assert "no longer has the position" in message
    assert "1970-01-01T00:16:40+00:00, 67 min ago" in message
    assert "The oplog covers 58 min" in message
    assert "stores no position" in message
    assert "sync mode 'streaming'" in message
    collection.database.command.assert_awaited_once()
    command = collection.database.command.await_args.args[0]
    assert command["pipeline"][0] == {
        "$changeStream": {"startAtOperationTime": Timestamp(1000, 5)}
    }


@pytest.mark.asyncio
async def test_position_that_the_server_still_accepts_is_not_lost():
    # The first entry is newer than the position, the server has the last word.
    guard, collection, logger = oplog_guard(1500, 1600)

    await guard.check(read=0)

    assert not guard.lost
    collection.database.command.assert_awaited_once()


@pytest.fixture
def clock():
    now = [0]
    with mock.patch(f"{DATASOURCE}.time.monotonic", lambda: now[0]):
        yield now


@pytest.mark.asyncio
async def test_full_sync_that_outlasts_the_oplog_window_is_warned_about_early(clock):
    # The oplog covers 2000 seconds and the sync started 60 seconds before its last entry.
    guard, _, logger = oplog_guard(100, 2100, total=10_000, position=2040)

    await guard.check(read=0)
    assert logger.warning.call_count == 0
    clock[0] = 60
    await guard.check(read=100)
    assert logger.warning.call_count == 1
    # Checked once a minute, warned once in ten.
    clock[0] = 130
    await guard.check(read=220)
    assert logger.warning.call_count == 1
    clock[0] = 700
    await guard.check(read=1100)
    assert logger.warning.call_count == 2

    message = logger.warning.call_args_list[0].args[0]
    assert "The oplog covers 33 min" in message
    assert "started 60 s ago" in message
    assert (
        "has read 100 of about 10000 documents and needs about 99 min more" in message
    )
    assert "likely to leave the oplog" in message
    assert "make the oplog cover at least 2.1 h" in message
    assert "sync mode 'streaming'" in message


@pytest.mark.asyncio
async def test_full_sync_that_fits_the_oplog_window_gets_no_warning(clock):
    guard, _, logger = oplog_guard(100, 90_000, total=10_000, position=89_990)

    await guard.check(read=0)
    clock[0] = 60
    await guard.check(read=1000)

    logger.warning.assert_not_called()
    assert "The oplog covers 25.0 h" in logger.info.call_args_list[0].args[0]


@pytest.mark.asyncio
async def test_resumed_full_sync_that_already_used_the_window_is_warned_at_once(clock):
    guard, _, logger = oplog_guard(100, 2100, total=10_000, position=300)

    await guard.check(read=5000)

    message = logger.warning.call_args.args[0]
    assert "started 30 min ago, has read 5000 of about 10000 documents." in message


@pytest.mark.asyncio
async def test_oplog_that_never_removed_an_entry_gives_no_estimate(clock):
    guard, collection, logger = oplog_guard(100, 1100, initiating=True, total=10**9)

    await guard.check(read=0)
    clock[0] = 60
    await guard.check(read=10)

    logger.warning.assert_not_called()
    assert "has not removed an entry yet" in logger.info.call_args.args[0]
    collection.database.command.assert_not_called()


@pytest.mark.asyncio
async def test_without_access_to_the_oplog_the_server_is_asked_about_the_position(
    clock,
):
    guard, collection, logger = oplog_guard(
        0, 0, probe=[{"cursor": {"id": 7}}, {"ok": 1}, HISTORY_LOST]
    )
    oplog = collection.database.client.__getitem__.return_value.__getitem__.return_value
    oplog.find_one = AsyncMock(side_effect=OperationFailure("not authorized", 13))
    await guard.check(read=0)
    # Within five minutes of the last question.
    clock[0] = 100
    await guard.check(read=10)
    assert collection.database.command.await_count == 2
    clock[0] = 400
    await guard.check(read=20)

    assert guard.lost
    oplog.find_one.assert_awaited_once()
    assert "local.oplog.rs can't be read" in logger.info.call_args_list[0].args[0]
    assert collection.database.command.await_args_list[1].args[0] == {
        "killCursors": DEFAULT_COLLECTION,
        "cursors": [7],
    }


@pytest.mark.asyncio
async def test_user_without_the_change_stream_privilege_still_syncs():
    unauthorized = OperationFailure("not authorized to execute command aggregate", 13)
    guard, collection, logger = oplog_guard(1500, 5000, probe=[unauthorized])

    await guard.check(read=0)
    await guard.check(read=10, force=True)

    assert not guard.lost
    collection.database.command.assert_awaited_once()
    assert "Can't check" in logger.info.call_args_list[0].args[0]


@pytest.mark.asyncio
async def test_probe_that_runs_into_its_time_limit_found_the_position():
    collection = FakeCollection([])
    collection.database.command = AsyncMock(
        side_effect=OperationFailure("operation exceeded time limit", 50)
    )

    assert await change_stream_can_start(collection, Timestamp(1, 1))


@pytest.mark.asyncio
async def test_oplog_window_knows_an_oplog_that_was_never_truncated():
    client = mongo_client()
    oplog = client.__getitem__.return_value.__getitem__.return_value
    oplog.find_one.side_effect = [
        {"ts": Timestamp(100, 1), "o": {"msg": "initiating set"}},
        {"ts": Timestamp(400, 3)},
    ]

    assert await oplog_window(client) == OplogWindow(
        Timestamp(100, 1), Timestamp(400, 3), truncated=False
    )
    assert oplog.find_one.await_args_list[0].kwargs["sort"] == [("$natural", 1)]
    assert oplog.find_one.await_args_list[1].kwargs["sort"] == [("$natural", -1)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "selected_mode, last_state, tailed",
    [
        (None, None, False),
        (None, {"cluster_time": [1, 1]}, False),
        (None, {"resume_token": {"_data": "x"}}, True),
        ("streaming", None, True),
        ("full", None, False),
    ],
)
async def test_full_sync_reads_the_change_stream_when_streaming_is_in_use(
    selected_mode, last_state, tailed
):
    synced = {STREAM: Checkpoint(STREAM, last_state, complete=True)}
    async with full_sync_source([{"_id": 1}], synced=synced) as (source, collection):
        collection.watch.return_value = fake_changes([None])
        source.client.start_session.return_value.operation_time = None
        if selected_mode is not None:
            source.set_selected_streams(
                [SelectedStream(name=STREAM, sync_mode=selected_mode)]
            )
        items = [item async for item in source.get_docs()]

    assert collection.watch.called is tailed
    assert ("resume_token" in items[-1].state) is tailed


@pytest.mark.asyncio
async def test_full_sync_reads_the_change_stream_when_the_streaming_job_has_a_position():
    synced = {STREAM: Checkpoint(STREAM, {"cluster_time": [1, 1]}, complete=True)}
    async with full_sync_source([{"_id": 1}], synced=synced) as (source, collection):
        collection.watch.return_value = fake_changes([None])
        source.client.start_session.return_value.operation_time = None
        source.set_streaming_position({"resume_token": {"_data": "saved"}})
        items = [item async for item in source.get_docs()]

    assert collection.watch.called
    assert "resume_token" in items[-1].state


@pytest.mark.asyncio
async def test_change_stream_continues_from_the_position_of_the_streaming_job():
    async with streaming_source([None], {"cluster_time": [1600000000, 1]}) as (
        source,
        collection,
        _,
    ):
        source.set_streaming_position({"resume_token": {"_data": "saved"}})
        with pytest.raises(StreamingResyncRequired, match="was closed"):
            async for _ in source.get_docs_streaming():
                pass

    assert collection.watch.call_args.kwargs["resume_after"] == {"_data": "saved"}
    assert collection.watch.call_args.kwargs["start_at_operation_time"] is None


def fake_changes(polls, error=None):
    changes = FakeChangeStream(polls, error)
    changes.close = AsyncMock()
    return changes


STREAMED = {STREAM: Checkpoint(STREAM, {"resume_token": {"_data": "s"}}, complete=True)}


@asynccontextmanager
async def tailing_source(docs, streams, checkpoint=None, read_until=None, **config):
    """A full sync of a connector that streams. `streams` are the change streams it opens, in order."""
    async with full_sync_source(docs, checkpoint, synced=STREAMED, **config) as (
        source,
        collection,
    ):
        collection.watch.side_effect = list(streams)
        session = source.client.start_session.return_value
        session.operation_time = read_until
        with mock.patch(f"{DATASOURCE}.asyncio.sleep", AsyncMock()):
            yield source, collection, session


@pytest.mark.asyncio
async def test_full_sync_yields_the_changes_after_the_chunk_that_was_read_before_them():
    docs = [{"_id": i} for i in range(1, 5)]
    polls = [change("update", 1, {"title": "new"}), change("delete", 9), None, None]
    async with tailing_source(docs, [fake_changes(polls)]) as (source, collection, s):
        items = [item async for item in source.get_docs()]

    position = [1700000000, 7]
    assert items == [
        ({"_id": "int:1", STREAM_FIELD: STREAM}, None),
        ({"_id": "int:2", STREAM_FIELD: STREAM}, None),
        ({"_id": "int:1", "title": "new", STREAM_FIELD: STREAM}, None, "index"),
        ({"_id": "int:9", STREAM_FIELD: STREAM}, None, "delete"),
        Checkpoint(
            STREAM,
            {
                "cluster_time": position,
                "after": position_of(2),
                "read": 2,
                "resume_token": {"_data": "idle-1"},
            },
        ),
        ({"_id": "int:3", STREAM_FIELD: STREAM}, None),
        ({"_id": "int:4", STREAM_FIELD: STREAM}, None),
        Checkpoint(
            STREAM,
            {
                "cluster_time": position,
                "after": position_of(4),
                "read": 4,
                "resume_token": {"_data": "idle-0"},
            },
        ),
        Checkpoint(STREAM, {"resume_token": {"_data": "idle-0"}}, complete=True),
    ]
    collection.watch.assert_called_once_with(
        CHANGE_STREAM_PIPELINE,
        full_document="updateLookup",
        max_await_time_ms=TAIL_MAX_AWAIT_MS,
        session=s,
        start_at_operation_time=Timestamp(1700000000, 7),
    )


@pytest.mark.asyncio
async def test_interrupted_full_sync_continues_its_change_stream_after_the_saved_token():
    docs = [{"_id": i} for i in range(1, 4)]
    saved = Checkpoint(
        STREAM,
        {
            "cluster_time": [1600000000, 1],
            "after": position_of(2),
            "read": 2,
            "resume_token": {"_data": "saved"},
        },
    )
    async with full_sync_source(docs, saved) as (source, collection):
        collection.watch.return_value = fake_changes([None])
        source.client.start_session.return_value.operation_time = None
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:3"]
    assert collection.watch.call_args.kwargs["resume_after"] == {"_data": "saved"}
    assert "start_at_operation_time" not in collection.watch.call_args.kwargs
    assert items[-1] == Checkpoint(
        STREAM, {"resume_token": {"_data": "idle-0"}}, complete=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "streamed, continues_after",
    [
        ("826900000000000009AA", "826900000000000009AA"),
        ("826900000000000003AA", "826900000000000005AA"),
        (None, "826900000000000005AA"),
    ],
)
async def test_interrupted_full_sync_does_not_repeat_changes_a_streaming_sync_applied(
    streamed, continues_after
):
    docs = [{"_id": i} for i in range(1, 4)]
    saved = Checkpoint(
        STREAM,
        {
            "cluster_time": [1600000000, 1],
            "after": position_of(2),
            "read": 2,
            "resume_token": {"_data": "826900000000000005AA"},
        },
    )
    async with full_sync_source(docs, saved) as (source, collection):
        collection.watch.return_value = fake_changes([None])
        source.client.start_session.return_value.operation_time = None
        if streamed is not None:
            source.set_streaming_position({"resume_token": {"_data": streamed}})
        [item async for item in source.get_docs()]

    assert collection.watch.call_args.kwargs["resume_after"] == {
        "_data": continues_after
    }


@pytest.mark.asyncio
async def test_full_sync_reads_its_change_stream_up_to_the_time_its_read_ended():
    read_until = Timestamp(0x69000000, 5)
    behind = change("update", 1, {"n": 1}, position="826900000000000004AA")
    there = change("delete", 2, position="826900000000000005AA")
    polls = [None, behind, None, None, there, change("update", 3, {"n": 3})]
    async with tailing_source(
        [{"_id": 1}], [fake_changes(polls)], None, read_until
    ) as (
        source,
        _,
        _,
    ):
        items = [item async for item in source.get_docs()]

    changes = [item for item in items if isinstance(item, tuple) and len(item) == 3]
    assert [operation for _, _, operation in changes] == ["index", "delete"]
    assert items[-1] == Checkpoint(
        STREAM, {"resume_token": {"_data": "826900000000000005AA"}}, complete=True
    )


@pytest.mark.asyncio
async def test_reads_after_a_change_wait_for_a_secondary_that_does_not_have_it_yet():
    docs = [{"_id": i} for i in range(1, 4)]
    polls = [change("update", 1, {"n": 1}, position="826900000000000004AA")]
    async with tailing_source(docs, [fake_changes(polls)]) as (source, _, session):
        async for _ in source.get_docs():
            pass

    assert session.advance_operation_time.call_args_list[0].args == (
        Timestamp(0x69000000, 4),
    )


@pytest.mark.asyncio
async def test_full_sync_that_does_not_see_the_end_of_its_change_stream_says_so():
    read_until = Timestamp(0x69000000, 5)
    async with tailing_source(
        [{"_id": 1}], [fake_changes([None])], None, read_until
    ) as (
        source,
        _,
        _,
    ):
        source._logger = Mock()
        clock = itertools.count(0, TAIL_END_SECONDS / 3)
        with mock.patch(f"{DATASOURCE}.time.monotonic", lambda: next(clock)):
            items = [item async for item in source.get_docs()]

    assert items[-1].complete
    assert "did not reach the end" in source._logger.warning.call_args.args[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "polls, error, message",
    [
        ([], HISTORY_LOST, "The oplog no longer has the position"),
        ([change("drop", 1)], None, "was changed by 'drop'"),
        ([change("rename", 1)], None, "was changed by 'rename'"),
    ],
)
async def test_full_sync_starts_again_when_its_change_stream_can_not_go_on(
    polls, error, message
):
    docs = [{"_id": i} for i in range(1, 6)]
    changes = fake_changes(polls, error)
    async with tailing_source(docs, [changes]) as (source, _, session):
        items = []
        with pytest.raises(SnapshotRestartRequired, match=message) as e:
            async for item in source.get_docs():
                items.append(item)

    assert "starts from the beginning" in str(e.value)
    assert doc_ids(items) == ["int:1", "int:2"]
    assert checkpoints_of(items) == []
    changes.close.assert_awaited()
    session.end_session.assert_awaited_once()


@pytest.mark.asyncio
async def test_full_sync_opens_a_change_stream_that_failed_again_after_its_last_change():
    docs = [{"_id": i} for i in range(1, 6)]
    first = fake_changes([change("update", 1, {"n": 1})], AutoReconnect("election"))
    second = fake_changes([None, None, None])
    async with tailing_source(docs, [first, second]) as (source, collection, _):
        source._logger = Mock()
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == [f"int:{i}" for i in (1, 2, 1, 3, 4, 5)]
    assert collection.watch.call_args_list[1].kwargs["resume_after"] == {
        "_data": "update-1"
    }
    assert checkpoints_of(items)[0].state["resume_token"] == {"_data": "update-1"}
    assert "opening it again" in source._logger.warning.call_args.args[0]
    first.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_change_stream_of_a_full_sync_that_keeps_failing_fails_the_sync():
    docs = [{"_id": i} for i in range(1, 100)]
    streams = [fake_changes([], AutoReconnect("down")) for _ in range(20)]
    async with tailing_source(docs, streams) as (source, _, _):
        clock = itertools.count(0, FULL_SYNC_RETRY_SECONDS / 8)
        with (
            mock.patch(f"{DATASOURCE}.time.monotonic", lambda: next(clock)),
            pytest.raises(AutoReconnect),
        ):
            async for _ in source.get_docs():
                pass


@pytest.mark.asyncio
async def test_full_sync_of_a_streaming_connector_names_the_missing_privilege():
    unauthorized = OperationFailure("not authorized to execute command aggregate", 13)
    async with tailing_source([{"_id": 1}], [fake_changes([], unauthorized)]) as (
        source,
        _,
        _,
    ):
        with pytest.raises(MissingPrivilegeError, match="'changeStream' actions"):
            async for _ in source.get_docs():
                pass


@pytest.mark.asyncio
@pytest.mark.parametrize("lost_at_check", [1, 2, 4])
async def test_full_sync_whose_position_was_lost_stores_none(lost_at_check):
    docs = [{"_id": i} for i in range(1, 6)]
    async with full_sync_source(docs) as (source, _):
        with mock.patch(f"{DATASOURCE}.OplogGuard") as guard_class:
            guard = guard_class.return_value
            guard.lost = False

            async def check(read, force=False):
                guard.lost = guard.check.await_count >= lost_at_check

            guard.check = AsyncMock(side_effect=check)
            items = [item async for item in source.get_docs()]

    assert items[-1] == Checkpoint(STREAM, None, complete=True)
    saved = [
        checkpoint.state["cluster_time"] for checkpoint in checkpoints_of(items)[:-1]
    ]
    assert (
        saved
        == {
            1: [None, None, None],
            2: [[1700000000, 7], None, None],
            4: [[1700000000, 7], [1700000000, 7], [1700000000, 7]],
        }[lost_at_check]
    )


@pytest.mark.asyncio
async def test_id_that_can_stand_for_invalid_utf8_is_warned_about():
    async with create_mongo_source() as source:
        source._logger = Mock()
        for i in range(30):
            source._stream_doc({"_id": f"a\ufffd{i}"})
        source._stream_doc({"_id": "plain"})
        source._stream_doc({"_id": 5, "text": "a\ufffdb"})

    assert source._logger.warning.call_count == 10
    assert "'a\ufffd0'" in source._logger.warning.call_args_list[0].args[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "representation, warned",
    [
        (UuidRepresentation.UNSPECIFIED, False),
        (UuidRepresentation.STANDARD, False),
        (UuidRepresentation.PYTHON_LEGACY, True),
    ],
)
async def test_legacy_uuid_representation_is_warned_about(representation, warned):
    async with full_sync_source([{"_id": 1}]) as (source, collection):
        collection.codec_options = CodecOptions(uuid_representation=representation)
        source._logger = Mock()
        async for _ in source.get_docs():
            pass

    assert warned == any(
        "uuidRepresentation" in call.args[0]
        for call in source._logger.warning.call_args_list
    )


@pytest.mark.asyncio
async def test_oplog_check_that_loses_its_server_is_repeated(clock):
    guard, collection, logger = oplog_guard(1500, 5000, probe=[HISTORY_LOST])
    oplog = collection.database.client.__getitem__.return_value.__getitem__.return_value
    entries = [{"ts": Timestamp(1500, 1)}, {"ts": Timestamp(5000, 1)}]
    oplog.find_one = AsyncMock(side_effect=[AutoReconnect("primary is gone"), *entries])

    await guard.check(read=0)
    assert not guard.lost
    logger.info.assert_not_called()
    clock[0] = 60
    await guard.check(read=10)
    assert guard.lost


def test_resume_token_tells_the_cluster_time():
    token = {"_data": "826B21E962000000012B022C0100296E5A1004"}
    assert _token_time(token) == 0x6B21E962
    assert _token_timestamp(token) == Timestamp(0x6B21E962, 1)
    assert _token_time({"_data": "idle-0"}) is None
    assert _token_time({"_data": "82zzzzzzzz"}) is None
    assert _token_time({"_data": b"\x82"}) is None
    assert _token_time(None) is None


@pytest.mark.asyncio
async def test_streaming_checkpoints_carry_the_time_of_the_resume_token():
    polls = [change("insert", 1, {"title": "new"}), None]
    async with streaming_source(polls, {"resume_token": {"_data": "start"}}) as (
        source,
        collection,
        changes,
    ):
        poll = changes.try_next

        async def try_next():
            polled = await poll()
            changes.resume_token = {"_data": "8269000000000000012B"}
            return polled

        changes.try_next = try_next
        docs = source.get_docs_streaming()
        async for item in docs:
            if isinstance(item, StreamPosition):
                break
        await docs.aclose()

    assert item.source_time == 0x69000000


@pytest.mark.asyncio
async def test_streaming_is_caught_up_at_a_poll_without_a_change():
    polls = [change("insert", key, {"title": "new"}) for key in (1, 2, 3)] + [None]
    async with streaming_source(polls, {"resume_token": {"_data": "start"}}) as (
        source,
        collection,
        changes,
    ):
        with mock.patch(
            "connectors.sources.mongo.datasource.CHANGE_STREAM_CHECKPOINT_CHANGES", 2
        ):
            positions = []
            # The fake stream closes after its last poll.
            with pytest.raises(StreamingResyncRequired, match="was closed"):
                async for item in source.get_docs_streaming():
                    if isinstance(item, StreamPosition):
                        positions.append(item)

    # The first position follows a change, so the server may have more.
    assert [position.caught_up for position in positions] == [False, True]


TYPE_BITS_TOKEN = {"_data": "8269000000000000012B", "_typeBits": b"\x82\x80\x00"}


@pytest.mark.asyncio
async def test_streaming_position_of_a_token_with_type_bits_is_json():
    polls = [change("delete", 0.5), None]
    async with streaming_source(polls, {"resume_token": {"_data": "start"}}) as (
        source,
        collection,
        changes,
    ):
        poll = changes.try_next

        async def try_next():
            polled = await poll()
            changes.resume_token = dict(TYPE_BITS_TOKEN)
            return polled

        changes.try_next = try_next
        docs = source.get_docs_streaming()
        async for item in docs:
            if isinstance(item, StreamPosition):
                break
        await docs.aclose()

    stored = json.loads(json.dumps(item.state))
    assert stored["resume_token"]["_data"] == TYPE_BITS_TOKEN["_data"]
    assert item.source_time == 0x69000000

    async with streaming_source([None], stored) as (source, collection, _):
        with pytest.raises(StreamingResyncRequired, match="was closed"):
            [item async for item in source.get_docs_streaming()]

    assert collection.watch.call_args.kwargs["resume_after"] == TYPE_BITS_TOKEN


@pytest.mark.asyncio
async def test_full_sync_stores_and_continues_from_a_token_with_type_bits():
    docs = [{"_id": i} for i in range(1, 4)]
    stored = json.loads(json.dumps(_stored_token(TYPE_BITS_TOKEN)))
    saved = Checkpoint(
        STREAM,
        {
            "cluster_time": [1600000000, 1],
            "after": position_of(2),
            "read": 2,
            "resume_token": stored,
        },
    )
    async with full_sync_source(docs, saved) as (source, collection):
        changes = fake_changes([None])
        changes._resume_token = dict(TYPE_BITS_TOKEN)
        collection.watch.return_value = changes
        source.client.start_session.return_value.operation_time = None
        items = [item async for item in source.get_docs()]

    assert collection.watch.call_args.kwargs["resume_after"] == TYPE_BITS_TOKEN
    json.dumps([item.state for item in items if isinstance(item, Checkpoint)])


RELEASED_IDS = [
    (ObjectId("65f0c0ffee0000000000abcd"), "65f0c0ffee0000000000abcd"),
    ("order-17", "order-17"),
    ("65f0c0ffee0000000000abcd", "65f0c0ffee0000000000abcd"),
    ("int:1", "int:1"),
    (1, "1"),
    (Int64(2**40), "1099511627776"),
    (1.5, "1.5"),
    (1.0, "1.0"),
    (float("nan"), "nan"),
    (Decimal128("2.50"), "2.50"),
    (True, "True"),
    (
        Binary.from_uuid(UUID("12345678-1234-5678-1234-567812345678")),
        "12345678-1234-5678-1234-567812345678",
    ),
    (
        UUID("12345678-1234-5678-1234-567812345678"),
        "12345678-1234-5678-1234-567812345678",
    ),
    (b"abc", "YWJj"),
    (Binary(b"xyz", 128), "eHl6"),
    (datetime(2020, 1, 1), "2020-01-01T00:00:00"),
    (datetime(2020, 1, 1, 0, 0, 0, 5000), "2020-01-01T00:00:00.005000"),
    (DatetimeMS(2**62), "9999-12-31T23:59:59.999000"),
    (Timestamp(5, 1), "1970-01-01T00:00:05+00:00"),
    ({"tenant": 7, "key": "k1"}, "{'tenant': 7, 'key': 'k1'}"),
    ({"at": datetime(2021, 5, 5)}, "{'at': '2021-05-05T00:00:00'}"),
    (
        {"n": Decimal128("2.50"), "o": ObjectId("65f0c0ffee0000000000abcd")},
        "{'n': Decimal('2.50'), 'o': '65f0c0ffee0000000000abcd'}",
    ),
    (MinKey(), "MinKey()"),
    (MaxKey(), "MaxKey()"),
    (Regex("^a", 2), "Regex('^a', 2)"),
    (Code("x"), "x"),
    # The versions with these ids never indexed a document whose `_id` is falsy.
    (0, None),
    (0.0, None),
    (Decimal128("0.00"), None),
    (False, None),
    (None, None),
    ("", None),
    ({}, None),
    (Binary(UUID("12345678-1234-5678-1234-567812345678").bytes, 3), None),
]


@pytest.mark.parametrize("value, index_id", RELEASED_IDS)
def test_released_document_id(value, index_id):
    assert released_document_id(value) == index_id


def test_released_document_id_of_a_date_the_driver_hands_out_as_milliseconds():
    assert released_document_id(DatetimeMS(1577836800000), epoch_dates=True) == (
        "1577836800000"
    )
    assert released_document_id(DatetimeMS(1577836800000)) == "2020-01-01T00:00:00"


def test_released_document_id_leaves_the_value_as_it_was_read():
    value = {"at": datetime(2021, 5, 5), "o": [ObjectId("65f0c0ffee0000000000abcd")]}
    before = copy.deepcopy(value)

    released_document_id(value)

    assert value == before


def test_released_ids_are_shared_by_values_with_the_same_text():
    assert released_document_id(1) == released_document_id("1")
    assert document_id(1) != document_id("1")


@pytest.mark.asyncio
@pytest.mark.parametrize("value, index_id", RELEASED_IDS)
async def test_full_sync_without_typed_ids_gives_the_released_ids(value, index_id):
    async with create_mongo_source(typed_document_ids=False) as source:
        doc = source._stream_doc({"_id": copy.deepcopy(value), "title": "a"})

    assert doc["_id"] == index_id
    assert doc["title"] == "a"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conversion, index_id",
    [
        ("DATETIME", "2020-01-01T00:00:00"),
        ("DATETIME_CLAMP", "2020-01-01T00:00:00"),
        ("DATETIME_AUTO", "1577836800000"),
        ("DATETIME_MS", "1577836800000"),
    ],
)
async def test_released_id_of_a_date_follows_the_date_conversion(conversion, index_id):
    async with create_mongo_source(
        typed_document_ids=False, datetime_conversion=conversion
    ) as source:
        doc = source._stream_doc({"_id": DatetimeMS(1577836800000)})

    assert doc["_id"] == index_id


def test_typed_ids_are_on_for_new_connectors_and_off_for_existing_ones():
    field = MongoDataSource.get_default_configuration()["typed_document_ids"]

    assert field["value"] is True
    assert "Changing this setting" in field["tooltip"]
    assert MongoDataSource.existing_connector_values() == {"typed_document_ids": False}
    assert MongoDataSource.get_simple_configuration()["typed_document_ids"]["value"]


def test_connector_created_with_the_default_configuration_has_typed_ids():
    configuration = MongoDataSource.get_simple_configuration()

    source = MongoDataSource(DataSourceConfiguration(configuration))

    assert source.typed_ids is True
    assert source._stream_doc({"_id": 1})["_id"] == "int:1"


def test_job_from_before_the_typed_ids_setting_keeps_the_released_ids():
    configuration = MongoDataSource.get_simple_configuration()
    del configuration["typed_document_ids"]

    source = MongoDataSource(DataSourceConfiguration(configuration))
    source.validate_config_fields()

    assert source.typed_ids is False
    assert source._stream_doc({"_id": 1})["_id"] == "1"


def test_connector_with_a_partial_configuration_keeps_the_released_ids():
    configuration = {
        "host": {"value": "mongodb://127.0.0.1:27021", "type": "str"},
        "database": {"value": DEFAULT_DATABASE, "type": "str"},
        "collection": {"value": DEFAULT_COLLECTION, "type": "str"},
    }

    source = MongoDataSource(DataSourceConfiguration(configuration))

    assert source.typed_ids is False


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", [True, False])
async def test_typed_ids_setting_that_is_stored_decides(stored):
    async with create_mongo_source(typed_document_ids=stored) as source:
        assert source.typed_ids is stored


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", [True, False])
async def test_source_without_typed_ids_says_why_it_can_not_stream(stored):
    async with create_mongo_source(typed_document_ids=stored) as source:
        reason = source.streaming_unavailable()

    assert (reason is None) is stored
    if not stored:
        assert "'Document ids with the BSON type', which is off" in reason


@pytest.mark.asyncio
async def test_full_sync_without_typed_ids_stores_no_position():
    docs = [{"_id": i} for i in range(1, 4)]
    async with full_sync_source(docs, typed_document_ids=False) as (source, collection):
        with mock.patch(f"{DATASOURCE}.OplogGuard") as guard_class:
            items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["1", "2", "3"]
    assert checkpoints_of(items) == [
        Checkpoint(STREAM, {"cluster_time": None, "after": position_of(2), "read": 2}),
        Checkpoint(STREAM, {"cluster_time": None, "after": position_of(3), "read": 3}),
        Checkpoint(STREAM, None, complete=True),
    ]
    guard_class.assert_not_called()


@pytest.mark.asyncio
async def test_interrupted_full_sync_without_typed_ids_continues_after_the_saved_id():
    docs = [{"_id": i} for i in range(1, 6)]
    saved = Checkpoint(
        STREAM, {"cluster_time": None, "after": position_of(2), "read": 2}
    )
    async with full_sync_source(docs, saved, typed_document_ids=False) as (source, _):
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["3", "4", "5"]
    assert items[-1] == Checkpoint(STREAM, None, complete=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("selected_mode", [None, "streaming"])
async def test_full_sync_without_typed_ids_does_not_read_the_change_stream(
    selected_mode,
):
    docs = [{"_id": i} for i in range(1, 4)]
    async with tailing_source(docs, [], typed_document_ids=False) as (
        source,
        collection,
        _,
    ):
        if selected_mode is not None:
            source.set_selected_streams(
                [SelectedStream(name=STREAM, sync_mode=selected_mode)]
            )
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["1", "2", "3"]
    collection.watch.assert_not_called()
    # The position a streaming sync stored before the setting was turned off goes with this sync.
    assert items[-1] == Checkpoint(STREAM, None, complete=True)


@pytest.mark.asyncio
async def test_natural_order_without_typed_ids_stores_no_position():
    docs = [{"_id": i} for i in (3, 1, 2)]
    async with full_sync_source(
        docs, synced=STREAMED, read_order="natural", typed_document_ids=False
    ) as (source, _):
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["3", "1", "2"]
    assert checkpoints_of(items) == [Checkpoint(STREAM, None, complete=True)]


@pytest.mark.asyncio
async def test_advanced_rules_without_typed_ids_give_the_released_ids():
    filtering = Filter({"advanced_snippet": {"value": {"find": {"filter": {}}}}})
    async with full_sync_source([{"_id": 0}, {"_id": 1}], typed_document_ids=False) as (
        source,
        _,
    ):
        items = [item async for item in source.get_docs(filtering)]

    assert doc_ids(items) == [None, "1"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state", [None, {"cluster_time": [1, 1]}, {"resume_token": {"_data": "s"}}]
)
async def test_streaming_without_typed_ids_is_refused_and_gives_up_its_position(state):
    polls = [change("delete", 1), None]
    async with streaming_source(polls, state) as (source, collection, _):
        source.typed_ids = False
        with pytest.raises(
            StreamingResyncRequired, match="Document ids with the BSON type"
        ) as e:
            async for _ in source.get_docs_streaming():
                pass

    # The framework removes the position of these streams, so only a full sync with the setting on starts streaming again.
    assert e.value.streams == [STREAM]
    assert "Turn the setting on. Run a full sync." in str(e.value)
    collection.watch.assert_not_called()


@pytest.mark.asyncio
async def test_discover_without_typed_ids_offers_no_streaming():
    client = mongo_client({"operationTime": Timestamp(1700000000, 7)})
    collection = client.__getitem__.return_value.__getitem__.return_value
    collection.with_options.return_value = collection
    collection.find = AsyncCursorMock(items=[{"_id": 1}])

    async with create_mongo_source(typed_document_ids=False) as source:
        source.client = client
        catalog = await source.discover()

    assert catalog.streams[0].supported_sync_modes == ["full"]


@pytest.mark.asyncio
async def test_turning_typed_ids_on_needs_a_full_sync_before_streaming():
    """The last full sync ran with the setting off and stored no position."""
    synced = {STREAM: Checkpoint(STREAM, None, complete=True)}
    async with streaming_source([change("delete", 1), None], None) as (
        source,
        collection,
        _,
    ):
        with pytest.raises(StreamingResyncRequired, match="Run a full sync"):
            async for _ in source.get_docs_streaming():
                pass
    collection.watch.assert_not_called()

    docs = [{"_id": 1}, {"_id": 2}]
    async with full_sync_source(docs, synced=synced) as (source, collection):
        collection.watch.return_value = fake_changes([None, None])
        source.client.start_session.return_value.operation_time = None
        source.set_selected_streams(
            [SelectedStream(name=STREAM, sync_mode="streaming")]
        )
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:1", "int:2"]
    assert items[-1] == Checkpoint(
        STREAM, {"resume_token": {"_data": "idle-0"}}, complete=True
    )


@pytest.mark.asyncio
async def test_turning_typed_ids_off_writes_the_released_ids_and_ends_streaming():
    docs = [{"_id": "int:1"}, {"_id": "order-17"}, {"_id": "string:x"}]
    async with full_sync_source(docs, synced=STREAMED, typed_document_ids=False) as (
        source,
        collection,
    ):
        collection.watch.reset_mock()
        items = [item async for item in source.get_docs()]

        with pytest.raises(StreamingResyncRequired):
            async for _ in source.get_docs_streaming():
                pass

    assert doc_ids(items) == ["int:1", "order-17", "string:x"]
    assert items[-1] == Checkpoint(STREAM, None, complete=True)
    collection.watch.assert_not_called()


def released_configuration():
    """The configuration of a connector of the versions before the read order and the typed ids."""
    configuration = MongoDataSource.get_simple_configuration()
    del configuration["read_order"]
    del configuration["typed_document_ids"]
    configuration["host"]["value"] = "mongodb://127.0.0.1:27021"
    configuration["database"]["value"] = DEFAULT_DATABASE
    configuration["collection"]["value"] = DEFAULT_COLLECTION
    return configuration


def configuration_of_a_new_connector():
    configuration = MongoDataSource.get_simple_configuration()
    for name, field in framework_configuration(MongoDataSource).items():
        configuration[name] = DEFAULT_CONFIGURATION | field
    return configuration


async def prepared_configuration(configuration, **connector_fields):
    """What the service writes to the connector with this configuration when it first sees it, `None` if nothing."""
    connector_doc = {
        "_id": "1",
        "_seq_no": 1,
        "_primary_term": 2,
        "_source": {
            "service_type": "mongodb",
            "configuration": configuration,
            "features": MongoDataSource.features(),
        }
        | connector_fields,
    }
    index = Mock()
    index.fetch_response_by_id = AsyncMock(return_value=connector_doc)
    index.update = AsyncMock()
    connector = Connector(elastic_index=index, doc_source=connector_doc)

    await connector.prepare(
        {"connector_id": "1", "service_type": "mongodb"},
        {"mongodb": "connectors.sources.mongo:MongoDataSource"},
    )

    if not index.update.await_count:
        return None
    return index.update.await_args.kwargs["doc"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "connector_fields",
    [
        {
            "status": "connected",
            "last_synced": "2026-01-01T00:00:00+00:00",
            "last_sync_status": "completed",
            "last_indexed_document_count": 3020,
            "sync_cursor": None,
        },
        {"status": "configured", "last_synced": None, "last_sync_status": None},
        {"status": "needs_configuration"},
    ],
    ids=["with data", "never synced", "not configured yet"],
)
async def test_connector_from_before_the_typed_ids_setting_gets_it_turned_off(
    connector_fields,
):
    doc = await prepared_configuration(released_configuration(), **connector_fields)

    assert doc["configuration"]["typed_document_ids"]["value"] is False
    assert doc["configuration"]["read_order"]["value"] == "_id"
    assert doc["configuration"]["typed_document_ids"] == (
        MongoDataSource.get_simple_configuration()["typed_document_ids"]
        | {"value": False}
    )
    assert "status" not in doc


@pytest.mark.asyncio
async def test_connector_without_a_configuration_gets_typed_ids_turned_on():
    doc = await prepared_configuration({})

    assert doc["status"] == "needs_configuration"
    assert doc["configuration"] == configuration_of_a_new_connector()
    assert doc["configuration"]["typed_document_ids"]["value"] is True


@pytest.mark.asyncio
async def test_connector_created_with_a_partial_configuration_gets_typed_ids_turned_off():
    partial = {
        name: field
        for name, field in released_configuration().items()
        if name in ("host", "database", "collection")
    }

    doc = await prepared_configuration(partial)

    assert doc["configuration"]["typed_document_ids"]["value"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [True, False])
async def test_typed_ids_setting_of_a_connector_is_left_as_it_is(value):
    configuration = configuration_of_a_new_connector()
    configuration["typed_document_ids"]["value"] = value

    assert await prepared_configuration(configuration) is None


def framework_id(doc_id):
    """What document preparation makes of the id a source yields."""
    if len(str(doc_id).encode("utf-8")) <= ES_ID_SIZE_LIMIT:
        return str(doc_id)
    return MongoDataSource.hash_id(str(doc_id))


LONG_STRING = "x" * 513
DIGEST_OF_LONG_STRING = "d70999aa02d6479b04bc87c1c60a5073"


def test_released_id_of_an_overlong_string_is_shared_with_the_string_of_its_digest():
    assert hash_id(LONG_STRING) == DIGEST_OF_LONG_STRING

    ids = [
        framework_id(released_document_id(value))
        for value in (LONG_STRING, DIGEST_OF_LONG_STRING)
    ]

    assert ids == [DIGEST_OF_LONG_STRING, DIGEST_OF_LONG_STRING]


def test_typed_id_of_an_overlong_string_differs_from_the_string_of_its_digest():
    long_id = document_id(LONG_STRING)
    sha = hashlib.sha256(LONG_STRING.encode()).hexdigest()

    assert long_id == f"hash:{sha}"
    assert document_id(DIGEST_OF_LONG_STRING) == DIGEST_OF_LONG_STRING
    assert document_id(long_id) == f"string:{long_id}"
    assert document_id(sha) == sha
    # The framework leaves every typed id as it is.
    for value in (LONG_STRING, DIGEST_OF_LONG_STRING, long_id, sha):
        assert framework_id(document_id(value)) == document_id(value)


def ids_around_the_size_limit():
    values = []
    for size in (505, 506, 507, 510, 511, 512, 513, 514, 600):
        for character in ("x", "é", "€", "𝄞"):
            width = len(character.encode("utf-8"))
            text = character * (size // width) + "y" * (size % width)
            assert len(text.encode("utf-8")) == size
            values += [
                text,
                text[:-1] + "z",
                f"string:{text}"[:size],
                f"hash:{text}"[:size],
                {"a": text},
                {"a": text[:-1] + "z"},
                [text],
                text.encode("utf-8"),
                Binary(text.encode("utf-8"), 128),
                Code(text),
                Regex(text),
            ]
    values += [int("9" * 18), float("1e300"), Decimal128("1" * 34), {"a": "x" * 500}]
    for value in list(values):
        if isinstance(value, str) and not isinstance(value, Code):
            typed = document_id(value)
            values += [typed, document_id(typed), hash_id(value), hash_id(typed)]
            values.append(hashlib.sha256(typed.encode()).hexdigest())
    return values


def test_typed_ids_of_different_values_differ_at_every_length():
    distinct = {}
    for value in ids_around_the_size_limit():
        distinct.setdefault((type(value).__name__, repr(value)), value)
    values = list(distinct.values())
    ids = [framework_id(document_id(value)) for value in values]

    assert len(values) > 400
    assert len(set(ids)) == len(ids), sorted(i for i in ids if ids.count(i) > 1)[:4]
    assert all(len(i.encode("utf-8")) <= ES_ID_SIZE_LIMIT for i in ids)
    assert any(i.startswith("hash:") for i in ids)
    assert ids == [document_id(value) for value in values]


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [LONG_STRING, {"a": "é" * 300}, "hash:abc"])
async def test_every_path_gives_an_overlong_id_the_same_typed_id(value):
    polls = [change("insert", value, {}), change("delete", value), None]
    async with streaming_source(polls, {"resume_token": {"_data": "s"}}) as (
        source,
        _,
        _,
    ):
        items = []
        with pytest.raises(StreamingResyncRequired):
            async for item in source.get_docs_streaming():
                items.append(item)
    async with tailing_source(
        [{"_id": value}], [fake_changes([change("delete", value), None, None])]
    ) as (source, _, _):
        full = [item async for item in source.get_docs()]

    expected = document_id(value)
    assert len(expected.encode("utf-8")) <= ES_ID_SIZE_LIMIT
    assert [(doc["_id"], operation) for doc, _, operation in items[:2]] == [
        (expected, "index"),
        (expected, "delete"),
    ]
    assert doc_ids(full) == [expected, expected]
    assert full[1][2] == "delete"


CA_PEM = "-----BEGIN CERTIFICATE----- Valid-Certificate -----END CERTIFICATE-----"


@pytest.mark.asyncio
@mock.patch("ssl.SSLContext.load_verify_locations", return_value=True)
async def test_close_closes_the_client_before_it_removes_the_ca_file(mock_ssl):
    closed_with_file = []
    original_close = AsyncMongoClient.close

    async def tracked_close(self):
        closed_with_file.append(await aiofiles.os.path.exists(cert_path))
        await original_close(self)

    async with create_mongo_source(ssl_enabled=True, ssl_ca=CA_PEM) as source:
        with mock.patch.object(AsyncMongoClient, "close", tracked_close):
            client = source.get_client()
            assert isinstance(client, AsyncMongoClient)
            cert_path = client._init_kwargs["tlsCAFile"]
            # A client with a `mongodb+srv` host reads the file again when it first connects.
            assert await aiofiles.os.path.exists(cert_path)
            await source.close()

        assert closed_with_file == [True]
        assert not await aiofiles.os.path.exists(cert_path)
        assert source.client is None


@pytest.mark.asyncio
@mock.patch("ssl.SSLContext.load_verify_locations", return_value=True)
async def test_a_client_that_can_not_be_created_leaves_no_ca_file(mock_ssl):
    created = []

    failure = ConfigurationError("bad host")

    def failing_client(host, **params):
        created.append(params["tlsCAFile"])
        raise failure

    async with create_mongo_source(ssl_enabled=True, ssl_ca=CA_PEM) as source:
        with (
            mock.patch(CLIENT_CLASS, side_effect=failing_client),
            pytest.raises(ConfigurationError),
        ):
            source.get_client()

        assert len(created) == 1
        assert not await aiofiles.os.path.exists(created[0])
        assert source.client is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rule, collection_type, closed",
    [
        (None, "collection", "chunk"),
        (None, "view", "find"),
        ({"find": {"filter": {"a": 1}}}, "collection", "find"),
        ({"aggregate": {"pipeline": []}}, "collection", "aggregate"),
    ],
    ids=["chunks", "view", "find", "aggregate"],
)
async def test_get_docs_closes_cursor_and_session_on_early_exit(
    rule, collection_type, closed
):
    filtering = None if rule is None else Filter({"advanced_snippet": {"value": rule}})
    docs = [{"_id": i} for i in range(1, 6)]
    async with full_sync_source(docs) as (source, collection):
        database = source.client.__getitem__.return_value
        database.list_collections.return_value = AsyncCursorMock(
            items=[{"name": DEFAULT_COLLECTION, "type": collection_type}]
        )
        collection.aggregate.return_value = AsyncCursorMock(items=copy.deepcopy(docs))
        items = source.get_docs(filtering)
        first_doc, _ = await anext(items)
        assert first_doc["_id"] == "int:1"
        await items.aclose()
        # The event loop closes the generators inside `get_docs` once nothing refers to them.
        for _ in range(5):
            await asyncio.sleep(0)

        if closed == "chunk":
            (cursor,) = collection.cursors
            cursor.close.assert_awaited_once()
        elif closed == "find":
            (cursor,) = collection.find_cursors
            assert cursor.closed
        else:
            assert collection.aggregate.return_value.closed
        source.client.start_session.return_value.end_session.assert_awaited_once()
        source.client.close.assert_not_awaited()


@pytest.mark.asyncio
async def test_get_client_preserves_uri_options():
    uri = (
        "mongodb://127.0.0.1:27021/?readPreference=secondary"
        "&retryReads=true&serverSelectionTimeoutMS=5000"
        "&connectTimeoutMS=4000&socketTimeoutMS=6000&timeoutMS=7000"
    )
    async with create_mongo_source(host=uri) as source:
        client = source.get_client()
        assert client.options.read_preference == ReadPreference.SECONDARY
        assert client.options.retry_reads is True
        assert client.options.server_selection_timeout == 5.0
        assert client.options.pool_options.connect_timeout == 4.0
        assert client.options.pool_options.socket_timeout == 6.0
        assert client.options.timeout == 7.0


@pytest.mark.asyncio
async def test_get_client_accepts_srv_uri():
    uri = "mongodb+srv://cluster0.example.com/?retryWrites=true&w=majority"
    async with create_mongo_source(host=uri, ssl_enabled=True) as source:
        client = source.get_client()
        assert isinstance(client, AsyncMongoClient)
        assert client._resolve_srv_info["is_srv"] is True


@pytest.mark.asyncio
async def test_change_stream_that_can_not_be_opened_needs_a_resync():
    failure = OperationFailure("Resume of change stream was not possible", 286)
    async with streaming_source([], {"resume_token": {"_data": "start"}}) as (
        source,
        collection,
        changes,
    ):
        # `watch` of the async client opens the stream, so the server refuses the position there.
        collection.watch.side_effect = failure
        with pytest.raises(StreamingResyncRequired, match="can't be resumed"):
            async for _ in source.get_docs_streaming():
                pass

    collection.watch.assert_awaited_once()
    changes.close.assert_not_awaited()


@pytest.mark.asyncio
async def test_change_stream_that_can_not_be_opened_is_opened_again():
    failure = AutoReconnect("connection closed")
    async with streaming_source(
        [change("insert", 1, {}), None], {"resume_token": {"_data": "start"}}
    ) as (source, collection, changes):
        collection.watch.side_effect = [failure, changes]
        with (
            mock.patch(f"{DATASOURCE}.asyncio.sleep", AsyncMock()) as sleep,
            pytest.raises(StreamingResyncRequired, match="was closed"),
        ):
            items = []
            async for item in source.get_docs_streaming():
                items.append(item)

    assert items[0][0]["_id"] == "int:1"
    assert [
        call.kwargs["resume_after"] for call in collection.watch.await_args_list
    ] == [{"_data": "start"}, {"_data": "start"}]
    sleep.assert_awaited_once_with(1)
    changes.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure, error",
    [
        (
            OperationFailure("Resume of change stream was not possible", 286),
            SnapshotRestartRequired,
        ),
        (
            OperationFailure("not authorized on db to execute command", 13),
            MissingPrivilegeError,
        ),
    ],
)
async def test_change_stream_of_a_full_sync_that_can_not_be_opened(failure, error):
    docs = [{"_id": i} for i in range(1, 4)]
    async with tailing_source(docs, [failure]) as (source, collection, _):
        with pytest.raises(error):
            async for _ in source.get_docs():
                pass

    collection.watch.assert_awaited_once()


@pytest.mark.asyncio
async def test_change_stream_of_a_full_sync_is_opened_again_when_it_can_not_be_opened():
    docs = [{"_id": i} for i in range(1, 4)]
    opened = fake_changes([change("update", 1, {"n": 1}), None, None])
    async with tailing_source(docs, [AutoReconnect("connection closed"), opened]) as (
        source,
        collection,
        _,
    ):
        items = [item async for item in source.get_docs()]

    assert doc_ids(items) == ["int:1", "int:2", "int:3", "int:1"]
    assert collection.watch.await_count == 2
    opened.close.assert_awaited_once()
