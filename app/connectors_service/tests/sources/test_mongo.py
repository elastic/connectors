#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import json
from contextlib import asynccontextmanager
from datetime import datetime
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
    ObjectId,
    Timestamp,
)
from bson.codec_options import CodecOptions
from bson.decimal128 import Decimal128
from bson.errors import InvalidBSON
from bson.int64 import Int64
from connectors_sdk.catalog import Field, Stream
from connectors_sdk.filtering.validation import Filter, InvalidFilteringError
from connectors_sdk.source import (
    Checkpoint,
    ConfigurableFieldValueError,
    StreamingResyncRequired,
    StreamPosition,
)
from elastic_transport import JsonSerializer
from pymongo import AsyncMongoClient
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import ConfigurationError, OperationFailure
from pymongo.read_preferences import ReadPreference

from connectors.catalog import CatalogPublisher
from connectors.sources.mongo import MongoAdvancedRulesValidator, MongoDataSource
from connectors.sources.mongo.datasource import (
    DISCOVER_SAMPLE_DOCUMENTS,
    StreamNotSelectedError,
    _token_time,
    _token_timestamp,
    bson_type_name,
)
from tests.commons import AsyncIterator
from tests.sources.support import create_source

DEFAULT_DATABASE = "db"
DEFAULT_COLLECTION = "col"
STREAM = f"{DEFAULT_DATABASE}.{DEFAULT_COLLECTION}"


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
    doc1 = {"id": "one", "tuple": (1, 2, 3), "date": datetime.now()}
    doc2 = {"id": "two", "dict": {"a": "b"}, "decimal": Decimal128("0.0005")}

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
@mock.patch(
    "pymongo.asynchronous.topology.Topology._select_servers_loop",
    new_callable=AsyncMock,
    return_value=[mock.MagicMock()],
)
@mock.patch(
    "pymongo.asynchronous.mongo_client.AsyncMongoClient._run_operation",
    new_callable=AsyncMock,
    side_effect=lambda *args, **kwargs: build_resp(),
)
@mock.patch.object(
    MongoDataSource, "_change_stream_start", AsyncMock(return_value=None)
)
async def test_get_docs(*args):
    async with create_mongo_source() as source:
        items = [item async for item in source.get_docs()]

        assert [doc["id"] for doc, _ in items[:-1]] == ["one", "two"]
        assert all(doc["_sync_stream"] == STREAM for doc, _ in items[:-1])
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
        client = mongo_client()
        with mock.patch.object(source, "get_client", return_value=client):
            collection = client[DEFAULT_DATABASE][DEFAULT_COLLECTION]
            with pytest.raises(InvalidFilteringError, match="allow_partial_results"):
                await anext(source.get_docs(filtering))
            collection.find.assert_not_called()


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
    database.get_collection.return_value = database.__getitem__.return_value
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
            # DatetimeMS -> raw ms
            {"ms": DatetimeMS(2**62)},
            {"ms": 2**62},
        ),
        (
            {"ms_zero": DatetimeMS(0)},
            {"ms_zero": 0},
        ),
        (
            # nested DatetimeMS
            {"nested": {"ms": DatetimeMS(5)}, "list": [DatetimeMS(-(2**62))]},
            {"nested": {"ms": 5}, "list": [-(2**62)]},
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
async def test_get_client_defaults_to_legacy_datetime_conversion():
    # Unconfigured keeps legacy DATETIME (raise); opt-in only.
    async with create_mongo_source() as source:
        client = source.get_client()
        assert client.codec_options.datetime_conversion == DatetimeConversion.DATETIME


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conversion",
    ["DATETIME", "DATETIME_CLAMP", "DATETIME_AUTO", "DATETIME_MS"],
)
async def test_get_client_uses_configured_datetime_conversion(conversion):
    async with create_mongo_source(datetime_conversion=conversion) as source:
        client = source.get_client()
        assert (
            client.codec_options.datetime_conversion == DatetimeConversion[conversion]
        )


def _encode_out_of_range_date():
    return bson.encode(
        {"date": DatetimeMS(2**62)},
        codec_options=CodecOptions(datetime_conversion=DatetimeConversion.DATETIME_MS),
    )


@pytest.mark.asyncio
async def test_legacy_conversion_raises_on_out_of_range_date():
    # Legacy mode raises on out-of-range dates.
    async with create_mongo_source(datetime_conversion="DATETIME") as source:
        client = source.get_client()
        codec = client.codec_options
        with pytest.raises(InvalidBSON):
            bson.decode(_encode_out_of_range_date(), codec_options=codec)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conversion, expected",
    [
        # Clamp -> ISO string
        ("DATETIME_CLAMP", "9999-12-31T23:59:59.999000"),
        # Auto/MS -> raw ms
        ("DATETIME_AUTO", 2**62),
        ("DATETIME_MS", 2**62),
    ],
)
async def test_out_of_range_date_conversion_and_serialization(conversion, expected):
    # Non-legacy modes let the sync continue.
    async with create_mongo_source(datetime_conversion=conversion) as source:
        client = source.get_client()
        codec = client.codec_options

        decoded = bson.decode(_encode_out_of_range_date(), codec_options=codec)
        serialized = source.serialize(dict(decoded))

        assert serialized["date"] == expected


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
    database.list_collection_names.return_value = [DEFAULT_COLLECTION]
    database.__getitem__.return_value.find = AsyncCursorMock(items=[{"_id": 1}])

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

    assert docs == [{"_id": 1, "_sync_stream": STREAM}]
    client.close.assert_awaited_once()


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
        ({"_id": 2, "title": "changed", "_sync_stream": STREAM}, None, "index"),
        ({"_id": "three", "title": "replaced", "_sync_stream": STREAM}, None, "index"),
        ({"_id": str(object_id), "_sync_stream": STREAM}, None, "delete"),
        StreamPosition({"resume_token": {"_data": "idle-0"}}),
    ]
    collection.watch.assert_awaited_once_with(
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
@pytest.mark.parametrize(
    "code, error", [(286, StreamingResyncRequired), (11600, OperationFailure)]
)
async def test_change_stream_needs_a_resync_when_its_history_is_lost(code, error):
    failure = OperationFailure("Resume of change stream was not possible", code)
    async with streaming_source([], {"resume_token": {"_data": "start"}}, failure) as (
        source,
        _,
        changes,
    ):
        with pytest.raises(error):
            async for _ in source.get_docs_streaming():
                pass

    changes.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_change_stream_needs_a_position_and_no_advanced_rules():
    async with streaming_source([], None) as (source, collection, _):
        with pytest.raises(StreamingResyncRequired, match="replica set"):
            async for _ in source.get_docs_streaming():
                pass

        filtering = Filter({"advanced_snippet": {"value": {"find": {}}}})
        with pytest.raises(NotImplementedError):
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
    collection = client.__getitem__.return_value.__getitem__.return_value
    collection.find = AsyncCursorMock(items=[{"_id": 1}])

    async with create_mongo_source() as source:
        source.client = client
        items = [item async for item in source.get_docs()]

    assert items == [
        ({"_id": 1, "_sync_stream": STREAM}, None),
        Checkpoint(STREAM, position, complete=True),
    ]
    # The read waits for the start position on a secondary that is behind.
    client.start_session.assert_called_once_with(causal_consistency=True)
    session = client.start_session.return_value
    client.admin.command.assert_awaited_once_with("ping", session=session)
    assert collection.find.call_kwargs == [{"session": session}]
    assert collection.find.closed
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
async def test_get_docs_closes_cursor_and_session_on_early_exit():
    client = mongo_client()
    collection = client[DEFAULT_DATABASE][DEFAULT_COLLECTION]
    cursor = collection.find = AsyncCursorMock(items=[{"_id": 1}, {"_id": 2}])

    async with create_mongo_source() as source:
        source.client = client
        docs = source.get_docs()
        first_doc, _ = await anext(docs)
        assert first_doc == {"_id": 1, "_sync_stream": STREAM}
        await docs.aclose()

        assert cursor.closed
        client.start_session.return_value.end_session.assert_awaited_once()
        client.close.assert_not_awaited()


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
@pytest.mark.parametrize(
    "code, error", [(286, StreamingResyncRequired), (11600, OperationFailure)]
)
async def test_change_stream_that_can_not_be_opened_needs_a_resync(code, error):
    failure = OperationFailure("Resume of change stream was not possible", code)
    async with streaming_source([], {"resume_token": {"_data": "start"}}) as (
        source,
        collection,
        changes,
    ):
        # `watch` of the async client opens the stream, so the server refuses the position there.
        collection.watch.side_effect = failure
        with pytest.raises(error):
            async for _ in source.get_docs_streaming():
                pass

    collection.watch.assert_awaited_once()
    changes.close.assert_not_awaited()
