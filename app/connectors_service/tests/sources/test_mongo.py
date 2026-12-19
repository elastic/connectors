#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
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
from connectors_sdk.filtering.validation import Filter, InvalidFilteringError
from connectors_sdk.source import ConfigurableFieldValueError
from elastic_transport import JsonSerializer
from pymongo import AsyncMongoClient
from pymongo.errors import OperationFailure
from pymongo.read_preferences import ReadPreference

from connectors.sources.mongo import MongoAdvancedRulesValidator, MongoDataSource
from tests.commons import AsyncIterator
from tests.sources.support import create_source

DEFAULT_DATABASE = "db"
DEFAULT_COLLECTION = "col"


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
async def test_get_docs(*args):
    async with create_mongo_source() as source:
        num = 0
        async for doc, _ in source.get_docs():
            assert doc["id"] in ("one", "two")
            num += 1

        assert num == 2


@pytest.mark.asyncio
async def test_ping_when_called_then_does_not_raise():
    admin_mock = Mock()
    command_mock = AsyncMock()
    admin_mock.command = command_mock

    class MockedClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return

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
            client_mock = MagicMock()
            mock_client.return_value.__aenter__ = AsyncMock(return_value=client_mock)
            mock_client.return_value.__aexit__ = AsyncMock(return_value=None)

            database_mock = MagicMock()
            client_mock.__getitem__.return_value = database_mock

            collection_mock = MagicMock()
            collection_mock.find = AsyncCursorMock(items=[{"_id": 1}])
            database_mock.__getitem__.return_value = collection_mock

            async for _ in source.get_docs(filtering):
                pass

            find_call_kwargs = collection_mock.find.call_kwargs
            assert find_call_kwargs[0] == filtering.get_advanced_rules().get("find")
            assert collection_mock.find.closed


@pytest.mark.asyncio
async def test_get_docs_rejects_saved_partial_results_rule_without_prior_validation():
    filtering = Filter(
        {"advanced_snippet": {"value": {"find": {"allow_partial_results": True}}}}
    )
    async with create_mongo_source() as source:
        with mock.patch.object(source, "get_client") as get_client:
            client_mock = MagicMock()
            get_client.return_value.__aenter__ = AsyncMock(return_value=client_mock)
            get_client.return_value.__aexit__ = AsyncMock(return_value=None)
            collection = client_mock[DEFAULT_DATABASE][DEFAULT_COLLECTION]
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
            client_mock = MagicMock()
            mock_client.return_value.__aenter__ = AsyncMock(return_value=client_mock)
            mock_client.return_value.__aexit__ = AsyncMock(return_value=None)

            database_mock = MagicMock()
            client_mock.__getitem__.return_value = database_mock

            cursor_mock = AsyncCursorMock(items=[{"_id": 1}])
            collection_mock = MagicMock()
            collection_mock.aggregate = AsyncMock(return_value=cursor_mock)
            database_mock.__getitem__.return_value = collection_mock

            async for _ in source.get_docs(filtering):
                pass

            collection_mock.aggregate.assert_awaited_once_with(
                **filtering.get_advanced_rules().get("aggregate")
            )
            assert cursor_mock.closed


LIST_DATABASE_NAMES = (
    "pymongo.asynchronous.mongo_client.AsyncMongoClient.list_database_names"
)
LIST_COLLECTION_NAMES = (
    "pymongo.asynchronous.database.AsyncDatabase.list_collection_names"
)
VALIDATE_COLLECTION = "pymongo.asynchronous.database.AsyncDatabase.validate_collection"


@pytest.mark.asyncio
async def test_validate_config_when_database_name_invalid_then_raises_exception():
    server_database_names = ["hello", "world"]
    configured_database_name = "something"

    with (
        mock.patch(LIST_COLLECTION_NAMES, new_callable=AsyncMock, return_value=[]),
        mock.patch(
            LIST_DATABASE_NAMES,
            new_callable=AsyncMock,
            return_value=server_database_names,
        ),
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
        mock.patch(
            LIST_DATABASE_NAMES,
            new_callable=AsyncMock,
            return_value=server_database_names,
        ),
        mock.patch(
            LIST_COLLECTION_NAMES,
            new_callable=AsyncMock,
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
        mock.patch(
            LIST_COLLECTION_NAMES,
            new_callable=AsyncMock,
            side_effect=[
                OperationFailure("Unauthorized"),
                ["first"],
            ],
        ),
        mock.patch(LIST_DATABASE_NAMES, new_callable=AsyncMock, return_value=["hello"]),
    ):
        async with create_mongo_source(database="hello", collection="second") as source:
            with pytest.raises(ConfigurableFieldValueError) as e:
                await source.validate_config()

    assert e.match("Collection 'second' does not exist within database 'hello'")


@pytest.mark.asyncio
async def test_validate_config_when_collection_lookup_unauthorized_and_collection_listed():
    with (
        mock.patch(
            LIST_COLLECTION_NAMES,
            new_callable=AsyncMock,
            side_effect=[
                OperationFailure("Unauthorized"),
                ["first", "second"],
            ],
        ),
        mock.patch(LIST_DATABASE_NAMES, new_callable=AsyncMock, return_value=["hello"]),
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
        mock.patch(
            LIST_COLLECTION_NAMES,
            new_callable=AsyncMock,
            side_effect=list_collection_names,
        ),
        mock.patch(
            LIST_DATABASE_NAMES, new_callable=AsyncMock, side_effect=list_database_names
        ),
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
        mock.patch(
            LIST_COLLECTION_NAMES,
            new_callable=AsyncMock,
            return_value=[configured_collection_name],
        ) as list_collection_names,
        mock.patch(LIST_DATABASE_NAMES, new_callable=AsyncMock) as list_database_names,
        mock.patch(VALIDATE_COLLECTION, new_callable=AsyncMock) as validate_collection,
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
        async with source.get_client() as client:
            assert isinstance(client, AsyncMongoClient)
            assert (
                client.codec_options.datetime_conversion == DatetimeConversion.DATETIME
            )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conversion",
    ["DATETIME", "DATETIME_CLAMP", "DATETIME_AUTO", "DATETIME_MS"],
)
async def test_get_client_uses_configured_datetime_conversion(conversion):
    async with create_mongo_source(datetime_conversion=conversion) as source:
        async with source.get_client() as client:
            assert (
                client.codec_options.datetime_conversion
                == DatetimeConversion[conversion]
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
        async with source.get_client() as client:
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
        async with source.get_client() as client:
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
            mock.patch(
                "pymongo.asynchronous.mongo_client.AsyncMongoClient.list_database_names",
                new_callable=AsyncMock,
                return_value=["db"],
            ),
            mock.patch(
                "pymongo.asynchronous.database.AsyncDatabase.list_collection_names",
                new_callable=AsyncMock,
                return_value=["col"],
            ),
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
@mock.patch("ssl.SSLContext.load_verify_locations", return_value=True)
async def test_get_client_closes_client_and_removes_temp_ca_file(mock_ssl):
    ca_pem = "-----BEGIN CERTIFICATE----- Valid-Certificate -----END CERTIFICATE-----"
    cert_path = None
    close_order = []

    original_close = AsyncMongoClient.close

    async def tracked_close(self):
        close_order.append(("close", await aiofiles.os.path.exists(cert_path)))
        await original_close(self)

    async with create_mongo_source(ssl_enabled=True, ssl_ca=ca_pem) as source:
        with mock.patch.object(AsyncMongoClient, "close", tracked_close):
            async with source.get_client() as client:
                cert_path = client._init_kwargs["tlsCAFile"]
                assert await aiofiles.os.path.exists(cert_path)

        assert close_order == [("close", True)]
        assert cert_path is not None
        assert not await aiofiles.os.path.exists(cert_path)


@pytest.mark.asyncio
async def test_get_docs_closes_cursor_on_early_exit():
    async with create_mongo_source() as source:
        with mock.patch.object(source, "get_client") as mock_client:
            client_mock = MagicMock()
            mock_client.return_value.__aenter__ = AsyncMock(return_value=client_mock)
            mock_client.return_value.__aexit__ = AsyncMock(return_value=None)

            cursor_mock = AsyncCursorMock(items=[{"_id": 1}, {"_id": 2}])
            collection_mock = MagicMock()
            collection_mock.find = cursor_mock
            client_mock.__getitem__.return_value.__getitem__.return_value = (
                collection_mock
            )

            gen = source.get_docs()
            first_doc, _ = await anext(gen)
            assert first_doc == {"_id": 1}
            await gen.aclose()

            assert cursor_mock.closed
            mock_client.return_value.__aexit__.assert_awaited_once()


@pytest.mark.asyncio
async def test_get_client_preserves_uri_options():
    uri = (
        "mongodb://127.0.0.1:27021/?readPreference=secondary"
        "&retryReads=true&serverSelectionTimeoutMS=5000"
        "&connectTimeoutMS=4000&socketTimeoutMS=6000&timeoutMS=7000"
    )
    async with create_mongo_source(host=uri) as source:
        async with source.get_client() as client:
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
        async with source.get_client() as client:
            assert isinstance(client, AsyncMongoClient)
            assert client._resolve_srv_info["is_srv"] is True
