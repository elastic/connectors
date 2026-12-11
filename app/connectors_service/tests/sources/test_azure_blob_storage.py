#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Azure Blob Storage source class methods"""

import asyncio
import base64
import json
from contextlib import asynccontextmanager
from datetime import datetime
from unittest.mock import Mock, patch

import pytest
from azure.core.exceptions import HttpResponseError, ServiceRequestError
from azure.storage.blob import BlobProperties
from azure.storage.blob.aio import BlobServiceClient, ContainerClient
from connectors_sdk.source import ConfigurableFieldValueError

from connectors.sources.azure_blob_storage import AzureBlobStorageDataSource
from tests.commons import AsyncIterator
from tests.sources.support import create_source

# Azure storage account keys are 64 random bytes, base64-encoded to 88 characters
VALID_ACCOUNT_KEY = base64.b64encode(bytes(64)).decode()


@asynccontextmanager
async def create_abs_source(
    use_text_extraction_service=False,
):
    async with create_source(
        AzureBlobStorageDataSource,
        account_name="foo",
        account_key="bar",
        blob_endpoint="https://foo.endpoint.com",
        use_text_extraction_service=use_text_extraction_service,
    ) as source:
        yield source


@pytest.mark.asyncio
async def test_ping_for_successful_connection():
    """Test ping method of AzureBlobStorageDataSource class"""

    # Setup
    mock_response = asyncio.Future()
    mock_response.set_result(
        {
            "client_request_id": "dummy",
            "request_id": "dummy",
            "version": "v1",
            "date": "dummy",
            "sku_name": "dummy",
            "account_kind": "StorageV2",
            "is_hns_enabled": False,
        }
    )
    with patch.object(
        BlobServiceClient, "get_account_information", return_value=mock_response
    ):
        async with create_abs_source() as source:
            # Execute
            await source.ping()


@pytest.mark.asyncio
async def test_ping_for_failed_connection():
    """Test ping method of AzureBlobStorageDataSource class with negative case"""

    # Setup
    async with create_abs_source() as source:
        with patch.object(
            BlobServiceClient,
            "get_account_information",
            side_effect=Exception("Something went wrong"),
        ):
            # Execute
            with pytest.raises(Exception):
                await source.ping()


@pytest.mark.asyncio
async def test_prepare_blob_doc():
    """Test prepare_blob_doc method of AzureBlobStorageDataSource Class"""

    # Setup
    async with create_abs_source() as source:
        document = {
            "container": "container1",
            "name": "blob1",
            "content_settings": {"content_type": "plain/text"},
            "last_modified": datetime(2022, 4, 21, 12, 12, 30),
            "creation_time": datetime(2022, 4, 21, 12, 12, 30),
            "metadata": {"key1": "value1", "key2": "value2"},
            "lease": {"status": "Locked", "state": "Leased", "duration": "Infinite"},
            "blob_tier": "private",
            "size": 1000,
        }
        expected_output = {
            "_id": "container1/blob1",
            "_timestamp": "2022-04-21T12:12:30",
            "created at": "2022-04-21T12:12:30",
            "content type": "plain/text",
            "container metadata": '{"key1": "value1", "key2": "value2"}',
            "metadata": '{"key1": "value1", "key2": "value2"}',
            "leasedata": '{"status": "Locked", "state": "Leased", "duration": "Infinite"}',
            "title": "blob1",
            "tier": "private",
            "size": 1000,
            "container": "container1",
        }

        # Execute
        actual_output = source.prepare_blob_doc(
            document, {"key1": "value1", "key2": "value2"}
        )

        # Assert
        assert actual_output == expected_output


@pytest.mark.asyncio
async def test_prepare_blob_doc_with_azure_models():
    """Test prepare_blob_doc with the models returned by the Azure SDK"""

    blob = BlobProperties(
        name="blob1",
        container="container1",
        **{
            "Last-Modified": datetime(2022, 4, 21, 12, 12, 30),
            "x-ms-creation-time": datetime(2022, 4, 21, 12, 12, 30),
            "Content-Type": "plain/text",
            "x-ms-lease-status": "unlocked",
            "x-ms-lease-state": "available",
            "Content-Length": 1000,
        },
    )
    blob.metadata = {}

    async with create_abs_source() as source:
        document = source.prepare_blob_doc(blob, {"owner": "team-a"})

    assert document["container metadata"] == '{"owner": "team-a"}'
    assert document["metadata"] is None
    assert json.loads(document["leasedata"]) == {
        "status": "unlocked",
        "state": "available",
        "duration": None,
    }


@pytest.mark.asyncio
async def test_get_container():
    """Test get_container method of AzureBlobStorageDataSource Class"""

    # Setup
    async with create_abs_source() as source:
        source.connection_string = source._configure_connection_string()
        mock_repsonse = AsyncIterator(
            [
                {
                    "name": "container1",
                    "last_modified": datetime(2022, 4, 21, 12, 12, 30),
                    "metadata": {"key1": "value1"},
                    "lease": {
                        "status": "Locked",
                        "state": "Leased",
                        "duration": "Infinite",
                    },
                    "public_access": "private",
                }
            ]
        )
        with patch.object(
            BlobServiceClient, "list_containers", return_value=mock_repsonse
        ):
            expected_output = [
                {"name": "container1", "metadata": {"key1": "value1"}},
                None,
            ]

            # Execute
            async for actual_document in source.get_container(
                container_list=["container1"]
            ):
                # Assert
                assert actual_document in expected_output


@pytest.mark.asyncio
async def test_get_blob():
    """Test get_blob method of AzureBlobStorageDataSource Class"""

    # Setup
    async with create_abs_source() as source:
        source.connection_string = source._configure_connection_string()
        mock_response = AsyncIterator(
            [
                {
                    "container": "container1",
                    "name": "blob1",
                    "content_settings": {"content_type": "plain/text"},
                    "last_modified": datetime(2022, 4, 21, 12, 12, 30),
                    "creation_time": datetime(2022, 4, 21, 12, 12, 30),
                    "metadata": {"key1": "value1", "key2": "value2"},
                    "lease": {
                        "status": "Locked",
                        "state": "Leased",
                        "duration": "Infinite",
                    },
                    "blob_tier": "private",
                    "size": 1000,
                }
            ]
        )
        with patch.object(ContainerClient, "list_blobs", return_value=mock_response):
            expected_output = {
                "_id": "container1/blob1",
                "_timestamp": "2022-04-21T12:12:30",
                "created at": "2022-04-21T12:12:30",
                "content type": "plain/text",
                "container metadata": '{"key1": "value1"}',
                "metadata": '{"key1": "value1", "key2": "value2"}',
                "leasedata": '{"status": "Locked", "state": "Leased", "duration": "Infinite"}',
                "title": "blob1",
                "tier": "private",
                "size": 1000,
                "container": "container1",
            }

            # Execute
            async for actual_document in source.get_blob(
                {"name": "container1", "metadata": {"key1": "value1"}}
            ):
                # Assert
                assert actual_document == expected_output


def _http_error(status_code):
    return HttpResponseError(
        message=f"HTTP {status_code}",
        response=Mock(status_code=status_code, reason=f"HTTP {status_code}"),
    )


def _listing_error(status_code):
    """An error raised by the Azure SDK once its retries are used up: an HTTP
    status, or None for a request that got no response at all."""
    if status_code is None:
        return ServiceRequestError("Connection reset by peer")
    return _http_error(status_code)


async def _list_then_fail(items, error):
    for item in items:
        yield item
    raise error


def _blob(container_name, blob_name):
    return {
        "container": container_name,
        "name": blob_name,
        "content_settings": {"content_type": "plain/text"},
        "last_modified": datetime(2022, 4, 21, 12, 12, 30),
        "creation_time": datetime(2022, 4, 21, 12, 12, 30),
        "metadata": {},
        "lease": {},
        "blob_tier": "Hot",
        "size": 1000,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [403, 404])
async def test_get_blob_skips_container_that_cannot_be_read(status_code):
    async with create_abs_source() as source:
        source.connection_string = source._configure_connection_string()
        with patch.object(
            ContainerClient,
            "list_blobs",
            return_value=_list_then_fail([], _http_error(status_code)),
        ):
            documents = [
                document
                async for document in source.get_blob(
                    {"name": "container1", "metadata": {}}
                )
            ]

    assert documents == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [429, 500, 503, None])
async def test_get_blob_raises_when_listing_fails(status_code):
    """A failed page must fail the sync: if the container were skipped, the sync
    would end with part of its blobs and a full sync would delete the others."""
    error = _listing_error(status_code)

    async with create_abs_source() as source:
        source.connection_string = source._configure_connection_string()
        with patch.object(
            ContainerClient,
            "list_blobs",
            return_value=_list_then_fail([_blob("container1", "blob1")], error),
        ):
            document_ids = []
            with pytest.raises(type(error)):
                async for document in source.get_blob(
                    {"name": "container1", "metadata": {}}
                ):
                    document_ids.append(document["_id"])

    assert document_ids == ["container1/blob1"]


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [403, 429, 500, 503, None])
async def test_get_container_raises_when_listing_fails(status_code):
    """Without the full container list a full sync would delete the documents
    of every container it did not list, so the sync must fail instead."""
    error = _listing_error(status_code)
    container = {"name": "container1", "metadata": {}}

    async with create_abs_source() as source:
        source.connection_string = source._configure_connection_string()
        with patch.object(
            BlobServiceClient,
            "list_containers",
            return_value=_list_then_fail([container], error),
        ):
            containers = []
            with pytest.raises(type(error)):
                async for container_data in source.get_container(container_list=["*"]):
                    containers.append(container_data)

    assert containers == [container]


@pytest.mark.asyncio
async def test_get_docs_skips_container_that_cannot_be_read():
    async with create_abs_source() as source:
        source.containers = ["*"]
        source.get_container = Mock(
            return_value=AsyncIterator(
                [
                    {"name": "private", "metadata": {}},
                    {"name": "container2", "metadata": {}},
                ]
            )
        )
        listings = {
            "private": _list_then_fail([], _http_error(403)),
            "container2": AsyncIterator([_blob("container2", "blob1")]),
        }
        source._get_container_client = Mock(
            side_effect=lambda container_name: Mock(
                list_blobs=Mock(return_value=listings[container_name])
            )
        )

        document_ids = [document["_id"] async for document, _ in source.get_docs()]

    assert document_ids == ["container2/blob1"]


@pytest.mark.asyncio
async def test_get_doc():
    """Test get_doc method of AzureBlobStorageDataSource Class"""

    # Setup
    async with create_abs_source() as source:
        source.containers = ["*"]
        source.get_container = Mock(
            return_value=AsyncIterator(
                [
                    {
                        "type": "container",
                        "_id": "container1",
                        "timestamp": "2022-04-21T12:12:30",
                        "metadata": "key1=value1",
                        "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
                        "title": "container1",
                        "access": "private",
                    }
                ]
            )
        )
        source.get_blob = Mock(
            return_value=AsyncIterator(
                [
                    {
                        "type": "blob",
                        "_id": "container1/blob1",
                        "timestamp": "2022-04-21T12:12:30",
                        "created at": "2022-04-21T12:12:30",
                        "content type": "plain/text",
                        "container metadata": "{'key1': 'value1'}",
                        "metadata": "{'key1': 'value1', 'key2': 'value2'}",
                        "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
                        "title": "blob1",
                        "tier": "private",
                        "size": 1000,
                        "container": "container1",
                    }
                ]
            )
        )
        expected_response = [
            {
                "type": "blob",
                "_id": "container1/blob1",
                "timestamp": "2022-04-21T12:12:30",
                "created at": "2022-04-21T12:12:30",
                "content type": "plain/text",
                "container metadata": "{'key1': 'value1'}",
                "metadata": "{'key1': 'value1', 'key2': 'value2'}",
                "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
                "title": "blob1",
                "tier": "private",
                "size": 1000,
                "container": "container1",
            }
        ]
        actual_response = []

        # Execute
        async for document, _ in source.get_docs():
            actual_response.append(document)

        # Assert
        assert actual_response == expected_response


async def create_fake_coroutine(item):
    """create a method for returning fake coroutine value for
    Args:
        item: Value for converting into coroutine
    """
    return item


@pytest.mark.asyncio
async def test_get_doc_for_specific_container():
    """Test get_doc for specific container method of AzureBlobStorageDataSource Class"""

    # Setup
    async with create_abs_source() as source:
        source.containers = ["container1"]
        source.get_blob = Mock(
            return_value=AsyncIterator(
                [
                    {
                        "type": "blob",
                        "_id": "container1/blob1",
                        "timestamp": "2022-04-21T12:12:30",
                        "created at": "2022-04-21T12:12:30",
                        "content type": "plain/text",
                        "container metadata": "{'key1': 'value1'}",
                        "metadata": "{'key1': 'value1', 'key2': 'value2'}",
                        "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
                        "title": "blob1",
                        "tier": "private",
                        "size": 1000,
                        "container": "container1",
                    }
                ]
            )
        )

        source.get_container = Mock(
            return_value=AsyncIterator(
                [
                    {
                        "type": "container",
                        "_id": "container1",
                        "timestamp": "2022-04-21T12:12:30",
                        "metadata": "key1=value1",
                        "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
                        "title": "container1",
                        "access": "private",
                    }
                ]
            )
        )
        expected_response = [
            {
                "type": "blob",
                "_id": "container1/blob1",
                "timestamp": "2022-04-21T12:12:30",
                "created at": "2022-04-21T12:12:30",
                "content type": "plain/text",
                "container metadata": "{'key1': 'value1'}",
                "metadata": "{'key1': 'value1', 'key2': 'value2'}",
                "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
                "title": "blob1",
                "tier": "private",
                "size": 1000,
                "container": "container1",
            }
        ]
        actual_response = []

        # Execute
        async for document, _ in source.get_docs():
            actual_response.append(document)

        # Assert
        assert actual_response == expected_response


@pytest.mark.asyncio
async def test_get_content():
    """Test get_content method of AzureBlobStorageDataSource Class"""

    # Setup
    async with create_abs_source() as source:
        source.connection_string = source._configure_connection_string()

        class DownloadBlobMock:
            """This class is used Mock object of download_blob"""

            def __init__(self, size=100000):
                self.size = size

            async def read(self):
                """This Method is used to read content"""
                return b"Mock...."

        mock_response = {
            "type": "blob",
            "id": "container1/blob1",
            "_timestamp": "2022-04-21T12:12:30",
            "created at": "2022-04-21T12:12:30",
            "content type": "plain/text",
            "container metadata": "{'key1': 'value1'}",
            "metadata": "{'key1': 'value1', 'key2': 'value2'}",
            "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
            "title": "blob1.txt",
            "tier": "private",
            "size": 1000,
            "container": "container1",
        }
        with patch.object(
            ContainerClient, "download_blob", return_value=DownloadBlobMock()
        ):
            expected_output = {
                "_id": "container1/blob1",
                "_timestamp": "2022-04-21T12:12:30",
                "_attachment": "TW9jay4uLi4=",
            }
            actual_response = await source.get_content(mock_response, doit=True)

            assert actual_response == expected_output
            assert "body" not in actual_response


@pytest.mark.asyncio
async def test_get_content_with_upper_extension():
    """Test get_content method of AzureBlobStorageDataSource Class"""

    # Setup
    async with create_abs_source() as source:
        source.connection_string = source._configure_connection_string()

        class DownloadBlobMock:
            """This class is used Mock object of download_blob"""

            def __init__(self, size=100000):
                self.size = size

            async def read(self):
                """This Method is used to read content"""
                return b"Mock...."

        mock_response = {
            "type": "blob",
            "id": "container1/blob1",
            "_timestamp": "2022-04-21T12:12:30",
            "created at": "2022-04-21T12:12:30",
            "content type": "plain/text",
            "container metadata": "{'key1': 'value1'}",
            "metadata": "{'key1': 'value1', 'key2': 'value2'}",
            "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
            "title": "blob1.TXT",
            "tier": "private",
            "size": 1000,
            "container": "container1",
        }
        with patch.object(
            ContainerClient, "download_blob", return_value=DownloadBlobMock()
        ):
            expected_output = {
                "_id": "container1/blob1",
                "_timestamp": "2022-04-21T12:12:30",
                "_attachment": "TW9jay4uLi4=",
            }

            # Execute
            actual_response = await source.get_content(mock_response, doit=True)

            # Assert
            assert actual_response == expected_output


@pytest.mark.asyncio
async def test_get_content_when_doit_false():
    """Test get_content method when doit is false."""

    # Setup
    async with create_abs_source() as source:
        mock_response = {
            "type": "blob",
            "id": "container1/blob1",
            "timestamp": "2022-04-21T12:12:30",
            "created at": "2022-04-21T12:12:30",
            "content type": "plain/text",
            "container metadata": "{'key1': 'value1'}",
            "metadata": "{'key1': 'value1', 'key2': 'value2'}",
            "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
            "title": "blob1.txt",
            "tier": "private",
            "size": 1000,
            "container": "container1",
        }

        # Execute
        actual_response = await source.get_content(mock_response)

        # Assert
        assert actual_response is None


@pytest.mark.asyncio
async def test_get_content_when_file_size_0b():
    """Test get_content method when the file size is 0b"""

    # Setup
    async with create_abs_source() as source:
        mock_response = {
            "type": "blob",
            "id": "container1/blob1",
            "timestamp": "2022-04-21T12:12:30",
            "created at": "2022-04-21T12:12:30",
            "content type": "plain/text",
            "container metadata": "{'key1': 'value1'}",
            "metadata": "{'key1': 'value1', 'key2': 'value2'}",
            "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
            "title": "blob1.pdf",
            "tier": "private",
            "size": 0,
            "container": "container1",
        }

        # Execute
        actual_response = await source.get_content(mock_response, doit=True)

        # Assert
        assert actual_response is None


@pytest.mark.asyncio
async def test_get_content_when_size_limit_exceeded():
    """Test get_content method when the file size is 10MB"""

    # Setup
    async with create_abs_source() as source:
        mock_response = {
            "type": "blob",
            "id": "container1/blob1",
            "timestamp": "2022-04-21T12:12:30",
            "created at": "2022-04-21T12:12:30",
            "content type": "plain/text",
            "container metadata": "{'key1': 'value1'}",
            "metadata": "{'key1': 'value1', 'key2': 'value2'}",
            "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
            "title": "blob1.txt",
            "tier": "private",
            "size": 10000000000000,
            "container": "container1",
        }

        # Execute
        actual_response = await source.get_content(mock_response, doit=True)

        # Assert
        assert actual_response is None


@pytest.mark.asyncio
async def test_get_content_when_type_not_supported():
    """Test get_content method when the file type is not supported"""

    # Setup
    async with create_abs_source() as source:
        mock_response = {
            "type": "blob",
            "id": "container1/blob1",
            "timestamp": "2022-04-21T12:12:30",
            "created at": "2022-04-21T12:12:30",
            "content type": "plain/text",
            "container metadata": "{'key1': 'value1'}",
            "metadata": "{'key1': 'value1', 'key2': 'value2'}",
            "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
            "title": "blob1.xyz",
            "tier": "private",
            "size": 10,
            "container": "container1",
        }

        # Execute
        actual_response = await source.get_content(mock_response, doit=True)

        # Assert
        assert actual_response is None


@pytest.mark.asyncio
async def test_validate_config_no_account_name():
    """Test configure connection string method of AzureBlobStorageDataSource class"""

    # Setup
    async with create_abs_source() as source:
        source.configuration.get_field("account_name").value = ""

        with pytest.raises(ConfigurableFieldValueError):
            # Execute
            await source.validate_config()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "account_key",
    [
        VALID_ACCOUNT_KEY[:-1],  # last character lost while copying
        VALID_ACCOUNT_KEY[:-2],
        "bar",
    ],
)
async def test_validate_config_invalid_account_key(account_key):
    async with create_source(
        AzureBlobStorageDataSource,
        account_name="foo",
        account_key=account_key,
        blob_endpoint="https://foo.endpoint.com",
        containers="container1",
    ) as source:
        with pytest.raises(ConfigurableFieldValueError, match="account key"):
            await source.validate_config()


@pytest.mark.asyncio
async def test_validate_config_valid_account_key():
    async with create_source(
        AzureBlobStorageDataSource,
        account_name="foo",
        account_key=VALID_ACCOUNT_KEY,
        blob_endpoint="https://foo.endpoint.com",
        containers="container1",
    ) as source:
        await source.validate_config()


@pytest.mark.asyncio
async def test_tweak_bulk_options():
    """Test tweak_bulk_options method of BaseDataSource class"""

    # Setup
    async with create_abs_source() as source:
        options = {}
        options["concurrent_downloads"] = 10

        # Execute
        source.tweak_bulk_options(options)


@pytest.mark.asyncio
async def test_validate_config_invalid_concurrent_downloads():
    """Test tweak_bulk_options method of BaseDataSource class with invalid concurrent downloads"""

    # Setup
    async with create_source(
        AzureBlobStorageDataSource, concurrent_downloads=1000
    ) as source:
        with pytest.raises(ConfigurableFieldValueError):
            # Execute
            await source.validate_config()


@pytest.mark.asyncio
async def test_get_content_when_blob_tier_archive():
    """Test get_content method when the blob tier is archive"""

    # Setup
    async with create_abs_source() as source:
        mock_response = {
            "type": "blob",
            "id": "container1/blob1",
            "timestamp": "2022-04-21T12:12:30",
            "created at": "2022-04-21T12:12:30",
            "content type": "plain/text",
            "container metadata": "{'key1': 'value1'}",
            "metadata": "{'key1': 'value1', 'key2': 'value2'}",
            "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
            "title": "blob1.pdf",
            "tier": "Archive",
            "size": 10,
            "container": "container1",
        }

        # Execute
        actual_response = await source.get_content(mock_response, doit=True)

        # Assert
        assert actual_response is None


@pytest.mark.asyncio
@patch(
    "connectors_sdk.content_extraction.ContentExtraction._check_configured",
    lambda *_: True,
)
async def test_get_content_with_text_extraction_enabled_adds_body():
    mock_response = {
        "type": "blob",
        "id": "container1/blob1",
        "_timestamp": "2022-04-21T12:12:30",
        "created at": "2022-04-21T12:12:30",
        "content type": "plain/text",
        "container metadata": "{'key1': 'value1'}",
        "metadata": "{'key1': 'value1', 'key2': 'value2'}",
        "leasedata": "{'status': 'Locked', 'state': 'Leased', 'duration': 'Infinite'}",
        "title": "blob1.txt",
        "tier": "private",
        "size": 1000,
        "container": "container1",
    }
    mock_download = b"Mock...."

    with (
        patch(
            "connectors_sdk.content_extraction.ContentExtraction.extract_text",
            return_value=str(mock_download),
        ) as extraction_service_mock,
        patch(
            "connectors_sdk.content_extraction.ContentExtraction.get_extraction_config",
            return_value={"host": "http://localhost:8090"},
        ),
    ):
        async with create_abs_source(use_text_extraction_service=True) as source:
            source.connection_string = source._configure_connection_string()

            class DownloadBlobMock:
                """This class is used Mock object of download_blob"""

                def __init__(self, size=100000):
                    self.size = size

                async def read(self):
                    """This Method is used to read content"""
                    return mock_download

            with patch.object(
                ContainerClient, "download_blob", return_value=DownloadBlobMock()
            ):
                expected_output = {
                    "_id": "container1/blob1",
                    "_timestamp": "2022-04-21T12:12:30",
                    "body": str(mock_download),
                }
                actual_response = await source.get_content(mock_response, doit=True)

                extraction_service_mock.assert_called_once()
                assert actual_response == expected_output
                assert "_attachment" not in actual_response


@pytest.mark.asyncio
async def test_get_container_client_when_client_already_exists():
    async with create_abs_source() as source:
        container_client = ContainerClient.from_connection_string(
            conn_str="AccountName=foo;AccountKey=bar;BlobEndpoint=https://foo.endpoint.com",
            container_name="xyz",
        )
        source.container_clients["xyz"] = container_client
        assert source._get_container_client("xyz") == container_client


@pytest.mark.asyncio
async def test_get_container_client_when_client_does_not_exist():
    async with create_abs_source() as source:
        source.connection_string = (
            "AccountName=foo;AccountKey=bar;BlobEndpoint=https://foo.endpoint.com"
        )
        container_client = source._get_container_client("container1")
        assert isinstance(container_client, ContainerClient)


@pytest.mark.asyncio
async def test_close_with_connector_clients():
    async with create_abs_source() as source:

        class ContainerClientMock:
            """Mock class for ContainerClient"""

            async def close(self):
                """Closes the client connection."""
                return "Client closed"

        source.container_clients = {
            "container1": ContainerClientMock(),
            "container2": ContainerClientMock(),
        }

    assert source.container_clients == {}
