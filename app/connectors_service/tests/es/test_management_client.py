#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import gzip
from datetime import datetime
from unittest import mock
from unittest.mock import ANY, AsyncMock, Mock

import pytest
import pytest_asyncio
from aioresponses import CallbackResult
from elasticsearch import (
    ApiError,
    BadRequestError,
)
from elasticsearch import (
    NotFoundError as ElasticNotFoundError,
)

from connectors.es.management_client import ESManagementClient
from tests.commons import AsyncIterator


class TestESManagementClient:
    @pytest_asyncio.fixture
    def es_management_client(self):
        config = {
            "username": "elastic",
            "password": "changeme",
            "host": "http://nowhere.com:9200",
        }
        es_management_client = ESManagementClient(config)

        es_management_client.client = AsyncMock()

        yield es_management_client

    @pytest.mark.asyncio
    async def test_ensure_exists_when_no_indices_passed(self, es_management_client):
        await es_management_client.ensure_exists()

        es_management_client.client.indices.exists.assert_not_called()

    @pytest.mark.asyncio
    async def test_ensure_exists_when_indices_passed(self, es_management_client):
        index_name = "search-mongo"
        es_management_client.client.indices.exists.return_value = False

        await es_management_client.ensure_exists([index_name])

        es_management_client.client.indices.exists.assert_called_with(index=index_name)
        es_management_client.client.indices.create.assert_called_with(index=index_name)

    @pytest.mark.asyncio
    async def test_create_content_index(self, es_management_client):
        index_name = "search-mongo"
        lang_code = "en"
        await es_management_client.create_content_index(index_name, lang_code)

        es_management_client.client.indices.create.assert_called_with(
            index=index_name,
            mappings={"properties": {"id": {"type": "keyword"}}},
        )

    @pytest.mark.asyncio
    async def test_ensure_content_index_id_mapping_when_id_missing(
        self, es_management_client
    ):
        index_name = "search-mongo"
        es_management_client.client.indices.get_mapping = AsyncMock(
            return_value={index_name: {"mappings": {"properties": {}}}}
        )

        await es_management_client.ensure_content_index_id_mapping(index_name)

        es_management_client.client.indices.put_mapping.assert_awaited_with(
            index=index_name,
            properties={"id": {"type": "keyword"}},
        )

    @pytest.mark.asyncio
    async def test_ensure_content_index_id_mapping_when_id_present(
        self, es_management_client
    ):
        index_name = "search-mongo"
        es_management_client.client.indices.get_mapping = AsyncMock(
            return_value={
                index_name: {
                    "mappings": {"properties": {"id": {"type": "keyword"}}},
                }
            }
        )

        await es_management_client.ensure_content_index_id_mapping(index_name)

        es_management_client.client.indices.put_mapping.assert_not_called()

    @pytest.mark.asyncio
    async def test_ensure_content_index_id_mapping_for_multiple_indices(
        self, es_management_client
    ):
        es_management_client.client.indices.get_mapping = AsyncMock(
            return_value={
                "index-a": {"mappings": {"properties": {"id": {"type": "keyword"}}}},
                "index-b": {"mappings": {"properties": {}}},
            }
        )

        await es_management_client.ensure_content_index_id_mapping("search-alias")

        es_management_client.client.indices.put_mapping.assert_awaited_once_with(
            index="index-b",
            properties={"id": {"type": "keyword"}},
        )

    @pytest.mark.asyncio
    async def test_ensure_content_index_id_mapping_when_id_dynamically_mapped(
        self, es_management_client
    ):
        index_name = "search-mongo"
        es_management_client.client.indices.get_mapping = AsyncMock(
            return_value={
                index_name: {"mappings": {"properties": {"id": {"type": "long"}}}},
            }
        )

        await es_management_client.ensure_content_index_id_mapping(index_name)

        es_management_client.client.indices.put_mapping.assert_not_called()

    @pytest.mark.asyncio
    async def test_ensure_ingest_pipeline_exists_when_pipeline_do_not_exist(
        self, es_management_client
    ):
        pipeline_id = 1
        version = 2
        description = "that's a pipeline"
        processors = ["something"]

        error_meta = Mock()
        error_meta.status = 404
        error = ElasticNotFoundError("1", error_meta, "3")

        es_management_client.client.ingest.get_pipeline.side_effect = error

        await es_management_client.ensure_ingest_pipeline_exists(
            pipeline_id, version, description, processors
        )

        es_management_client.client.ingest.put_pipeline.assert_awaited_with(
            id=pipeline_id,
            version=version,
            description=description,
            processors=processors,
        )

    @pytest.mark.asyncio
    async def test_ensure_ingest_pipeline_exists_when_pipeline_exists(
        self, es_management_client
    ):
        pipeline_id = 1
        version = 2
        description = "that's a pipeline"
        processors = ["something"]

        es_management_client.client.ingest.get_pipeline = AsyncMock()

        await es_management_client.ensure_ingest_pipeline_exists(
            pipeline_id, version, description, processors
        )

        es_management_client.client.ingest.put_pipeline.assert_not_called()

    @pytest.mark.asyncio
    async def test_delete_indices(self, es_management_client):
        indices = ["search-mongo"]
        es_management_client.client.indices.delete = AsyncMock()

        await es_management_client.delete_indices(indices=indices)
        es_management_client.client.indices.delete.assert_awaited_with(
            index=indices, ignore_unavailable=True
        )

    @pytest.mark.asyncio
    async def test_index_exists(self, es_management_client):
        index_name = "search-mongo"
        es_management_client.client.indices.exists = AsyncMock()

        await es_management_client.index_exists(index_name=index_name)
        es_management_client.client.indices.exists.assert_awaited_with(index=index_name)

    @pytest.mark.asyncio
    async def test_clean_index(self, es_management_client):
        index_name = "search-mongo"
        es_management_client.client.indices.exists = AsyncMock()

        await es_management_client.clean_index(index_name=index_name)
        es_management_client.client.delete_by_query.assert_awaited_with(
            index=index_name, body=ANY, ignore_unavailable=ANY
        )

    @pytest.mark.asyncio
    async def test_list_indices(self, es_management_client):
        await es_management_client.list_indices(index="search-*")

        es_management_client.client.indices.stats.assert_awaited_with(index="search-*")

    @pytest.mark.asyncio
    async def test_upsert(self, es_management_client):
        _id = "123"
        index_name = "search-mongo"
        document = {"something": "something"}

        await es_management_client.upsert(_id, index_name, document)

        assert await es_management_client.client.index(
            id=_id, index=index_name, doc=document
        )

    @pytest.mark.asyncio
    async def test_yield_existing_documents_metadata_when_index_does_not_exist(
        self, es_management_client, mock_responses
    ):
        es_management_client.index_exists = AsyncMock(return_value=False)

        records = [
            {"_id": "1", "_source": {"_timestamp": str(datetime.now())}},
            {"_id": "2", "_source": {"_timestamp": str(datetime.now())}},
        ]

        with mock.patch(
            "connectors.es.management_client.async_scan",
            return_value=AsyncIterator(records),
        ):
            ids = []
            async for (
                doc_id,
                _,
            ) in es_management_client.yield_existing_documents_metadata("something"):
                ids.append(doc_id)

            assert ids == []

    @pytest.mark.asyncio
    async def test_yield_existing_documents_metadata_when_index_exists(
        self, es_management_client, mock_responses
    ):
        es_management_client.index_exists = AsyncMock(return_value=True)

        records = [
            {"_id": "1", "_source": {"_timestamp": str(datetime.now())}},
            {"_id": "2", "_source": {"_timestamp": str(datetime.now())}},
        ]

        with mock.patch(
            "connectors.es.management_client.async_scan",
            return_value=AsyncIterator(records),
        ):
            ids = []
            async for (
                doc_id,
                _,
            ) in es_management_client.yield_existing_documents_metadata("something"):
                ids.append(doc_id)

            assert ids == ["1", "2"]

    @pytest.mark.asyncio
    async def test_yield_existing_documents_metadata_when_source_id_differs_from_id(
        self, es_management_client, mock_responses
    ):
        es_management_client.index_exists = AsyncMock(return_value=True)

        records = [
            {"_id": "1", "_source": {"id": "a", "_timestamp": str(datetime.now())}},
            {"_id": "2", "_source": {"id": "b", "_timestamp": str(datetime.now())}},
        ]

        with mock.patch(
            "connectors.es.management_client.async_scan",
            return_value=AsyncIterator(records),
        ):
            ids = []
            async for (
                doc_id,
                _,
            ) in es_management_client.yield_existing_documents_metadata("something"):
                ids.append(doc_id)

            assert ids == ["1", "2"]

    @pytest.mark.asyncio
    async def test_extract_index_or_alias_with_index(self, es_management_client):
        response = {
            "shapo-online": {
                "aliases": {"search-shapo-online": {}},
                "mappings": {},
                "settings": {},
            }
        }

        es_management_client.client.indices.get = AsyncMock(return_value=response)

        index = await es_management_client.get_index_or_alias("shapo-online")

        assert index == response["shapo-online"]

    @pytest.mark.asyncio
    async def test_extract_index_or_alias_with_alias(self, es_management_client):
        response = {
            "shapo-online": {
                "aliases": {"search-shapo-online": {}},
                "mappings": {},
                "settings": {},
            }
        }

        es_management_client.client.indices.get = AsyncMock(return_value=response)

        index = await es_management_client.get_index_or_alias("search-shapo-online")

        assert index == response["shapo-online"]

    @pytest.mark.asyncio
    async def test_extract_index_or_alias_when_none_present(self, es_management_client):
        response = {
            "shapo-online": {
                "aliases": {"search-shapo-online": {}},
                "mappings": {},
                "settings": {},
            }
        }

        es_management_client.client.indices.get = AsyncMock(return_value=response)

        index = await es_management_client.get_index_or_alias("nonexistent")

        assert index is None

    @pytest.mark.asyncio
    async def test_bulk_insert_falls_back_to_uncompressed_on_code_31(
        self, mock_responses, patch_logger
    ):
        config = {
            "username": "elastic",
            "password": "changeme",
            "host": "http://nowhere.com:9200",
        }
        client = ESManagementClient(config)
        seen_requests = []

        def bulk_callback(url, **kwargs):
            headers = {k.lower(): v for k, v in kwargs.get("headers", {}).items()}
            data = kwargs.get("data")
            seen_requests.append((headers.get("content-encoding"), data))
            if headers.get("content-encoding") == "gzip":
                return CallbackResult(
                    status=400,
                    headers={
                        "X-Elastic-Product": "Elasticsearch",
                        "Content-Type": "application/json",
                    },
                    payload={
                        "error": {
                            "root_cause": [
                                {
                                    "type": "json_parse_exception",
                                    "reason": "Illegal character ((CTRL-CHAR, code 31)): only regular white space (\\r, \\n, \\t) is allowed between tokens",
                                }
                            ],
                            "type": "json_parse_exception",
                            "reason": "Illegal character ((CTRL-CHAR, code 31)): only regular white space (\\r, \\n, \\t) is allowed between tokens",
                        },
                        "status": 400,
                    },
                )
            return CallbackResult(
                status=200,
                headers={
                    "X-Elastic-Product": "Elasticsearch",
                    "Content-Type": "application/json",
                },
                payload={"errors": False, "items": [{"index": {"_id": "1"}}]},
            )

        mock_responses.put(
            "http://nowhere.com:9200/_bulk?pipeline=ent-search-generic-ingestion",
            callback=bulk_callback,
            repeat=True,
        )

        ops = [{"index": {"_index": "search-test", "_id": "1"}}, {"title": "hello"}]
        res1 = await client.bulk_insert(ops, "ent-search-generic-ingestion")
        res2 = await client.bulk_insert(ops, "ent-search-generic-ingestion")

        assert res1["errors"] is False
        assert res2["errors"] is False
        assert client._http_compress is False
        assert len(seen_requests) == 3

        assert seen_requests[0][0] == "gzip"
        assert seen_requests[0][1][:2] == b"\x1f\x8b"
        decompressed = gzip.decompress(seen_requests[0][1])
        assert b'"hello"' in decompressed

        assert seen_requests[1][0] is None
        assert seen_requests[1][1] == decompressed

        assert seen_requests[2][0] is None
        assert seen_requests[2][1] == decompressed

        warning_logs = [
            msg
            for msg in patch_logger.logs
            if "falling back to uncompressed HTTP requests" in msg
        ]
        assert len(warning_logs) == 1

        retired_client = client._retired_clients[0]
        retired_client.close = AsyncMock(wraps=retired_client.close)
        active_client = client.client
        active_client.close = AsyncMock(wraps=active_client.close)
        await client.close()
        retired_client.close.assert_awaited_once()
        active_client.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_bulk_insert_falls_back_on_415_proxy_rejection(self, mock_responses):
        config = {
            "username": "elastic",
            "password": "changeme",
            "host": "http://nowhere.com:9200",
        }
        client = ESManagementClient(config)
        encodings = []

        def bulk_callback(url, **kwargs):
            headers = {k.lower(): v for k, v in kwargs.get("headers", {}).items()}
            encoding = headers.get("content-encoding")
            encodings.append(encoding)
            if encoding == "gzip":
                return CallbackResult(
                    status=415,
                    headers={
                        "X-Elastic-Product": "Elasticsearch",
                        "Content-Type": "text/plain",
                    },
                    body="Unsupported Media Type",
                )
            return CallbackResult(
                status=200,
                headers={
                    "X-Elastic-Product": "Elasticsearch",
                    "Content-Type": "application/json",
                },
                payload={"errors": False, "items": []},
            )

        mock_responses.put(
            "http://nowhere.com:9200/_bulk?pipeline=my-pipeline",
            callback=bulk_callback,
            repeat=True,
        )

        res = await client.bulk_insert(
            [{"index": {"_index": "idx", "_id": "1"}}, {"a": 1}], "my-pipeline"
        )
        assert res["errors"] is False
        assert encodings == ["gzip", None]
        await client.close()

    @pytest.mark.asyncio
    async def test_bulk_insert_does_not_fallback_on_non_compression_400(self):
        config = {
            "username": "elastic",
            "password": "changeme",
            "host": "http://nowhere.com:9200",
        }
        client = ESManagementClient(config)
        mock_client = AsyncMock()
        meta = Mock(status=400)
        mock_client.bulk = AsyncMock(
            side_effect=BadRequestError(
                "BadRequestError",
                meta,
                {
                    "error": {
                        "type": "illegal_argument_exception",
                        "reason": "The bulk request must be terminated by a newline",
                    },
                    "status": 400,
                },
            )
        )
        client.client = mock_client

        with pytest.raises(BadRequestError):
            await client.bulk_insert([], "my-pipeline")

        assert client._http_compress is True
        assert mock_client.bulk.await_count == 1

    @pytest.mark.asyncio
    async def test_yield_existing_documents_metadata_falls_back_on_compression_rejection(
        self,
    ):
        config = {
            "username": "elastic",
            "password": "changeme",
            "host": "http://nowhere.com:9200",
        }
        client = ESManagementClient(config)
        client.index_exists = AsyncMock(return_value=True)
        compressed_client = AsyncMock()
        uncompressed_client = AsyncMock()
        client.client = compressed_client

        seen_clients = []
        records = [
            {"_id": "1", "_source": {"_timestamp": "2026-01-01T00:00:00Z"}},
            {"_id": "2", "_source": {"_timestamp": "2026-01-02T00:00:00Z"}},
        ]

        async def fake_async_scan(*, client, **kwargs):
            seen_clients.append(client)
            if client is compressed_client:
                msg = "Unsupported Media Type"
                raise ApiError(msg, Mock(status=415), "")
            for rec in records:
                yield rec

        with (
            mock.patch(
                "connectors.es.management_client.async_scan",
                side_effect=fake_async_scan,
            ),
            mock.patch(
                "connectors.es.client.AsyncElasticsearch",
                return_value=uncompressed_client,
            ),
        ):
            ids = [
                doc_id
                async for doc_id, _ in client.yield_existing_documents_metadata("idx")
            ]

        assert ids == ["1", "2"]
        assert seen_clients == [compressed_client, uncompressed_client]
        assert client._http_compress is False
        await client.close()
        compressed_client.close.assert_awaited_once()
        uncompressed_client.close.assert_awaited_once()
