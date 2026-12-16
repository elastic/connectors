#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from datetime import datetime
from unittest import mock
from unittest.mock import ANY, AsyncMock, Mock

import pytest
import pytest_asyncio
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
    async def test_ensure_field_mappings_adds_the_fields_that_are_not_mapped(
        self, es_management_client
    ):
        index_name = "search-postgresql"
        es_management_client.client.indices.get_mapping = AsyncMock(
            return_value={
                index_name: {"mappings": {"properties": {"total": {"type": "float"}}}}
            }
        )

        added = await es_management_client.ensure_field_mappings(
            index_name, {"total": {"type": "double"}, "paid_at": {"type": "date"}}
        )

        assert added == ["paid_at"]
        es_management_client.client.indices.put_mapping.assert_awaited_once_with(
            index=index_name, properties={"paid_at": {"type": "date"}}
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "settings, raised",
        [
            ({"defaults": {"index.gc_deletes": "60s"}, "settings": {}}, True),
            ({"defaults": {"index.gc_deletes": "60s"}}, True),
            ({"settings": {"index.gc_deletes": "5m"}}, True),
            ({"settings": {"index.gc_deletes": "500ms"}}, True),
            ({"settings": {"index.gc_deletes": "1800s"}}, False),
            ({"settings": {"index.gc_deletes": "1h"}}, False),
            ({"settings": {"index.gc_deletes": "2d"}}, False),
        ],
    )
    async def test_ensure_gc_deletes_only_raises_the_setting(
        self, es_management_client, settings, raised
    ):
        index_name = "search-postgresql"
        es_management_client.client.indices.get_settings = AsyncMock(
            return_value={index_name: settings}
        )
        es_management_client.client.indices.put_settings = AsyncMock()

        assert await es_management_client.ensure_gc_deletes(index_name, 1800) == (
            [index_name] if raised else []
        )

        if raised:
            es_management_client.client.indices.put_settings.assert_awaited_once_with(
                index=index_name, settings={"index.gc_deletes": "1800s"}
            )
        else:
            es_management_client.client.indices.put_settings.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_ensure_field_mappings_when_every_field_is_mapped(
        self, es_management_client
    ):
        index_name = "search-postgresql"
        es_management_client.client.indices.get_mapping = AsyncMock(
            return_value={
                index_name: {"mappings": {"properties": {"total": {"type": "float"}}}}
            }
        )

        assert not await es_management_client.ensure_field_mappings(
            index_name, {"total": {"type": "double"}}
        )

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
    async def test_ensure_checkpoint_fields_mapping(self, es_management_client):
        await es_management_client.ensure_checkpoint_fields_mapping("search-mongo")

        es_management_client.client.indices.put_mapping.assert_awaited_once_with(
            index="search-mongo",
            properties={
                "_sync_snapshot": {"type": "keyword"},
                "_sync_stream": {"type": "keyword"},
            },
        )

    @pytest.mark.asyncio
    async def test_refresh(self, es_management_client):
        await es_management_client.refresh("search-mongo")

        es_management_client.client.indices.refresh.assert_awaited_once_with(
            index="search-mongo"
        )

    @pytest.mark.asyncio
    async def test_count_documents(self, es_management_client):
        query = {"term": {"_sync_snapshot": "1"}}
        es_management_client.client.count = AsyncMock(return_value={"count": 3})

        assert await es_management_client.count_documents("search-mongo", query) == 3
        es_management_client.client.count.assert_awaited_once_with(
            index="search-mongo", query=query
        )

    @pytest.mark.asyncio
    async def test_yield_document_ids(self, es_management_client):
        query = {"term": {"_sync_stream": "table"}}

        with mock.patch(
            "connectors.es.management_client.async_scan",
            return_value=AsyncIterator([{"_id": "1"}, {"_id": "2"}]),
        ) as scan:
            ids = [
                doc_id
                async for doc_id in es_management_client.yield_document_ids(
                    "search-mongo", query
                )
            ]

        assert ids == ["1", "2"]
        scan.assert_called_once_with(
            client=es_management_client.client,
            index="search-mongo",
            query={"query": query},
            _source=False,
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
    @pytest.mark.parametrize(
        "response, uuids",
        [
            ({}, {}),
            (
                {
                    "backing-1": {"settings": {"index": {"uuid": "one"}}},
                    "backing-2": {"settings": {"index": {"uuid": "two"}}},
                },
                {"backing-1": "one", "backing-2": "two"},
            ),
            (
                {
                    "backing-1": {"settings": {"index": {"uuid": "one"}}},
                    "backing-2": {"settings": {"index": {}}},
                },
                None,
            ),
        ],
        ids=["no index", "alias of two indices", "missing uuid"],
    )
    async def test_get_index_uuids(self, es_management_client, response, uuids):
        es_management_client.client.indices.get = AsyncMock(return_value=response)

        assert await es_management_client.get_index_uuids("search-alias") == uuids
        es_management_client.client.indices.get.assert_awaited_with(
            index="search-alias", ignore_unavailable=True
        )
