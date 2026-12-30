#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

from connectors_sdk.logger import logger
from elasticsearch import ApiError
from elasticsearch import (
    NotFoundError as ElasticNotFoundError,
)
from elasticsearch.helpers import async_scan

from connectors.es import TIMESTAMP_FIELD
from connectors.es.client import ESClient, _is_compression_rejected
from connectors.es.content_index_mappings import (
    CONTENT_INDEX_DOCUMENT_ID_FIELD,
    CONTENT_INDEX_DOCUMENT_ID_MAPPING,
)


class ESManagementClient(ESClient):
    """
    Elasticsearch client with methods to manage connector-related indices.

    Additionally to regular methods of ESClient, this client provides methods to work with arbitrary indices,
    for example allowing to list indices, delete indices, wipe data from indices and such.

    ESClient should be used to provide rich clients that operate on "domains", such as:
        - specific connector
        - specific job

    This client, on the contrary, is used to manage a number of indices outside of connector protocol operations.
    """

    def __init__(self, config):
        logger.debug(f"ESManagementClient connecting to {config['host']}")
        # initialize ESIndex instance
        super().__init__(config)

    async def _scan_with_compression_fallback(self, **kwargs):
        used_compression = self._http_compress
        yielded = False
        try:
            async for doc in async_scan(client=self.client, **kwargs):
                yielded = True
                yield doc
        except ApiError as e:
            if not yielded and used_compression and _is_compression_rejected(e):
                await self._disable_http_compress(e)
                async for doc in async_scan(client=self.client, **kwargs):
                    yield doc
                return
            raise

    async def ensure_exists(self, indices=None):
        if indices is None:
            indices = []

        for index in indices:
            logger.debug(f"Checking index {index}")
            if not await self._execute_with_retry(
                lambda client, index=index: client.indices.exists(index=index),
                name="exists",
            ):
                await self._execute_with_retry(
                    lambda client, index=index: client.indices.create(index=index),
                    name="create",
                )
                logger.debug(f"Created index {index}")

    async def create_content_index(self, search_index_name, language_code):
        return await self._execute_with_retry(
            lambda client: client.indices.create(
                index=search_index_name,
                mappings={"properties": CONTENT_INDEX_DOCUMENT_ID_MAPPING},
            ),
            name="create",
        )

    async def ensure_content_index_id_mapping(self, index_name):
        """Add the framework-level document `id` mapping when it is not defined yet."""
        response = await self._execute_with_retry(
            lambda client: client.indices.get_mapping(index=index_name),
            name="get_mapping",
        )

        if not response:
            logger.warning(f"No mappings returned for index {index_name}")
            return

        for index, index_definition in response.items():
            properties = index_definition.get("mappings", {}).get("properties", {})
            if CONTENT_INDEX_DOCUMENT_ID_FIELD in properties:
                logger.debug(
                    f"Index {index} already defines mapping for "
                    f"`{CONTENT_INDEX_DOCUMENT_ID_FIELD}`, skipping"
                )
                continue

            logger.info(
                f"Adding missing `{CONTENT_INDEX_DOCUMENT_ID_FIELD}` mapping to "
                f"content index {index}"
            )
            await self._execute_with_retry(
                lambda client, index=index: client.indices.put_mapping(
                    index=index,
                    properties=CONTENT_INDEX_DOCUMENT_ID_MAPPING,
                ),
                name="put_mapping",
            )

    async def ensure_ingest_pipeline_exists(
        self, pipeline_id, version, description, processors
    ):
        try:
            await self._execute_with_retry(
                lambda client: client.ingest.get_pipeline(id=pipeline_id),
                name="get_pipeline",
            )
        except ElasticNotFoundError:
            await self._execute_with_retry(
                lambda client: client.ingest.put_pipeline(
                    id=pipeline_id,
                    version=version,
                    description=description,
                    processors=processors,
                ),
                name="put_pipeline",
            )

    async def delete_indices(self, indices):
        await self._execute_with_retry(
            lambda client: client.indices.delete(
                index=indices, ignore_unavailable=True
            ),
            name="delete",
        )

    async def clean_index(self, index_name):
        return await self._execute_with_retry(
            lambda client: client.delete_by_query(
                index=index_name,
                body={"query": {"match_all": {}}},
                ignore_unavailable=True,
            ),
            name="delete_by_query",
        )

    async def list_indices(self, index="*"):
        """
        List indices using Elasticsearch.stats API. Includes the number of documents in each index.
        """
        indices = {}
        response = await self._execute_with_retry(
            lambda client: client.indices.stats(index=index),
            name="stats",
        )

        for index in response["indices"].items():
            indices[index[0]] = {"docs_count": index[1]["primaries"]["docs"]["count"]}

        return indices

    async def list_indices_serverless(self, index="*"):
        """
        List indices in a serverless environment. This method is a workaround to the fact that
        the `indices.stats` API is not available in serverless environments.
        """

        indices = {}
        try:
            response = await self._execute_with_retry(
                lambda client: client.indices.get(index=index),
                name="get",
            )

            for index in response.items():
                indices[index[0]] = {}

        except ApiError as e:
            logger.error(f"Error listing indices: {e}")

        return indices

    async def index_exists(self, index_name):
        return await self._execute_with_retry(
            lambda client: client.indices.exists(index=index_name),
            name="exists",
        )

    async def get_index_or_alias(self, index_name, ignore_unavailable=False):
        """
        Get index definition (mappings and settings) by its name or its alias.
        """
        # Example structure of response:
        # {
        #     "my-data-index": {
        #         "aliases": {"search-my-data-index": {}},
        #         "mappings": { ... },
        #         "settings": { ... },
        #     }
        # }
        get_index_response = await self._execute_with_retry(
            lambda client: client.indices.get(
                index=index_name,
                ignore_unavailable=ignore_unavailable,
            ),
            name="get",
        )

        if index_name in get_index_response:
            logger.debug(f"Got index by its name: {index_name}")
            return get_index_response[index_name]

        for (
            existing_index_name,
            existing_index_definition,
        ) in get_index_response.items():
            if "aliases" not in existing_index_definition:
                continue

            if index_name in existing_index_definition["aliases"]:
                logger.debug(
                    f"Got index {existing_index_name} by its alias {index_name}"
                )
                return existing_index_definition

        return None

    async def upsert(self, _id, index_name, doc):
        return await self._execute_with_retry(
            lambda client: client.index(
                id=_id,
                index=index_name,
                document=doc,
            ),
            name="index",
        )

    async def bulk_insert(self, operations, pipeline):
        return await self._execute_with_retry(
            lambda client: client.bulk(
                operations=operations,
                pipeline=pipeline,
            ),
            name="bulk",
        )

    async def yield_existing_documents_metadata(self, index):
        """Returns an iterator on the `_id` and `_timestamp` fields of all documents in an index.

        WARNING

        This function will load all ids in memory -- on very large indices,
        depending on the id length, it can be quite large.

        300,000 ids will be around 50MiB
        """
        logger.debug(f"Scanning existing index {index}")
        if not await self.index_exists(index):
            return

        async for doc in self._scan_with_compression_fallback(
            index=index, _source=[TIMESTAMP_FIELD]
        ):
            source = doc["_source"]
            doc_id = doc["_id"]
            timestamp = source.get(TIMESTAMP_FIELD)

            yield doc_id, timestamp
