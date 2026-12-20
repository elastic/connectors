#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

import re
from functools import partial

from connectors_sdk.logger import logger
from connectors_sdk.source import STREAM_FIELD
from elasticsearch import ApiError
from elasticsearch import (
    NotFoundError as ElasticNotFoundError,
)
from elasticsearch.helpers import async_scan

from connectors.checkpoints import CHECKPOINT_FIELDS_MAPPING, SNAPSHOT_FIELD
from connectors.es import TIMESTAMP_FIELD
from connectors.es.client import ESClient
from connectors.es.content_index_mappings import (
    CONTENT_INDEX_DOCUMENT_ID_FIELD,
    CONTENT_INDEX_DOCUMENT_ID_MAPPING,
)

GC_DELETES = "index.gc_deletes"
_TIME_UNITS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400}


def _seconds(time_value):
    """Seconds of an Elasticsearch time value like `60s`, 0 if it has another form."""
    match = re.fullmatch(r"(\d+(?:\.\d+)?)(ms|s|m|h|d)", str(time_value))
    return float(match.group(1)) * _TIME_UNITS[match.group(2)] if match else 0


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

    async def ensure_exists(self, indices=None):
        if indices is None:
            indices = []

        for index in indices:
            logger.debug(f"Checking index {index}")
            if not await self._retrier.execute_with_retry(
                partial(self.client.indices.exists, index=index)
            ):
                await self._retrier.execute_with_retry(
                    partial(self.client.indices.create, index=index)
                )
                logger.debug(f"Created index {index}")

    async def create_content_index(self, search_index_name, language_code):
        return await self._retrier.execute_with_retry(
            partial(
                self.client.indices.create,
                index=search_index_name,
                mappings={"properties": CONTENT_INDEX_DOCUMENT_ID_MAPPING},
            )
        )

    async def ensure_content_index_id_mapping(self, index_name):
        """Add the framework-level document `id` mapping when it is not defined yet."""
        response = await self._retrier.execute_with_retry(
            partial(self.client.indices.get_mapping, index=index_name)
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
            await self._retrier.execute_with_retry(
                partial(
                    self.client.indices.put_mapping,
                    index=index,
                    properties=CONTENT_INDEX_DOCUMENT_ID_MAPPING,
                )
            )

    async def ensure_checkpoint_fields_mapping(self, index_name):
        await self._retrier.execute_with_retry(
            partial(
                self.client.indices.put_mapping,
                index=index_name,
                properties=CHECKPOINT_FIELDS_MAPPING,
            )
        )

    async def ensure_gc_deletes(self, index_name, minimum):
        """Makes the index remember the versions of deleted documents for at least `minimum` seconds.

        Returns the indices whose `index.gc_deletes` was raised.
        """
        response = await self._retrier.execute_with_retry(
            partial(
                self.client.indices.get_settings,
                index=index_name,
                name=GC_DELETES,
                include_defaults=True,
                flat_settings=True,
            )
        )
        raised = [
            name
            for name, index in response.items()
            if _seconds(
                {**index.get("defaults", {}), **index.get("settings", {})}.get(
                    GC_DELETES
                )
            )
            < minimum
        ]
        if raised:
            await self._retrier.execute_with_retry(
                partial(
                    self.client.indices.put_settings,
                    index=",".join(raised),
                    settings={GC_DELETES: f"{int(minimum)}s"},
                )
            )
        return raised

    async def ensure_field_mappings(self, index_name, properties):
        """Adds the mappings of the fields the index does not map yet, returns the names of the added fields."""
        response = await self._retrier.execute_with_retry(
            partial(self.client.indices.get_mapping, index=index_name)
        )
        mapped = set()
        for index_definition in response.values():
            mapped |= index_definition.get("mappings", {}).get("properties", {}).keys()

        missing = {
            name: mapping for name, mapping in properties.items() if name not in mapped
        }
        if missing:
            await self._retrier.execute_with_retry(
                partial(
                    self.client.indices.put_mapping,
                    index=index_name,
                    properties=missing,
                )
            )
        return sorted(missing)

    async def ensure_ingest_pipeline_exists(
        self, pipeline_id, version, description, processors
    ):
        try:
            await self._retrier.execute_with_retry(
                partial(self.client.ingest.get_pipeline, id=pipeline_id)
            )
        except ElasticNotFoundError:
            await self._retrier.execute_with_retry(
                partial(
                    self.client.ingest.put_pipeline,
                    id=pipeline_id,
                    version=version,
                    description=description,
                    processors=processors,
                )
            )

    async def delete_indices(self, indices):
        await self._retrier.execute_with_retry(
            partial(self.client.indices.delete, index=indices, ignore_unavailable=True)
        )

    async def clean_index(self, index_name):
        return await self._retrier.execute_with_retry(
            partial(
                self.client.delete_by_query,
                index=index_name,
                body={"query": {"match_all": {}}},
                ignore_unavailable=True,
            )
        )

    async def list_indices(self, index="*"):
        """
        List indices using Elasticsearch.stats API. Includes the number of documents in each index.
        """
        indices = {}
        response = await self._retrier.execute_with_retry(
            partial(self.client.indices.stats, index=index)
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
            response = await self._retrier.execute_with_retry(
                partial(self.client.indices.get, index=index)
            )

            for index in response.items():
                indices[index[0]] = {}

        except ApiError as e:
            logger.error(f"Error listing indices: {e}")

        return indices

    async def index_exists(self, index_name):
        return await self._retrier.execute_with_retry(
            partial(self.client.indices.exists, index=index_name)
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
        get_index_response = await self._retrier.execute_with_retry(
            partial(
                self.client.indices.get,
                index=index_name,
                ignore_unavailable=ignore_unavailable,
            )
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

    async def get_index_uuids(self, index_name):
        """Keyed by concrete index, since an alias or data stream has several. `None` if Elasticsearch left out a UUID."""
        response = await self._retrier.execute_with_retry(
            partial(self.client.indices.get, index=index_name, ignore_unavailable=True)
        )
        uuids = {
            name: definition.get("settings", {}).get("index", {}).get("uuid")
            for name, definition in response.items()
        }
        if not all(uuids.values()):
            logger.warning(
                f"Elasticsearch returned no UUID for the indices behind {index_name}"
            )
            return None
        return uuids

    async def upsert(self, _id, index_name, doc):
        return await self._retrier.execute_with_retry(
            partial(
                self.client.index,
                id=_id,
                index=index_name,
                document=doc,
            )
        )

    async def bulk_insert(self, operations, pipeline, before_send=None):
        """`before_send` is awaited before every attempt, and the client does not retry on its own then."""
        if before_send is None:
            return await self._retrier.execute_with_retry(
                partial(
                    self.client.bulk,
                    operations=operations,
                    pipeline=pipeline,
                )
            )

        client = self.client.options(max_retries=0, retry_on_timeout=False)

        async def send():
            await before_send()
            return await client.bulk(operations=operations, pipeline=pipeline)

        return await self._retrier.execute_with_retry(send)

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

        async for doc in async_scan(
            client=self.client, index=index, _source=[TIMESTAMP_FIELD]
        ):
            source = doc["_source"]
            doc_id = doc["_id"]
            timestamp = source.get(TIMESTAMP_FIELD)

            yield doc_id, timestamp

    async def refresh(self, index):
        await self._retrier.execute_with_retry(
            partial(self.client.indices.refresh, index=index)
        )

    async def count_documents(self, index, query):
        response = await self._retrier.execute_with_retry(
            partial(self.client.count, index=index, query=query)
        )
        return response["count"]

    async def stream_markers(self, index, stream, limit=1000):
        """The snapshot markers of the documents of a stream, `None` if there are more than `limit`."""
        response = await self._retrier.execute_with_retry(
            partial(
                self.client.search,
                index=index,
                size=0,
                query={"term": {STREAM_FIELD: stream}},
                aggs={"markers": {"terms": {"field": SNAPSHOT_FIELD, "size": limit}}},
                ignore_unavailable=True,
            )
        )
        markers = (response.get("aggregations") or {}).get("markers") or {}
        if markers.get("sum_other_doc_count"):
            return None
        return sorted(bucket["key"] for bucket in markers.get("buckets") or [])

    async def yield_document_ids(self, index, query):
        async for doc in async_scan(
            client=self.client, index=index, query={"query": query}, _source=False
        ):
            yield doc["_id"]
