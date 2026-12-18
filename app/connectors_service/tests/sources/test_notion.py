#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, patch

import aiohttp
import pytest
from connectors_sdk.filtering.validation import Filter, SyncRuleValidationResult
from connectors_sdk.source import ConfigurableFieldValueError, DataSourceConfiguration
from httpx import Headers
from notion_client import APIResponseError

from connectors.sources.notion import (
    NotionAdvancedRulesValidator,
    NotionClient,
    NotionDataSource,
)
from connectors.sources.notion.client import DEFAULT_RETRY_SECONDS, NotFound
from tests.commons import AsyncIterator
from tests.sources.support import create_source

ADVANCED_SNIPPET = "advanced_snippet"


def _api_error(code, status, message, body="", headers=None):
    return APIResponseError(
        code=code,
        status=status,
        message=message,
        headers=Headers(headers or {}),
        raw_body_text=body,
    )


DATABASE = {
    "object": "database",
    "id": "database_id",
    "created_time": "2021-07-13T16:48:00.000Z",
    "last_edited_time": "2021-07-13T16:48:00.000Z",
    "title": [
        {
            "type": "text",
            "text": {
                "content": "This is a test database.",
                "link": None,
            },
            "annotations": {
                "bold": False,
                "italic": False,
                "strikethrough": False,
                "underline": False,
                "code": False,
                "color": "default",
            },
            "plain_text": "This is a test database.",
            "href": None,
        }
    ],
}
DATA_SOURCE = {
    "object": "data_source",
    "id": "data_source_id",
    "parent": {"type": "database_id", "database_id": "database_id"},
}
BLOCK = {
    "object": "page",
    "id": "b3a9a3e8-5a8a-4ac0-9b52-9fb62772a9bd",
    "created_time": "2021-06-13T16:48:00.000Z",
    "last_edited_time": "2021-06-13T16:48:00.000Z",
    "properties": {
        "Name": {
            "id": "title",
            "type": "title",
            "title": [
                {
                    "type": "text",
                    "text": {
                        "content": "This is a test page.",
                        "link": None,
                    },
                    "annotations": {
                        "bold": False,
                        "italic": False,
                        "strikethrough": False,
                        "underline": False,
                        "code": False,
                        "color": "default",
                    },
                    "plain_text": "This is a test page.",
                    "href": None,
                }
            ],
        }
    },
}
COMMENT = {
    "object": "comment",
    "id": "c8f5a3e8-5a8a-4ac0-9b52-9fb62772a9bd",
    "created_time": "2021-06-13T16:48:00.000Z",
    "last_edited_time": "2021-06-13T16:48:00.000Z",
    "parent": {"type": "page_id", "page_id": "some_page_id"},
    "rich_text": [
        {
            "type": "text",
            "text": {
                "content": "This is a test comment.",
                "link": None,
            },
            "annotations": {
                "bold": False,
                "italic": False,
                "strikethrough": False,
                "underline": False,
                "code": False,
                "color": "default",
            },
            "plain_text": "This is a test comment.",
            "href": None,
        }
    ],
}

CHILD_BLOCK = {
    "object": "block",
    "id": "b8f5a3e8-5a8a-4ac0-9b52-9fb62772a9bd",
    "created_time": "2021-05-13T16:48:00.000Z",
    "last_edited_time": "2021-05-13T16:48:00.000Z",
    "has_children": False,
    "type": "paragraph",
    "paragraph": {
        "text": [
            {
                "type": "text",
                "text": {
                    "content": "This is a test paragraph block.",
                    "link": None,
                },
                "annotations": {
                    "bold": False,
                    "italic": False,
                    "strikethrough": False,
                    "underline": False,
                    "code": False,
                    "color": "default",
                },
                "plain_text": "This is a test paragraph block.",
                "href": None,
            }
        ]
    },
}
CHILD_BLOCK_WITH_CHILDREN = {
    "object": "block",
    "id": "b8f5a3e8-5a8a-4ac0-9b52-9fb62772a9bd",
    "created_time": "2021-05-13T16:48:00.000Z",
    "last_edited_time": "2021-05-13T16:48:00.000Z",
    "has_children": True,
    "type": "paragraph",
    "paragraph": {
        "text": [
            {
                "type": "text",
                "text": {
                    "content": "This is a test paragraph block.",
                    "link": None,
                },
                "annotations": {
                    "bold": False,
                    "italic": False,
                    "strikethrough": False,
                    "underline": False,
                    "code": False,
                    "color": "default",
                },
                "plain_text": "This is a test paragraph block.",
                "href": None,
            }
        ]
    },
}
USER = {
    "object": "user",
    "id": "18e0bf6c-ae79-4e4e-81f5-4a8a1ebd615a",
    "name": "rj",
    "avatar_url": "null",
    "type": "person",
    "person": {"email": "rj@dummydomain.com"},
}
FILE_BLOCK = {
    "object": "block",
    "id": "974e6b14-9c7d-42b4-9506-c2928b6427a6",
    "parent": {
        "type": "page_id",
        "page_id": "0dfd97a0-aa48-4dfb-a9cc-f8af8a74dd98",
    },
    "created_time": "2024-01-29T11:33:00.000Z",
    "last_edited_time": "2024-01-29T11:33:00.000Z",
    "created_by": {
        "object": "user",
        "id": "18e0bf6c-ae79-4e4e-81f5-4a8a1ebd615a",
    },
    "last_edited_by": {
        "object": "user",
        "id": "18e0bf6c-ae79-4e4e-81f5-4a8a1ebd615a",
    },
    "has_children": "false",
    "archived": "false",
    "type": "file",
    "file": {
        "caption": [],
        "type": "file",
        "file": {
            "url": "https//notion-file-url",
            "expiry_time": "2024-01-29T12:56:00.577Z",
        },
        "name": "Packers.pdf",
    },
}

URL = "https://some_example_file_url"


@pytest.mark.asyncio
@patch("connectors.sources.notion.datasource.NotionClient", autospec=True)
async def test_ping(mock_notion_client):
    mock_notion_client.return_value.fetch_owner.return_value = None
    async with create_source(
        NotionDataSource,
        notion_secret_key="1234",
    ) as source:
        await source.ping()
        assert mock_notion_client.called


@pytest.mark.asyncio
@patch("connectors.sources.notion.datasource.NotionClient", autospec=True)
async def test_ping_negative(mock_notion_client):
    mock_notion_client.return_value.fetch_owner.side_effect = _api_error(
        code="unauthorized", status=401, message="Invalid API key"
    )

    async with create_source(
        NotionDataSource,
        notion_secret_key="5678",
        databases=["Database1"],
        pages=["Page1"],
    ) as source:
        with pytest.raises(Exception) as exc_info:
            await source.ping()

        assert "Invalid API key" in str(exc_info.value)


@pytest.mark.asyncio
async def test_close_with_client():
    async with create_source(
        NotionDataSource,
        notion_secret_key="5678",
        databases=["Database1"],
        pages=["Page1"],
    ) as source:
        _ = source.notion_client._get_client

        await source.close()

        assert not hasattr(source.notion_client.__dict__, "_get_client")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "entity_type, entity_titles, mock_search_results",
    [
        ("database", ["My Database"], [{"title": [{"plain_text": "My Database"}]}]),
        (
            "page",
            ["My Page"],
            [
                {
                    "properties": {
                        "title": {
                            "type": "title",
                            "title": [
                                {
                                    "text": {"content": "My Page"},
                                    "plain_text": "My Page",
                                }
                            ],
                        }
                    }
                }
            ],
        ),
    ],
)
@patch("connectors.sources.notion.datasource.NotionClient", autospec=True)
async def test_get_entities(
    mock_notion_client, entity_type, entity_titles, mock_search_results
):
    mock_notion_client.return_value.fetch_by_query = AsyncIterator(mock_search_results)
    async with create_source(
        NotionDataSource,
        databases=["Database1"],
    ) as source:
        await source.get_entities(entity_type, entity_titles)

    mock_notion_client.return_value.fetch_by_query.assert_called_once()


def _rich_text(*segments):
    return [
        {"type": "text", "text": {"content": segment}, "plain_text": segment}
        for segment in segments
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "entity_type, entity_titles, search_result",
    [
        # A title with mixed formatting is split into several rich text segments
        (
            "database",
            ["Q3 Planning"],
            {"title": _rich_text("Q3", " Planning")},
        ),
        (
            "page",
            ["Q3 Planning"],
            {
                "properties": {
                    "title": {"type": "title", "title": _rich_text("Q3", " Planning")}
                }
            },
        ),
        # A page in a database has its title in the database's title column
        (
            "page",
            ["Release checklist"],
            {
                "properties": {
                    "Status": {"type": "select", "select": None},
                    "Name": {"type": "title", "title": _rich_text("Release checklist")},
                }
            },
        ),
        # A mention segment has no "text" key, only "plain_text"
        (
            "page",
            ["Notes for @Jane"],
            {
                "properties": {
                    "title": {
                        "type": "title",
                        "title": [
                            *_rich_text("Notes for "),
                            {"type": "mention", "plain_text": "@Jane"},
                        ],
                    }
                }
            },
        ),
    ],
)
@patch("connectors.sources.notion.datasource.NotionClient", autospec=True)
async def test_get_entities_matches_the_full_title(
    mock_notion_client, entity_type, entity_titles, search_result
):
    mock_notion_client.return_value.fetch_by_query = AsyncIterator([search_result])
    async with create_source(NotionDataSource) as source:
        results = await source.get_entities(entity_type, entity_titles)

    assert results == [search_result]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "entity_type, entity_titles, configuration_key",
    [
        ("database", ["Missing Database"], "databases"),
        ("page", ["Missing Page"], "pages"),
    ],
)
@patch("connectors.sources.notion.datasource.NotionClient")
async def test_get_entities_entity_not_found(
    mock_notion_client, entity_type, entity_titles, configuration_key
):
    mock_search_results = {"results": []}

    async def mock_make_request(*args, **kwargs):
        return mock_search_results

    mock_notion_client.return_value.make_request.side_effect = mock_make_request

    configuration = DataSourceConfiguration({configuration_key: entity_titles})
    source = NotionDataSource(configuration=configuration)

    with pytest.raises(ConfigurableFieldValueError):
        await source.get_entities(entity_type, entity_titles)


@pytest.mark.asyncio
async def test_get_entities_exception():
    async with create_source(NotionDataSource) as source:
        with patch.object(NotionClient, "fetch_by_query", side_effect=Exception()):
            with pytest.raises(Exception):
                await source.get_entities("pages", ["abc"])


@pytest.mark.asyncio
async def test_get_content():
    mock_get_via_session = AsyncMock(return_value=MagicMock())
    mock_download_extract = AsyncMock(return_value=MagicMock())
    mock_file_metadata = AsyncMock(return_value=MagicMock())
    async with create_source(NotionDataSource) as source:
        with (
            patch.object(NotionDataSource, "get_file_metadata", mock_file_metadata),
            patch.object(NotionDataSource, "can_file_be_downloaded", return_value=True),
            patch.object(
                NotionDataSource, "download_and_extract_file", mock_download_extract
            ),
        ):
            await source.get_content(FILE_BLOCK, URL)
            assert mock_get_via_session.called_once_with(url=URL)


@pytest.mark.asyncio
async def test_get_content_when_url_is_empty():
    async with create_source(NotionDataSource) as source:
        content = await source.get_content(FILE_BLOCK, None)
    assert content is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "file_name",
    [
        ("some.file.with.periods"),
        ("some file with spaces"),
        ("some/file/with/slashes"),
    ],
)
async def test_get_file_metadata(file_name):
    async with create_source(
        NotionDataSource,
        notion_secret_key="test_get_file_metadata_key",
    ) as source:
        with patch("aiohttp.ClientSession.get") as mock_get:
            mock_response = Mock()
            mock_response.status = 200

            mock_response.content_length = 2048
            mock_response.url = Mock()
            mock_response.url.path = "http://example.com/{file_name}.ext"
            mock_get.return_value.__aenter__.return_value = mock_response
            attachment_metadata = {}
            await source.get_file_metadata(
                attachment_metadata=attachment_metadata, file_url="some_file_url"
            )
            assert attachment_metadata["size"] == 2048
            assert attachment_metadata["extension"] == ".ext"


@pytest.mark.asyncio
async def test_retrieve_and_process_blocks():
    expected_responses_ids = [
        USER.get("id"),
        BLOCK.get("id"),
        CHILD_BLOCK.get("id"),
        FILE_BLOCK.get("id"),
        COMMENT.get("id"),
    ]
    async with create_source(NotionDataSource) as source:
        source.notion_client.fetch_users = AsyncIterator([USER])
        source.notion_client.fetch_by_query = AsyncIterator([BLOCK])
        source.notion_client.fetch_child_blocks = AsyncIterator(
            [CHILD_BLOCK, FILE_BLOCK]
        )
        source.notion_client.fetch_comments = AsyncIterator([COMMENT])
        source.pages = ["Test_DB_page"]
        source.index_comments = True
        response_ids = []
        async for result, _ in source.get_docs():
            response_ids.append(result.get("id"))
        assert response_ids == expected_responses_ids


def test_generate_query():
    configuration = DataSourceConfiguration({})
    source = NotionDataSource(configuration=configuration)
    source.pages = ["page1", "*"]
    source.databases = ["db1", "*"]
    result = list(source.generate_query())
    expected_output = [
        {"query": "page1", "filter": {"value": "page", "property": "object"}},
        {"query": "", "filter": {"value": "page", "property": "object"}},
        {"query": "db1", "filter": {"value": "database", "property": "object"}},
        {"query": "", "filter": {"value": "database", "property": "object"}},
    ]
    assert result == expected_output


@pytest.mark.asyncio
async def test_fetch_users():
    async with create_source(
        NotionDataSource,
        notion_secret_key="test_fetch_users_key",
    ) as source:
        with patch.object(
            NotionClient,
            "async_iterate_paginated_api",
            return_value=AsyncIterator([USER]),
        ):
            async for user in source.notion_client.fetch_users():
                assert user == USER


@pytest.mark.asyncio
async def test_fetch_child_blocks():
    async with create_source(
        NotionDataSource,
        notion_secret_key="test_fetch_child_blocks_key",
    ) as source:
        with patch.object(
            NotionClient,
            "async_iterate_paginated_api",
            return_value=AsyncIterator([CHILD_BLOCK]),
        ):
            async for block in source.notion_client.fetch_child_blocks("some_block_id"):
                assert block["object"] == "block"
                assert block["type"] == "paragraph"
                assert (
                    block["paragraph"]["text"][0]["plain_text"]
                    == "This is a test paragraph block."
                )


@pytest.mark.asyncio
async def test_fetch_comments():
    async with create_source(
        NotionDataSource,
        notion_secret_key="test_fetch_comments_key",
    ) as source:
        with patch.object(
            NotionClient,
            "async_iterate_paginated_api",
            return_value=AsyncIterator([COMMENT]),
        ):
            async for comment in source.notion_client.fetch_comments("some_page_id"):
                assert comment["object"] == "comment"
                assert (
                    comment["rich_text"][0]["plain_text"] == "This is a test comment."
                )


@pytest.mark.asyncio
async def test_fetch_by_query():
    async with create_source(
        NotionDataSource,
        notion_secret_key="test_fetch_by_query_key",
    ) as source:
        with patch.object(
            NotionClient,
            "async_iterate_paginated_api",
            return_value=AsyncIterator([BLOCK]),
        ):
            async for page in source.notion_client.fetch_by_query(
                {"query_string": "abc"}
            ):
                assert page["object"] == "page"
                assert (
                    page["properties"]["Name"]["title"][0]["plain_text"]
                    == "This is a test page."
                )


@pytest.mark.asyncio
async def test_query_database():
    async with create_source(
        NotionDataSource,
        notion_secret_key="test_query_database_key",
    ) as source:
        client = source.notion_client
        retrieve = AsyncMock(
            return_value={"data_sources": [{"id": "ds_1"}, {"id": "ds_2"}]}
        )
        pages = {"ds_1": [{"id": "page_1"}], "ds_2": [{"id": "page_2"}]}
        queried = []

        def query_data_source(data_source_id, body=None):
            queried.append((data_source_id, body))
            return AsyncIterator(pages[data_source_id])

        with (
            patch.object(client._get_client.databases, "retrieve", retrieve),
            patch.object(client, "query_data_source", query_data_source),
        ):
            records = [
                record
                async for record in client.query_database(
                    "some_database_id", {"filter": {"property": "Done"}}
                )
            ]

        # every data source of the database is queried, with the same filter
        retrieve.assert_awaited_once_with(
            start_cursor=None, database_id="some_database_id"
        )
        assert [record["id"] for record in records] == ["page_1", "page_2"]
        assert queried == [
            ("ds_1", {"filter": {"property": "Done"}}),
            ("ds_2", {"filter": {"property": "Done"}}),
        ]


@pytest.mark.asyncio
async def test_query_database_without_data_sources():
    async with create_source(
        NotionDataSource, notion_secret_key="secret_key"
    ) as source:
        with patch.object(
            source.notion_client._get_client.databases,
            "retrieve",
            AsyncMock(return_value={"id": "db"}),
        ):
            assert [r async for r in source.notion_client.query_database("db")] == []


@pytest.mark.asyncio
async def test_query_data_source_uses_data_sources_endpoint():
    async with create_source(
        NotionDataSource, notion_secret_key="secret_key"
    ) as source:
        client = source.notion_client
        query = AsyncMock(
            side_effect=[
                {"results": [{"id": "p1"}], "has_more": True, "next_cursor": "c1"},
                {"results": [{"id": "p2"}], "has_more": False, "next_cursor": None},
            ]
        )
        with patch.object(client._get_client.data_sources, "query", query):
            records = [
                r
                async for r in client.query_data_source(
                    "ds_1", {"filter": {"property": "Done"}}
                )
            ]

        assert [r["id"] for r in records] == ["p1", "p2"]
        assert query.await_args_list[0].kwargs == {
            "data_source_id": "ds_1",
            "start_cursor": None,
            "filter": {"property": "Done"},
        }
        assert query.await_args_list[1].kwargs["start_cursor"] == "c1"


@pytest.mark.asyncio
async def test_fetch_by_query_translates_database_filter_to_data_source():
    async with create_source(
        NotionDataSource, notion_secret_key="secret_key"
    ) as source:
        client = source.notion_client
        search = AsyncMock(
            return_value={
                "results": [{"object": "data_source", "id": "ds_1"}],
                "has_more": False,
                "next_cursor": None,
            }
        )
        query = {"query": "db", "filter": {"value": "database", "property": "object"}}
        with (
            patch.object(client._get_client, "search", search),
            patch.object(
                client, "query_data_source", return_value=AsyncIterator([{"id": "p1"}])
            ) as query_data_source,
        ):
            ids = [doc["id"] async for doc in client.fetch_by_query(query)]

        assert ids == ["ds_1", "p1"]
        query_data_source.assert_called_once_with("ds_1")
        assert search.await_args.kwargs["filter"] == {
            "value": "data_source",
            "property": "object",
        }
        # the caller's sync rule is not modified
        assert query["filter"]["value"] == "database"


@pytest.mark.asyncio
async def test_fetch_by_query_page_filter_is_unchanged():
    async with create_source(
        NotionDataSource, notion_secret_key="secret_key"
    ) as source:
        client = source.notion_client
        search = AsyncMock(
            return_value={
                "results": [{"object": "page", "id": "p1"}],
                "has_more": False,
                "next_cursor": None,
            }
        )
        with patch.object(client._get_client, "search", search):
            ids = [
                doc["id"]
                async for doc in client.fetch_by_query(
                    {"filter": {"value": "page", "property": "object"}}
                )
            ]
        assert ids == ["p1"]
        assert search.await_args.kwargs["filter"]["value"] == "page"


def test_client_disables_sdk_retries():
    from connectors.sources.notion.client import NotionClient

    client = NotionClient({"notion_secret_key": "secret_key"})
    assert client._get_client.options.retry is False


@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.asyncio
async def test_get_via_session_client_response_error():
    async with create_source(
        NotionDataSource,
        notion_secret_key="test_get_via_session_client_response_error_key",
    ) as source:
        with patch("aiohttp.ClientSession.get") as mock_get:
            mock_get.return_value.__aenter__.side_effect = aiohttp.ClientResponseError(
                request_info=Mock(),
                history=Mock(),
                status=404,
                message="Not Found",
                headers=Mock(),
            )
            with pytest.raises(NotFound):
                await anext(
                    source.notion_client.get_via_session("some_nonexistent_file_url")
                )


@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.asyncio
async def test_get_via_session_with_429_status():
    retried_response = AsyncMock()

    async with create_source(
        NotionDataSource,
        notion_secret_key="test_get_via_session_client_response_error_key",
    ) as source:
        with patch("aiohttp.ClientSession.get") as mock_get:
            mock_get.return_value.__aenter__.side_effect = [
                aiohttp.ClientResponseError(
                    request_info=Mock(),
                    history=Mock(),
                    status=429,
                    message="rate-limited",
                    headers={"Retry-After": 0.1},
                ),
                retried_response,
            ]
            response = await anext(
                source.notion_client.get_via_session("some_nonexistent_file_url")
            )
        assert response == retried_response


@pytest.mark.parametrize(
    "headers, expected_sleep",
    [
        ({"Retry-After": "2"}, 2),
        ({}, DEFAULT_RETRY_SECONDS),
        ({"Retry-After": "invalid"}, DEFAULT_RETRY_SECONDS),
    ],
)
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.asyncio
async def test_get_via_session_with_429_status_waits_for_retry_after(
    headers, expected_sleep
):
    retried_response = AsyncMock()

    async with create_source(
        NotionDataSource,
        notion_secret_key="test_get_via_session_client_response_error_key",
    ) as source:
        with (
            patch("aiohttp.ClientSession.get") as mock_get,
            patch.object(
                source.notion_client._sleeps, "sleep", AsyncMock()
            ) as mock_sleep,
        ):
            mock_get.return_value.__aenter__.side_effect = [
                aiohttp.ClientResponseError(
                    request_info=Mock(),
                    history=Mock(),
                    status=429,
                    message="rate-limited",
                    headers=headers,
                ),
                retried_response,
            ]
            response = await anext(
                source.notion_client.get_via_session("some_file_url")
            )

        assert response == retried_response
        mock_sleep.assert_awaited_once_with(expected_sleep)


@pytest.mark.asyncio
async def test_fetch_children_recursively():
    async with create_source(
        NotionDataSource,
        notion_secret_key="test_fetch_children_recursively_key",
    ) as source:
        with patch.object(
            NotionClient,
            "async_iterate_paginated_api",
            side_effect=[
                AsyncIterator([CHILD_BLOCK_WITH_CHILDREN]),
                AsyncIterator([CHILD_BLOCK]),
            ],
        ):
            async for block in source.notion_client.fetch_child_blocks("some_block_id"):
                assert block["object"] == "block"
                assert block["type"] == "paragraph"
                assert (
                    block["paragraph"]["text"][0]["plain_text"]
                    == "This is a test paragraph block."
                )


@pytest.mark.parametrize(
    "filtering",
    [
        Filter(
            {
                ADVANCED_SNIPPET: {
                    "value": {
                        "database_query_filters": [
                            {
                                "filter": {
                                    "property": "Task completed",
                                    "title": {"contain": "John"},
                                },
                                "database_id": "database_id",
                            }
                        ],
                        "searches": [
                            {
                                "filter": {"value": "database"},
                                "query": "efghsd",
                            }
                        ],
                    }
                }
            }
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules(filtering):
    async with create_source(
        NotionDataSource,
        notion_secret_key="secert_key",
    ) as source:
        documents = []
        with (
            patch.object(
                NotionClient, "query_database", return_value=AsyncIterator([DATABASE])
            ),
            patch.object(
                NotionDataSource,
                "retrieve_and_process_blocks",
                return_value=AsyncIterator([(BLOCK, None)]),
            ),
        ):
            expected_responses_ids = [DATABASE.get("id"), BLOCK.get("id")]
            async for docs, _ in source.get_docs(filtering):
                documents.append(docs.get("id"))
            assert documents == expected_responses_ids


@pytest.mark.parametrize(
    "advanced_rules, expected_validation_result",
    [
        # Valid: search query for database
        (
            {
                "searches": [
                    {
                        "filter": {"value": "database"},
                        "query": "Demo",
                    }
                ]
            },
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        # Valid: search query for page
        (
            {
                "searches": [
                    {
                        "filter": {"value": "page"},
                        "query": "Demo",
                    }
                ]
            },
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        # Invalid: provided filter value is incorrect: pages in place of page
        (
            {
                "searches": [
                    {
                        "filter": {"value": "pages"},
                        "query": "Demo",
                    }
                ]
            },
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        # Invalid: no query key
        (
            {"searches": [{"filter": {"value": "database"}}]},
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        # Valid: database query filter
        (
            {
                "database_query_filters": [
                    {
                        "filter": {"property": "Name", "title": {"contain": "John"}},
                        "database_id": "database_id",
                    }
                ]
            },
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        # Invalid: database_id
        (
            {
                "database_query_filters": [
                    {
                        "database_id": "invalid_database_id",
                    }
                ]
            },
            SyncRuleValidationResult(
                rule_id=SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        # Invalid: empty property value
        (
            {
                "database_query_filters": [
                    {
                        "filter": {"property": "", "title": {"contain": "John"}},
                        "database_id": "database_id",
                    }
                ]
            },
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        # Valid: database query filter using or
        (
            {
                "database_query_filters": [
                    {
                        "filter": {
                            "or": [
                                {
                                    "property": "Description",
                                    "rich_text": {"contains": "2023"},
                                }
                            ]
                        },
                        "database_id": "database_id",
                    }
                ]
            },
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        # Valid: two search query
        (
            {
                "searches": [
                    {
                        "filter": {"value": "page"},
                        "query": "Test Page",
                    },
                    {
                        "filter": {"value": "database"},
                        "query": "Test Database",
                    },
                ]
            },
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validation(advanced_rules, expected_validation_result):
    async with create_source(
        NotionDataSource, notion_secret_key="secret_key"
    ) as source:
        with (
            patch.object(
                NotionClient,
                "async_iterate_paginated_api",
                return_value=AsyncIterator([DATA_SOURCE]),
            ),
            patch.object(
                NotionDataSource, "get_entities", return_value=[DATABASE, BLOCK]
            ),
        ):
            validation_result = await NotionAdvancedRulesValidator(source).validate(
                advanced_rules
            )
            assert validation_result == expected_validation_result


@pytest.mark.asyncio
async def test_async_iterate_paginated_api():
    async def mock_function(**kwargs):
        return {
            "results": [{"name": "John"}, {"name": "Alice"}],
            "next_cursor": None,
            "has_more": False,
        }

    with patch("notion_client.AsyncClient") as mock_client:
        mock_client_instance = mock_client.return_value
        mock_client_instance.__aenter__.return_value = mock_client_instance
        mock_client_instance.some_function = AsyncMock(side_effect=mock_function)
        async with create_source(
            NotionDataSource, notion_secret_key="secert_key"
        ) as source:
            async for result in source.notion_client.async_iterate_paginated_api(
                mock_client_instance.some_function
            ):
                assert "name" in result
            mock_client_instance.some_function.assert_called_once()


@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.asyncio
async def test_fetch_results_rate_limit_exceeded():
    async def mock_function_with_429(**kwargs):
        mock_function_with_429.call_count += 1

        # Initial call and first retry would raise rate-limited error
        if mock_function_with_429.call_count <= 2:
            raise _api_error(
                code="rate_limited", status=429, message="Rate limit exceeded."
            )
        else:
            return {"success": True}

    async with create_source(
        NotionDataSource, notion_secret_key="secret_key"
    ) as source:
        with patch("connectors.sources.notion.client.DEFAULT_RETRY_SECONDS", 0.3):
            mock_function_with_429.call_count = 0
            result = await source.notion_client.fetch_results(mock_function_with_429)

            # assert it responds successfully on 2nd retry and does not raise error
            assert result == {"success": True}

            # assert it did not go for 3rd retry
            assert mock_function_with_429.call_count == 3  # initial call + 2 retries


@pytest.mark.parametrize(
    "headers, expected_sleep",
    [
        ({"Retry-After": "2"}, 2),
        ({}, DEFAULT_RETRY_SECONDS),
        ({"Retry-After": "invalid"}, DEFAULT_RETRY_SECONDS),
    ],
)
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.asyncio
async def test_fetch_results_rate_limit_waits_for_retry_after(headers, expected_sleep):
    mock_function = AsyncMock(
        side_effect=[
            _api_error(
                code="rate_limited",
                status=429,
                message="Rate limit exceeded.",
                headers=headers,
            ),
            {"success": True},
        ]
    )
    mock_function.__name__ = "mock_function"

    async with create_source(
        NotionDataSource, notion_secret_key="secret_key"
    ) as source:
        with patch.object(
            source.notion_client._sleeps, "sleep", AsyncMock()
        ) as mock_sleep:
            result = await source.notion_client.fetch_results(mock_function)

        assert result == {"success": True}
        mock_sleep.assert_awaited_once_with(expected_sleep)


@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.asyncio
async def test_fetch_results_other_errors_not_retried():
    async def mock_function_with_other_error(**kwargs):
        raise _api_error(
            code="object_not_found", status=404, message="Object Not Found"
        )

    async with create_source(
        NotionDataSource, notion_secret_key="secret_key"
    ) as source:
        with patch.object(
            source.notion_client,
            "fetch_results",
            wraps=source.notion_client.fetch_results,
        ) as mock_fetch_results:
            with pytest.raises(APIResponseError) as exc_info:
                await source.notion_client.fetch_results(mock_function_with_other_error)

            assert exc_info.value.code == "object_not_found"
            assert exc_info.value.status == 404

            # assert that fetch_results is called exactly once and not retried for status code 404
            mock_fetch_results.assert_called_once()


@pytest.mark.asyncio
async def test_original_async_iterate_paginated_api_not_called():
    with patch.object(NotionClient, "async_iterate_paginated_api"):
        with patch(
            "notion_client.helpers.async_iterate_paginated_api"
        ) as mock_async_iterate_paginated_api:
            async with create_source(
                NotionDataSource, notion_secret_key="secret_key"
            ) as source:
                async for _ in source.notion_client.query_data_source("ds_id"):
                    assert not mock_async_iterate_paginated_api.called


@pytest.mark.asyncio
async def test_fetch_child_blocks_for_external_object_instance_page(caplog):
    block_id = "block_id"
    caplog.set_level("WARNING")
    with patch(
        "connectors.sources.notion.NotionClient.async_iterate_paginated_api",
        side_effect=_api_error(
            code="validation_error",
            status=400,
            message="external_object_instance_page is not supported via the API",
            body='{"message": "external_object_instance_page is not supported via the API"}',
        ),
    ):
        async with create_source(
            NotionDataSource, notion_secret_key="secret_key"
        ) as source:
            async for _ in source.notion_client.fetch_child_blocks(block_id):
                assert (
                    "external_object_instance_page is not supported via the API"
                    in caplog.text
                )


@pytest.mark.asyncio
async def test_is_connected_property_block():
    mocked_connected_property_block = {
        "object": "page",
        "id": "12345678-1234-1234-1234-123456789012",
        "last_edited_time": "2024-04-04T18:08:00.000Z",
        "parent": {
            "type": "database_id",
            "database_id": "72ba2d00-eed1-4652-ae23-43e3d1df2e8c",
        },
        "properties": {
            "Name": {
                "id": "%20title",
                "type": "title",
                "title": [
                    {
                        "type": "text",
                        "text": {
                            "content": "to_contact.mp4",
                        },
                        "plain_text": "to_contact.mp4",
                    }
                ],
            },
            "Related to Google drive connected app (Google Drive File)": {
                "id": "T%3CF%40",
                "type": "relation",
                "relation": [{"id": "63702908-1327-4e56-8ca9-992b2f78d782"}],
            },
        },
        "url": "https://www.notion.so/to_contact-mp4-12345678123412341234123456789012",
    }
    async with create_source(
        NotionDataSource, notion_secret_key="secret_key"
    ) as source:
        assert (
            source.is_connected_property_block(mocked_connected_property_block) is True
        )


@pytest.mark.asyncio
async def test_fetch_child_blocks_with_not_found_object(caplog):
    block_id = "block_id"
    caplog.set_level("WARNING")
    with patch(
        "connectors.sources.notion.NotionClient.async_iterate_paginated_api",
        side_effect=_api_error(
            code="object_not_found", status=404, message="Object Not Found"
        ),
    ):
        async with create_source(
            NotionDataSource, notion_secret_key="secret_key"
        ) as source:
            async for _ in source.notion_client.fetch_child_blocks(block_id):
                assert "Object not found" in caplog.text


@pytest.mark.asyncio
async def test_retrieve_and_process_blocks_uses_parent_database_for_data_source():
    async with create_source(
        NotionDataSource, notion_secret_key="secret_key", index_comments=True
    ) as source:
        client = source.notion_client
        fetch_child_blocks = Mock(return_value=AsyncIterator([]))
        fetch_comments = Mock(return_value=AsyncIterator([]))
        with (
            patch.object(
                client, "fetch_by_query", return_value=AsyncIterator([DATA_SOURCE])
            ),
            patch.object(client, "fetch_child_blocks", fetch_child_blocks),
            patch.object(client, "fetch_comments", fetch_comments),
        ):
            docs = [
                doc
                async for doc, _ in source.retrieve_and_process_blocks({"query": ""})
            ]

        # the document keeps the data source id, children/comments use the database id
        assert [doc["_id"] for doc in docs] == ["data_source_id"]
        fetch_child_blocks.assert_called_once_with(block_id="database_id")
        fetch_comments.assert_called_once_with(block_id="database_id")
