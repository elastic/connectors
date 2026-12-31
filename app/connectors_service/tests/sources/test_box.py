#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Box source class methods"""

from unittest.mock import AsyncMock, Mock, patch

import aiohttp
import pytest
from aiohttp import StreamReader
from aiohttp.client_exceptions import ClientResponseError
from connectors_sdk.source import ConfigurableFieldValueError

from connectors.sources.box import BoxDataSource
from connectors.sources.box.client import NotFound, TokenError
from connectors.sources.box.constants import BOX_ENTERPRISE, FINISHED
from tests.commons import AsyncIterator
from tests.sources.support import create_source

MOCK_RESPONSE = {
    "total_count": 2,
    "entries": [
        {
            "type": "file",
            "id": "1273609717220",
            "etag": "0",
            "name": "dummy.pdf",
            "modified_at": "2023-08-04T03:17:55-07:00",
            "size": 1875887,
        },
        {
            "type": "folder",
            "id": "220376481442",
            "etag": "0",
            "name": "My Box Notes",
            "modified_at": "2023-08-18T00:59:46-07:00",
            "size": 1501,
        },
    ],
    "offset": 0,
    "limit": 100,
    "order": [{"by": "type", "direction": "ASC"}, {"by": "name", "direction": "ASC"}],
}
EMPTY_RESPONSE = {
    "total_count": 1,
    "entries": [],
    "offset": 100,
    "limit": 100,
    "order": [{"by": "type", "direction": "ASC"}, {"by": "name", "direction": "ASC"}],
}
FOLDER_ITEMS = {
    "total_count": 1,
    "entries": [
        {
            "type": "file",
            "id": "1273609717123",
            "etag": "0",
            "name": "dummy.txt",
            "modified_at": "2023-08-04T03:17:55-07:00",
            "size": 1875887,
        },
    ],
    "offset": 0,
    "limit": 100,
    "order": [{"by": "type", "direction": "ASC"}, {"by": "name", "direction": "ASC"}],
}
MOCK_ATTACHMENT = {
    "type": "file",
    "id": "1273609717220",
    "etag": "0",
    "name": "dummy.pdf",
    "modified_at": "2023-08-04T03:17:55-07:00",
    "size": 1875887,
}
MOCK_ATTACHMENT_WITH_UNSUPPORTED_EXTENSION = {
    "type": "file",
    "id": "1273609717220",
    "etag": "0",
    "name": "Get Started with Box.jpg",
    "modified_at": "2023-08-04T03:17:55-07:00",
    "size": 1875887,
}
MOCK_ATTACHMENT_WITH_LARGE_DATA = {
    "type": "file",
    "id": "1273609717220",
    "etag": "0",
    "name": "dummy.pdf",
    "modified_at": "2023-08-04T03:17:55-07:00",
    "size": 10485762,
}
MOCK_ATTACHMENT_WITHOUT_EXTENSION = {
    "type": "file",
    "id": "1273609717220",
    "etag": "0",
    "name": "Get Started with Box",
    "modified_at": "2023-08-04T03:17:55-07:00",
    "size": 1875887,
}
MOCK_RESPONSE_FETCH = [
    (
        {
            "type": "file",
            "etag": "0",
            "name": "dummy.pdf",
            "size": 1875887,
            "_id": "1273609717220",
            "_timestamp": "2023-08-04T03:17:55-07:00",
        },
        {
            "type": "file",
            "etag": "0",
            "name": "dummy.pdf",
            "size": 1875887,
            "id": "1273609717220",
            "modified_at": "2023-08-04T03:17:55-07:00",
        },
    ),
    (
        {
            "type": "folder",
            "etag": "0",
            "name": "My Box Notes",
            "size": 1501,
            "_id": "220376481442",
            "_timestamp": "2023-08-18T00:59:46-07:00",
        },
        None,
    ),
]
EXPECTED_CONTENT = {
    "_id": "1273609717220",
    "_timestamp": "2023-08-04T03:17:55-07:00",
    "_attachment": "SGVsbG8gV29ybGQuLi4=",
}


class JSONAsyncMock:
    def __init__(self, json, status, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._json = json
        self.status = status

    async def json(self):
        return self._json


class StreamReaderAsyncMock(AsyncMock):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.content = StreamReader


def get_json_mock(mock_response, status):
    async_mock = AsyncMock()
    async_mock.__aenter__ = AsyncMock(
        return_value=JSONAsyncMock(json=mock_response, status=status)
    )
    return async_mock


def client_get_mock_func(url, headers, params):
    if params is not None:
        if params.get("marker") is None and "/2.0/folders/220376481442/items" in url:
            return JSONAsyncMock(json=FOLDER_ITEMS, status=200)
        if params.get("marker") is None:
            return JSONAsyncMock(json=MOCK_RESPONSE, status=200)
        elif params.get("marker") == "next":
            return JSONAsyncMock(json=EMPTY_RESPONSE, status=200)
    return StreamReaderAsyncMock()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["client_id", "client_secret", "refresh_token"])
async def test_validate_config_raise_on_missing_fields(field):
    async with create_source(BoxDataSource) as source:
        source.configuration.set_field(name=field, value="")

        with pytest.raises(ConfigurableFieldValueError):
            await source.validate_config()


@pytest.mark.asyncio
async def test_get():
    async with create_source(BoxDataSource) as source:
        source.client.token._set_access_token = AsyncMock()
        source.client.token.access_token = "abcd#123"
        access_token = await source.client.token.get()
        assert access_token == source.client.token.access_token


@pytest.mark.asyncio
@pytest.mark.parametrize("box_account", ["box_free", "box_enterprise"])
async def test_set_access_token(box_account):
    async with create_source(BoxDataSource) as source:
        source.client.token.is_enterprise = box_account
        mock_token = {
            "access_token": "abc#123",
            "expires_in": "1234555",
            "refresh_token": "xyz#123",
        }
        async_response = AsyncMock()
        async_response.__aenter__ = AsyncMock(
            return_value=JSONAsyncMock(mock_token, 200)
        )
        with patch("aiohttp.ClientSession.post", return_value=async_response):
            await source.client.token._set_access_token()
            assert source.client.token.access_token == "abc#123"


@pytest.mark.asyncio
async def test_set_access_token_raise_token_error_on_exception():
    async with create_source(BoxDataSource) as source:
        with patch("aiohttp.ClientSession.post", side_effect=Exception):
            with pytest.raises(TokenError):
                await source.client.token._set_access_token()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries")
@pytest.mark.parametrize(
    "status_code, exception",
    [
        (409, ClientResponseError),
        (401, ClientResponseError),
        (404, NotFound),
        (429, Exception),
    ],
)
async def test_client_get_raise_exception_on_response_error(
    mock_time_to_sleep_between_retries, status_code, exception
):
    async with create_source(BoxDataSource) as source:
        mock_time_to_sleep_between_retries.return_value = 0
        source.client.token.get = AsyncMock()
        source.client.token._set_access_token = AsyncMock()
        source.client._http_session.get = AsyncMock(
            side_effect=ClientResponseError(
                status=status_code,
                request_info=aiohttp.RequestInfo(
                    real_url="", method=None, headers=None, url=""
                ),
                history=None,
                headers={"retry-after": 0},
            )
        )
        with pytest.raises(exception):
            await source.client.get("/me", {})


@pytest.mark.asyncio
async def test_ping_with_successful_connection():
    async with create_source(BoxDataSource) as source:
        source.client.token.get = AsyncMock()
        source.client._http_session.get = AsyncMock(
            return_value=JSONAsyncMock(json={"username": "demo"}, status=200)
        )
        try:
            await source.ping()
        except Exception as exception:
            msg = "Ping should've been successful"
            raise AssertionError(msg) from exception


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries")
async def test_ping_raises_on_unsuccessful_connection(
    mock_time_to_sleep_between_retries,
):
    async with create_source(BoxDataSource) as source:
        mock_time_to_sleep_between_retries.return_value = 0
        source.client.token.get = AsyncMock(side_effect=Exception())
        with pytest.raises(Exception):
            await source.ping()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "attachment, doit, expected_content",
    [
        (MOCK_ATTACHMENT, True, EXPECTED_CONTENT),
        (MOCK_ATTACHMENT_WITHOUT_EXTENSION, True, None),
        (MOCK_ATTACHMENT_WITH_LARGE_DATA, True, None),
        (MOCK_ATTACHMENT_WITH_UNSUPPORTED_EXTENSION, True, None),
        (MOCK_ATTACHMENT, False, None),
    ],
)
async def test_get_content(attachment, doit, expected_content):
    async with create_source(BoxDataSource) as source:
        source.client.token.get = AsyncMock()
        source.client._http_session.get = AsyncMock(
            return_value=StreamReaderAsyncMock()
        )
        with patch(
            "aiohttp.StreamReader.iter_chunked",
            return_value=AsyncIterator([bytes("Hello World...", "utf-8")]),
        ):
            response = await source.get_content(
                attachment=attachment,
                doit=doit,
            )
            assert response == expected_content


@pytest.mark.asyncio
async def test_consumer_processes_queue_items():
    mock_folder = {
        "type": "folder",
        "etag": "0",
        "name": "My Box Notes",
        "size": 1501,
        "_id": "220376481442",
        "_timestamp": "2023-08-18T00:59:46-07:00",
    }

    mock_file = {
        "type": "file",
        "etag": "0",
        "name": "dummy.pdf",
        "size": 1875887,
        "_id": "1273609717220",
        "_timestamp": "2023-08-04T03:17:55-07:00",
    }
    async with create_source(BoxDataSource) as source:
        source.tasks = 2
        await source.queue.put((mock_file, None))
        await source.queue.put(FINISHED)
        await source.queue.put((mock_folder, None))
        await source.queue.put(FINISHED)

        items = []
        async for item, _ in source._consumer():
            items.append(item)

        assert items == [mock_file, mock_folder]


@pytest.mark.asyncio
async def test_fetch():
    actual_response = []
    expected_response = [
        {
            "type": "file",
            "etag": "0",
            "name": "dummy.pdf",
            "size": 1875887,
            "_id": "1273609717220",
            "_timestamp": "2023-08-04T03:17:55-07:00",
        },
        {
            "type": "folder",
            "etag": "0",
            "name": "My Box Notes",
            "size": 1501,
            "_id": "220376481442",
            "_timestamp": "2023-08-18T00:59:46-07:00",
        },
        "FINISHED",
    ]
    async with create_source(BoxDataSource) as source:
        source.client.token.get = AsyncMock()
        source.client._http_session.get = AsyncMock(side_effect=client_get_mock_func)
        await source._fetch("0")
        while not source.queue.empty():
            _, doc = await source.queue.get()
            if isinstance(doc, tuple):
                actual_response.append(doc[0])
            else:
                actual_response.append(doc)
        assert actual_response == expected_response


def box_list_endpoint(total_count, requests):
    """Serves `total_count` entries the way Box does: by marker when `usemarker`
    is set, and by offset otherwise, rejecting offsets above 10000."""

    def get_page(url, headers, params):
        requests.append(dict(params))
        limit = params["limit"]
        if params.get("usemarker") == "true":
            start = int(params.get("marker", 0))
            end = min(start + limit, total_count)
            page = {
                "limit": limit,
                "next_marker": str(end) if end < total_count else None,
            }
        else:
            start = params.get("offset", 0)
            if start > 10000:
                raise ClientResponseError(
                    request_info=Mock(real_url=url), history=(), status=400
                )
            end = min(start + limit, total_count)
            page = {"total_count": total_count, "offset": start, "limit": limit}
        page["entries"] = [{"id": str(index)} for index in range(start, end)]
        return JSONAsyncMock(json=page, status=200)

    return get_page


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "total_count, expected_markers",
    [
        (0, [None]),
        (2, [None]),
        (1000, [None]),
        (1001, [None, "1000"]),
        (2500, [None, "1000", "2000"]),
    ],
)
async def test_paginated_call_stops_after_last_page(total_count, expected_markers):
    requests = []

    async with create_source(BoxDataSource) as source:
        source.client.token.get = AsyncMock()
        source.client._http_session.get = AsyncMock(
            side_effect=box_list_endpoint(total_count, requests)
        )

        items = [
            item
            async for item in source.client.paginated_call(
                url="/2.0/folders/0/items", params={}, headers={}
            )
        ]

    assert len(items) == total_count
    assert [request.get("marker") for request in requests] == expected_markers
    assert all(request["usemarker"] == "true" for request in requests)


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_paginated_call_fetches_entries_past_box_offset_limit():
    requests = []

    async with create_source(BoxDataSource) as source:
        source.client.token.get = AsyncMock()
        source.client._http_session.get = AsyncMock(
            side_effect=box_list_endpoint(12500, requests)
        )

        items = [
            item
            async for item in source.client.paginated_call(
                url="/2.0/folders/0/items", params={"fields": "name"}, headers={}
            )
        ]

    assert [item["id"] for item in items] == [str(index) for index in range(12500)]
    assert all(request["fields"] == "name" for request in requests)


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries")
async def test_fetch_returns_none_on_client_exception(
    mock_time_to_sleep_between_retries,
):
    async with create_source(BoxDataSource) as source:
        mock_time_to_sleep_between_retries.return_value = Mock()
        source.client.token.get = AsyncMock(side_effect=Exception())
        with pytest.raises(Exception):
            await source._fetch("0")


@pytest.mark.asyncio
async def test_get_docs():
    actual_response = []
    expected_response = [
        {
            "type": "file",
            "etag": "0",
            "name": "dummy.pdf",
            "size": 1875887,
            "_id": "1273609717220",
            "_timestamp": "2023-08-04T03:17:55-07:00",
        },
        {
            "type": "folder",
            "etag": "0",
            "name": "My Box Notes",
            "size": 1501,
            "_id": "220376481442",
            "_timestamp": "2023-08-18T00:59:46-07:00",
        },
    ]
    async with create_source(BoxDataSource) as source:
        source._fetch = AsyncMock()
        await source.queue.put((expected_response[0], None))
        await source.queue.put((expected_response[1], None))
        await source.queue.put(FINISHED)

        async for doc, _ in source.get_docs():
            actual_response.append(doc)

    assert actual_response == expected_response


@pytest.mark.asyncio
async def test_end_signal_is_added_to_queue_in_case_of_exception():
    END_SIGNAL = "FINISHED"
    async with create_source(BoxDataSource) as source:
        with patch.object(
            source.client,
            "paginated_call",
            side_effect=Exception("Error while fetching documents"),
        ):
            with pytest.raises(Exception):
                await source._fetch(doc_id=0)
            assert source.queue.get_nowait()[1] == END_SIGNAL


def box_entry(type_, id_):
    return {
        "type": type_,
        "id": id_,
        "name": id_,
        "modified_at": "2023-08-04T03:17:55-07:00",
        "size": 10,
    }


def box_error(status):
    if status is None:
        return aiohttp.ServerDisconnectedError()
    return ClientResponseError(
        request_info=Mock(real_url="https://api.box.com"),
        history=(),
        status=status,
        headers={"retry-after": "0"},
    )


def box_api(failing_request, error):
    """Serves two users who see the same root folder, which lists one page with
    the folders A and B. Folder A has a file on each of its two pages, folder B
    has one file. `failing_request`, a (url, user, marker) tuple, gets `error`."""
    pages = {
        ("/2.0/users", None): ([{"id": "user-1"}, {"id": "user-2"}], None),
        ("/2.0/folders/0/items", None): (
            [box_entry("folder", "A"), box_entry("folder", "B")],
            None,
        ),
        ("/2.0/folders/A/items", None): ([box_entry("file", "A1")], "next"),
        ("/2.0/folders/A/items", "next"): ([box_entry("file", "A2")], None),
        ("/2.0/folders/B/items", None): ([box_entry("file", "B1")], None),
    }

    async def get(url, headers, params):
        marker = params.get("marker")
        if (url, headers.get("as-user"), marker) == failing_request:
            raise error
        entries, next_marker = pages[(url, marker)]
        return JSONAsyncMock(
            json={"entries": entries, "next_marker": next_marker}, status=200
        )

    return get


async def sync_box(failing_request, error, **configuration):
    """Returns the ids that a sync yields, and the error it ends with."""
    ids = []
    async with create_source(BoxDataSource, **configuration) as source:
        source.client.token.get = AsyncMock()
        source.client.token._set_access_token = AsyncMock()
        source.client._http_session.get = box_api(failing_request, error)
        try:
            async for doc, _ in source.get_docs():
                ids.append(doc["_id"])
        except Exception as exception:
            return sorted(ids), exception
    return sorted(ids), None


@pytest.mark.asyncio
async def test_get_docs_lists_all_folders():
    assert await sync_box(None, None) == (["A", "A1", "A2", "B", "B1"], None)


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.parametrize(
    "folder_id, marker, statuses",
    [
        ("0", None, [401, 403, 404, 429, 500, 503, None]),
        ("A", None, [401, 429, 500, 503, None]),
        ("A", "next", [401, 403, 404, 429, 500, 503, None]),
    ],
)
async def test_get_docs_raises_when_a_folder_listing_fails(folder_id, marker, statuses):
    for status in statuses:
        _, error = await sync_box(
            (f"/2.0/folders/{folder_id}/items", None, marker), box_error(status)
        )

        assert error is not None, f"{status} did not fail the sync"


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.parametrize("status", [403, 404])
async def test_fetch_raises_when_a_page_after_an_empty_one_fails(status):
    async with create_source(BoxDataSource) as source:
        source.client.token.get = AsyncMock()
        empty_page = JSONAsyncMock(
            json={"entries": [], "next_marker": "next"}, status=200
        )
        source.client._http_session.get = AsyncMock(
            side_effect=[empty_page] + [box_error(status)] * 3
        )

        with pytest.raises((ClientResponseError, NotFound)):
            await source._fetch("A")


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_fetch_does_not_log_the_access_token():
    request_info = aiohttp.RequestInfo(
        url="https://api.box.com",
        method="GET",
        headers={"Authorization": "Bearer secret"},
        real_url="https://api.box.com",
    )
    error = ClientResponseError(request_info, (), status=503, message="Unavailable")
    assert "secret" in repr(error)

    async with create_source(BoxDataSource) as source:
        source._logger = Mock()
        source.client.token.get = AsyncMock()
        source.client._http_session.get = AsyncMock(side_effect=error)

        with pytest.raises(ClientResponseError):
            await source._fetch("A")

        source._logger.error.assert_called_once()
        assert "secret" not in str(source._logger.mock_calls)
        message = source._logger.error.call_args.args[0]
        assert "ClientResponseError: 503, message='Unavailable'" in message


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.parametrize("status", [403, 404])
async def test_get_docs_skips_a_folder_that_is_not_available(status):
    ids, error = await sync_box(("/2.0/folders/A/items", None, None), box_error(status))

    assert error is None
    assert ids == ["A", "B", "B1"]


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@pytest.mark.parametrize(
    "status, fails",
    [(403, False), (404, False), (401, True), (500, True), (None, True)],
)
async def test_get_docs_when_the_root_folder_of_a_user_fails(status, fails):
    ids, error = await sync_box(
        ("/2.0/folders/0/items", "user-1", None),
        box_error(status),
        is_enterprise=BOX_ENTERPRISE,
    )

    assert ids == ["A", "A1", "A2", "B", "B1"]
    assert (error is not None) == fails
