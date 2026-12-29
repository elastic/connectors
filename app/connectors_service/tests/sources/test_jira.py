#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Jira database source class methods"""

import ssl
from contextlib import asynccontextmanager
from copy import copy
from unittest import mock
from unittest.mock import AsyncMock, MagicMock, Mock, patch
from urllib.parse import parse_qs, urlsplit

import aiohttp
import pytest
from aiohttp import StreamReader
from aiohttp.client_exceptions import ClientResponseError
from connectors_sdk.filtering.validation import Filter
from connectors_sdk.source import ConfigurableFieldValueError
from freezegun import freeze_time

from connectors.access_control import DLS_QUERY
from connectors.sources.atlassian.jira import (
    JiraClient,
    JiraDataSource,
)
from connectors.sources.atlassian.jira.client import (
    EmptyResponseError,
    InternalServerError,
    InvalidJiraDataSourceTypeError,
    NotFound,
    ThrottledError,
)
from connectors.sources.atlassian.jira.constants import (
    DATA_CENTER_BASIC_AUTH,
    DATA_CENTER_PERSONAL_ACCESS_TOKEN,
    JIRA_CLOUD,
    JIRA_DATA_CENTER,
    JIRA_SERVER,
)
from connectors.utils import ssl_context
from tests.commons import AsyncIterator
from tests.sources.support import create_source

ADVANCED_SNIPPET = "advanced_snippet"

HOST_URL = "http://127.0.0.1:8080"
MOCK_MYSELF = {
    "name": "admin",
    "emailAddress": "admin@local.com",
    "displayName": "admin@local.com",
    "timeZone": "Asia/Kolkata",
}

MOCK_PROJECT = [
    {"id": "1", "name": "dummy_project", "key": "DP"},
    {"id": "2", "name": "test_project", "key": "TP"},
]
EXPECTED_PROJECT = [
    {
        "_id": "project-1",
        "_timestamp": "2023-01-24T09:37:19+05:30",
        "Key": "DP",
        "Type": "Project",
        "Project": {"id": "1", "name": "dummy_project", "key": "DP"},
    },
    {
        "_id": "project-2",
        "_timestamp": "2023-01-24T09:37:19+05:30",
        "Key": "TP",
        "Type": "Project",
        "Project": {"id": "2", "name": "test_project", "key": "TP"},
    },
]

MOCK_ISSUE = {
    "id": "1234",
    "key": "TP-1",
    "fields": {
        "project": {"name": "test_project", "key": "TP"},
        "updated": "2023-02-01T01:02:20",
        "issuetype": {"name": "Task"},
        "attachment": [
            {
                "id": 10001,
                "filename": "test_file.txt",
                "created": "2023-02-01T01:02:20",
                "size": 200,
            }
        ],
        "issuerestriction": {
            "issuerestrictions": {},
        },
        "customfield_001": "custom value",
    },
}
EXPECTED_ISSUE = {
    "_id": "test_project-TP-1",
    "_timestamp": "2023-02-01T01:02:20",
    "Key": "TP-1",
    "Type": "Task",
    "Issue": {
        "project": {"name": "test_project", "key": "TP"},
        "updated": "2023-02-01T01:02:20",
        "issuetype": {"name": "Task"},
        "attachment": [
            {
                "id": 10001,
                "filename": "test_file.txt",
                "created": "2023-02-01T01:02:20",
                "size": 200,
            }
        ],
        "issuerestriction": {"issuerestrictions": {}},
    },
    "Custom_Fields": {"Author": "custom value"},
}

MOCK_ISSUE_TYPE_BUG = {
    "id": "1234",
    "key": "TP-2",
    "fields": {
        "project": {"name": "test_project", "key": "TP"},
        "updated": "2023-02-01T01:02:20",
        "issuetype": {"name": "Bug"},
        "attachment": [
            {
                "id": 10001,
                "filename": "test_file.txt",
                "created": "2023-02-01T01:02:20",
                "size": 200,
            }
        ],
        "issuerestriction": {
            "issuerestrictions": {
                "projectrole": [
                    {"restrictionValue": "10002"},
                ]
            }
        },
    },
}
EXPECTED_ISSUE_TYPE_BUG = {
    "_id": "test_project-TP-2",
    "_timestamp": "2023-02-01T01:02:20",
    "Key": "TP-2",
    "Type": "Bug",
    "Issue": {
        "project": {"name": "test_project", "key": "TP"},
        "updated": "2023-02-01T01:02:20",
        "issuetype": {"name": "Bug"},
        "attachment": [
            {
                "id": 10001,
                "filename": "test_file.txt",
                "created": "2023-02-01T01:02:20",
                "size": 200,
            }
        ],
        "issuerestriction": {
            "issuerestrictions": {
                "projectrole": [
                    {"restrictionValue": "10002"},
                ]
            }
        },
    },
    "Custom_Fields": {},
}

EXPECTED_ATTACHMENT_TYPE_BUG = {
    "_id": "TP-2-10001",
    "title": "test_file.txt",
    "Type": "Attachment",
    "issue": "TP-2",
    "_timestamp": "2023-02-01T01:02:20",
    "size": 200,
}

MOCK_ATTACHMENT = [
    {
        "id": 10001,
        "filename": "test_file.txt",
        "created": "2023-02-01T01:02:20",
        "size": 200,
    }
]
EXPECTED_ATTACHMENT = {
    "_id": "TP-1-10001",
    "title": "test_file.txt",
    "Type": "Attachment",
    "issue": "TP-1",
    "_timestamp": "2023-02-01T01:02:20",
    "size": 200,
}
EXPECTED_ATTACHMENT_FOR_BUG = {
    "_id": "TP-2-10001",
    "title": "test_file.txt",
    "Type": "Attachment",
    "issue": "TP-2",
    "_timestamp": "2023-02-01T01:02:20",
    "size": 200,
}

RESPONSE_CONTENT = "# This is the dummy file"
EXPECTED_CONTENT = {
    "_id": "TP-1-10001",
    "_timestamp": "2023-02-01T01:02:20",
    "_attachment": "IyBUaGlzIGlzIHRoZSBkdW1teSBmaWxl",
}
EXPECTED_CONTENT_EXTRACTED = {
    "_id": "TP-1-10001",
    "_timestamp": "2023-02-01T01:02:20",
    "body": RESPONSE_CONTENT,
}

MOCK_USER = (
    {
        "self": "url1",
        "accountId": "607194d6bc3c3f006f4c35d6",
        "accountType": "atlassian",
        "displayName": "user1",
        "active": True,
        "email_address": "user.test@gmail.com",
        "locale": "US",
    },
)

MOCK_SECURITY_LEVEL = {
    "id": "10000",
    "key": "TP-1",
    "fields": {"security": {"id": "level-1", "name": "issue-level"}},
}

MOCK_SECURITY_LEVEL_MEMBERS = {
    "maxResults": 50,
    "startAt": 0,
    "total": 2,
    "isLast": True,
    "values": [
        {
            "id": "level-1",
            "issueSecurityLevelId": "10000",
            "issueSecuritySchemeId": "10002",
            "holder": {
                "type": "user",
                "parameter": "user-1",
                "value": "user-1",
                "user": {
                    "self": "url",
                    "accountId": "user-1",
                    "emailAddress": "test.user@gmail.com",
                    "displayName": "Test User",
                    "active": True,
                    "timeZone": "Asia/Calcutta",
                    "accountType": "atlassian",
                },
                "expand": "user",
            },
        },
        {
            "id": "level-2",
            "issueSecurityLevelId": "10000",
            "issueSecuritySchemeId": "10002",
            "holder": {
                "type": "group",
                "parameter": "Project-admins",
                "value": "d614bbb8-703d-4d41-a51a-0c3cfcef9318",
                "group": {
                    "name": "Project-admins",
                    "groupId": "d614bbb8-703d-4d41-a51a-0c3cfcef9318",
                    "self": "self",
                },
                "expand": "group",
            },
        },
        {
            "id": "level-3",
            "issueSecurityLevelId": "10000",
            "issueSecuritySchemeId": "10002",
            "holder": {
                "type": "projectRole",
                "parameter": "10002",
                "value": "10002",
                "projectRole": {
                    "self": "self",
                    "name": "Administrator",
                    "id": 10002,
                },
                "expand": "projectRole",
            },
        },
    ],
}

MOCK_PROJECT_ROLE_MEMBERS = {
    "self": "self",
    "name": "Administrators",
    "id": 10002,
    "actors": [
        {
            "id": 11542,
            "displayName": "Test User",
            "type": "atlassian-user-role-actor",
            "actorUser": {"accountId": "5ff5815e34847e0069fedee3"},
        },
        {
            "id": 11543,
            "displayName": "Project-admins",
            "type": "atlassian-group-role-actor",
            "name": "Project-admins",
            "actorGroup": {
                "name": "Project-admins",
                "displayName": "Project-admins",
                "groupId": "d614bbb8-703d-4d41-a51a-0c3cfcef9318",
            },
        },
    ],
}

MOCK_JIRA_FIELDS = [
    {
        "id": "summary",
        "name": "Summary",
        "custom": False,
    },
    {
        "id": "customfield_001",
        "name": "Author",
        "custom": True,
    },
]

EXPECTED_CUSTOM_FIELDS = {"customfield_001": "Author"}

ACCESS_CONTROL = "_allow_access_control"


@asynccontextmanager
async def create_jira_source(
    use_text_extraction_service=False,
    data_source="jira_cloud",
    jira_url="http://127.0.0.1:8080",
    data_center_auth_method=DATA_CENTER_BASIC_AUTH,
    data_center_username="admin",
    data_center_password="changeme",
    data_center_personal_access_token="dc-pat-token",
):
    async with create_source(
        JiraDataSource,
        data_source=data_source,
        username="admin",
        password="changeme",
        account_email="me@example.com",
        api_token="abc#123",
        data_center_auth_method=data_center_auth_method,
        data_center_username=data_center_username,
        data_center_password=data_center_password,
        data_center_personal_access_token=data_center_personal_access_token,
        jira_url=jira_url,
        projects="*",
        ssl_enabled=False,
        use_text_extraction_service=use_text_extraction_service,
    ) as source:
        yield source


class MockSsl:
    """This class contains methods which returns dummy ssl context"""

    def load_verify_locations(self, cadata):
        """This method verify locations"""
        pass


class JSONAsyncMock(AsyncMock):
    def __init__(self, json, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._json = json

    async def json(self):
        return self._json


class StreamReaderAsyncMock(AsyncMock):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.content = StreamReader


def get_json_mock(mock_response):
    async_mock = AsyncMock()
    async_mock.__aenter__ = AsyncMock(return_value=JSONAsyncMock(mock_response))
    return async_mock


def get_stream_reader():
    async_mock = AsyncMock()
    async_mock.__aenter__ = AsyncMock(return_value=StreamReaderAsyncMock())
    return async_mock


def side_effect_function(url, ssl):
    """Dynamically changing return values for API calls
    Args:
        url, ssl: Params required for get call
    """
    if (
        url
        == f"{HOST_URL}/rest/api/3/search/jql?jql=key%20IS%20NOT%20EMPTY&fields=*all&maxResults=100"
    ):
        mocked_issue_response = {"issues": [MOCK_ISSUE], "nextPageToken": "token_123"}
        return get_json_mock(mock_response=mocked_issue_response)
    elif url == f"{HOST_URL}/rest/api/2/field":
        return get_json_mock(mock_response=MOCK_JIRA_FIELDS)
    elif url == f"{HOST_URL}/rest/api/2/issue/TP-1":
        return get_json_mock(mock_response=MOCK_ISSUE)
    elif (
        url
        == f"{HOST_URL}/rest/api/3/search/jql?jql=key%20IS%20NOT%20EMPTY&fields=*all&maxResults=100&nextPageToken=token_123"
    ):
        mocked_issue_data = {"issues": [MOCK_ISSUE_TYPE_BUG]}
        return get_json_mock(mock_response=mocked_issue_data)
    elif url == f"{HOST_URL}/rest/api/2/myself":
        return get_json_mock(mock_response=MOCK_MYSELF)
    elif url == f"{HOST_URL}/test/rest/api/2/myself":
        return get_json_mock(mock_response=MOCK_MYSELF)
    elif url == f"{HOST_URL}/rest/api/2/project?expand=description,lead,url":
        return get_json_mock(mock_response=MOCK_PROJECT)
    elif (
        url
        == f"{HOST_URL}/rest/api/3/search/jql?jql=type%3Dbug&fields=*all&maxResults=100"
    ):
        mocked_issue_data_bug = {
            "issues": [MOCK_ISSUE_TYPE_BUG],
        }
        return get_json_mock(mock_response=mocked_issue_data_bug)
    elif url == f"{HOST_URL}/rest/api/2/issue/TP-2":
        return get_json_mock(mock_response=MOCK_ISSUE_TYPE_BUG)
    elif (
        url
        == f"{HOST_URL}/rest/api/3/search/jql?jql=type%3Dtask&fields=*all&maxResults=100"
    ):
        mocked_issue_data_task = {"issues": [MOCK_ISSUE]}
        return get_json_mock(mock_response=mocked_issue_data_task)
    elif (
        url
        == f"{HOST_URL}/rest/api/2/user/permission/search?projectKey=DP&permissions=BROWSE&maxResults=1000&startAt=0"
    ):
        return get_json_mock(mock_response=MOCK_USER)
    elif (
        url
        == f"{HOST_URL}/rest/api/2/user/permission/search?projectKey=DP&permissions=BROWSE&maxResults=1000&startAt=1000"
    ):
        return get_json_mock(mock_response=[])
    elif (
        url
        == f"{HOST_URL}/rest/api/2/user/permission/search?projectKey=TP&permissions=BROWSE&maxResults=1000&startAt=0"
    ):
        return get_json_mock(mock_response=MOCK_USER)
    elif (
        url
        == f"{HOST_URL}/rest/api/2/user/permission/search?projectKey=TP&permissions=BROWSE&maxResults=1000&startAt=1000"
    ):
        return get_json_mock(mock_response=[])
    elif url == f"{HOST_URL}/rest/api/2/issue/TP-1?fields=security":
        return get_json_mock(mock_response=MOCK_SECURITY_LEVEL)
    elif (
        url
        == f"{HOST_URL}/rest/api/3/issuesecurityschemes/level/member?maxResults=100&startAt=0&levelId=level-1&expand=user,group,projectRole"
    ):
        return get_json_mock(mock_response=MOCK_SECURITY_LEVEL_MEMBERS)
    elif url == f"{HOST_URL}/rest/api/3/project/TP/role/10002":
        return get_json_mock(mock_response=MOCK_PROJECT_ROLE_MEMBERS)


@pytest.mark.parametrize(
    "field, data_source, auth_method",
    [
        ("jira_url", "jira_cloud", DATA_CENTER_BASIC_AUTH),
        ("projects", "jira_cloud", DATA_CENTER_BASIC_AUTH),
        ("api_token", "jira_cloud", DATA_CENTER_BASIC_AUTH),
        ("account_email", "jira_cloud", DATA_CENTER_BASIC_AUTH),
        ("username", "jira_server", DATA_CENTER_BASIC_AUTH),
        ("password", "jira_server", DATA_CENTER_BASIC_AUTH),
        ("data_center_username", "jira_data_center", DATA_CENTER_BASIC_AUTH),
        ("data_center_password", "jira_data_center", DATA_CENTER_BASIC_AUTH),
        (
            "data_center_personal_access_token",
            "jira_data_center",
            DATA_CENTER_PERSONAL_ACCESS_TOKEN,
        ),
    ],
)
@pytest.mark.asyncio
async def test_validate_configuration_for_empty_fields(field, data_source, auth_method):
    async with create_jira_source() as source:
        source.jira_client.configuration.get_field("data_source").value = data_source
        source.jira_client.configuration.get_field(
            "data_center_auth_method"
        ).value = auth_method
        source.jira_client.configuration.get_field(field).value = ""

        with pytest.raises(ConfigurableFieldValueError):
            await source.validate_config()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_api_call_negative():
    """Tests the api_call function while getting an exception."""

    async with create_jira_source() as source:
        source.jira_client.retry_count = 0

        with patch.object(
            aiohttp.ClientSession, "get", side_effect=Exception("Something went wrong")
        ):
            with pytest.raises(Exception):
                await anext(source.jira_client.api_call(url_name="ping"))

        with patch.object(
            aiohttp.ClientSession, "get", side_effect=Exception("Something went wrong")
        ):
            with pytest.raises(Exception):
                await anext(source.jira_client.api_call(url_name="ping"))


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_api_call_when_server_is_down():
    """Tests the api_call function while the server gets disconnected."""

    async with create_jira_source() as source:
        source.jira_client.retry_count = 0

        with patch.object(
            aiohttp.ClientSession,
            "get",
            side_effect=aiohttp.ServerDisconnectedError("Something went wrong"),
        ):
            with pytest.raises(aiohttp.ServerDisconnectedError):
                await anext(source.jira_client.api_call(url_name="ping"))


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_api_call_with_empty_response():
    """Tests the api_call function when response is empty."""

    async with create_jira_source() as source:
        empty_response_mock = AsyncMock()
        empty_response_mock.__aenter__.return_value.content_length = 0

        with patch.object(
            aiohttp.ClientSession, "get", return_value=empty_response_mock
        ):
            with pytest.raises(EmptyResponseError):
                await anext(source.jira_client.api_call(url_name="ping"))


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_429_status():
    initial_response = ClientResponseError(None, None)
    initial_response.status = 429
    initial_response.message = "rate-limited"
    initial_response.headers = {"Retry-After": 0.1}

    retried_response = AsyncMock()
    payload = {"value": "Test rate limit"}

    retried_response.__aenter__ = AsyncMock(return_value=JSONAsyncMock(payload))
    async with create_jira_source() as source:
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=[initial_response, retried_response],
        ):
            async for response in source.jira_client.api_call(
                url="http://localhost:1000/sample"
            ):
                result = await response.json()

    assert result == payload


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_429_status_without_retry_after_header():
    initial_response = ClientResponseError(None, None)
    initial_response.status = 429
    initial_response.message = "rate-limited"

    retried_response = AsyncMock()
    payload = {"value": "Test rate limit"}

    retried_response.__aenter__ = AsyncMock(return_value=JSONAsyncMock(payload))
    with patch("connectors.sources.atlassian.jira.client.DEFAULT_RETRY_SECONDS", 0):
        async with create_jira_source() as source:
            with patch(
                "aiohttp.ClientSession.get",
                side_effect=[initial_response, retried_response],
            ):
                async for response in source.jira_client.api_call(
                    url="http://localhost:1000/sample"
                ):
                    result = await response.json()

        assert result == payload


@pytest.mark.asyncio
async def test_get_with_404_status():
    error = ClientResponseError(None, None)
    error.status = 404

    async with create_jira_source() as source:
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=error,
        ):
            with pytest.raises(NotFound):
                async for response in source.jira_client.api_call(
                    url="http://localhost:1000/err"
                ):
                    await response.json()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_500_status():
    error = ClientResponseError(None, None)
    error.status = 500

    async with create_jira_source() as source:
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=error,
        ):
            with pytest.raises(InternalServerError):
                async for response in source.jira_client.api_call(
                    url="http://localhost:1000/err"
                ):
                    await response.json()


@pytest.mark.asyncio
async def test_ping_to_custom_path_server():
    expected_url = "http://127.0.0.1:8080/test/"

    async with create_jira_source(jira_url=expected_url) as source:
        with patch.object(
            aiohttp.ClientSession,
            "get",
            side_effect=side_effect_function,
        ) as mock_get:
            await source.ping()

            call_args = mock_get.call_args
            actual_url = call_args.kwargs["url"]

            # pinged URL: http://127.0.0.1:8080/test/rest/api/2/myself
            # checking if expected_url - 'http://127.0.0.1:8080/test/' is a part of pinged URL
            assert expected_url in actual_url


@pytest.mark.asyncio
@patch("aiohttp.ClientSession.get")
async def test_ping_with_ssl(
    mock_get,
):
    """Test ping method of JiraDataSource class with SSL"""

    mock_get.return_value.__aenter__.return_value.status = 200
    async with create_jira_source() as source:
        source.jira_client.ssl_enabled = True
        source.jira_client.certificate = (
            "-----BEGIN CERTIFICATE----- Certificate -----END CERTIFICATE-----"
        )

        with patch.object(ssl, "create_default_context", return_value=MockSsl()):
            source.jira_client.ssl_ctx = ssl_context(
                certificate=source.jira_client.certificate
            )
            await source.ping()


@pytest.mark.asyncio
@patch("aiohttp.ClientSession.get")
async def test_ping_for_failed_connection_exception(client_session_get):
    """Tests the ping functionality when connection can not be established to Jira."""

    async with create_jira_source() as source:
        with patch.object(
            JiraClient, "api_call", side_effect=Exception("Something went wrong")
        ):
            with pytest.raises(Exception):
                await source.ping()


@pytest.mark.asyncio
async def test_validate_config_for_ssl_enabled_when_ssl_ca_empty_raises_error():
    """This function test _validate_configuration when certification is empty when ssl is enabled"""
    async with create_jira_source() as source:
        source.configuration.get_field("ssl_enabled").value = True
        with pytest.raises(ConfigurableFieldValueError):
            await source.validate_config()


@pytest.mark.asyncio
async def test_validate_config_with_invalid_concurrent_downloads():
    """Test validate_config method of BaseDataSource class with invalid concurrent downloads"""

    async with create_jira_source() as source:
        source.configuration.get_field("concurrent_downloads").value = 1000
        with pytest.raises(
            ConfigurableFieldValueError,
            match="Field validation errors: 'Maximum concurrent downloads' value '1000' should be less than 101.",
        ):
            await source.validate_config()


@pytest.mark.asyncio
async def test_tweak_bulk_options():
    """Test tweak_bulk_options method of BaseDataSource class"""

    async with create_jira_source() as source:
        source.concurrent_downloads = 10
        options = {"concurrent_downloads": 5}

        source.tweak_bulk_options(options)

        assert options["concurrent_downloads"] == 10


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data_source_type", [JIRA_CLOUD, JIRA_DATA_CENTER, JIRA_SERVER]
)
async def test_get_session(data_source_type):
    async with create_jira_source(data_source=data_source_type) as source:
        try:
            source.jira_client._get_session()
        except Exception as e:
            pytest.fail(
                f"Should not raise for valid data source type '{data_source_type}'. Exception: {e}"
            )


@pytest.mark.asyncio
async def test_get_session_data_center_basic_auth():
    async with create_jira_source(
        data_source=JIRA_DATA_CENTER,
        data_center_auth_method=DATA_CENTER_BASIC_AUTH,
        data_center_username="dc-user",
        data_center_password="dc-pass",
    ) as source:
        session = source.jira_client._get_session()
        assert isinstance(session._default_auth, aiohttp.BasicAuth)
        assert session._default_auth.login == "dc-user"
        assert session._default_auth.password == "dc-pass"
        assert "Authorization" not in session.headers


@pytest.mark.asyncio
async def test_get_session_data_center_personal_access_token():
    async with create_jira_source(
        data_source=JIRA_DATA_CENTER,
        data_center_auth_method=DATA_CENTER_PERSONAL_ACCESS_TOKEN,
        data_center_personal_access_token="jira-dc-pat",
    ) as source:
        session = source.jira_client._get_session()
        assert session._default_auth is None
        assert session.headers["Authorization"] == "Bearer jira-dc-pat"


@pytest.mark.asyncio
async def test_get_session_data_center_invalid_auth_method():
    async with create_jira_source(data_source=JIRA_DATA_CENTER) as source:
        source.jira_client.configuration.get_field(
            "data_center_auth_method"
        ).value = "invalid"
        with pytest.raises(InvalidJiraDataSourceTypeError):
            source.jira_client._get_session()


@pytest.mark.asyncio
async def test_validate_config_data_center_pat_ignores_empty_basic_fields():
    async with create_jira_source(
        data_source=JIRA_DATA_CENTER,
        data_center_auth_method=DATA_CENTER_PERSONAL_ACCESS_TOKEN,
        data_center_username="",
        data_center_password="",
        data_center_personal_access_token="jira-dc-pat",
    ) as source:
        await source.validate_config()


@pytest.mark.asyncio
async def test_get_session_multiple_calls_return_same_instance():
    async with create_jira_source() as source:
        first_instance = source.jira_client._get_session()
        second_instance = source.jira_client._get_session()
        assert first_instance is second_instance


@pytest.mark.asyncio
async def test_get_session_raise_on_invalid_data_source_type():
    async with create_jira_source(data_source="invalid") as source:
        with pytest.raises(InvalidJiraDataSourceTypeError):
            source.jira_client._get_session()


@pytest.mark.asyncio
async def test_close_with_client_session():
    async with create_jira_source() as source:
        source.jira_client._get_session()

    assert source.jira_client.session is None


@pytest.mark.asyncio
async def test_close_without_client_session():
    """Test close method when the session does not exist"""

    async with create_jira_source() as source:
        assert source.jira_client.session is None


@pytest.mark.asyncio
async def test_get_timezone():
    async with create_jira_source() as source:
        with patch.object(
            aiohttp.ClientSession, "get", side_effect=side_effect_function
        ):
            timezone = await source.jira_client.get_timezone()
            assert timezone == "Asia/Kolkata"


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
async def test_get_projects():
    """Test _get_projects method"""

    async with create_jira_source() as source:
        with patch("aiohttp.ClientSession.get", side_effect=side_effect_function):
            await source._get_projects()
            source_projects = []
            expected_projects = [*EXPECTED_PROJECT, "FINISHED"]
            while not source.queue.empty():
                _, project = await source.queue.get()
                if isinstance(project, tuple):
                    source_projects.append(project[0])
                else:
                    source_projects.append(project)
            assert source_projects == expected_projects


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
async def test_get_projects_for_specific_project():
    """Test _get_projects method for specific project key"""

    async with create_jira_source() as source:
        source.jira_client.projects = ["DP"]
        async_project_response = AsyncMock()
        async_project_response.__aenter__ = AsyncMock(
            return_value=JSONAsyncMock(MOCK_PROJECT[0])
        )

        myself_mock = AsyncMock()
        myself_mock.__aenter__ = AsyncMock(return_value=JSONAsyncMock(MOCK_MYSELF))

        with patch(
            "aiohttp.ClientSession.get",
            side_effect=[myself_mock, async_project_response],
        ):
            await source._get_projects()
            _, project = await source.queue.get()
            assert project[0] == EXPECTED_PROJECT[0]


@pytest.mark.asyncio
async def test_verify_projects():
    """Test verify_projects method"""
    async with create_jira_source() as source:
        source.jira_client.projects = ["TP", "DP"]

        with patch("aiohttp.ClientSession.get", side_effect=side_effect_function):
            await source.jira_client.verify_projects()


@pytest.mark.asyncio
async def test_verify_projects_with_unavailable_project_keys():
    async with create_jira_source() as source:
        source.jira_client.projects = ["TP", "AP"]

        with patch("aiohttp.ClientSession.get", side_effect=side_effect_function):
            with pytest.raises(Exception, match="Configured unavailable projects: AP"):
                await source.jira_client.verify_projects()


@pytest.mark.asyncio
async def test_put_issue():
    """Test _put_issue method"""

    async with create_jira_source() as source:
        source.get_content = Mock(return_value=EXPECTED_CONTENT)

        with patch("aiohttp.ClientSession.get", side_effect=side_effect_function):
            await source._put_issue(issue_key=MOCK_ISSUE["key"])
            assert source.queue.qsize() == 3


@pytest.mark.asyncio
async def test_put_issue_emits_finished_on_error():
    """FINISHED is still emitted on error, and the error propagates."""

    async with create_jira_source() as source:
        source.jira_client.get_issues_for_issue_key = Mock(
            side_effect=Exception("boom")
        )

        with pytest.raises(Exception, match="boom"):
            await source._put_issue(issue_key="TP-1")

        items = []
        while not source.queue.empty():
            _, item = await source.queue.get()
            items.append(item)
        assert items == ["FINISHED"]


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
async def test_get_projects_emits_finished_on_error():
    """FINISHED is still emitted on error, and the error propagates."""

    async with create_jira_source() as source:
        source.jira_client.get_timezone = AsyncMock(side_effect=Exception("boom"))

        with pytest.raises(Exception, match="boom"):
            await source._get_projects()

        items = []
        while not source.queue.empty():
            _, item = await source.queue.get()
            items.append(item)
        assert items == ["FINISHED"]


@pytest.mark.asyncio
async def test_get_issues_schedules_put_issue_with_key_only():
    """_get_issues schedules _put_issue with the key, not the full payload."""

    async with create_jira_source() as source:
        source.jira_client.get_issues_for_jql = Mock(
            return_value=AsyncIterator(["TP-1", "TP-2"])
        )
        source.fetchers.put = AsyncMock()

        await source._get_issues()

        scheduled_args = [
            call.args[0].args for call in source.fetchers.put.await_args_list
        ]
        assert scheduled_args == [("TP-1",), ("TP-2",)]
        assert source.tasks == 2

        _, item = await source.queue.get()
        assert item == "FINISHED"


@pytest.mark.asyncio
async def test_get_issues_emits_finished_on_error():
    """FINISHED is still emitted on error, and the error propagates."""

    async with create_jira_source() as source:
        source.jira_client.get_issues_for_jql = Mock(side_effect=Exception("boom"))

        with pytest.raises(Exception, match="boom"):
            await source._get_issues()

        _, item = await source.queue.get()
        assert item == "FINISHED"


@pytest.mark.asyncio
async def test_get_custom_fields():
    async with create_jira_source() as source:
        with patch("aiohttp.ClientSession.get", side_effect=side_effect_function):
            custom_fields = await anext(source.jira_client.get_jira_fields())
            assert custom_fields == EXPECTED_CUSTOM_FIELDS


@pytest.mark.asyncio
async def test_put_attachment_positive():
    """Test _put_attachment method"""

    async with create_jira_source() as source:
        source.get_content = Mock(
            return_value={
                "_id": "TP-123-test-1",
                "_timestamp": "2023-01-03T09:24:50.633Z",
                "_attachment": "IyBUaGlzIGlzIHRoZSBkdW1teSBmaWxl",
            }
        )
        await source._put_attachment(
            attachments=MOCK_ATTACHMENT,
            issue_key="TP-1",
            access_control="access_control",
        )
        assert source.queue.qsize() == 1


@pytest.mark.asyncio
async def test_get_content():
    """Tests the get content method."""

    async with create_jira_source() as source:
        with mock.patch("aiohttp.ClientSession.get", return_value=get_stream_reader()):
            with mock.patch(
                "aiohttp.StreamReader.iter_chunked",
                return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
            ):
                response = await source.get_content(
                    issue_key="TP-1",
                    attachment=MOCK_ATTACHMENT[0],
                    doit=True,
                )
                assert response == EXPECTED_CONTENT


@pytest.mark.asyncio
async def test_get_content_with_text_extraction_enabled_adds_body():
    """Tests the get content method."""
    with (
        patch(
            "connectors_sdk.content_extraction.ContentExtraction.extract_text",
            return_value=RESPONSE_CONTENT,
        ),
        patch(
            "connectors_sdk.content_extraction.ContentExtraction.get_extraction_config",
            return_value={"host": "http://localhost:8090"},
        ),
    ):
        async with create_jira_source(use_text_extraction_service=True) as source:
            with mock.patch(
                "aiohttp.ClientSession.get", return_value=get_stream_reader()
            ):
                with mock.patch(
                    "aiohttp.StreamReader.iter_chunked",
                    return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
                ):
                    response = await source.get_content(
                        issue_key="TP-1",
                        attachment=MOCK_ATTACHMENT[0],
                        doit=True,
                    )
                    assert response == EXPECTED_CONTENT_EXTRACTED


@pytest.mark.asyncio
async def test_get_content_with_upper_extension():
    """Tests the get content method."""

    async with create_jira_source() as source:
        with mock.patch("aiohttp.ClientSession.get", return_value=get_stream_reader()):
            with mock.patch(
                "aiohttp.StreamReader.iter_chunked",
                return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
            ):
                attachment = copy(EXPECTED_ATTACHMENT)
                attachment["filename"] = "testfile.TXT"

                response = await source.get_content(
                    issue_key="TP-1",
                    attachment=MOCK_ATTACHMENT[0],
                    doit=True,
                )
                assert response == EXPECTED_CONTENT


@pytest.mark.asyncio
async def test_get_content_when_filesize_is_large():
    """Tests the get content method for file size greater than max limit."""

    async with create_jira_source() as source:
        with mock.patch("aiohttp.ClientSession.get", return_value=get_stream_reader()):
            with mock.patch(
                "aiohttp.StreamReader.iter_any",
                return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
            ):
                attachment = copy(MOCK_ATTACHMENT[0])
                attachment["size"] = 23000000

                response = await source.get_content(
                    issue_key="TP-1",
                    attachment=attachment,
                    doit=True,
                )
                assert response is None


@pytest.mark.asyncio
async def test_get_content_for_unsupported_filetype():
    """Tests the get content method for file type is not supported."""

    async with create_jira_source() as source:
        with mock.patch("aiohttp.ClientSession.get", return_value=get_stream_reader()):
            with mock.patch(
                "aiohttp.StreamReader.iter_any",
                return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
            ):
                attachment = copy(EXPECTED_ATTACHMENT)
                attachment["filename"] = "testfile.xyz"

                response = await source.get_content(
                    issue_key="TP-1",
                    attachment=attachment,
                    doit=True,
                )
                assert response is None


@pytest.mark.asyncio
async def test_get_consumer():
    """Test _get_consumer method"""
    async with create_jira_source() as source:
        source.tasks = 3
        await source.queue.put((EXPECTED_PROJECT[0], None))
        await source.queue.put(("FINISHED"))
        await source.queue.put((EXPECTED_ISSUE, None))
        await source.queue.put(("FINISHED"))
        await source.queue.put((EXPECTED_ATTACHMENT, None))
        await source.queue.put(("FINISHED"))

        items = []
        async for item, _ in source._consumer():
            items.append(item)

        assert items == [EXPECTED_PROJECT[0], EXPECTED_ISSUE, EXPECTED_ATTACHMENT]


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
async def test_get_docs():
    """Test _get_docs method"""
    async with create_jira_source() as source:
        source.jira_client.projects = ["*"]
        source.get_content = Mock(return_value=EXPECTED_CONTENT)

        EXPECTED_RESPONSES = [
            EXPECTED_ISSUE,
            EXPECTED_ISSUE_TYPE_BUG,
            EXPECTED_ATTACHMENT,
            EXPECTED_ATTACHMENT_FOR_BUG,
            *EXPECTED_PROJECT,
        ]
        with mock.patch.object(
            source.jira_client._get_session(), "get", side_effect=side_effect_function
        ):
            async for item, _ in source.get_docs():
                assert item in EXPECTED_RESPONSES


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [JIRA_SERVER, JIRA_DATA_CENTER])
async def test_get_issues_for_jql_uses_deprecated_v2_search_for_server(data_source):
    """Server/Data Center lack rest/api/3/search/jql, so issue searches must fall back
    to the deprecated offset-based rest/api/2/search endpoint paginated via startAt."""
    requested_urls = []

    def server_side_effect(url, ssl):
        requested_urls.append(url)
        if "startAt=0" in url:
            return get_json_mock(mock_response={"issues": [MOCK_ISSUE], "total": 150})
        return get_json_mock(
            mock_response={"issues": [MOCK_ISSUE_TYPE_BUG], "total": 150}
        )

    async with create_jira_source(data_source=data_source) as source:
        with mock.patch.object(
            source.jira_client._get_session(), "get", side_effect=server_side_effect
        ):
            issues = [
                issue
                async for issue in source.jira_client.get_issues_for_jql(
                    jql="key IS NOT EMPTY"
                )
            ]

    assert (
        f"{HOST_URL}/rest/api/2/search?jql=key%20IS%20NOT%20EMPTY&fields=*all&maxResults=100&startAt=0"
        in requested_urls
    )
    assert (
        f"{HOST_URL}/rest/api/2/search?jql=key%20IS%20NOT%20EMPTY&fields=*all&maxResults=100&startAt=100"
        in requested_urls
    )
    assert all("rest/api/3/search/jql" not in url for url in requested_urls)
    # get_issues_for_jql yields only keys.
    assert issues == [MOCK_ISSUE["key"], MOCK_ISSUE_TYPE_BUG["key"]]


@pytest.mark.asyncio
@pytest.mark.parametrize("total, expected_pages", [(100, 1), (200, 2), (201, 3)])
async def test_offset_pagination_stops_after_the_last_page(total, expected_pages):
    """A total that is an exact multiple of the page size must not trigger a request
    for an empty page past the end."""
    requested_urls = []

    def server_side_effect(url, ssl):
        requested_urls.append(url)
        return get_json_mock(mock_response={"issues": [MOCK_ISSUE], "total": total})

    async with create_jira_source(data_source=JIRA_SERVER) as source:
        with mock.patch.object(
            source.jira_client._get_session(), "get", side_effect=server_side_effect
        ):
            _ = [
                issue
                async for issue in source.jira_client.get_issues_for_jql(
                    jql="key IS NOT EMPTY"
                )
            ]

    assert [url.rsplit("startAt=", 1)[1] for url in requested_urls] == [
        str(page * 100) for page in range(expected_pages)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [JIRA_SERVER, JIRA_DATA_CENTER])
async def test_get_issues_for_jql_none_uses_catch_all_for_server(data_source):
    """jql=None on Server/Data Center must fall back to the "key IS NOT EMPTY" catch-all,
    consistent with Cloud, instead of formatting the literal string "None" into the URL."""
    requested_urls = []

    def server_side_effect(url, ssl):
        requested_urls.append(url)
        return get_json_mock(mock_response={"issues": [MOCK_ISSUE], "total": 1})

    async with create_jira_source(data_source=data_source) as source:
        with mock.patch.object(
            source.jira_client._get_session(), "get", side_effect=server_side_effect
        ):
            _ = [
                issue async for issue in source.jira_client.get_issues_for_jql(jql=None)
            ]

    assert (
        f"{HOST_URL}/rest/api/2/search?jql=key%20IS%20NOT%20EMPTY&fields=*all&maxResults=100&startAt=0"
        in requested_urls
    )
    assert all("jql=None" not in url for url in requested_urls)


@pytest.mark.asyncio
async def test_get_issues_for_jql_uses_cursor_based_v3_search_for_cloud():
    """Jira Cloud must keep using the cursor-based rest/api/3/search/jql endpoint."""
    requested_urls = []

    def cloud_side_effect(url, ssl):
        requested_urls.append(url)
        return get_json_mock(mock_response={"issues": [MOCK_ISSUE]})

    async with create_jira_source(data_source=JIRA_CLOUD) as source:
        with mock.patch.object(
            source.jira_client._get_session(), "get", side_effect=cloud_side_effect
        ):
            issues = [
                issue
                async for issue in source.jira_client.get_issues_for_jql(
                    jql="key IS NOT EMPTY"
                )
            ]

    assert (
        f"{HOST_URL}/rest/api/3/search/jql?jql=key%20IS%20NOT%20EMPTY&fields=*all&maxResults=100"
        in requested_urls
    )
    assert all("rest/api/2/search" not in url for url in requested_urls)
    # get_issues_for_jql yields only keys.
    assert issues == [MOCK_ISSUE["key"]]


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [JIRA_CLOUD, JIRA_SERVER])
@pytest.mark.parametrize(
    "jql",
    [
        'project = "R&D" AND summary ~ "C#"',
        'summary ~ "a+b" ORDER BY key',
        'summary ~ "100%"',
    ],
)
async def test_get_issues_for_jql_encodes_the_query(data_source, jql):
    """The JQL from an advanced sync rule must reach Jira intact, even when it contains
    characters that have a meaning in a URL ("&", "#", "+", "%")."""
    requested_urls = []

    def side_effect(url, ssl):
        requested_urls.append(url)
        return get_json_mock(mock_response={"issues": [MOCK_ISSUE], "total": 1})

    async with create_jira_source(data_source=data_source) as source:
        with mock.patch.object(
            source.jira_client._get_session(), "get", side_effect=side_effect
        ):
            _ = [
                issue async for issue in source.jira_client.get_issues_for_jql(jql=jql)
            ]

    assert len(requested_urls) == 1
    query = parse_qs(urlsplit(requested_urls[0]).query)
    assert query["jql"] == [jql]
    assert query["fields"] == ["*all"]


@pytest.mark.parametrize(
    "filtering, expected_docs",
    [
        (
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [{"query": "type=task"}, {"query": "type=bug"}]
                    }
                }
            ),
            [
                EXPECTED_ISSUE,
                EXPECTED_ATTACHMENT,
                EXPECTED_ISSUE_TYPE_BUG,
                EXPECTED_ATTACHMENT_TYPE_BUG,
            ],
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules(filtering, expected_docs):
    async with create_jira_source() as source:
        source.get_content = Mock(return_value=EXPECTED_ATTACHMENT_TYPE_BUG)

        yielded_docs = []
        with mock.patch.object(
            source.jira_client._get_session(), "get", side_effect=side_effect_function
        ):
            async for item, _ in source.get_docs(filtering):
                yielded_docs.append(item)
        assert yielded_docs == expected_docs


@pytest.mark.asyncio
async def test_get_access_control_dls_disabled():
    async with create_jira_source() as source:
        source._dls_enabled = MagicMock(return_value=False)

        access_control_list = []
        async for access_control in source.get_access_control():
            access_control_list.append(access_control)

        assert len(access_control_list) == 0


@pytest.mark.asyncio
@freeze_time("2023-01-24T04:07:19")
async def test_get_access_control_dls_enabled():
    mock_users = [
        {
            # Indexable: The user is active and atlassian user.
            "self": "url1",
            "accountId": "607194d6bc3c3f006f4c35d6",
            "accountType": "atlassian",
            "displayName": "user1",
            "locale": "en-US",
            "emailAddress": "user1@dummy-domain.com",
            "active": True,
        },
        {
            # Non-Indexable: The user is no longer active.
            "self": "url2",
            "accountId": "607194d6bc3c3f006f4c35d7",
            "accountType": "atlassian",
            "displayName": "user2",
            "locale": "en-US",
            "emailAddress": "user2@dummy-domain.com",
            "active": False,
        },
        {
            # Non-Indexable: User account type is app; it must be atlassian.
            "self": "url2",
            "accountId": "607194d6bc3c3f006f4c35d7",
            "accountType": "app",
            "displayName": "user2",
            "active": False,
        },
        {
            # Non-Indexable: Personal information about user is missing.
            "accountId": "607194d6bc3c3f006f4c35d7",
            "accountType": "app",
            "displayName": "user2",
            "active": False,
        },
    ]

    mock_user1 = {
        "self": "url1",
        "accountId": "607194d6bc3c3f006f4c35d6",
        "accountType": "atlassian",
        "displayName": "user1",
        "active": True,
        "emailAddress": "user1.test@gmail.com",
        "locale": "US",
        "groups": {
            "size": 1,
            "items": [
                {
                    "name": "group1",
                    "groupId": "607194d6bc3c3f006f4c35d8",
                }
            ],
        },
        "applicationRoles": {
            "size": 0,
            "items": [
                {
                    "name": "role1",
                    "key": "607194d6bc3c3f006f4c35d9",
                }
            ],
        },
    }

    expected_user_doc = {
        "_id": "607194d6bc3c3f006f4c35d6",
        "identity": {
            "account_id": "account_id:607194d6bc3c3f006f4c35d6",
            "display_name": "name:user1",
            "email_address": "email_address:user1.test@gmail.com",
            "locale": "locale:US",
        },
        "created_at": "2023-01-24T04:07:19+00:00",
        "query": {
            "template": {
                "params": {
                    "access_control": [
                        "account_id:607194d6bc3c3f006f4c35d6",
                        "group_id:607194d6bc3c3f006f4c35d8",
                        "role_key:607194d6bc3c3f006f4c35d9",
                    ]
                },
                "source": DLS_QUERY,
            },
        },
    }

    async with create_jira_source() as source:
        source._dls_enabled = MagicMock(return_value=True)

        source.atlassian_access_control.fetch_all_users = AsyncIterator([mock_users])
        source.atlassian_access_control.fetch_user = AsyncIterator([mock_user1])

        user_documents = []
        async for user_doc in source.get_access_control():
            user_documents.append(user_doc)

        assert expected_user_doc in user_documents


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
async def test_get_docs_with_dls_enabled():
    expected_projects_with_access_controls = [
        project
        | {
            "_allow_access_control": [
                "account_id:607194d6bc3c3f006f4c35d6",
                "name:user1",
            ]
        }
        for project in copy(EXPECTED_PROJECT)
    ]

    EXPECTED_RESPONSES = [
        copy(EXPECTED_ISSUE)
        | {
            "_allow_access_control": [
                "account_id:5ff5815e34847e0069fedee3",
                "account_id:user-1",
                "group_id:d614bbb8-703d-4d41-a51a-0c3cfcef9318",
                "name:Test-User",
            ]
        },
        copy(EXPECTED_ISSUE_TYPE_BUG)
        | {
            "_allow_access_control": [
                "account_id:5ff5815e34847e0069fedee3",
                "group_id:d614bbb8-703d-4d41-a51a-0c3cfcef9318",
                "name:Test-User",
            ]
        },
        copy(EXPECTED_ATTACHMENT)
        | {
            "_allow_access_control": [
                "account_id:5ff5815e34847e0069fedee3",
                "account_id:user-1",
                "group_id:d614bbb8-703d-4d41-a51a-0c3cfcef9318",
                "name:Test-User",
            ]
        },
        copy(EXPECTED_ATTACHMENT_FOR_BUG)
        | {
            "_allow_access_control": [
                "account_id:5ff5815e34847e0069fedee3",
                "group_id:d614bbb8-703d-4d41-a51a-0c3cfcef9318",
                "name:Test-User",
            ]
        },
        *expected_projects_with_access_controls,
    ]

    async with create_jira_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.jira_client.projects = ["*"]
        source.get_content = Mock(return_value=EXPECTED_CONTENT)

        with mock.patch.object(
            source.jira_client._get_session(), "get", side_effect=side_effect_function
        ):
            async for item, _ in source.get_docs():
                item.get(ACCESS_CONTROL, []).sort()
                assert item in EXPECTED_RESPONSES


def _listing_error(status_code):
    """The error a Jira request raises: an HTTP status, or None for a request that
    got no response at all."""
    if status_code is None:
        return aiohttp.ServerDisconnectedError()
    return ClientResponseError(
        request_info=aiohttp.RequestInfo(
            url=HOST_URL, method="GET", headers=None, real_url=HOST_URL
        ),
        history=(),
        status=status_code,
        headers={"Retry-After": "0"},
    )


def _expected_listing_error(status_code):
    return {
        None: aiohttp.ServerDisconnectedError,
        404: NotFound,
        429: ThrottledError,
        500: InternalServerError,
    }.get(status_code, ClientResponseError)


def _is_second_issues_page(url):
    return "nextPageToken=" in url or "startAt=100" in url


def _issues_page(url):
    if _is_second_issues_page(url):
        return {"issues": [MOCK_ISSUE_TYPE_BUG], "total": 150}
    return {"issues": [MOCK_ISSUE], "total": 150, "nextPageToken": "token_123"}


def _issue_search_failing_on(failing_page, status_code):
    def get(url, ssl):
        is_second_page = _is_second_issues_page(url)
        if (failing_page == 2) == is_second_page:
            raise _listing_error(status_code)
        return get_json_mock(mock_response=_issues_page(url))

    return get


async def _list_issue_keys(source, issue_keys):
    async for issue_key in source.jira_client.get_issues_for_jql(
        jql="key IS NOT EMPTY"
    ):
        issue_keys.append(issue_key)


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [JIRA_CLOUD, JIRA_SERVER])
@pytest.mark.parametrize("status_code", [400, 403, 404, 429, 500, 503, None])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_issues_for_jql_raises_when_a_later_page_fails(
    data_source, status_code
):
    """Once the first page of an issue search was yielded, a failed page must fail
    the search. Ending it early would make a full sync delete the remaining issues."""
    async with create_jira_source(data_source=data_source) as source:
        issue_keys = []
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=_issue_search_failing_on(2, status_code),
        ):
            with pytest.raises(_expected_listing_error(status_code)):
                await _list_issue_keys(source, issue_keys)

    assert issue_keys == [MOCK_ISSUE["key"]]


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [JIRA_CLOUD, JIRA_SERVER])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_issues_for_jql_raises_when_a_page_body_is_incomplete(data_source):
    def get(url, ssl):
        if not _is_second_issues_page(url):
            return get_json_mock(mock_response=_issues_page(url))
        broken_page = AsyncMock()
        broken_page.json.side_effect = aiohttp.ClientPayloadError(
            "Response payload is not completed"
        )
        response = AsyncMock()
        response.__aenter__ = AsyncMock(return_value=broken_page)
        return response

    async with create_jira_source(data_source=data_source) as source:
        issue_keys = []
        with patch("aiohttp.ClientSession.get", side_effect=get):
            with pytest.raises(aiohttp.ClientPayloadError):
                await _list_issue_keys(source, issue_keys)

    assert issue_keys == [MOCK_ISSUE["key"]]


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [JIRA_CLOUD, JIRA_SERVER])
@pytest.mark.parametrize("status_code", [401, 429, 500, 503, None])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_issues_for_jql_raises_when_the_first_page_fails(
    data_source, status_code
):
    async with create_jira_source(data_source=data_source) as source:
        issue_keys = []
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=_issue_search_failing_on(1, status_code),
        ):
            with pytest.raises(_expected_listing_error(status_code)):
                await _list_issue_keys(source, issue_keys)

    assert issue_keys == []


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [JIRA_CLOUD, JIRA_SERVER])
@pytest.mark.parametrize("status_code", [400, 403, 404])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_issues_for_jql_skips_a_search_that_cannot_be_read(
    data_source, status_code
):
    """A query Jira rejects, or one the account may not run, is still skipped with a
    warning when its first page fails."""
    async with create_jira_source(data_source=data_source) as source:
        issue_keys = []
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=_issue_search_failing_on(1, status_code),
        ):
            await _list_issue_keys(source, issue_keys)

    assert issue_keys == []


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_docs_raises_when_the_issue_listing_fails():
    """A failed issue search page must fail the sync, not end it as completed with
    only the issues listed before the failure."""
    second_page = (
        f"{HOST_URL}/rest/api/3/search/jql?jql=key%20IS%20NOT%20EMPTY"
        "&fields=*all&maxResults=100&nextPageToken=token_123"
    )

    def get(url, ssl):
        if url == second_page:
            raise _listing_error(503)
        return side_effect_function(url, ssl)

    async with create_jira_source() as source:
        source.jira_client.projects = ["*"]
        source.get_content = Mock(return_value=EXPECTED_CONTENT)

        yielded_docs = []
        with patch("aiohttp.ClientSession.get", side_effect=get):
            with pytest.raises(ClientResponseError):
                async for item, _ in source.get_docs():
                    yielded_docs.append(item)

    assert EXPECTED_ISSUE in yielded_docs
    assert EXPECTED_ISSUE_TYPE_BUG not in yielded_docs


ISSUE_URL = f"{HOST_URL}/rest/api/2/issue/TP-1"
PROJECTS_URL = f"{HOST_URL}/rest/api/2/project?expand=description,lead,url"
MYSELF_URL = f"{HOST_URL}/rest/api/2/myself"


async def _get_docs_failing_on(failing_url, status_code, yielded_docs):
    def get(url, ssl):
        if url == failing_url:
            raise _listing_error(status_code)
        return side_effect_function(url, ssl)

    async with create_jira_source() as source:
        source.jira_client.projects = ["*"]
        source.get_content = Mock(return_value=EXPECTED_CONTENT)

        with patch("aiohttp.ClientSession.get", side_effect=get):
            async for item, _ in source.get_docs():
                yielded_docs.append(item)


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [401, 429, 500, 503, None])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_docs_raises_when_an_issue_cannot_be_fetched(status_code):
    """An issue that was listed but could not be fetched must fail the sync. Skipping
    it would make a full sync delete the issue and its attachments."""
    yielded_docs = []
    with pytest.raises(_expected_listing_error(status_code)):
        await _get_docs_failing_on(ISSUE_URL, status_code, yielded_docs)

    assert EXPECTED_ISSUE not in yielded_docs
    assert EXPECTED_ISSUE_TYPE_BUG in yielded_docs


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [403, 404])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_docs_skips_an_issue_that_is_no_longer_available(status_code):
    """An issue deleted or restricted after it was listed is left out of the sync."""
    yielded_docs = []
    await _get_docs_failing_on(ISSUE_URL, status_code, yielded_docs)

    assert EXPECTED_ISSUE not in yielded_docs
    assert EXPECTED_ISSUE_TYPE_BUG in yielded_docs


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
@pytest.mark.parametrize("failing_url", [MYSELF_URL, PROJECTS_URL])
@pytest.mark.parametrize("status_code", [401, 403, 404, 429, 500, 503, None])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_docs_raises_when_the_projects_cannot_be_fetched(
    failing_url, status_code
):
    yielded_docs = []
    with pytest.raises(_expected_listing_error(status_code)):
        await _get_docs_failing_on(failing_url, status_code, yielded_docs)

    assert EXPECTED_ISSUE in yielded_docs


@pytest.mark.asyncio
async def test_put_issue_without_attachment_field():
    """An issue whose response has no "attachment" field is indexed without
    attachments, and does not fail the sync."""
    issue = copy(MOCK_ISSUE)
    issue["fields"] = {
        key: value for key, value in MOCK_ISSUE["fields"].items() if key != "attachment"
    }

    async with create_jira_source() as source:
        source.custom_fields = {}
        source.jira_client.get_issues_for_issue_key = Mock(
            return_value=AsyncIterator([issue])
        )

        await source._put_issue(issue_key=issue["key"])

        items = []
        while not source.queue.empty():
            _, item = await source.queue.get()
            items.append(item)

    assert [doc["Key"] for doc, _ in items[:-1]] == [issue["key"]]
    assert items[-1] == "FINISHED"
