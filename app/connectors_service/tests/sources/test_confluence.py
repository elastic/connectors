#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Confluence database source class methods"""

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
from connectors.sources.atlassian.confluence import (
    ConfluenceClient,
    ConfluenceDataSource,
)
from connectors.sources.atlassian.confluence.client import (
    BadRequest,
    ContentRestrictionFetchError,
    Forbidden,
    InternalServerError,
    InvalidConfluenceDataSourceTypeError,
    NotFound,
    ThrottledError,
    Unauthorized,
)
from connectors.sources.atlassian.confluence.constants import (
    CONFLUENCE_CLOUD,
    CONFLUENCE_DATA_CENTER,
    CONFLUENCE_SERVER,
    CONTENT_QUERY_CLOUD,
    CONTENT_QUERY_DATA_CENTER,
    DATA_CENTER_BASIC_AUTH,
    DATA_CENTER_PERSONAL_ACCESS_TOKEN,
    LIMIT,
    SPACE_QUERY_CLOUD,
    SPACE_QUERY_DATA_CENTER,
)
from connectors.utils import ssl_context
from tests.commons import AsyncIterator
from tests.sources.support import create_source

ADVANCED_SNIPPET = "advanced_snippet"
HOST_URL = "http://127.0.0.1:9696"
EXCEPTION_MESSAGE = "Something went wrong"
CONTENT_QUERY = "limit=1&expand=children.attachment,history.lastUpdated,body.storage"
RESPONSE_SPACE = {
    "results": [
        {
            "id": 4554779,
            "name": "DEMO",
            "_links": {
                "webui": "/spaces/DM",
            },
        }
    ],
    "start": 0,
    "limit": 1,
    "size": 1,
    "_links": {},
}

SPACE = {
    "id": 4554779,
    "name": "DEMO",
    "key": "DM",
    "_links": {
        "webui": "/spaces/DM",
    },
    "permissions": [
        {
            "id": 1,
            "subjects": {
                "group": {
                    "results": [
                        {
                            "type": "group",
                            "name": "group1",
                            "id": "group_id_1",
                        }
                    ],
                    "size": 1,
                },
            },
            "operation": {"operation": "read", "targetType": "space"},
        }
    ],
    "history": {
        "lastUpdated": {"when": "2023-01-24T04:07:19.672Z"},
        "createdDate": "2023-01-03T09:24:50.633Z",
        "createdBy": {"publicName": "user1"},
    },
}

RESPONSE_PAGE = {
    "results": [
        {
            "id": 4779,
            "title": "ES-scrum",
            "type": "page",
            "history": {
                "lastUpdated": {"when": "2023-01-24T04:07:19.672Z"},
                "createdDate": "2023-01-03T09:24:50.633Z",
                "createdBy": {"publicName": "user1"},
            },
            "children": {"attachment": {"size": 2}},
            "body": {"storage": {"value": "This is a test page"}},
            "space": {"name": "DEMO"},
            "_links": {
                "webui": "/spaces/~1234abc/pages/4779/ES-scrum",
            },
            "ancestors": [{"title": "parent_title"}],
        }
    ],
    "start": 0,
    "limit": 1,
    "size": 1,
    "_links": {},
}

RESPONSE_PAGE_WITH_HTML = {
    "results": [
        {
            "id": 4779,
            "title": "ES-scrum",
            "type": "page",
            "history": {
                "lastUpdated": {"when": "2023-01-24T04:07:19.672Z"},
                "createdDate": "2023-01-03T09:24:50.633Z",
                "createdBy": {"publicName": "user1"},
            },
            "children": {"attachment": {"size": 2}},
            "body": {"storage": {"value": "<p>This is a test page</p>"}},
            "space": {"name": "DEMO"},
            "_links": {
                "webui": "/spaces/~1234abc/pages/4779/ES-scrum",
            },
            "ancestors": [{"title": "parent_title"}],
        }
    ],
    "start": 0,
    "limit": 1,
    "size": 1,
    "_links": {},
}

EXPECTED_PAGE = {
    "_id": "4779",
    "type": "page",
    "_timestamp": "2023-01-24T04:07:19.672Z",
    "title": "ES-scrum",
    "ancestors": [{"title": "parent_title"}],
    "body": "This is a test page",
    "space": "DEMO",
    "url": f"{HOST_URL}/spaces/~1234abc/pages/4779/ES-scrum",
    "labels": [None],
    "author": "user1",
    "createdDate": "2023-01-03T09:24:50.633Z",
}

EXPECTED_SPACE = {
    "_id": 4554779,
    "type": "Space",
    "title": "DEMO",
    "_timestamp": "2024-04-02T09:53:15.818621+00:00",
    "url": "http://127.0.0.1:9696/spaces/DM",
    "createdDate": "2023-01-03T09:24:50.633Z",
    "author": "user1",
    "key": "DM",
}

RESPONSE_ATTACHMENT = {
    "results": [
        {
            "id": "att3637249",
            "title": "demo.py",
            "type": "attachment",
            "version": {"when": "2023-01-03T09:24:50.633Z"},
            "history": {"createdDate": "2023-01-03T09:24:50.633Z"},
            "extensions": {"fileSize": 230},
            "_links": {
                "download": "/download/attachments/1113/demo.py?version=1&modificationDate=1672737890633&cacheVersion=1&api=v2",
                "webui": "/pages/viewpageattachments.action?pageId=1113&preview=demo.py",
            },
        }
    ],
    "start": 0,
    "limit": 1,
    "size": 1,
    "_links": {},
}

EXPECTED_ATTACHMENT = {
    "_id": "att3637249",
    "type": "attachment",
    "_timestamp": "2023-01-03T09:24:50.633Z",
    "title": "demo.py",
    "size": 230,
    "space": "DEMO",
    "page": "ES-scrum",
    "url": f"{HOST_URL}/pages/viewpageattachments.action?pageId=1113&preview=demo.py",
    "createdDate": "2023-01-03T09:24:50.633Z",
}

RESPONSE_CONTENT = "# This is the dummy file"

RESPONSE_SPACE_KEYS = {
    "results": [
        {
            "id": 23456,
            "key": "DM",
        },
        {
            "id": 9876,
            "key": "ES",
        },
    ],
    "start": 0,
    "limit": 100,
    "size": 2,
    "_links": {},
}

EXPECTED_CONTENT = {
    "_id": "att3637249",
    "_timestamp": "2023-01-03T09:24:50.633Z",
    "_attachment": "IyBUaGlzIGlzIHRoZSBkdW1teSBmaWxl",
}

EXPECTED_CONTENT_EXTRACTED = {
    "_id": "att3637249",
    "_timestamp": "2023-01-03T09:24:50.633Z",
    "body": RESPONSE_CONTENT,
}

EXPECTED_BLOG = {
    "_id": 4779,
    "type": "blogpost",
    "_timestamp": "2023-01-24T04:07:19.672Z",
    "title": "demo-blog",
    "body": "This is a test blog",
    "space": "DEMO",
    "url": f"{HOST_URL}/spaces/~1234abc/blogposts/4779/demo-blog",
    "createdDate": "2023-01-03T09:24:50.633Z",
    "author": "user1",
}

EXPECTED_BLOG_ATTACHMENT = {
    "_id": "att3637249",
    "type": "attachment",
    "_timestamp": "2023-01-03T09:24:50.633Z",
    "title": "demo.py",
    "size": 230,
    "space": "DEMO",
    "blog": "demo-blog",
    "url": f"{HOST_URL}/pages/viewpageattachments.action?pageId=1113&preview=demo.py",
    "createdDate": "2023-01-03T09:24:50.633Z",
    "author": "user1",
}

RESPONSE_SEARCH_RESULT = {
    "results": [
        {
            "content": {
                "id": "983046",
                "type": "page",
                "space": {"name": "Software Development"},
                "body": {
                    "storage": {
                        "value": "Confluence Connector currently supports below objects for ingestion of data in ElasticSearch.\nBlogs\nAttachments\nPages\nSpaces",
                        "representation": "storage",
                        "embeddedContent": [],
                        "_expandable": {"content": "/rest/api/content/6455384"},
                    },
                },
                "history": {
                    "lastUpdated": {"when": "2023-01-24T04:07:19.672Z"},
                    "createdDate": "2023-01-03T09:24:50.633Z",
                    "createdBy": {"publicName": "user1", "username": "user1"},
                },
            },
            "title": "Product Details",
            "excerpt": "Confluence Connector currently supports below objects for ingestion of data in ElasticSearch.\nBlogs\nAttachments\nPages\nSpaces",
            "url": "/spaces/SD/pages/983046/Product+Details",
            "lastModified": "2022-12-19T13:06:18.000Z",
            "entityType": "content",
            "ancestors": [{"title": "page1"}],
        },
        {
            "content": {
                "id": "att4587521",
                "type": "attachment",
                "extensions": {
                    "mediaType": "application/pdf",
                    "fileSize": 1119256,
                },
                "space": {"name": "Software Development"},
                "body": {
                    "storage": {
                        "value": "",
                        "representation": "storage",
                        "embeddedContent": [],
                        "_expandable": {"content": "/rest/api/content"},
                    },
                },
                "container": {"type": "page", "title": "Product Details"},
                "_links": {"download": "/download/attachments/196717/Potential.pdf"},
                "history": {
                    "lastUpdated": {"when": "2023-01-24T04:07:19.672Z"},
                    "createdDate": "2023-01-03T09:24:50.633Z",
                    "createdBy": {"publicName": "user1", "username": "user1"},
                },
            },
            "title": "Potential.pdf",
            "excerpt": "Evaluation Overview",
            "url": "/pages/viewpageattachments.action?pageId=196717&preview=%2F196717%2F4587521%2FPotential.pdf",
            "lastModified": "2023-01-24T03:34:38.000Z",
            "entityType": "content",
            "ancestors": [],
        },
        {
            "space": {
                "id": "196612",
                "key": "SD",
                "type": "global",
                "history": {
                    "lastUpdated": {"when": "2023-01-24T04:07:19.672Z"},
                    "createdDate": "2023-01-03T09:24:50.633Z",
                    "createdBy": {"publicName": "user1", "username": "user1"},
                },
            },
            "title": "Software Development",
            "excerpt": "",
            "url": "/spaces/SD",
            "lastModified": "2022-12-13T09:49:01.000Z",
            "entityType": "space",
            "ancestors": [],
        },
    ]
}


EXPECTED_SEARCH_RESULT_FOR_FILTERING_CLOUD = [
    {
        "_id": "983046",
        "title": "Product Details",
        "_timestamp": "2022-12-19T13:06:18.000Z",
        "body": "Confluence Connector currently supports below objects for ingestion of data in ElasticSearch.\nBlogs\nAttachments\nPages\nSpaces",
        "type": "page",
        "space": "Software Development",
        "url": f"{HOST_URL}/spaces/SD/pages/983046/Product+Details",
        "createdDate": "2023-01-03T09:24:50.633Z",
        "author": "user1",
    },
    {
        "_id": "att4587521",
        "title": "Potential.pdf",
        "_timestamp": "2023-01-24T03:34:38.000Z",
        "type": "attachment",
        "url": f"{HOST_URL}/pages/viewpageattachments.action?pageId=196717&preview=%2F196717%2F4587521%2FPotential.pdf",
        "space": "Software Development",
        "size": 1119256,
        "page": "Product Details",
        "createdDate": "2023-01-03T09:24:50.633Z",
        "author": "user1",
    },
    {
        "_id": "196612",
        "title": "Software Development",
        "_timestamp": "2022-12-13T09:49:01.000Z",
        "body": None,
        "type": "space",
        "url": f"{HOST_URL}/spaces/SD",
        "createdDate": "2023-01-03T09:24:50.633Z",
        "author": "user1",
    },
]


EXPECTED_SEARCH_RESULT_FOR_FILTERING_DATA_CENTER = [
    {
        "_id": "983046",
        "title": "Product Details",
        "_timestamp": "2022-12-19T13:06:18.000Z",
        "body": "Confluence Connector currently supports below objects for ingestion of data in ElasticSearch.\nBlogs\nAttachments\nPages\nSpaces",
        "type": "page",
        "url": f"{HOST_URL}/spaces/SD/pages/983046/Product+Details",
        "space": "Software Development",
        "createdDate": "2023-01-03T09:24:50.633Z",
        "author": "user1",
    },
    {
        "_id": "att4587521",
        "title": "Potential.pdf",
        "_timestamp": "2023-01-24T03:34:38.000Z",
        "type": "attachment",
        "url": f"{HOST_URL}/pages/viewpageattachments.action?pageId=196717&preview=%2F196717%2F4587521%2FPotential.pdf",
        "space": "Software Development",
        "size": 1119256,
        "page": "Product Details",
        "createdDate": "2023-01-03T09:24:50.633Z",
        "author": "user1",
    },
    {
        "_id": "196612",
        "title": "Software Development",
        "_timestamp": "2022-12-13T09:49:01.000Z",
        "body": None,
        "type": "space",
        "url": f"{HOST_URL}/spaces/SD",
    },
]


SPACE_PERMISSION_RESPONSE = [
    {
        "id": 1,
        "subjects": {
            "group": {
                "results": [
                    {
                        "type": "group",
                        "name": "group1",
                        "id": "group_id_1",
                    }
                ],
                "size": 1,
            },
        },
        "operation": {"operation": "read", "targetType": "space"},
    },
]
PAGE_PERMISSION_RESPONSE = [
    {
        "id": 1,
        "subjects": {
            "group": {
                "results": [
                    {
                        "type": "group",
                        "name": "group2",
                        "id": "group_id_2",
                    }
                ],
                "size": 1,
            },
        },
        "operation": {"operation": "read", "targetType": "page"},
    },
]
BLOG_POST_PERMISSION_RESPONSE = [
    {
        "id": 1,
        "subjects": {
            "group": {
                "results": [
                    {
                        "type": "group",
                        "name": "group2",
                        "id": "group_id_2",
                    }
                ],
                "size": 1,
            },
        },
        "operation": {"operation": "read", "targetType": "blogpost"},
    },
]
PAGE_RESTRICTION_RESPONSE = {
    "user": {
        "results": [
            {
                "type": "known",
                "accountId": "user_id_4",
                "accountType": "atlassian",
                "displayName": "user_4",
            },
            {
                "type": "known",
                "accountId": "user_id_5",
                "accountType": "atlassian",
                "displayName": "user_5",
            },
        ],
        "size": 2,
    },
    "group": {"results": [], "size": 0},
}

CLOUD_INHERITED_RESTRICTION_RESPONSE = {
    "operation": "read",
    "restrictions": {
        "user": {
            "results": [
                {
                    "type": "known",
                    "accountType": "atlassian",
                    "accountId": "user_id_9",
                }
            ],
            "size": 1,
        },
        "group": {
            "results": [
                {"type": "group", "name": "group-admin", "id": "group_id_admin"},
                {"type": "group", "name": "group-power", "id": "group_id_power"},
            ],
            "size": 2,
        },
    },
}
DATA_CENTER_INHERITED_RESTRICTION_RESPONSE = {
    "operation": "read",
    "restrictions": {
        "user": {
            "results": [{"type": "known", "username": "restricted_user"}],
            "size": 1,
        },
        "group": {
            "results": [
                {"type": "group", "name": "group-admin"},
                {"type": "group", "name": "group-power-user"},
            ],
            "size": 2,
        },
    },
}
EMPTY_RESTRICTION_RESPONSE = {
    "operation": "read",
    "restrictions": {
        "user": {"results": [], "size": 0},
        "group": {"results": [], "size": 0},
    },
}
# Parent: admin, power, standard — used for intersection tests.
CLOUD_PARENT_RESTRICTION_RESPONSE = {
    "operation": "read",
    "restrictions": {
        "user": {"results": [], "size": 0},
        "group": {
            "results": [
                {"type": "group", "name": "group-admin", "id": "group_id_admin"},
                {"type": "group", "name": "group-power", "id": "group_id_power"},
                {"type": "group", "name": "group-standard", "id": "group_id_standard"},
            ],
            "size": 3,
        },
    },
}
# Grandparent / narrower layer: admin, power only.
CLOUD_GRANDPARENT_RESTRICTION_RESPONSE = {
    "operation": "read",
    "restrictions": {
        "user": {"results": [], "size": 0},
        "group": {
            "results": [
                {"type": "group", "name": "group-admin", "id": "group_id_admin"},
                {"type": "group", "name": "group-power", "id": "group_id_power"},
            ],
            "size": 2,
        },
    },
}
# Child layer adds Betty but drops standard relative to parent after ∩.
CLOUD_CHILD_RESTRICTION_RESPONSE = {
    "operation": "read",
    "restrictions": {
        "user": {
            "results": [
                {
                    "type": "known",
                    "accountType": "atlassian",
                    "accountId": "betty",
                }
            ],
            "size": 1,
        },
        "group": {
            "results": [
                {"type": "group", "name": "group-admin", "id": "group_id_admin"},
                {"type": "group", "name": "group-power", "id": "group_id_power"},
            ],
            "size": 2,
        },
    },
}

EXPECTED_QUERY_RESPONSE = {
    "content": {
        "id": "983041",
        "type": "page",
    },
    "title": "page 3",
    "excerpt": "page 3 excerpt",
    "url": "/spaces/space1/pages/983041/page+3",
    "entityType": "content",
    "lastModified": "2024-04-24T08:43:17.000Z",
}


@asynccontextmanager
async def create_confluence_source(
    use_text_extraction_service=False,
    data_source=CONFLUENCE_SERVER,
    data_center_auth_method=DATA_CENTER_BASIC_AUTH,
    data_center_username="admin",
    data_center_password="changeme",
    data_center_personal_access_token="dc-pat-token",
    confluence_url=HOST_URL,
):
    async with create_source(
        ConfluenceDataSource,
        data_source=data_source,
        username="admin",
        password="changeme",
        account_email="me@example.com",
        api_token="abc#123",
        data_center_auth_method=data_center_auth_method,
        data_center_username=data_center_username,
        data_center_password=data_center_password,
        data_center_personal_access_token=data_center_personal_access_token,
        confluence_url=confluence_url,
        spaces="*",
        ssl_enabled=False,
        use_document_level_security=False,
        use_text_extraction_service=use_text_extraction_service,
    ) as source:
        yield source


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


@pytest.mark.asyncio
async def test_validate_configuration_with_invalid_concurrent_downloads():
    """Test validate configuration method of BaseDataSource class with invalid concurrent downloads"""

    # Setup
    async with create_confluence_source() as source:
        source.configuration.get_field("concurrent_downloads").value = 100000
        # Execute
        with pytest.raises(ConfigurableFieldValueError):
            await source.validate_config()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "configs",
    [
        (
            # Confluence Server with blank dependent fields
            {
                "data_source": CONFLUENCE_SERVER,
                "username": "",
                "password": "",
                "account_email": "foo@bar.me",
                "api_token": "foo",
            }
        ),
        (
            # Confluence Data Center with blank dependent fields
            {
                "data_source": CONFLUENCE_DATA_CENTER,
                "data_center_auth_method": DATA_CENTER_BASIC_AUTH,
                "data_center_username": "",
                "data_center_password": "",
                "account_email": "foo@bar.me",
                "api_token": "foo",
            }
        ),
        (
            # Confluence Data Center PAT with blank token
            {
                "data_source": CONFLUENCE_DATA_CENTER,
                "data_center_auth_method": DATA_CENTER_PERSONAL_ACCESS_TOKEN,
                "data_center_personal_access_token": "",
                "account_email": "foo@bar.me",
                "api_token": "foo",
            }
        ),
        (
            # Confluence Cloud with blank dependent fields
            {
                "data_source": CONFLUENCE_CLOUD,
                "username": "foo",
                "password": "bar",
                "account_email": "",
                "api_token": "",
            }
        ),
    ],
)
async def test_validate_configuration_with_invalid_dependency_fields_raises_error(
    configs,
):
    # Setup
    async with create_confluence_source() as source:
        for k, v in configs.items():
            source.configuration.get_field(k).value = v
        # Execute
        with pytest.raises(ConfigurableFieldValueError):
            await source.validate_config()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "configs",
    [
        (
            # Confluence Server with blank non-dependent fields
            {
                "data_source": CONFLUENCE_SERVER,
                "username": "foo",
                "password": "bar",
                "account_email": "",
                "api_token": "",
            }
        ),
        (
            # Confluence Data Center with blank non-dependent fields
            {
                "data_source": CONFLUENCE_DATA_CENTER,
                "data_center_auth_method": DATA_CENTER_BASIC_AUTH,
                "data_center_username": "foo",
                "data_center_password": "bar",
                "account_email": "",
                "api_token": "",
            }
        ),
        (
            # Confluence Data Center PAT with blank basic auth fields
            {
                "data_source": CONFLUENCE_DATA_CENTER,
                "data_center_auth_method": DATA_CENTER_PERSONAL_ACCESS_TOKEN,
                "data_center_username": "",
                "data_center_password": "",
                "data_center_personal_access_token": "confluence-dc-pat",
                "account_email": "",
                "api_token": "",
            }
        ),
        (
            # Confluence Cloud with blank non-dependent fields
            {
                "data_source": CONFLUENCE_CLOUD,
                "username": "",
                "password": "",
                "account_email": "foo@bar.me",
                "api_token": "foobar",
            }
        ),
        (
            # SSL certificate not enabled (empty ssl_ca okay)
            {
                "username": "foo",
                "password": "bar",
                "ssl_enabled": False,
                "ssl_ca": "",
            }
        ),
    ],
)
async def test_validate_config_with_valid_dependency_fields_does_not_raise_error(
    configs,
):
    async with create_confluence_source() as source:
        source.confluence_client.ping = AsyncMock()
        for k, v in configs.items():
            source.configuration.get_field(k).value = v

        await source.validate_config()


@pytest.mark.asyncio
async def test_validate_config_when_ssl_enabled_and_ssl_ca_not_empty_does_not_raise_error():
    with patch.object(ssl, "create_default_context", return_value=MockSSL()):
        async with create_confluence_source() as source:
            source.confluence_client._get_session().get = AsyncMock()
            source.configuration.get_field("username").value = "foo"
            source.configuration.get_field("password").value = "foo"
            source.configuration.get_field("ssl_enabled").value = True
            source.configuration.get_field(
                "ssl_ca"
            ).value = (
                "-----BEGIN CERTIFICATE----- Certificate -----END CERTIFICATE-----"
            )
            await source.validate_config()


@pytest.mark.asyncio
async def test_tweak_bulk_options():
    """Test tweak_bulk_options method of BaseDataSource class"""

    # Setup
    async with create_confluence_source() as source:
        source.concurrent_downloads = 10
        options = {"concurrent_downloads": 5}

        # Execute
        source.tweak_bulk_options(options)

        assert options["concurrent_downloads"] == 10


@pytest.mark.asyncio
async def test_close_with_client_session():
    """Test close method for closing the existing session"""

    # Setup
    async with create_confluence_source() as source:
        source.confluence_client._get_session()

        # Execute
        await source.close()

        assert source.confluence_client.session is None


@pytest.mark.asyncio
async def test_close_without_client_session():
    """Test close method when the session does not exist"""
    # Setup
    async with create_confluence_source() as source:
        # Execute
        await source.close()

        assert source.confluence_client.session is None


@pytest.mark.asyncio
async def test_remote_validation_when_space_keys_are_valid():
    async with create_confluence_source() as source:
        source.spaces = ["DM", "ES"]
        source.confluence_client._get_session().get = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_SPACE_KEYS)
        )

        await source._remote_validation()


@pytest.mark.asyncio
async def test_remote_validation_when_space_keys_are_unavailable_then_raise_exception():
    async with create_confluence_source() as source:
        source.spaces = ["ES", "CS"]
        async_response = AsyncMock()
        async_response.json.return_value = RESPONSE_SPACE_KEYS

        with mock.patch(
            "connectors.sources.atlassian.confluence.ConfluenceClient.api_call",
            return_value=async_response,
        ):
            with pytest.raises(
                ConfigurableFieldValueError,
                match="Spaces 'CS' are not available. Available spaces are: 'DM, ES'",
            ):
                await source._remote_validation()


class MockSSL:
    """This class contains methods which returns dummy ssl context"""

    def load_verify_locations(self, cadata):
        """This method verify locations"""
        pass


@pytest.mark.parametrize(
    "field, data_source, auth_method",
    [
        ("confluence_url", "confluence_cloud", DATA_CENTER_BASIC_AUTH),
        ("account_email", "confluence_cloud", DATA_CENTER_BASIC_AUTH),
        ("api_token", "confluence_cloud", DATA_CENTER_BASIC_AUTH),
        ("username", "confluence_server", DATA_CENTER_BASIC_AUTH),
        ("password", "confluence_server", DATA_CENTER_BASIC_AUTH),
        ("data_center_username", "confluence_data_center", DATA_CENTER_BASIC_AUTH),
        ("data_center_password", "confluence_data_center", DATA_CENTER_BASIC_AUTH),
        (
            "data_center_personal_access_token",
            "confluence_data_center",
            DATA_CENTER_PERSONAL_ACCESS_TOKEN,
        ),
    ],
)
@pytest.mark.asyncio
async def test_validate_configuration_for_empty_fields(field, data_source, auth_method):
    async with create_confluence_source() as source:
        source.confluence_client.configuration.get_field(
            "data_source"
        ).value = data_source
        source.confluence_client.configuration.get_field(
            "data_center_auth_method"
        ).value = auth_method
        source.confluence_client.configuration.get_field(field).value = ""

        # Execute
        with pytest.raises(Exception):
            await source.validate_config()


@pytest.mark.asyncio
async def test_ping_with_ssl():
    """Test ping method of ConfluenceDataSource class with SSL"""

    # Execute
    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock()
        source.confluence_client.ssl_enabled = True
        source.confluence_client.certificate = (
            "-----BEGIN CERTIFICATE----- Certificate -----END CERTIFICATE-----"
        )

        # Execute
        with patch.object(ssl, "create_default_context", return_value=MockSSL()):
            source.confluence_client.ssl_ctx = ssl_context(
                certificate=source.confluence_client.certificate
            )
            await source.ping()


@pytest.mark.asyncio
@patch("aiohttp.ClientSession.get")
async def test_ping_for_failed_connection_exception(mock_get):
    """Tests the ping functionality when connection can not be established to Confluence."""

    # Setup
    async with create_confluence_source() as source:
        # Execute
        with patch.object(
            ConfluenceClient, "api_call", side_effect=Exception("Something went wrong")
        ):
            with pytest.raises(Exception):
                await source.ping()


@pytest.mark.asyncio
async def test_validate_configuration_for_ssl_enabled():
    """This function tests _validate_configuration when certification is empty and ssl is enabled"""
    # Setup
    async with create_confluence_source() as source:
        source.ssl_enabled = True

        # Execute
        with pytest.raises(Exception):
            source._validate_configuration()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_429_status():
    initial_response = ClientResponseError(None, None)
    initial_response.status = 429
    initial_response.message = "rate-limited"
    initial_response.headers = {"Retry-After": 0.1}

    payload = {"value": "Test rate limit"}
    retried_response = AsyncMock()
    retried_response.json.return_value = payload
    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock(
            side_effect=[initial_response, retried_response]
        )
        response = await source.confluence_client.api_call(
            url="http://localhost:1000/sample"
        )
        result = await response.json()

    assert result == payload


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_429_status_without_retry_after_header():
    payload = {"value": "Test rate limit"}
    async_mock_response = AsyncMock()
    async_mock_response.json.return_value = payload

    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock(
            return_value=async_mock_response
        )
        response = await source.confluence_client.api_call(
            url="http://localhost:1000/sample"
        )
        result = await response.json()

    assert result == payload


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_400_status():
    error = ClientResponseError(None, None)
    error.status = 400

    async with create_confluence_source() as source:
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=error,
        ):
            with pytest.raises(BadRequest):
                response = await source.confluence_client.api_call(
                    url="http://localhost:1000/err"
                )
                await response.json()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_401_status():
    error = ClientResponseError(None, None)
    error.status = 401

    async with create_confluence_source() as source:
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=error,
        ):
            with pytest.raises(Unauthorized):
                response = await source.confluence_client.api_call(
                    url="http://localhost:1000/err"
                )
                await response.json()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_403_status():
    error = ClientResponseError(None, None)
    error.status = 403

    async with create_confluence_source() as source:
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=error,
        ):
            with pytest.raises(Forbidden):
                response = await source.confluence_client.api_call(
                    url="http://localhost:1000/err"
                )
                await response.json()


@pytest.mark.asyncio
async def test_get_with_404_status():
    error = ClientResponseError(None, None)
    error.status = 404

    async with create_confluence_source() as source:
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=error,
        ):
            with pytest.raises(NotFound):
                response = await source.confluence_client.api_call(
                    url="http://localhost:1000/err"
                )
                await response.json()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_500_status():
    error = ClientResponseError(None, None)
    error.status = 500

    async with create_confluence_source() as source:
        with patch(
            "aiohttp.ClientSession.get",
            side_effect=error,
        ):
            with pytest.raises(InternalServerError):
                response = await source.confluence_client.api_call(
                    url="http://localhost:1000/err"
                )
                await response.json()


@freeze_time("2023-01-24T04:07:19")
@pytest.mark.asyncio
async def test_fetch_spaces():
    # Setup
    async with create_confluence_source() as source:
        async_response = AsyncMock()
        async_response.json.return_value = RESPONSE_SPACE

        source.confluence_client.api_call = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_SPACE)
        )
        async for response in source.confluence_client.fetch_spaces():
            assert response["id"] == EXPECTED_SPACE["_id"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data_source_type, expected_api_query",
    [
        (CONFLUENCE_CLOUD, SPACE_QUERY_CLOUD),
        (CONFLUENCE_DATA_CENTER, SPACE_QUERY_DATA_CENTER),
        (CONFLUENCE_SERVER, SPACE_QUERY_DATA_CENTER),
    ],
)
async def test_fetch_spaces_uses_correct_query_for_data_source_type(
    data_source_type, expected_api_query
):
    """fetch_spaces uses the DC/Server-safe query off Cloud (CONFSERVER-99908)."""
    async with create_confluence_source(data_source=data_source_type) as source:
        source.confluence_client.paginated_api_call = MagicMock(
            return_value=AsyncIterator([RESPONSE_SPACE])
        )

        async for _ in source.confluence_client.fetch_spaces():
            pass

        source.confluence_client.paginated_api_call.assert_called_once_with(
            url_name="space",
            api_query=expected_api_query,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data_source_type, expected_api_query",
    [
        (CONFLUENCE_CLOUD, SPACE_QUERY_CLOUD),
        (CONFLUENCE_DATA_CENTER, SPACE_QUERY_DATA_CENTER),
        (CONFLUENCE_SERVER, SPACE_QUERY_DATA_CENTER),
    ],
)
async def test_remote_validation_uses_correct_query_for_data_source_type(
    data_source_type, expected_api_query
):
    """_remote_validation uses the DC/Server-safe query off Cloud (CONFSERVER-99908)."""
    async with create_confluence_source(data_source=data_source_type) as source:
        source.spaces = ["DM"]
        source.confluence_client.ping = AsyncMock()
        source.confluence_client.paginated_api_call = MagicMock(
            return_value=AsyncIterator([RESPONSE_SPACE_KEYS])
        )

        await source._remote_validation()

        source.confluence_client.paginated_api_call.assert_called_once_with(
            url_name="space",
            api_query=expected_api_query,
        )


@pytest.mark.asyncio
async def test_fetch_documents():
    # Setup
    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_PAGE)
        )
        source.confluence_client.index_labels = True
        source.confluence_client.data_source_type = "confluence_cloud"
        # Execute
        async for response, _, _, _, _, _ in source.fetch_documents(api_query=""):
            assert response == EXPECTED_PAGE


@pytest.mark.asyncio
async def test_fetch_attachments():
    # Setup
    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_ATTACHMENT)
        )

        # Execute
        async for response, _ in source.fetch_attachments(
            content_id=1113,
            parent_name="ES-scrum",
            parent_space="DEMO",
            parent_type="page",
        ):
            assert response == EXPECTED_ATTACHMENT


@pytest.mark.asyncio
async def test_search_by_query():
    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_SEARCH_RESULT)
        )
        source.confluence_client.data_source_type = "confluence_cloud"
        documents = []
        async for response, _ in source.search_by_query(
            query="type in ('space', 'page', 'attachment') AND space.key ='SD'"
        ):
            documents.append(response)

        if len(documents) != 0:
            assert documents == EXPECTED_SEARCH_RESULT_FOR_FILTERING_CLOUD


@pytest.mark.asyncio
async def test_search_by_query_for_datacenter():
    async with create_confluence_source() as source:
        source.confluence_client.data_source_type = "confluence_data_center"
        source.confluence_client._get_session().get = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_SEARCH_RESULT)
        )
        documents = []
        async for response, _ in source.search_by_query(
            query="type in ('space', 'page', 'attachment') AND space.key ='SD'"
        ):
            documents.append(response)

        if len(documents) != 0:
            assert documents == EXPECTED_SEARCH_RESULT_FOR_FILTERING_DATA_CENTER


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data_source", [CONFLUENCE_CLOUD, CONFLUENCE_DATA_CENTER, CONFLUENCE_SERVER]
)
@pytest.mark.parametrize(
    "cql",
    [
        'space = RD AND title ~ "R&D"',
        'type = page AND text ~ "C#"',
        'text ~ "a+b" ORDER BY created',
        'text ~ "100%"',
    ],
)
async def test_search_by_query_encodes_the_query(data_source, cql):
    """The CQL from an advanced sync rule must reach Confluence intact, even when it
    contains characters that have a meaning in a URL ("&", "#", "+", "%")."""
    requested_urls = []

    async def get(url, ssl):
        requested_urls.append(url)
        return JSONAsyncMock({"results": [{"title": "Product Details"}], "_links": {}})

    async with create_confluence_source(data_source=data_source) as source:
        source.confluence_client._get_session().get = get
        documents = [
            document
            async for document in source.confluence_client.search_by_query(query=cql)
        ]

    assert documents == [{"title": "Product Details"}]
    assert len(requested_urls) == 1
    query = parse_qs(urlsplit(requested_urls[0]).query)
    assert query["cql"] == [cql]
    assert query["limit"] == ["100"]


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [CONFLUENCE_CLOUD, CONFLUENCE_DATA_CENTER])
async def test_search_by_query_raises_when_a_page_cannot_be_read(data_source):
    """A page whose body is cut off must fail the sync. Treating it as the last page
    would end the sync early, and the documents after it would be deleted."""
    first_page = {
        "results": [{"title": f"Page {i}"} for i in range(LIMIT)],
        "_links": {"next": "/rest/api/search?cql=type%3Dpage&cursor=abc"},
    }
    broken_page = AsyncMock()
    broken_page.json.side_effect = aiohttp.ClientPayloadError(
        "Response payload is not completed"
    )

    async with create_confluence_source(data_source=data_source) as source:
        source.confluence_client._get_session().get = AsyncMock(
            side_effect=[JSONAsyncMock(first_page), broken_page]
        )
        documents = []
        with pytest.raises(aiohttp.ClientPayloadError):
            async for document in source.confluence_client.search_by_query(
                query="type=page"
            ):
                documents.append(document)

    assert len(documents) == LIMIT


@pytest.mark.asyncio
async def test_fetch_spaces_raises_when_a_page_cannot_be_read():
    first_page = {
        "results": [{"key": "DEMO"}],
        "_links": {"next": "/rest/api/space?limit=100&start=100"},
    }
    broken_page = AsyncMock()
    broken_page.json.side_effect = aiohttp.ClientPayloadError(
        "Response payload is not completed"
    )

    async with create_confluence_source(data_source=CONFLUENCE_CLOUD) as source:
        source.confluence_client._get_session().get = AsyncMock(
            side_effect=[JSONAsyncMock(first_page), broken_page]
        )
        spaces = []
        with pytest.raises(aiohttp.ClientPayloadError):
            async for space in source.confluence_client.fetch_spaces():
                spaces.append(space)

    assert spaces == [{"key": "DEMO"}]


@pytest.mark.asyncio
async def test_download_attachment():
    # Setup
    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock(
            return_value=JSONAsyncMock(StreamReaderAsyncMock())
        )

        # Execute
        with mock.patch(
            "aiohttp.StreamReader.iter_chunked",
            return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
        ):
            response = await source.download_attachment(
                url="download/attachments/1113/demo.py?version=1&modificationDate=1672737890633&cacheVersion=1&api=v2",
                attachment=EXPECTED_ATTACHMENT,
                doit=True,
            )
            if response is not None:
                assert response == EXPECTED_CONTENT


@pytest.mark.asyncio
async def test_download_attachment_with_upper_extension():
    # Setup
    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock(
            return_value=JSONAsyncMock(StreamReaderAsyncMock())
        )

        # Execute
        with mock.patch(
            "aiohttp.StreamReader.iter_chunked",
            return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
        ):
            attachment = copy(EXPECTED_ATTACHMENT)
            attachment["title"] = "batch.TXT"

            response = await source.download_attachment(
                url="download/attachments/1113/demo.py?version=1&modificationDate=1672737890633&cacheVersion=1&api=v2",
                attachment=EXPECTED_ATTACHMENT,
                doit=True,
            )
            if response is not None:
                assert response == EXPECTED_CONTENT


@pytest.mark.asyncio
async def test_download_attachment_when_filesize_is_large_then_download_skips():
    """Tests the download attachments method for file size greater than max limit."""
    # Setup
    async with create_confluence_source() as source:
        async_response = AsyncMock()
        async_response.__aenter__ = AsyncMock(return_value=StreamReaderAsyncMock())

        # Execute

        with mock.patch("aiohttp.ClientSession.get", return_value=async_response):
            with mock.patch(
                "aiohttp.StreamReader.iter_chunked",
                return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
            ):
                attachment = copy(EXPECTED_ATTACHMENT)
                attachment["size"] = 23000000

                response = await source.download_attachment(
                    url="download/attachments/1113/demo.py?version=1&modificationDate=1672737890633&cacheVersion=1&api=v2",
                    attachment=attachment,
                    doit=True,
                )
                assert response is None


@pytest.mark.asyncio
async def test_download_attachment_when_unsupported_filetype_used_then_fail_download_skips():
    """Tests the download attachments method for file type is not supported"""
    # Setup
    async with create_confluence_source() as source:
        async_response = AsyncMock()
        async_response.__aenter__ = AsyncMock(return_value=StreamReaderAsyncMock())

        with mock.patch("aiohttp.ClientSession.get", return_value=async_response):
            with mock.patch(
                "aiohttp.StreamReader.iter_chunked",
                return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
            ):
                attachment = copy(EXPECTED_ATTACHMENT)

                attachment["title"] = "batch.mysy"

                response = await source.download_attachment(
                    url="download/attachments/1113/demo.py?version=1&modificationDate=1672737890633&cacheVersion=1&api=v2",
                    attachment=attachment,
                    doit=True,
                )
                assert response is None


@pytest.mark.asyncio
@patch(
    "connectors_sdk.content_extraction.ContentExtraction._check_configured",
    lambda *_: True,
)
async def test_download_attachment_with_text_extraction_enabled_adds_body():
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
        async with create_confluence_source(use_text_extraction_service=True) as source:
            source.confluence_client._get_session().get = AsyncMock(
                return_value=JSONAsyncMock(StreamReaderAsyncMock())
            )

            # Execute
            with mock.patch(
                "aiohttp.StreamReader.iter_chunked",
                return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
            ):
                response = await source.download_attachment(
                    url="download/attachments/1113/demo.py?version=1&modificationDate=1672737890633&cacheVersion=1&api=v2",
                    attachment=EXPECTED_ATTACHMENT,
                    doit=True,
                )
                if response is not None:
                    assert response == EXPECTED_CONTENT_EXTRACTED


@pytest.mark.asyncio
@mock.patch.object(
    ConfluenceClient,
    "fetch_spaces",
    return_value=AsyncIterator([copy(SPACE)]),
)
@mock.patch.object(
    ConfluenceDataSource,
    "fetch_documents",
    side_effect=[
        (AsyncIterator([[copy(EXPECTED_PAGE), 1, "space_key", [], {}, []]])),
        (AsyncIterator([[copy(EXPECTED_BLOG), 1, "space_key", [], {}, []]])),
    ],
)
@mock.patch.object(
    ConfluenceDataSource,
    "fetch_attachments",
    side_effect=[
        (AsyncIterator([[copy(EXPECTED_ATTACHMENT), "download-url"]])),
        (AsyncIterator([[copy(EXPECTED_BLOG_ATTACHMENT), "download-url"]])),
    ],
)
@mock.patch.object(
    ConfluenceDataSource,
    "download_attachment",
    return_value=AsyncIterator([[copy(EXPECTED_CONTENT)]]),
)
@freeze_time("2024-04-02T09:53:15.818621+00:00")
async def test_get_docs(spaces_patch, pages_patch, attachment_patch, content_patch):
    """Tests the get_docs method"""

    # Setup
    async with create_confluence_source() as source:
        expected_responses = [
            EXPECTED_SPACE,
            EXPECTED_PAGE,
            EXPECTED_BLOG,
            EXPECTED_ATTACHMENT,
            EXPECTED_BLOG_ATTACHMENT,
        ]

        # Execute
        documents = []
        source.confluence_client.data_source_type = "confluence_cloud"
        async for item, _ in source.get_docs():
            documents.append(item)
        assert documents == expected_responses


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data_source_type, expected_content_query",
    [
        (CONFLUENCE_CLOUD, CONTENT_QUERY_CLOUD),
        (CONFLUENCE_DATA_CENTER, CONTENT_QUERY_DATA_CENTER),
        (CONFLUENCE_SERVER, CONTENT_QUERY_DATA_CENTER),
    ],
)
@freeze_time("2024-04-02T09:53:15.818621+00:00")
async def test_get_docs_uses_correct_content_query_for_data_source_type(
    data_source_type, expected_content_query
):
    """get_docs drops space.permissions from the content query off Cloud (CONFSERVER-99908)."""
    async with create_confluence_source(data_source=data_source_type) as source:
        source.confluence_client.fetch_spaces = MagicMock(
            return_value=AsyncIterator([copy(SPACE)])
        )
        source.fetch_server_space_permission = AsyncMock(return_value={})
        with mock.patch.object(
            ConfluenceDataSource,
            "fetch_documents",
            side_effect=[AsyncIterator([]), AsyncIterator([])],
        ) as fetch_documents_mock:
            async for _ in source.get_docs():
                pass

        content_queries = [call.args[0] for call in fetch_documents_mock.call_args_list]
        assert len(content_queries) == 2
        for query in content_queries:
            assert query.endswith(expected_content_query)
        if data_source_type == CONFLUENCE_CLOUD:
            assert all("space.permissions" in query for query in content_queries)
        else:
            assert all("space.permissions" not in query for query in content_queries)


@pytest.mark.asyncio
@freeze_time("2024-04-02T09:53:15.818621+00:00")
async def test_get_docs_raises_when_a_page_listing_cannot_be_read():
    """The page and blog post listings run in self.fetchers. A listing that
    stops part-way must fail the sync instead of letting it complete with the
    rest of the space missing (#2393)."""

    async def broken_listing(api_query):
        msg = "Response payload is not completed"
        raise aiohttp.ClientPayloadError(msg)
        yield  # pragma: no cover

    async with create_confluence_source() as source:
        source.confluence_client.data_source_type = CONFLUENCE_CLOUD
        source.confluence_client.fetch_spaces = MagicMock(
            return_value=AsyncIterator([copy(SPACE)])
        )
        with mock.patch.object(
            ConfluenceDataSource,
            "fetch_documents",
            side_effect=[AsyncIterator([]), broken_listing("page")],
        ):
            documents = []
            with pytest.raises(aiohttp.ClientPayloadError):
                async for document, _ in source.get_docs():
                    documents.append(document)

        assert [document["type"] for document in documents] == ["Space"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data_source_type", [CONFLUENCE_CLOUD, CONFLUENCE_DATA_CENTER, CONFLUENCE_SERVER]
)
async def test_get_session(data_source_type):
    async with create_confluence_source(data_source=data_source_type) as source:
        try:
            source.confluence_client._get_session()
        except Exception as e:
            pytest.fail(
                f"Should not raise for valid data source type '{data_source_type}'. Exception: {e}"
            )


@pytest.mark.asyncio
async def test_get_session_data_center_basic_auth():
    async with create_confluence_source(
        data_source=CONFLUENCE_DATA_CENTER,
        data_center_auth_method=DATA_CENTER_BASIC_AUTH,
        data_center_username="dc-user",
        data_center_password="dc-pass",
    ) as source:
        session = source.confluence_client._get_session()
        assert isinstance(session._default_auth, aiohttp.BasicAuth)
        assert session._default_auth.login == "dc-user"
        assert session._default_auth.password == "dc-pass"
        assert "Authorization" not in session.headers


@pytest.mark.asyncio
async def test_get_session_data_center_personal_access_token():
    async with create_confluence_source(
        data_source=CONFLUENCE_DATA_CENTER,
        data_center_auth_method=DATA_CENTER_PERSONAL_ACCESS_TOKEN,
        data_center_personal_access_token="confluence-dc-pat",
    ) as source:
        session = source.confluence_client._get_session()
        assert session._default_auth is None
        assert session.headers["Authorization"] == "Bearer confluence-dc-pat"


@pytest.mark.asyncio
async def test_get_session_data_center_invalid_auth_method():
    async with create_confluence_source(data_source=CONFLUENCE_DATA_CENTER) as source:
        source.confluence_client.configuration.get_field(
            "data_center_auth_method"
        ).value = "invalid"
        with pytest.raises(InvalidConfluenceDataSourceTypeError):
            source.confluence_client._get_session()


@pytest.mark.asyncio
async def test_get_session_multiple_calls_return_same_instance():
    async with create_confluence_source() as source:
        first_instance = source.confluence_client._get_session()
        second_instance = source.confluence_client._get_session()
        assert first_instance is second_instance


@pytest.mark.asyncio
async def test_get_session_raise_on_invalid_data_source_type():
    async with create_confluence_source(data_source="invalid") as source:
        with pytest.raises(InvalidConfluenceDataSourceTypeError):
            source.confluence_client._get_session()


@pytest.mark.asyncio
async def test_get_access_control_dls_disabled():
    async with create_confluence_source() as source:
        source._dls_enabled = MagicMock(return_value=False)

        acl = []
        async for access_control in source.get_access_control():
            acl.append(access_control)

        assert len(acl) == 0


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
        "locale": "en-US",
        "emailAddress": "user1@dummy-domain.com",
        "active": True,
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
            "locale": "locale:en-US",
            "email_address": "email_address:user1@dummy-domain.com",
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

    async with create_confluence_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.confluence_client.data_source_type = "confluence_cloud"

        source.atlassian_access_control.fetch_all_users_for_confluence = AsyncIterator(
            [mock_users]
        )
        source.atlassian_access_control.fetch_user_for_confluence = AsyncIterator(
            [mock_user1]
        )

        user_documents = []
        async for user_doc in source.get_access_control():
            user_documents.append(user_doc)
        assert expected_user_doc in user_documents


@pytest.mark.asyncio
@freeze_time("2023-01-24T04:07:19")
async def test_get_access_control_dls_enabled_for_datacenter():
    mock_users = [
        {
            "username": "user1",
            "displayName": "user1",
            "userKey": "607194d6bc3c3f006f4c35d6",
        },
    ]

    expected_user_doc = {
        "_id": "607194d6bc3c3f006f4c35d6",
        "identity": {
            "account_id": "account_id:607194d6bc3c3f006f4c35d6",
            "display_name": "name:user1",
            "username": "name:user1",
        },
        "created_at": "2023-01-24T04:07:19+00:00",
        "query": {
            "template": {
                "params": {
                    "access_control": [
                        "account_id:607194d6bc3c3f006f4c35d6",
                        "name:user1",
                        "name:user1",
                    ]
                },
                "source": DLS_QUERY,
            },
        },
    }

    async with create_confluence_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.confluence_client.data_source_type = "confluence_data_center"

        source.confluence_client.fetch_confluence_server_users = AsyncIterator(
            [mock_users]
        )

        user_documents = []
        async for user_doc in source.get_access_control():
            user_documents.append(user_doc)

        assert expected_user_doc in user_documents


@pytest.mark.asyncio
@freeze_time("2023-01-24T04:07:19")
async def test_get_access_control_dls_enabled_for_server():
    mock_users = [
        {
            "fullName": "user1",
            "name": "user1",
            "key": "607194d6bc3c3f006f4c35d6",
            "email": "nedog73667@rentaen.com",
        },
    ]

    expected_user_doc = {
        "_id": "607194d6bc3c3f006f4c35d6",
        "identity": {
            "account_id": "account_id:607194d6bc3c3f006f4c35d6",
            "display_name": "name:user1",
            "email_address": "email_address:nedog73667@rentaen.com",
        },
        "created_at": "2023-01-24T04:07:19+00:00",
        "query": {
            "template": {
                "params": {
                    "access_control": [
                        "account_id:607194d6bc3c3f006f4c35d6",
                        "email_address:nedog73667@rentaen.com",
                        "name:user1",
                    ]
                },
                "source": DLS_QUERY,
            },
        },
    }

    async with create_confluence_source() as source:
        source._dls_enabled = MagicMock(return_value=True)

        source.confluence_client.fetch_confluence_server_users = AsyncIterator(
            [mock_users]
        )

        user_documents = []
        async for user_doc in source.get_access_control():
            user_documents.append(user_doc)

        assert expected_user_doc in user_documents


@pytest.mark.asyncio
async def test_fetch_confluence_server_users():
    async with create_confluence_source() as source:
        async_response = AsyncMock()
        async_response.json.return_value = {"start": 0, "users": []}
        with mock.patch(
            "connectors.sources.atlassian.confluence.ConfluenceClient.api_call",
            return_value=async_response,
        ):
            async for user in source.confluence_client.fetch_confluence_server_users():
                assert user is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data_source, expected_path",
    [
        (
            CONFLUENCE_SERVER,
            "/confluence/rest/extender/1.0/user/getUsersWithConfluenceAccess?showExtendedDetails=true&startAt=0&maxResults=1000",
        ),
        (
            CONFLUENCE_DATA_CENTER,
            "/confluence/rest/api/user/list?limit=200&start=0",
        ),
    ],
)
async def test_fetch_confluence_server_users_keeps_context_path(
    data_source, expected_path
):
    """Confluence Server/Data Center is often served under a context path
    (https://host/confluence). The user listing must keep it, like the other API calls."""
    async with create_confluence_source(
        data_source=data_source, confluence_url=f"{HOST_URL}/confluence"
    ) as source:
        async_response = AsyncMock()
        async_response.json.return_value = {"users": [], "results": []}
        with mock.patch.object(
            ConfluenceClient, "api_call", return_value=async_response
        ) as api_call:
            _ = [
                users
                async for users in source.confluence_client.fetch_confluence_server_users()
            ]

        api_call.assert_awaited_once_with(url=f"{HOST_URL}{expected_path}")


@pytest.mark.asyncio
@mock.patch.object(
    ConfluenceClient,
    "fetch_spaces",
    return_value=AsyncIterator(([copy(SPACE)])),
)
@mock.patch.object(
    ConfluenceDataSource,
    "fetch_documents",
    side_effect=[
        (
            AsyncIterator(
                [
                    [
                        copy(EXPECTED_BLOG),
                        1,
                        "space_key",
                        BLOG_POST_PERMISSION_RESPONSE,
                        {},
                        [],
                    ]
                ]
            )
        ),
        (
            AsyncIterator(
                [
                    [
                        copy(EXPECTED_PAGE),
                        1,
                        "space_key",
                        PAGE_PERMISSION_RESPONSE,
                        PAGE_RESTRICTION_RESPONSE,
                        [],
                    ]
                ]
            )
        ),
    ],
)
@mock.patch.object(
    ConfluenceDataSource,
    "fetch_attachments",
    side_effect=[
        (
            AsyncIterator(
                [
                    [
                        copy(EXPECTED_BLOG_ATTACHMENT),
                        "download-url",
                    ]
                ]
            )
        ),
        (
            AsyncIterator(
                [
                    [
                        copy(EXPECTED_ATTACHMENT),
                        "download-url",
                    ]
                ]
            )
        ),
    ],
)
@mock.patch.object(
    ConfluenceDataSource,
    "download_attachment",
    return_value=AsyncIterator([[copy(EXPECTED_CONTENT)]]),
)
@freeze_time("2024-04-02T09:53:15.818621+00:00")
async def test_get_docs_dls_enabled(
    spaces_patch, pages_patch, attachment_patch, content_patch
):
    async with create_confluence_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.confluence_client.data_source_type = "confluence_cloud"

        expected_responses = [
            copy(EXPECTED_SPACE) | {"_allow_access_control": ["group_id:group_id_1"]},
            copy(EXPECTED_BLOG) | {"_allow_access_control": ["group_id:group_id_2"]},
            copy(EXPECTED_PAGE)
            | {
                "_allow_access_control": [
                    "account_id:user_id_4",
                    "account_id:user_id_5",
                ]
            },
            copy(EXPECTED_ATTACHMENT)
            | {
                "_allow_access_control": [
                    "account_id:user_id_4",
                    "account_id:user_id_5",
                ]
            },
            copy(EXPECTED_BLOG_ATTACHMENT)
            | {"_allow_access_control": ["group_id:group_id_2"]},
        ]

        async for item, _ in source.get_docs():
            item.get("_allow_access_control", []).sort()
            assert item in expected_responses


@pytest.mark.parametrize(
    "filtering, expected_docs",
    [
        (
            Filter({ADVANCED_SNIPPET: {"value": [{"query": "space = DEMO"}]}}),
            [
                EXPECTED_SPACE,
                EXPECTED_ATTACHMENT,
            ],
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules(filtering, expected_docs):
    async with create_confluence_source() as source:
        with patch.object(
            ConfluenceDataSource,
            "search_by_query",
            side_effect=[
                (AsyncIterator([[copy(EXPECTED_ATTACHMENT), "download-url"]])),
                (AsyncIterator([[copy(EXPECTED_SPACE), None]])),
            ],
        ):
            with patch.object(
                ConfluenceDataSource,
                "download_attachment",
                return_value=AsyncIterator([[copy(EXPECTED_CONTENT)]]),
            ):
                source.get_content = mock.Mock(return_value=EXPECTED_ATTACHMENT)

                async for item, _ in source.get_docs(filtering):
                    assert item in expected_docs


@pytest.mark.asyncio
async def test_extract_identities_for_datacenter():
    async with create_confluence_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        response = {
            "user": {
                "results": [
                    {
                        "type": "known",
                        "username": "demo",
                        "userKey": "8ab284ca8d53fe15018d5989eb750001",
                        "displayName": "Demo",
                    }
                ],
            },
            "group": {
                "results": [
                    {
                        "type": "group",
                        "name": "confluence-users",
                    }
                ],
            },
        }
        expected_response = source._extract_identities_for_datacenter(response=response)
        assert expected_response == {"group:confluence-users", "user:demo"}


@pytest.mark.asyncio
async def test_fetch_server_space_permission():
    async with create_confluence_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        payload = {
            "permissions": {
                "VIEWSPACE": {
                    "groups": ["confluence-users"],
                    "users": [
                        "admin",
                    ],
                }
            },
        }
        async_response = AsyncMock()
        async_response.json.return_value = payload
        with mock.patch(
            "connectors.sources.atlassian.confluence.ConfluenceClient.api_call",
            return_value=async_response,
        ):
            expected_response = await source.fetch_server_space_permission(
                space_key="key"
            )
            if expected_response is not None:
                assert expected_response == {
                    "permissions": {
                        "VIEWSPACE": {
                            "groups": ["confluence-users"],
                            "users": ["admin"],
                        }
                    }
                }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, expected_exception",
    [
        (403, Forbidden),
        (404, NotFound),
        (500, InternalServerError),
        (502, ClientResponseError),
        (503, ClientResponseError),
        (504, ClientResponseError),
    ],
)
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_fetch_server_space_permission_raises_on_error(
    status, expected_exception
):
    error = ClientResponseError(Mock(real_url=HOST_URL), ())
    error.status = status

    async with create_confluence_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        with patch("aiohttp.ClientSession.get", side_effect=error):
            with pytest.raises(expected_exception):
                await source.fetch_server_space_permission(space_key="key")


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_fetch_server_space_permission_does_not_log_credentials():
    request_info = aiohttp.RequestInfo(
        url=HOST_URL,
        method="GET",
        headers={"Authorization": "Basic c2VjcmV0"},
        real_url=HOST_URL,
    )
    error = ClientResponseError(request_info, (), status=503, message="Unavailable")
    assert "c2VjcmV0" in repr(error)

    async with create_confluence_source() as source:
        source.confluence_client._logger = Mock()
        with patch("aiohttp.ClientSession.get", side_effect=error):
            with pytest.raises(ClientResponseError):
                await source.confluence_client.fetch_server_space_permission(url="key")

        assert "c2VjcmV0" not in str(source.confluence_client._logger.mock_calls)
        message = source.confluence_client._logger.error.call_args.args[0]
        assert "ClientResponseError: 503, message='Unavailable'" in message


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_space_coro_does_not_yield_space_without_its_permissions():
    error = ClientResponseError(Mock(real_url=HOST_URL), ())
    error.status = 503

    async with create_confluence_source(data_source=CONFLUENCE_SERVER) as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.confluence_client.fetch_spaces = Mock(
            return_value=AsyncIterator(
                [{"id": 1, "key": "key", "name": "Space", "_links": {"webui": "/s"}}]
            )
        )
        with patch("aiohttp.ClientSession.get", side_effect=error):
            with pytest.raises(ClientResponseError):
                async for _ in source._space_coro():
                    pytest.fail("the space was indexed without its permissions")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "api_side_effect, api_return, expected, raises",
    [
        (
            None,
            CLOUD_INHERITED_RESTRICTION_RESPONSE,
            CLOUD_INHERITED_RESTRICTION_RESPONSE,
            None,
        ),
        (NotFound(), None, None, None),
        (Forbidden(), None, None, ContentRestrictionFetchError),
        (Unauthorized(), None, None, ContentRestrictionFetchError),
        (Exception("boom"), None, None, ContentRestrictionFetchError),
    ],
)
async def test_fetch_content_restrictions(
    api_side_effect, api_return, expected, raises
):
    async with create_confluence_source() as source:
        if api_side_effect is not None:
            patch_kwargs = {"side_effect": api_side_effect}
        else:
            async_response = AsyncMock()
            async_response.json.return_value = api_return
            patch_kwargs = {"return_value": async_response}

        with mock.patch(
            "connectors.sources.atlassian.confluence.ConfluenceClient.api_call",
            **patch_kwargs,
        ):
            if raises:
                with pytest.raises(raises):
                    await source.confluence_client.fetch_content_restrictions(
                        content_id="123"
                    )
            else:
                response = await source.confluence_client.fetch_content_restrictions(
                    content_id="123"
                )
                assert response == expected


async def _resolve_effective(
    source,
    *,
    dls_enabled,
    child_restrictions,
    ancestors,
    extract_identities,
    fetch_return=None,
    fetch_side_effect=None,
):
    source._dls_enabled = MagicMock(return_value=dls_enabled)
    source.confluence_client.fetch_content_restrictions = AsyncMock(
        return_value=fetch_return, side_effect=fetch_side_effect
    )
    result = await source._resolve_effective_read_access(
        child_restrictions=child_restrictions,
        ancestors=ancestors,
        extract_identities=extract_identities,
    )
    return result, source.confluence_client.fetch_content_restrictions


@pytest.mark.asyncio
async def test_resolve_effective_read_access_intersects_ancestor_chain():
    async with create_confluence_source() as source:
        # Ancestors ordered root → parent. Parent is broader; grandparent narrower.
        result, fetch_mock = await _resolve_effective(
            source,
            dls_enabled=True,
            child_restrictions={},
            ancestors=[{"id": "grandparent"}, {"id": "parent"}],
            extract_identities=source._extract_identities,
            fetch_side_effect=[
                CLOUD_GRANDPARENT_RESTRICTION_RESPONSE,
                CLOUD_PARENT_RESTRICTION_RESPONSE,
            ],
        )

        assert result.use_space is False
        assert result.identities == {
            "group_id:group_id_admin",
            "group_id:group_id_power",
        }
        assert fetch_mock.call_args_list == [
            mock.call(content_id="grandparent"),
            mock.call(content_id="parent"),
        ]


@pytest.mark.asyncio
async def test_resolve_effective_read_access_intersects_child_and_ancestor():
    async with create_confluence_source() as source:
        result, _ = await _resolve_effective(
            source,
            dls_enabled=True,
            child_restrictions=CLOUD_CHILD_RESTRICTION_RESPONSE["restrictions"],
            ancestors=[{"id": "parent"}],
            extract_identities=source._extract_identities,
            fetch_return=CLOUD_PARENT_RESTRICTION_RESPONSE,
        )

        assert result.use_space is False
        assert result.identities == {
            "group_id:group_id_admin",
            "group_id:group_id_power",
        }
        assert "account_id:betty" not in result.identities


@pytest.mark.asyncio
async def test_resolve_effective_read_access_uses_child_when_ancestors_unrestricted():
    async with create_confluence_source() as source:
        result, fetch_mock = await _resolve_effective(
            source,
            dls_enabled=True,
            child_restrictions=CLOUD_CHILD_RESTRICTION_RESPONSE["restrictions"],
            ancestors=[{"id": "parent"}],
            extract_identities=source._extract_identities,
            fetch_return=EMPTY_RESTRICTION_RESPONSE,
        )

        assert result.use_space is False
        assert result.identities == {
            "account_id:betty",
            "group_id:group_id_admin",
            "group_id:group_id_power",
        }
        fetch_mock.assert_called_once_with(content_id="parent")


@pytest.mark.asyncio
async def test_resolve_effective_read_access_skips_not_found_ancestor():
    async with create_confluence_source() as source:
        result, fetch_mock = await _resolve_effective(
            source,
            dls_enabled=True,
            child_restrictions={},
            ancestors=[{"id": "missing"}, {"id": "parent"}],
            extract_identities=source._extract_identities,
            fetch_side_effect=[None, CLOUD_GRANDPARENT_RESTRICTION_RESPONSE],
        )

        assert result.use_space is False
        assert result.identities == {
            "group_id:group_id_admin",
            "group_id:group_id_power",
        }
        assert fetch_mock.call_args_list == [
            mock.call(content_id="missing"),
            mock.call(content_id="parent"),
        ]


@pytest.mark.asyncio
async def test_resolve_effective_read_access_fails_closed_on_fetch_error():
    async with create_confluence_source() as source:
        result, _ = await _resolve_effective(
            source,
            dls_enabled=True,
            child_restrictions={},
            ancestors=[{"id": "parent"}],
            extract_identities=source._extract_identities,
            fetch_side_effect=ContentRestrictionFetchError("denied"),
        )

        assert result.use_space is False
        assert result.identities == set()


@pytest.mark.asyncio
async def test_resolve_effective_read_access_uses_space_when_no_layers():
    async with create_confluence_source() as source:
        result, _ = await _resolve_effective(
            source,
            dls_enabled=True,
            child_restrictions={},
            ancestors=[{"id": "root"}, {"id": "parent"}],
            extract_identities=source._extract_identities,
            fetch_return=EMPTY_RESTRICTION_RESPONSE,
        )

        assert result.use_space is True
        assert result.identities == set()


@pytest.mark.asyncio
async def test_resolve_effective_read_access_skips_calls_when_dls_disabled():
    async with create_confluence_source() as source:
        result, fetch_mock = await _resolve_effective(
            source,
            dls_enabled=False,
            child_restrictions=CLOUD_CHILD_RESTRICTION_RESPONSE["restrictions"],
            ancestors=[{"id": "parent"}],
            extract_identities=source._extract_identities,
        )
        assert result.use_space is False
        assert result.identities == set()
        fetch_mock.assert_not_called()


async def _run_page_blog_coro_with_documents(
    source,
    *,
    data_source_type,
    child_restrictions,
    ancestors,
    fetch_return=None,
    fetch_side_effect=None,
):
    source._dls_enabled = MagicMock(return_value=True)
    source.confluence_client.data_source_type = data_source_type
    source.confluence_client.fetch_content_restrictions = AsyncMock(
        return_value=fetch_return, side_effect=fetch_side_effect
    )
    source.fetch_server_space_permission = AsyncMock(
        return_value={"permissions": {"VIEWSPACE": {"groups": ["all-licensed-users"]}}}
    )

    with mock.patch.object(
        ConfluenceDataSource,
        "fetch_documents",
        return_value=AsyncIterator(
            [
                [
                    {"_id": "child_page", "type": "page", "title": "Child"},
                    0,
                    "space_key",
                    SPACE_PERMISSION_RESPONSE,
                    child_restrictions,
                    ancestors,
                ]
            ]
        ),
    ):
        await source._page_blog_coro("api_query", "page")

    _, (queued_document, _) = source.queue.get_nowait()
    return queued_document, source


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data_source_type, extractor_response, expected_access_control",
    [
        (
            CONFLUENCE_CLOUD,
            CLOUD_INHERITED_RESTRICTION_RESPONSE,
            [
                "account_id:user_id_9",
                "group_id:group_id_admin",
                "group_id:group_id_power",
            ],
        ),
        (
            CONFLUENCE_DATA_CENTER,
            DATA_CENTER_INHERITED_RESTRICTION_RESPONSE,
            ["group:group-admin", "group:group-power-user", "user:restricted_user"],
        ),
    ],
)
async def test_page_blog_coro_applies_inherited_restrictions_over_space_permissions(
    data_source_type, extractor_response, expected_access_control
):
    async with create_confluence_source(data_source=data_source_type) as source:
        queued_document, source = await _run_page_blog_coro_with_documents(
            source,
            data_source_type=data_source_type,
            child_restrictions={},
            ancestors=[{"id": "parent_id"}],
            fetch_return=extractor_response,
        )
        assert (
            sorted(queued_document["_allow_access_control"]) == expected_access_control
        )
        source.fetch_server_space_permission.assert_not_called()


@pytest.mark.asyncio
async def test_page_blog_coro_intersects_child_and_ancestor_restrictions():
    async with create_confluence_source(data_source=CONFLUENCE_CLOUD) as source:
        queued_document, source = await _run_page_blog_coro_with_documents(
            source,
            data_source_type=CONFLUENCE_CLOUD,
            child_restrictions=CLOUD_CHILD_RESTRICTION_RESPONSE["restrictions"],
            ancestors=[{"id": "parent_id"}],
            fetch_return=CLOUD_PARENT_RESTRICTION_RESPONSE,
        )
        assert sorted(queued_document["_allow_access_control"]) == [
            "group_id:group_id_admin",
            "group_id:group_id_power",
        ]
        source.fetch_server_space_permission.assert_not_called()


@pytest.mark.asyncio
async def test_page_blog_coro_fails_closed_without_space_fallback():
    async with create_confluence_source(data_source=CONFLUENCE_CLOUD) as source:
        queued_document, source = await _run_page_blog_coro_with_documents(
            source,
            data_source_type=CONFLUENCE_CLOUD,
            child_restrictions={},
            ancestors=[{"id": "parent_id"}],
            fetch_side_effect=ContentRestrictionFetchError("denied"),
        )
        assert queued_document["_allow_access_control"] == []
        source.fetch_server_space_permission.assert_not_called()


@pytest.mark.asyncio
async def test_api_call_for_exception(patch_sleep):
    """This function test _api_call when credentials are incorrect"""
    async with create_confluence_source() as source:
        source.confluence_client.retry_count = 1
        with patch.object(
            aiohttp, "ClientSession", side_effect=Exception(EXCEPTION_MESSAGE)
        ):
            with pytest.raises(Exception):
                await anext(source.confluence_client.api_call(url="abc"))


@pytest.mark.asyncio
async def test_get_permission():
    async with create_confluence_source() as source:
        actual_permission = {"users": ["admin"], "groups": ["group"]}
        permisssions = source.get_permission(permission=actual_permission)
        assert permisssions == {"group:group", "user:admin"}


@mock.patch.object(
    ConfluenceDataSource,
    "fetch_documents",
    side_effect=[
        (AsyncIterator([[copy(EXPECTED_PAGE), 1, "space_key", [], {}, []]])),
        (AsyncIterator([[copy(EXPECTED_BLOG), 1, "space_key", [], {}, []]])),
    ],
)
@pytest.mark.asyncio
async def test_page_blog_coro(fetch_documents):
    async with create_confluence_source() as source:
        await source._page_blog_coro("api_query", "target")


@pytest.mark.asyncio
async def test_end_signal_is_added_to_queue_in_case_of_exception():
    END_SIGNAL = "FINISHED_TASK"
    async with create_confluence_source() as source:
        with patch.object(
            source,
            "fetch_attachments",
            side_effect=Exception("Error fetching attachments"),
        ):
            with pytest.raises(Exception):
                await source._attachment_coro(document=EXPECTED_PAGE, access_control=[])
                assert source.queue.get_nowait() == END_SIGNAL


@pytest.mark.asyncio
async def test_fetch_page_blog_documents_with_labels():
    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_PAGE)
        )
        with patch.object(
            ConfluenceClient, "fetch_label", return_value=["label1", "label2"]
        ):
            source.confluence_client.index_labels = True
            async for response, _ in source.confluence_client.fetch_page_blog_documents(
                api_query="type in ('blogpost', 'page')"
            ):
                assert response == {
                    "id": 4779,
                    "title": "ES-scrum",
                    "type": "page",
                    "history": {
                        "lastUpdated": {"when": "2023-01-24T04:07:19.672Z"},
                        "createdDate": "2023-01-03T09:24:50.633Z",
                        "createdBy": {"publicName": "user1"},
                    },
                    "children": {"attachment": {"size": 2}},
                    "body": {"storage": {"value": "This is a test page"}},
                    "space": {"name": "DEMO"},
                    "_links": {
                        "webui": "/spaces/~1234abc/pages/4779/ES-scrum",
                    },
                    "ancestors": [{"title": "parent_title"}],
                    "labels": ["label1", "label2"],
                }


@pytest.mark.asyncio
async def test_fetch_documents_with_html():
    async with create_confluence_source() as source:
        source.confluence_client._get_session().get = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_PAGE_WITH_HTML)
        )
        source.confluence_client.index_labels = True
        async for response, _, _, _, _, _ in source.fetch_documents(api_query=""):
            assert response == EXPECTED_PAGE


def _listing_error(status_code):
    """The error a Confluence request raises: an HTTP status, or None for a request
    that got no response at all."""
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
        400: BadRequest,
        401: Unauthorized,
        403: Forbidden,
        404: NotFound,
        429: ThrottledError,
        500: InternalServerError,
    }.get(status_code, ClientResponseError)


def _is_second_search_page(url):
    # Cloud follows the "next" link, Server/Data Center moves "start" by LIMIT.
    return "cursor=" in url or f"start={LIMIT}" in url


def _search_failing_on(failing_page, status_code):
    async def get(url, ssl):
        is_second_page = _is_second_search_page(url)
        if (failing_page == 2) == is_second_page:
            raise _listing_error(status_code)
        if is_second_page:
            return JSONAsyncMock({"results": [{"title": "Last page"}], "_links": {}})
        return JSONAsyncMock(
            {
                "results": [{"title": f"Page {i}"} for i in range(LIMIT)],
                "_links": {"next": "/rest/api/search?cql=type%3Dpage&cursor=abc"},
            }
        )

    return get


async def _search(source, documents):
    async for document in source.confluence_client.search_by_query(query="type=page"):
        documents.append(document)


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [CONFLUENCE_CLOUD, CONFLUENCE_DATA_CENTER])
@pytest.mark.parametrize("status_code", [400, 401, 403, 404, 429, 500, 503, None])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_search_by_query_raises_when_a_later_page_fails(data_source, status_code):
    """Once the first page of a listing was yielded, a failed page must fail the
    listing. Ending it early would make a full sync delete the remaining documents."""
    async with create_confluence_source(data_source=data_source) as source:
        documents = []
        with patch(
            "aiohttp.ClientSession.get",
            new=AsyncMock(side_effect=_search_failing_on(2, status_code)),
        ):
            with pytest.raises(_expected_listing_error(status_code)):
                await _search(source, documents)

    assert len(documents) == LIMIT


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [CONFLUENCE_CLOUD, CONFLUENCE_DATA_CENTER])
@pytest.mark.parametrize("status_code", [401, 429, 500, 503, None])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_search_by_query_raises_when_the_first_page_fails(
    data_source, status_code
):
    async with create_confluence_source(data_source=data_source) as source:
        documents = []
        with patch(
            "aiohttp.ClientSession.get",
            new=AsyncMock(side_effect=_search_failing_on(1, status_code)),
        ):
            with pytest.raises(_expected_listing_error(status_code)):
                await _search(source, documents)

    assert documents == []


@pytest.mark.asyncio
@pytest.mark.parametrize("data_source", [CONFLUENCE_CLOUD, CONFLUENCE_DATA_CENTER])
@pytest.mark.parametrize("status_code", [400, 403, 404])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_search_by_query_skips_a_listing_that_cannot_be_read(
    data_source, status_code
):
    """A query Confluence rejects, a listing the account may not read, or content
    that is gone is still skipped with a warning when its first page fails."""
    async with create_confluence_source(data_source=data_source) as source:
        documents = []
        with patch(
            "aiohttp.ClientSession.get",
            new=AsyncMock(side_effect=_search_failing_on(1, status_code)),
        ):
            await _search(source, documents)

    assert documents == []


@pytest.mark.asyncio
@freeze_time("2024-04-02T09:53:15.818621+00:00")
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_docs_raises_when_a_content_listing_page_fails():
    """A page listing whose second page keeps failing must fail the sync, not end
    it as completed with only the pages listed before the failure."""

    def page(page_id, title):
        return {
            "id": page_id,
            "title": title,
            "type": "page",
            "history": {
                "lastUpdated": {"when": "2023-01-24T04:07:19.672Z"},
                "createdDate": "2023-01-03T09:24:50.633Z",
                "createdBy": {"publicName": "user1"},
            },
            "children": {"attachment": {"size": 0}},
            "body": {"storage": {"value": title}},
            "space": {"name": "DEMO", "key": "DM"},
            "_links": {"webui": f"/spaces/DM/pages/{page_id}"},
            "ancestors": [],
        }

    async def get(url, ssl):
        if "rest/api/space?" in url:
            return JSONAsyncMock({"results": [copy(SPACE)], "_links": {}})
        if "cursor=" in url:
            raise _listing_error(503)
        if "type=page" in url:
            return JSONAsyncMock(
                {
                    "results": [page(1, "First page")],
                    "_links": {"next": "/rest/api/content/search?cursor=abc"},
                }
            )
        return JSONAsyncMock({"results": [], "_links": {}})

    async with create_confluence_source(data_source=CONFLUENCE_CLOUD) as source:
        documents = []
        with patch("aiohttp.ClientSession.get", new=AsyncMock(side_effect=get)):
            with pytest.raises(ClientResponseError):
                async for document, _ in source.get_docs():
                    documents.append(document)

    assert [document["title"] for document in documents] == ["DEMO", "First page"]
