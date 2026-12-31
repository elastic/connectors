#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the OneDrive source class methods"""

import json
from contextlib import asynccontextmanager
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, patch

import pytest
from aiohttp import RequestInfo, StreamReader
from aiohttp.client_exceptions import (
    ClientPayloadError,
    ClientResponseError,
    ServerDisconnectedError,
)
from connectors_sdk.filtering.validation import Filter, SyncRuleValidationResult
from connectors_sdk.source import ConfigurableFieldValueError, DataSourceConfiguration

from connectors.sources.onedrive import (
    OneDriveAdvancedRulesValidator,
    OneDriveClient,
    OneDriveDataSource,
)
from connectors.sources.onedrive.client import (
    AccessToken,
    InternalServerError,
    NotFound,
    ThrottledError,
    TokenRetrievalError,
)
from connectors.sources.onedrive.constants import DEFAULT_RETRY_SECONDS
from tests.commons import AsyncIterator
from tests.sources.support import create_source

ADVANCED_SNIPPET = "advanced_snippet"
EXPECTED_USERS = [
    {
        "mail": "AdeleV@w076v.onmicrosoft.com",
        "id": "3fada5d6-125c-4aaa-bc23-09b5d301b2a7",
        "createdDateTime": "2022-06-11T14:47:53Z",
        "userPrincipalName": "AdeleV@w076v.onmicrosoft.com",
        "transitiveMemberOf": [
            {
                "@odata.type": "#microsoft.graph.group",
                "id": "e35d6159-f6c1-462c-a60c-11f29880e9c0",
            }
        ],
    },
    {
        "mail": "AlexW@w076v.onmicrosoft.com",
        "id": "8e083933-1720-4d2f-80d0-3976669b40ee",
        "createdDateTime": "2022-06-11T14:47:53Z",
        "userPrincipalName": "AlexW@w076v.onmicrosoft.com",
        "transitiveMemberOf": [
            {
                "@odata.type": "#microsoft.graph.group",
                "id": "5010ad09-7ad0-48e7-8047-1ae0f6117a17",
            }
        ],
    },
]
RESPONSE_USERS = {
    "value": [
        {
            "mail": "AdeleV@w076v.onmicrosoft.com",
            "id": "3fada5d6-125c-4aaa-bc23-09b5d301b2a7",
            "createdDateTime": "2022-06-11T14:47:53Z",
            "userPrincipalName": "AdeleV@w076v.onmicrosoft.com",
            "transitiveMemberOf": [
                {
                    "@odata.type": "#microsoft.graph.group",
                    "id": "e35d6159-f6c1-462c-a60c-11f29880e9c0",
                }
            ],
        },
        {
            "mail": "AlexW@w076v.onmicrosoft.com",
            "id": "8e083933-1720-4d2f-80d0-3976669b40ee",
            "createdDateTime": "2022-06-11T14:47:53Z",
            "userPrincipalName": "AlexW@w076v.onmicrosoft.com",
            "transitiveMemberOf": [
                {
                    "@odata.type": "#microsoft.graph.group",
                    "id": "5010ad09-7ad0-48e7-8047-1ae0f6117a17",
                }
            ],
        },
    ]
}

RESPONSE_FILES = {
    "value": [
        {
            "createdDateTime": "2023-04-23T05:09:39Z",
            "id": "01DABHRNV6Y2GOVW7725BZO354PWSELRRZ",
            "lastModifiedDateTime": "2023-08-04T02:55:19Z",
            "name": "root",
            "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents",
            "parentReference": {"path": "root"},
            "size": 206100,
        },
        {
            "createdDateTime": "2023-05-01T09:09:19Z",
            "eTag": '"{FF3F899A-2CBB-4D06-AE16-BBBBF5C35C4E},1"',
            "id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
            "lastModifiedDateTime": "2023-05-01T09:09:19Z",
            "name": "folder1",
            "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder1",
            "cTag": '"c:{FF3F899A-2CBB-4D06-AE16-BBBBF5C35C4E},0"',
            "parentReference": {"path": "root"},
            "size": 10484,
        },
        {
            "createdDateTime": "2023-05-01T09:09:31Z",
            "eTag": '"{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
            "id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
            "lastModifiedDateTime": "2023-05-01T09:10:21Z",
            "name": "Document.docx",
            "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=Document.docx&action=default&mobileredirect=true",
            "cTag": '"c:{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
            "size": 10484,
            "parentReference": {"path": "root"},
            "file": {
                "mimeType": "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            },
        },
    ]
}

EXPECTED_FILES = [
    {
        "createdDateTime": "2023-05-01T09:09:19Z",
        "eTag": '"{FF3F899A-2CBB-4D06-AE16-BBBBF5C35C4E},1"',
        "id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
        "lastModifiedDateTime": "2023-05-01T09:09:19Z",
        "name": "folder1",
        "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder1",
        "cTag": '"c:{FF3F899A-2CBB-4D06-AE16-BBBBF5C35C4E},0"',
        "parentReference": {"path": "root"},
        "size": 10484,
    },
    {
        "createdDateTime": "2023-05-01T09:09:31Z",
        "eTag": '"{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
        "id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
        "lastModifiedDateTime": "2023-05-01T09:10:21Z",
        "name": "Document.docx",
        "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=Document.docx&action=default&mobileredirect=true",
        "cTag": '"c:{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
        "size": 10484,
        "parentReference": {"path": "root"},
        "file": {
            "mimeType": "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        },
    },
]

RESPONSE_USER1_FILES = [
    {
        "@microsoft.graph.downloadUrl": "https://example-download-url-item-3",
        "createdDateTime": "2023-05-01T09:09:19Z",
        "id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
        "lastModifiedDateTime": "2023-05-01T09:09:19Z",
        "name": "folder3",
        "eTag": '"{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
        "cTag": '"c:{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
        "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder1",
        "parentReference": {"path": "/drive/root:/hello"},
        "size": 10484,
    },
    {
        "@microsoft.graph.downloadUrl": "https://example-download-url-item-1",
        "createdDateTime": "2023-05-01T09:09:31Z",
        "id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
        "lastModifiedDateTime": "2023-05-01T09:10:21Z",
        "name": "doit.py",
        "eTag": '"{2E301580-9Y39-4D32-A6D4-E34680133WE8},3"',
        "cTag": '"c:{2E301580-9Y39-4D32-A6D4-E34680133WE8},3"',
        "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=doit.py&action=default&mobileredirect=true",
        "parentReference": {"path": "/drive/root:/anc"},
        "size": 10484,
        "file": {"mimeType": "application/python"},
    },
]

EXPECTED_USER1_FILES = [
    {
        "created_at": "2023-05-01T09:09:19Z",
        "_id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
        "_timestamp": "2023-05-01T09:09:19Z",
        "title": "folder3",
        "type": "folder",
        "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder1",
        "size": 10484,
        "mime_type": None,
    },
    {
        "created_at": "2023-05-01T09:09:31Z",
        "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
        "_timestamp": "2023-05-01T09:10:21Z",
        "title": "doit.py",
        "type": "file",
        "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=doit.py&action=default&mobileredirect=true",
        "size": 10484,
        "mime_type": "application/python",
    },
]

RESPONSE_USER2_FILES = [
    {
        "createdDateTime": "2023-05-01T09:09:19Z",
        "id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
        "lastModifiedDateTime": "2023-05-01T09:09:19Z",
        "name": "folder4",
        "eTag": '"{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
        "cTag": '"c:{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
        "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder4",
        "parentReference": {"path": "/drive/root:/dummy"},
        "size": 10484,
    },
    {
        "@microsoft.graph.downloadUrl": "https://example-download-url-item-3",
        "createdDateTime": "2023-05-01T09:09:31Z",
        "id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
        "lastModifiedDateTime": "2023-05-01T09:10:21Z",
        "name": "mac.txt",
        "eTag": '"{2E301580-9Y39-4D32-A6D4-E34680133WE8},3"',
        "cTag": '"c:{2E301580-9Y39-4D32-A6D4-E34680133WE8},3"',
        "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/mac.txt?sourcedoc=34680133F84%7&file=mac.txt&action=default&mobileredirect=true",
        "parentReference": {"path": "/drive/root:/hello/world"},
        "size": 10484,
        "file": {"mimeType": "plain/text"},
    },
]

EXPECTED_USER2_FILES = [
    {
        "created_at": "2023-05-01T09:09:19Z",
        "_id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
        "_timestamp": "2023-05-01T09:09:19Z",
        "title": "folder4",
        "type": "folder",
        "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder4",
        "size": 10484,
        "mime_type": None,
    },
    {
        "created_at": "2023-05-01T09:09:31Z",
        "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
        "_timestamp": "2023-05-01T09:10:21Z",
        "title": "mac.txt",
        "type": "file",
        "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/mac.txt?sourcedoc=34680133F84%7&file=mac.txt&action=default&mobileredirect=true",
        "size": 10484,
        "mime_type": "plain/text",
    },
]

MOCK_ATTACHMENT = {
    "created_at": "2023-05-01T09:09:31Z",
    "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
    "_timestamp": "2023-05-01T09:10:21Z",
    "title": "Document.docx",
    "type": "file",
    "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=Document.docx&action=default&mobileredirect=true",
    "size": 10484,
}

MOCK_ATTACHMENT_WITHOUT_EXTENSION = {
    "created_at": "2023-05-01T09:09:31Z",
    "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
    "_timestamp": "2023-05-01T09:10:21Z",
    "title": "Document",
    "type": "file",
    "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=Document&action=default&mobileredirect=true",
    "size": 10484,
}

MOCK_ATTACHMENT_WITH_LARGE_DATA = {
    "created_at": "2023-05-01T09:09:31Z",
    "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
    "_timestamp": "2023-05-01T09:10:21Z",
    "title": "Document.docx",
    "type": "file",
    "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=Document.docx&action=default&mobileredirect=true",
    "size": 23000000,
}

MOCK_ATTACHMENT_WITH_UNSUPPORTED_EXTENSION = {
    "created_at": "2023-05-01T09:09:31Z",
    "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
    "_timestamp": "2023-05-01T09:10:21Z",
    "title": "Document.xyz",
    "type": "file",
    "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=Document.xyz&action=default&mobileredirect=true",
    "size": 10484,
}

RESPONSE_CONTENT = "# This is the dummy file"
EXPECTED_CONTENT = {
    "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
    "_timestamp": "2023-05-01T09:10:21Z",
    "_attachment": "IyBUaGlzIGlzIHRoZSBkdW1teSBmaWxl",
}
EXPECTED_CONTENT_EXTRACTED = {
    "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
    "_timestamp": "2023-05-01T09:10:21Z",
    "body": RESPONSE_CONTENT,
}

EXPECTED_FILES_FOLDERS = {}

RESPONSE_PERMISSION1 = {
    "grantedToV2": {
        "user": {
            "id": "user_id_1",
        }
    },
    "grantedToIdentitiesV2": [
        {
            "user": {
                "id": "user_id_2",
            },
            "group": {
                "id": "group_id_1",
            },
        },
    ],
}
RESPONSE_PERMISSION2 = {
    "grantedToV2": {
        "user": {
            "id": "user_id_3",
        }
    },
    "grantedToIdentitiesV2": [
        {
            "user": {
                "id": "user_id_4",
            },
            "group": {
                "id": "group_id_2",
            },
        }
    ],
}
RESPONSE_PERMISSION3 = {
    "grantedToV2": {
        "user": {
            "id": "user_id_3",
        }
    }
}
RESPONSE_PERMISSION_INVALID = {
    "grantedToV2": {"user": {"foo": "bar"}},
    "grantedToIdentitiesV2": [{"group": {"bar": "foo"}}],
}

EXPECTED_USER1_FILES_PERMISSION = [
    {
        "type": "folder",
        "title": "folder3",
        "_id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
        "_timestamp": "2023-05-01T09:09:19Z",
        "created_at": "2023-05-01T09:09:19Z",
        "size": 10484,
        "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder1",
        "mime_type": None,
        "_allow_access_control": [
            "group:group_id_1",
            "user_id:user_id_1",
            "user_id:user_id_2",
        ],
    },
    {
        "type": "file",
        "title": "doit.py",
        "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
        "_timestamp": "2023-05-01T09:10:21Z",
        "created_at": "2023-05-01T09:09:31Z",
        "size": 10484,
        "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=doit.py&action=default&mobileredirect=true",
        "mime_type": "application/python",
        "_allow_access_control": [
            "group:group_id_1",
            "user_id:user_id_1",
            "user_id:user_id_2",
        ],
    },
]
EXPECTED_USER2_FILES_PERMISSION = [
    {
        "type": "folder",
        "title": "folder4",
        "_id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
        "_timestamp": "2023-05-01T09:09:19Z",
        "created_at": "2023-05-01T09:09:19Z",
        "size": 10484,
        "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder4",
        "mime_type": None,
        "_allow_access_control": [
            "group:group_id_2",
            "user_id:user_id_3",
            "user_id:user_id_4",
        ],
    },
    {
        "type": "file",
        "title": "mac.txt",
        "_id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
        "_timestamp": "2023-05-01T09:10:21Z",
        "created_at": "2023-05-01T09:09:31Z",
        "size": 10484,
        "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/mac.txt?sourcedoc=34680133F84%7&file=mac.txt&action=default&mobileredirect=true",
        "mime_type": "plain/text",
        "_allow_access_control": [
            "group:group_id_2",
            "user_id:user_id_3",
            "user_id:user_id_4",
        ],
    },
]

RESPONSE_GROUPS = [{"name": "group1", "id": "123"}, {"name": "group2", "id": "234"}]

BATCHED_RESPONSE = {
    "responses": [
        {
            "id": "123",
            "body": {
                "value": [
                    {
                        "@microsoft.graph.downloadUrl": "https://example-download-url-item-3",
                        "createdDateTime": "2023-05-01T09:09:19Z",
                        "id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
                        "lastModifiedDateTime": "2023-05-01T09:09:19Z",
                        "name": "folder3",
                        "eTag": '"{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
                        "cTag": '"c:{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
                        "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder1",
                        "parentReference": {"path": "/drive/root:/hello"},
                        "size": 10484,
                    },
                ]
            },
        },
        {
            "id": "231",
            "body": {
                "@odata.nextLink": "https://graph.microsoft.com/v1.0/users/231/delta/next-page-token",
                "value": [
                    {
                        "@microsoft.graph.downloadUrl": "https://example-download-url-item-1",
                        "createdDateTime": "2023-05-01T09:09:31Z",
                        "id": "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
                        "lastModifiedDateTime": "2023-05-01T09:10:21Z",
                        "name": "doit.py",
                        "eTag": '"{2E301580-9Y39-4D32-A6D4-E34680133WE8},3"',
                        "cTag": '"c:{2E301580-9Y39-4D32-A6D4-E34680133WE8},3"',
                        "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/_layouts/15/Doc.aspx?sourcedoc=34680133F84%7&file=doit.py&action=default&mobileredirect=true",
                        "parentReference": {"path": "/drive/root:/anc"},
                        "size": 10484,
                        "file": {"mimeType": "application/python"},
                    },
                ],
            },
        },
    ]
}

NEXT_BATCH_RESPONSE = {
    "responses": [
        {
            "id": "231",
            "body": {
                "value": [
                    {
                        "createdDateTime": "2023-05-01T09:09:19Z",
                        "id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
                        "lastModifiedDateTime": "2023-05-01T09:09:19Z",
                        "name": "folder4",
                        "eTag": '"{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
                        "cTag": '"c:{2E301580-9B39-4D32-A6D4-E34680133F84},3"',
                        "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder4",
                        "parentReference": {"path": "/drive/root:/dummy"},
                        "size": 10484,
                    },
                ]
            },
        },
    ]
}


def token_retrieval_errors(message, error_code):
    error = ClientResponseError(None, None)
    error.status = error_code
    error.message = message
    return error


def get_stream_reader():
    async_mock = AsyncMock()
    async_mock.__aenter__ = AsyncMock(return_value=StreamReaderAsyncMock())
    return async_mock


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


def test_get_configuration():
    config = DataSourceConfiguration(
        config=OneDriveDataSource.get_default_configuration()
    )

    assert config["client_id"] == ""


@asynccontextmanager
async def create_onedrive_source(use_text_extraction_service=False):
    async with create_source(
        OneDriveDataSource,
        client_id="foo",
        client_secret="bar",
        tenant_id="faa",
        use_text_extraction_service=use_text_extraction_service,
    ) as source:
        yield source


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "extras",
    [
        (
            {
                "client_id": "",
                "client_secret": "",
                "tenant_id": "",
            }
        ),
    ],
)
async def test_validate_configuration_with_invalid_dependency_fields_raises_error(
    extras,
):
    async with create_source(OneDriveDataSource, **extras) as source:
        with pytest.raises(ConfigurableFieldValueError):
            await source.validate_config()


@pytest.mark.asyncio
async def test_close_with_client_session():
    async with create_onedrive_source() as source:
        source.client.access_token = "dummy"

        await source.close()

        assert not hasattr(source.client.__dict__, "session")


@pytest.mark.asyncio
async def test_set_access_token():
    async with create_onedrive_source() as source:
        mock_token = {"access_token": "msgraphtoken", "expires_in": "1234555"}
        async_response = AsyncMock()
        async_response.__aenter__ = AsyncMock(
            return_value=JSONAsyncMock(mock_token, 200)
        )

        with patch("aiohttp.request", return_value=async_response):
            await source.client.token._set_access_token()

            assert source.client.token.access_token == "msgraphtoken"


@pytest.mark.asyncio
async def test_ping_for_successful_connection():
    async with create_onedrive_source() as source:
        DUMMY_RESPONSE = {}
        source.client.get = AsyncIterator([[DUMMY_RESPONSE]])

        await source.ping()


@pytest.mark.asyncio
@patch("aiohttp.ClientSession.get")
async def test_ping_for_failed_connection_exception(mock_get):
    async with create_onedrive_source() as source:
        with patch.object(
            OneDriveClient, "get", side_effect=Exception("Something went wrong")
        ):
            with pytest.raises(Exception):
                await source.ping()


@pytest.mark.asyncio
async def test_get_token_raises_correct_exception_when_400():
    klass = OneDriveDataSource

    config = DataSourceConfiguration(config=klass.get_default_configuration())
    message = "Bad Request"
    token = AccessToken(configuration=config)

    with patch.object(
        AccessToken,
        "_set_access_token",
        side_effect=token_retrieval_errors(message, 400),
    ):
        with pytest.raises(TokenRetrievalError) as e:
            await token.get()

        assert e.match("Tenant ID")
        assert e.match("Client ID")


@pytest.mark.asyncio
async def test_get_token_raises_correct_exception_when_401():
    klass = OneDriveDataSource

    config = DataSourceConfiguration(config=klass.get_default_configuration())
    message = "Unauthorized"
    token = AccessToken(configuration=config)

    with patch.object(
        AccessToken,
        "_set_access_token",
        side_effect=token_retrieval_errors(message, 401),
    ):
        with pytest.raises(TokenRetrievalError) as e:
            await token.get()

        assert e.match("Client Secret")


@pytest.mark.asyncio
async def test_get_token_raises_correct_exception_when_any_other_status():
    klass = OneDriveDataSource

    config = DataSourceConfiguration(config=klass.get_default_configuration())
    message = "Internal server error"
    token = AccessToken(configuration=config)

    with patch.object(
        AccessToken,
        "_set_access_token",
        side_effect=token_retrieval_errors(message, 500),
    ):
        with pytest.raises(TokenRetrievalError) as e:
            await token.get()

        assert e.match(message)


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
    async with create_onedrive_source() as source:
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch(
                "aiohttp.ClientSession.get",
                side_effect=[initial_response, retried_response],
            ):
                async for response in source.client.get(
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
    with patch("connectors.sources.onedrive.client.DEFAULT_RETRY_SECONDS", 0.3):
        async with create_onedrive_source() as source:
            with patch.object(AccessToken, "get", return_value="abc"):
                with patch(
                    "aiohttp.ClientSession.get",
                    side_effect=[initial_response, retried_response],
                ):
                    async for response in source.client.get(
                        url="http://localhost:1000/sample"
                    ):
                        result = await response.json()

        assert result == payload


@pytest.mark.asyncio
async def test_get_with_404_status():
    error = ClientResponseError(None, None)
    error.status = 404

    async with create_onedrive_source() as source:
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch(
                "aiohttp.ClientSession.get",
                side_effect=error,
            ):
                with pytest.raises(NotFound):
                    async for response in source.client.get(
                        url="http://localhost:1000/err"
                    ):
                        await response.json()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_get_with_500_status():
    error = ClientResponseError(None, None)
    error.status = 500

    async with create_onedrive_source() as source:
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch(
                "aiohttp.ClientSession.get",
                side_effect=error,
            ):
                with pytest.raises(InternalServerError):
                    async for response in source.client.get(
                        url="http://localhost:1000/err"
                    ):
                        await response.json()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_post_with_429_status():
    initial_response = ClientPayloadError(None, None)
    initial_response.status = 429
    initial_response.message = "rate-limited"
    initial_response.headers = {"Retry-After": 0.1}

    retried_response = AsyncMock()
    payload = {"value": "Test rate limit"}

    retried_response.__aenter__ = AsyncMock(return_value=JSONAsyncMock(payload))
    async with create_onedrive_source() as source:
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch(
                "aiohttp.ClientSession.post",
                side_effect=[initial_response, retried_response],
            ):
                async for response in source.client.post(
                    url="http://localhost:1000/sample"
                ):
                    result = await response.json()

    assert result == payload


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_post_with_429_status_without_retry_after_header():
    initial_response = ClientPayloadError(None, None)
    initial_response.status = 429
    initial_response.message = "rate-limited"

    retried_response = AsyncMock()
    payload = {"value": "Test rate limit"}

    retried_response.__aenter__ = AsyncMock(return_value=JSONAsyncMock(payload))
    with patch("connectors.sources.onedrive.client.DEFAULT_RETRY_SECONDS", 0.3):
        async with create_onedrive_source() as source:
            with patch.object(AccessToken, "get", return_value="abc"):
                with patch(
                    "aiohttp.ClientSession.post",
                    side_effect=[initial_response, retried_response],
                ):
                    async for response in source.client.post(
                        url="http://localhost:1000/sample"
                    ):
                        result = await response.json()

        assert result == payload


@pytest.mark.asyncio
async def test_list_groups():
    async with create_onedrive_source() as source:
        with patch.object(
            OneDriveClient,
            "paginated_api_call",
            return_value=AsyncIterator([RESPONSE_GROUPS]),
        ):
            response = []
            async for group in source.client.list_groups("user-1"):
                response.append(group)

        assert response == RESPONSE_GROUPS


@pytest.mark.asyncio
async def test_list_permissions():
    async with create_onedrive_source() as source:
        with patch.object(
            OneDriveClient,
            "paginated_api_call",
            return_value=AsyncIterator([[RESPONSE_PERMISSION1]]),
        ):
            async for permission in source.client.list_file_permission(
                "user-1", "file-1"
            ):
                assert permission == RESPONSE_PERMISSION1


@patch.object(
    OneDriveClient,
    "list_file_permission",
    side_effect=[
        (
            AsyncIterator(
                [
                    RESPONSE_PERMISSION1,
                    RESPONSE_PERMISSION3,
                    RESPONSE_PERMISSION_INVALID,
                ]
            )
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_entity_permission_when_response_missing_content(
    permissions, patch_logger
):
    async with create_onedrive_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        response = await source.get_entity_permission("user-1", "file-1")
        assert response == [
            "user_id:user_id_1",
            "user_id:user_id_2",
            "group:group_id_1",
            "user_id:user_id_3",
        ]
        patch_logger.assert_present(
            "Unexpected response structure for user user-1 for file file-1 in `grantedToV2` response"
        )
        patch_logger.assert_present(
            "Unexpected response structure for user user-1 for file file-1 in `grantedToIdentitiesV2` response"
        )


@pytest.mark.asyncio
async def test_get_owned_files():
    async with create_onedrive_source() as source:
        async_response = AsyncMock()
        async_response.__aenter__ = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_FILES)
        )
        response = []
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch("aiohttp.ClientSession.get", return_value=async_response):
                with patch.object(
                    OneDriveClient,
                    "list_users",
                    return_value=AsyncIterator([EXPECTED_USERS]),
                ) as user:
                    async for file, _ in source.client.get_owned_files(user["id"]):
                        response.append(file)

        assert response == EXPECTED_FILES


@pytest.mark.asyncio
async def test_paginated_api_call_follows_next_link_after_empty_page():
    async with create_onedrive_source() as source:
        first_page_url = "https://graph.microsoft.com/v1.0/users?$top=999"
        next_page_url = "https://graph.microsoft.com/v1.0/users?$skiptoken=page-2"
        pages = {
            first_page_url: {"value": [], "@odata.nextLink": next_page_url},
            next_page_url: {"value": [{"id": "user-1"}]},
        }
        requested_urls = []

        async def get(url, header=None):
            requested_urls.append(url)
            yield JSONAsyncMock(pages[url])

        source.client.get = get

        responses = [
            response
            async for response in source.client.paginated_api_call(
                "https://graph.microsoft.com/v1.0/users"
            )
        ]

        assert requested_urls == [first_page_url, next_page_url]
        assert responses == [[{"id": "user-1"}]]


USERS_URL = "https://graph.microsoft.com/v1.0/users"
USERS_NEXT_PAGE_URL = "https://graph.microsoft.com/v1.0/users?$skiptoken=page-2"
USER_1 = {"id": "user-1", "mail": "user1@example.com"}
USER_2 = {"id": "user-2", "mail": "user2@example.com"}


def _listing_error(status_code):
    """An error raised by a Graph request once its retries are used up: an HTTP
    status, or None for a request that got no response at all."""
    if status_code is None:
        return ServerDisconnectedError()
    return ClientResponseError(
        status=status_code,
        request_info=RequestInfo(real_url="", method=None, headers=None, url=""),
        history=None,
    )


def _expected_error(status_code):
    return {
        404: NotFound,
        429: ThrottledError,
        500: InternalServerError,
        503: ThrottledError,
    }.get(status_code, type(_listing_error(status_code)))


def _graph_page(page):
    response = AsyncMock()
    response.__aenter__ = AsyncMock(return_value=page)
    return response


def _users_listing(fail_on_page, error):
    """Two pages of users; the request for page `fail_on_page` raises `error`."""

    def get(url, headers):
        page = 2 if url == USERS_NEXT_PAGE_URL else 1
        if page == fail_on_page:
            raise error
        if page == 1:
            return _graph_page(
                JSONAsyncMock(
                    {"value": [USER_1], "@odata.nextLink": USERS_NEXT_PAGE_URL}
                )
            )
        return _graph_page(JSONAsyncMock({"value": [USER_2]}))

    return get


async def _list_users_pages(source, get, pages):
    with patch.object(AccessToken, "get", return_value="abc"):
        with patch("aiohttp.ClientSession.get", side_effect=get):
            async for page in source.client.paginated_api_call(USERS_URL):
                pages.append(page)


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [403, 404])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_paginated_api_call_skips_listing_that_cannot_be_read(status_code):
    async with create_onedrive_source() as source:
        pages = []
        await _list_users_pages(
            source, _users_listing(1, _listing_error(status_code)), pages
        )

    assert pages == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [400, 401, 429, 500, 502, 503, None])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@patch("connectors.sources.onedrive.client.DEFAULT_RETRY_SECONDS", 0)
async def test_paginated_api_call_raises_when_the_first_page_fails(status_code):
    """Ending the listing would end the sync without it, and a full sync would
    then delete every document it did not list."""
    async with create_onedrive_source() as source:
        pages = []
        with pytest.raises(_expected_error(status_code)):
            await _list_users_pages(
                source, _users_listing(1, _listing_error(status_code)), pages
            )

    assert pages == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [403, 404, 429, 500, 503, None])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@patch("connectors.sources.onedrive.client.DEFAULT_RETRY_SECONDS", 0)
async def test_paginated_api_call_raises_when_a_later_page_fails(status_code):
    """A listing that fails after its first page is never skipped: the sync would
    end with part of it and a full sync would delete the rest."""
    async with create_onedrive_source() as source:
        pages = []
        with pytest.raises(_expected_error(status_code)):
            await _list_users_pages(
                source, _users_listing(2, _listing_error(status_code)), pages
            )

    assert pages == [[USER_1]]


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_on_page", [1, 2])
@pytest.mark.parametrize("status_code", [403, 404])
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_list_users_raises_when_the_users_listing_is_unavailable(
    status_code, fail_on_page
):
    """Every sync starts from the users list, so a 403 or 404 there must not read
    as a tenant without users: a full sync would then delete the whole index."""
    async with create_onedrive_source() as source:
        users = []
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch(
                "aiohttp.ClientSession.get",
                side_effect=_users_listing(fail_on_page, _listing_error(status_code)),
            ):
                with pytest.raises(_expected_error(status_code)):
                    async for user in source.client.list_users():
                        users.append(user)

    assert users == ([] if fail_on_page == 1 else [USER_1])


@pytest.mark.asyncio
async def test_paginated_api_call_raises_when_a_page_body_is_incomplete():
    class IncompletePage(JSONAsyncMock):
        async def json(self):
            msg = "Response payload is not completed"
            raise ClientPayloadError(msg)

    def get(url, headers):
        if url == USERS_NEXT_PAGE_URL:
            return _graph_page(IncompletePage({}))
        return _users_listing(None, None)(url, headers)

    async with create_onedrive_source() as source:
        pages = []
        with pytest.raises(ClientPayloadError):
            await _list_users_pages(source, get, pages)

    assert pages == [[USER_1]]


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
@patch("connectors.sources.onedrive.client.DEFAULT_RETRY_SECONDS", 0)
async def test_get_docs_raises_when_listing_users_fails():
    """Without the fix the sync listed the files of user-1 only, and a full sync
    deleted the files of every other user."""
    async with create_onedrive_source() as source:
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch(
                "aiohttp.ClientSession.get",
                side_effect=_users_listing(2, _listing_error(503)),
            ):
                with patch.object(
                    OneDriveDataSource,
                    "json_batching",
                    return_value=AsyncIterator([]),
                ) as json_batching:
                    with pytest.raises(ThrottledError):
                        async for _ in source.get_docs():
                            pass

    json_batching.assert_not_called()


@pytest.mark.asyncio
async def test_list_users():
    async with create_onedrive_source() as source:
        response = []
        async_response = AsyncMock()
        async_response.__aenter__ = AsyncMock(
            return_value=JSONAsyncMock(RESPONSE_USERS)
        )
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch("aiohttp.ClientSession.get", return_value=async_response):
                async for user in source.client.list_users():
                    response.append(user)

            assert response == EXPECTED_USERS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "file, download_url, expected_content",
    [
        (MOCK_ATTACHMENT, "https://content1", EXPECTED_CONTENT),
        (MOCK_ATTACHMENT_WITHOUT_EXTENSION, "https://content2", None),
        (MOCK_ATTACHMENT_WITH_LARGE_DATA, "https://content3", None),
        (MOCK_ATTACHMENT_WITH_UNSUPPORTED_EXTENSION, "https://content4", None),
    ],
)
async def test_get_content_when_is_downloadable_is_true(
    file, download_url, expected_content
):
    async with create_onedrive_source() as source:
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch("aiohttp.ClientSession.get", return_value=get_stream_reader()):
                with patch(
                    "aiohttp.StreamReader.iter_chunked",
                    return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
                ):
                    response = await source.get_content(
                        file=file,
                        download_url=download_url,
                        doit=True,
                    )
                    assert response == expected_content


@pytest.mark.asyncio
async def test_get_content_with_extraction_service():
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
        async with create_onedrive_source(use_text_extraction_service=True) as source:
            with patch.object(AccessToken, "get", return_value="abc"):
                with patch(
                    "aiohttp.ClientSession.get", return_value=get_stream_reader()
                ):
                    with patch(
                        "aiohttp.StreamReader.iter_chunked",
                        return_value=AsyncIterator([bytes(RESPONSE_CONTENT, "utf-8")]),
                    ):
                        response = await source.get_content(
                            file=MOCK_ATTACHMENT,
                            download_url="https://content1",
                            doit=True,
                        )
                        assert response == EXPECTED_CONTENT_EXTRACTED


@pytest.mark.asyncio
async def test_prepare_doc_when_file_none():
    async with create_onedrive_source() as source:
        mock_response = {
            "createdDateTime": "2023-05-01T09:09:19Z",
            "eTag": '"{FF3F899A-2CBB-4D06-AE16-BBBBF5C35C4E},1"',
            "id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
            "lastModifiedDateTime": "2023-05-01T09:09:19Z",
            "name": "folder1",
            "webUrl": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder1",
            "cTag": '"c:{FF3F899A-2CBB-4D06-AE16-BBBBF5C35C4E},0"',
            "parentReference": {"path": "root"},
            "size": 10484,
            "file": None,
        }
        result = source.prepare_doc(mock_response)
        assert result == {
            "type": "folder",
            "title": "folder1",
            "_id": "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
            "_timestamp": "2023-05-01T09:09:19Z",
            "created_at": "2023-05-01T09:09:19Z",
            "size": 10484,
            "url": "https://w076v-my.sharepoint.com/personal/adel_w076v_onmicrosoft_com/Documents/folder1",
            "mime_type": None,
        }


@pytest.mark.asyncio
async def test_lookup_request_by_id():
    async with create_onedrive_source() as source:
        requests = [
            {"id": "1", "url": "user1/delta"},
            {"id": "2", "url": "user2/delta"},
        ]

        result = source.lookup_request_by_id(requests, "2")
        assert result == requests[1]


@pytest.mark.asyncio
async def test_json_batching():
    async_response, next_page_response = AsyncMock(), AsyncMock()
    result = []
    expected_result = [
        "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
        "01DABHRNUACUYC4OM3GJG2NVHDI2ABGP4E",
        "01DABHRNU2RE777OZMAZG24FV3XP24GXCO",
    ]

    async_response.__aenter__ = AsyncMock(return_value=JSONAsyncMock(BATCHED_RESPONSE))
    next_page_response.__aenter__ = AsyncMock(
        return_value=JSONAsyncMock(NEXT_BATCH_RESPONSE)
    )
    async with create_onedrive_source() as source:
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch(
                "aiohttp.ClientSession.post",
                side_effect=[async_response, next_page_response],
            ):
                async for response in source.json_batching(
                    batched_apis=[
                        {"method": "GET", "id": "123", "url": "/users/user1/delta"},
                        {"method": "GET", "id": "231", "url": "/users/user2/delta"},
                    ]
                ):
                    file = response.get("body", {}).get("value", [])
                    result.append(file[0].get("id"))

    assert result == expected_result


def _batch_post(batch_responses, sent_batches):
    responses = iter(batch_responses)

    async def post(url, payload=None):
        sent_batches.append(json.loads(payload)["requests"])
        yield JSONAsyncMock(next(responses))

    return post


def _file_page(request_id, file_id):
    return {"id": request_id, "status": 200, "body": {"value": [{"id": file_id}]}}


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [429, 503])
async def test_json_batching_retries_throttled_request_after_retry_after(status):
    # OneDrive answers a throttled request in a batch with 429 or 503 and a
    # Retry-After header; the request has to be sent again after that delay.
    throttled = {"id": "231", "status": status, "headers": {"Retry-After": "7"}}
    sent_batches = []
    async with create_onedrive_source() as source:
        source.client.post = _batch_post(
            [
                {"responses": [_file_page("123", "file-1"), throttled]},
                {"responses": [_file_page("231", "file-2")]},
            ],
            sent_batches,
        )
        with patch.object(source.client._sleeps, "sleep", AsyncMock()) as sleep:
            files = [
                response["body"]["value"][0]["id"]
                async for response in source.json_batching(
                    batched_apis=[
                        source._prepare_batch("123", "users/123/drive/root/delta"),
                        source._prepare_batch("231", "users/231/drive/root/delta"),
                    ]
                )
            ]

    assert files == ["file-1", "file-2"]
    assert [[request["id"] for request in batch] for batch in sent_batches] == [
        ["123", "231"],
        ["231"],
    ]
    sleep.assert_awaited_once_with(7)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "headers, expected_sleep",
    [
        ([{"Retry-After": "7"}, {"Retry-After": "12"}], 12),
        ([{"Retry-After": "12"}, {"Retry-After": "7"}], 12),
        ([{}, {"Retry-After": "7"}], DEFAULT_RETRY_SECONDS),
        ([{"Retry-After": "soon"}, {"Retry-After": "7"}], DEFAULT_RETRY_SECONDS),
    ],
)
async def test_json_batching_waits_for_longest_retry_after(headers, expected_sleep):
    throttled = [
        {"id": request_id, "status": 429, "headers": header}
        for request_id, header in zip(["123", "231"], headers, strict=False)
    ]
    sent_batches = []
    async with create_onedrive_source() as source:
        source.client.post = _batch_post(
            [
                {"responses": throttled},
                {"responses": [_file_page("123", "file-1"), _file_page("231", "f-2")]},
            ],
            sent_batches,
        )
        with patch.object(source.client._sleeps, "sleep", AsyncMock()) as sleep:
            [
                _
                async for _ in source.json_batching(
                    batched_apis=[
                        source._prepare_batch("123", "users/123/drive/root/delta"),
                        source._prepare_batch("231", "users/231/drive/root/delta"),
                    ]
                )
            ]

    assert len(sent_batches) == 2
    sleep.assert_awaited_once_with(expected_sleep)


@pytest.mark.asyncio
async def test_json_batching_does_not_retry_failed_request():
    not_found = {
        "id": "231",
        "status": 404,
        "body": {"error": {"code": "ResourceNotFound"}},
    }
    sent_batches = []
    async with create_onedrive_source() as source:
        source.client.post = _batch_post(
            [{"responses": [_file_page("123", "file-1"), not_found]}], sent_batches
        )
        with patch.object(source.client._sleeps, "sleep", AsyncMock()) as sleep:
            files = [
                response["body"]["value"][0]["id"]
                async for response in source.json_batching(
                    batched_apis=[
                        source._prepare_batch("123", "users/123/drive/root/delta"),
                        source._prepare_batch("231", "users/231/drive/root/delta"),
                    ]
                )
            ]

    assert files == ["file-1"]
    assert len(sent_batches) == 1
    sleep.assert_not_awaited()


@patch.object(OneDriveClient, "list_users", return_value=AsyncIterator(EXPECTED_USERS))
@patch.object(
    OneDriveDataSource,
    "json_batching",
    side_effect=[
        (
            AsyncIterator(
                [
                    ({"body": {"value": RESPONSE_USER1_FILES}}),
                    ({"body": {"value": RESPONSE_USER2_FILES}}),
                ],
            )
        )
    ],
)
@pytest.mark.asyncio
async def test_get_docs(users_patch, files_patch):
    async with create_onedrive_source() as source:
        expected_responses = [*EXPECTED_USER1_FILES, *EXPECTED_USER2_FILES]
        source.get_content = AsyncMock(return_value=EXPECTED_CONTENT)

        documents, downloads = [], []
        async for item, content in source.get_docs():
            documents.append(item)

            if content:
                downloads.append(content)

        assert documents == expected_responses

        assert len(downloads) == 2


@pytest.mark.parametrize(
    "advanced_rules, expected_validation_result",
    [
        (
            # valid: empty array should be valid
            [],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: empty object should also be valid -> default value in Kibana
            {},
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: one custom query
            [
                {
                    "owners": ["a1@onmicrosoft.com", "b1@onmicrosoft.com"],
                    "parentPathPattern": "/drive/root:/folder1/folder2",
                }
            ],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: two custom queries
            [
                {
                    "owners": ["a1@onmicrosoft.com"],
                    "skipFilesWithExtensions": [".py"],
                },
                {
                    "owners": ["b1@onmicrosoft.com", "c1@onmicrosoft.com"],
                    "parentPathPattern": "/drive/root:/hello/*",
                },
            ],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # invalid: value empty
            [
                {"owners": ["a1@onmicrosoft.com"], "parentPathPattern": ""},
                {"owners": ["a1@onmicrosoft.com"]},
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: unallowed key
            [{"owners": ["a1@onmicrosoft.com"], "path": "/drive/root:/a/**"}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: invalid format in owners
            {"owners": ["abccom.in"]},
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: array of arrays -> wrong type
            [
                {
                    "owners": ["a1@onmicrosoft.com"],
                    "skipFilesWithExtensions": [[".pdf", ".exe"], [".docs"]],
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validation(advanced_rules, expected_validation_result):
    async with create_onedrive_source() as source:
        validation_result = await OneDriveAdvancedRulesValidator(source).validate(
            advanced_rules
        )

        assert validation_result == expected_validation_result


@pytest.mark.parametrize(
    "filtering",
    [
        Filter(
            {
                ADVANCED_SNIPPET: {
                    "value": [
                        {
                            "owners": ["AdeleV@w076v.onmicrosoft.com"],
                            "skipFilesWithExtensions": [".py"],
                        },
                        {
                            "owners": ["AlexW@w076v.onmicrosoft.com"],
                            "parentPathPattern": "/drive/root:/hello/*",
                        },
                    ],
                }
            }
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules(filtering):
    async with create_onedrive_source() as source:
        with patch.object(AccessToken, "get", return_value="abc"):
            with patch.object(
                OneDriveClient,
                "list_users",
                return_value=AsyncIterator(EXPECTED_USERS),
            ):
                async_response_user1 = AsyncMock()
                async_response_user1.__aenter__ = AsyncMock(
                    return_value=JSONAsyncMock({"value": RESPONSE_USER1_FILES})
                )

                async_response_user2 = AsyncMock()
                async_response_user2.__aenter__ = AsyncMock(
                    return_value=JSONAsyncMock({"value": RESPONSE_USER2_FILES})
                )

                with patch(
                    "aiohttp.ClientSession.get",
                    side_effect=[async_response_user1, async_response_user2],
                ):
                    documents = []
                    expected_responses = [
                        EXPECTED_USER1_FILES[0],
                        EXPECTED_USER2_FILES[1],
                    ]
                    async for item, _ in source.get_docs(filtering):
                        documents.append(item)

        assert documents == expected_responses


@pytest.mark.parametrize(
    "filtering",
    [
        Filter(
            {
                ADVANCED_SNIPPET: {
                    "value": [
                        {
                            "owners": ["AdeleV@w076v.onmicrosoft.com"],
                            "skipFilesWithExtensions": [".py"],
                        },
                        {
                            "owners": ["AlexW@w076v.onmicrosoft.com"],
                            "parentPathPattern": "/drive/root:/hello/*",
                        },
                    ],
                }
            }
        ),
    ],
)
@patch.object(
    OneDriveClient,
    "list_file_permission",
    side_effect=[
        (AsyncIterator([RESPONSE_PERMISSION1])),
        (AsyncIterator([RESPONSE_PERMISSION2])),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules_and_dls_enabled(
    permissions_patch, filtering
):
    async with create_onedrive_source() as source:
        source._dls_enabled = MagicMock(return_value=True)

        with patch.object(AccessToken, "get", return_value="abc"):
            with patch.object(
                OneDriveClient,
                "list_users",
                return_value=AsyncIterator(EXPECTED_USERS),
            ):
                async_response_user1 = AsyncMock()
                async_response_user1.__aenter__ = AsyncMock(
                    return_value=JSONAsyncMock({"value": RESPONSE_USER1_FILES})
                )

                async_response_user2 = AsyncMock()
                async_response_user2.__aenter__ = AsyncMock(
                    return_value=JSONAsyncMock({"value": RESPONSE_USER2_FILES})
                )

                with patch(
                    "aiohttp.ClientSession.get",
                    side_effect=[async_response_user1, async_response_user2],
                ):
                    documents = []
                    expected_responses = [
                        EXPECTED_USER1_FILES_PERMISSION[0],
                        EXPECTED_USER2_FILES_PERMISSION[1],
                    ]
                    async for item, _ in source.get_docs(filtering):
                        item.get("_allow_access_control", []).sort()
                        documents.append(item)

        assert documents == expected_responses


@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules_matches_owners_regardless_of_case():
    # Graph returns "AdeleV@w076v.onmicrosoft.com"; the rule spells it in lowercase
    filtering = Filter(
        {
            ADVANCED_SNIPPET: {
                "value": [
                    {
                        "owners": [
                            "adelev@w076v.onmicrosoft.com",
                            "unknown@w076v.onmicrosoft.com",
                        ]
                    },
                ],
            }
        }
    )
    async with create_onedrive_source() as source:
        with patch.object(
            OneDriveClient,
            "list_users",
            return_value=AsyncIterator(EXPECTED_USERS),
        ):
            with patch.object(
                OneDriveClient,
                "get_owned_files",
                return_value=AsyncIterator([]),
            ) as get_owned_files:
                async for _ in source.get_docs(filtering):
                    pass

        get_owned_files.assert_called_once_with(
            "3fada5d6-125c-4aaa-bc23-09b5d301b2a7", None, ""
        )


@pytest.mark.asyncio
async def test_get_access_control_dls_disabled():
    async with create_onedrive_source() as source:
        source._dls_enabled = MagicMock(return_value=False)

        acl = []
        async for access_control in source.get_access_control():
            acl.append(access_control)

        assert len(acl) == 0


@pytest.mark.asyncio
async def test_get_access_control_dls_enabled():
    expected_user_access_control = [
        [
            "email:AdeleV@w076v.onmicrosoft.com",
            "group:e35d6159-f6c1-462c-a60c-11f29880e9c0",
            "user:AdeleV@w076v.onmicrosoft.com",
            "user_id:3fada5d6-125c-4aaa-bc23-09b5d301b2a7",
        ],
        [
            "email:AlexW@w076v.onmicrosoft.com",
            "group:5010ad09-7ad0-48e7-8047-1ae0f6117a17",
            "user:AlexW@w076v.onmicrosoft.com",
            "user_id:8e083933-1720-4d2f-80d0-3976669b40ee",
        ],
    ]

    async with create_onedrive_source() as source:
        source._dls_enabled = MagicMock(return_value=True)

        with patch.object(AccessToken, "get", return_value="abc"):
            with patch.object(
                OneDriveClient,
                "list_users",
                return_value=AsyncIterator(EXPECTED_USERS),
            ):
                user_access_control = []
                async for user_doc in source.get_access_control():
                    user_doc["query"]["template"]["params"]["access_control"].sort()
                    user_access_control.append(
                        user_doc["query"]["template"]["params"]["access_control"]
                    )

                assert expected_user_access_control == user_access_control


@pytest.mark.asyncio
async def test_get_access_control_pages_groups_when_expand_is_truncated():
    # Graph returns at most 20 items for $expand=transitiveMemberOf and no
    # nextLink, so a user with exactly 20 expanded groups may be in more.
    expanded_groups = [{"id": f"group-{i}"} for i in range(20)]
    all_groups = [{"id": f"group-{i}"} for i in range(25)]
    user = {
        "mail": "AdeleV@w076v.onmicrosoft.com",
        "id": "3fada5d6-125c-4aaa-bc23-09b5d301b2a7",
        "userPrincipalName": "AdeleV@w076v.onmicrosoft.com",
        "transitiveMemberOf": expanded_groups,
    }

    async with create_onedrive_source() as source:
        source._dls_enabled = MagicMock(return_value=True)

        with (
            patch.object(
                OneDriveClient, "list_users", return_value=AsyncIterator([user])
            ),
            patch.object(
                OneDriveClient, "list_groups", return_value=AsyncIterator(all_groups)
            ) as list_groups,
        ):
            user_docs = [user_doc async for user_doc in source.get_access_control()]

        list_groups.assert_called_once_with(user_id=user["id"])
        access_control = user_docs[0]["query"]["template"]["params"]["access_control"]
        assert {f"group:group-{i}" for i in range(25)}.issubset(access_control)


@patch.object(OneDriveClient, "list_users", return_value=AsyncIterator(EXPECTED_USERS))
@patch.object(
    OneDriveDataSource,
    "json_batching",
    side_effect=[
        (
            AsyncIterator(
                [
                    ({"body": {"value": RESPONSE_USER1_FILES}}),
                    ({"body": {"value": RESPONSE_USER2_FILES}}),
                ]
            )
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_without_dls_enabled(users_patch, files_patch):
    async with create_onedrive_source() as source:
        source._dls_enabled = MagicMock(return_value=False)

        expected_responses = [*EXPECTED_USER1_FILES, *EXPECTED_USER2_FILES]
        source.get_content = AsyncMock(return_value=EXPECTED_CONTENT)

        documents, downloads = [], []
        async for item, content in source.get_docs():
            documents.append(item)

            if content:
                downloads.append(content)

        assert documents == expected_responses

        assert len(downloads) == 2


@patch.object(OneDriveClient, "list_users", return_value=AsyncIterator(EXPECTED_USERS))
@patch.object(
    OneDriveDataSource,
    "json_batching",
    side_effect=[
        (
            AsyncIterator(
                [
                    ({"body": {"value": RESPONSE_USER1_FILES}}.copy()),
                    ({"body": {"value": RESPONSE_USER2_FILES}}.copy()),
                ]
            )
        ),
    ],
)
@patch.object(
    OneDriveClient,
    "list_file_permission",
    side_effect=[
        (AsyncIterator([RESPONSE_PERMISSION1])),
        (AsyncIterator([RESPONSE_PERMISSION1])),
        (AsyncIterator([RESPONSE_PERMISSION2])),
        (AsyncIterator([RESPONSE_PERMISSION2])),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_with_dls_enabled(users_patch, files_patch, permissions_patch):
    async with create_onedrive_source() as source:
        source._dls_enabled = MagicMock(return_value=True)

        expected_responses = [
            *EXPECTED_USER1_FILES_PERMISSION,
            *EXPECTED_USER2_FILES_PERMISSION,
        ]
        source.get_content = AsyncMock(side_effect=[EXPECTED_CONTENT, EXPECTED_CONTENT])

        documents, downloads = [], []
        async for item, content in source.get_docs():
            item.get("_allow_access_control", []).sort()
            documents.append(item)

            if content:
                downloads.append(content)

        assert documents == expected_responses

        assert len(downloads) == 2
