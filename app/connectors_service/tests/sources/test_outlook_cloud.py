#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Outlook Cloud (Microsoft Graph) source class methods"""

import ast
import asyncio
import base64
import re
from contextlib import asynccontextmanager
from email import message_from_bytes
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.parse import unquote, unquote_plus

import pytest
from aiohttp.client_exceptions import (
    ClientOSError,
    ClientPayloadError,
    ClientResponseError,
    ServerDisconnectedError,
)
from aioresponses.core import normalize_url
from connectors_sdk.source import DataSourceConfiguration
from exchangelib.recurrence import (
    AbsoluteMonthlyPattern,
    AbsoluteYearlyPattern,
    DailyPattern,
    RelativeMonthlyPattern,
    RelativeYearlyPattern,
    WeeklyPattern,
)

from connectors.access_control import ACCESS_CONTROL
from connectors.config import _default_config
from connectors.sources import outlook_cloud
from connectors.sources.outlook_cloud import OutlookCloudDataSource
from connectors.sources.outlook_cloud import client as outlook_cloud_client
from connectors.sources.outlook_cloud import formatter as outlook_cloud_formatter
from connectors.sources.outlook_cloud.client import NoAccessibleMailboxes
from connectors.sources.outlook_cloud.constants import (
    CALENDAR_FIELDS,
    CONTACT_FIELDS,
    DEFAULT_MAIL_FOLDERS,
    DEFAULT_RETRY_SECONDS,
    DISTRIBUTION_LIST_EXPAND,
    DISTRIBUTION_LIST_FIELDS,
    EVENT_FIELDS,
    EXCLUDED_WELL_KNOWN_FOLDERS,
    EXPAND_ATTACHMENTS,
    FOLDER_FIELDS,
    GRAPH_BASE_URL,
    INBOX_MAIL_OBJECT,
    MAILBOX_ACCESSIBLE,
    MAILBOX_MISSING,
    MAILBOX_OUT_OF_SCOPE,
    MESSAGE_FIELDS,
    NETWORK_RETRY_SECONDS,
    RETRIES,
)
from connectors.sources.outlook_cloud.formatter import OutlookCloudDocFormatter
from connectors.sources.outlook_cloud.utils import graph_recurrence_to_legacy
from connectors.sources.shared.microsoft.graph import (
    PermissionsMissing,
    TokenFetchFailed,
)
from tests.sources.outlook_contract import (
    assert_conforms,
    assert_identity_document,
    assert_reachable_by_owner,
    granted_identities,
)
from tests.sources.support import create_source

TENANT_ID = "tenant-id"
TOKEN_URL = f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token"
PING_URL = f"{GRAPH_BASE_URL}/users?$top=1&$select=id"
USERS_URL = re.compile(rf"^{re.escape(GRAPH_BASE_URL)}/users\?.*filter.*$")
NEXT_PAGE_URL = f"{GRAPH_BASE_URL}/users?$skiptoken=page-2"


def mailbox_url(user_id):
    return f"{GRAPH_BASE_URL}/users/{user_id}/mailFolders/inbox?$select=id"


def user(user_id, mail="user@example.com"):
    return {"id": user_id, "displayName": user_id, "mail": mail, "jobTitle": None}


def create_outlook_cloud_source(**extras):
    return create_source(
        OutlookCloudDataSource,
        tenant_id=TENANT_ID,
        client_id="client-id",
        client_secret="client-secret",
        **extras,
    )


@pytest.fixture
def graph(mock_responses):
    """Mock the token endpoint; tests add the Graph endpoints they need."""
    mock_responses.post(
        TOKEN_URL,
        payload={"access_token": "fake-token", "expires_in": 3600},
        repeat=True,
    )
    return mock_responses


def requests_to(mock_responses, url):
    return [
        call
        for (method, request_url), calls in mock_responses.requests.items()
        if method == "GET" and request_url == normalize_url(url)
        for call in calls
    ]


def test_get_configuration():
    config = DataSourceConfiguration(OutlookCloudDataSource.get_default_configuration())

    assert list(config.to_dict()) == [
        "tenant_id",
        "client_id",
        "client_secret",
        "sync_all_mail_folders",
        "use_text_extraction_service",
        "include_full_raw_message",
        "use_document_level_security",
    ]
    assert config.to_dict()["client_secret"]["sensitive"] is True


def test_outlook_cloud_is_not_registered_in_config():
    assert "outlook_cloud" not in _default_config()["sources"]


def test_outlook_cloud_does_not_use_ews():
    forbidden = ("exchangelib", "connectors.sources.exchange_server")
    for path in Path(outlook_cloud.__file__).parent.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                modules = [node.module or ""]
            else:
                continue
            assert not [m for m in modules if m.startswith(forbidden)], path.name


@pytest.mark.asyncio
async def test_ping(graph):
    graph.get(PING_URL, payload={"value": []})

    async with create_outlook_cloud_source() as source:
        await source.ping()

    headers = requests_to(graph, PING_URL)[0].kwargs["headers"]
    assert headers["Authorization"] == "Bearer fake-token"
    assert headers["Prefer"] == 'IdType="ImmutableId", outlook.timezone="UTC"'


@pytest.mark.asyncio
async def test_ping_raises_when_users_cannot_be_listed(graph):
    graph.get(PING_URL, status=403)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(PermissionsMissing, match="User.Read.All"):
            await source.ping()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", return_value=0)
async def test_ping_raises_when_token_is_refused(_sleep, mock_responses):
    mock_responses.post(TOKEN_URL, status=401, repeat=True)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(TokenFetchFailed):
            await source.ping()


@pytest.mark.asyncio
async def test_get_users_follows_pagination(graph):
    graph.get(
        USERS_URL,
        payload={"value": [user("1"), user("2")], "@odata.nextLink": NEXT_PAGE_URL},
    )
    graph.get(NEXT_PAGE_URL, payload={"value": [user("3")]})

    async with create_outlook_cloud_source() as source:
        users = [u async for u in source.client.get_users()]

    assert [u["id"] for u in users] == ["1", "2", "3"]
    # aioresponses stores the URL encoded twice; decode it back to read the query.
    first_url = next(
        unquote_plus(unquote(str(url)))
        for (method, url) in graph.requests
        if method == "GET" and "filter" in str(url)
    )
    assert "$filter=accountEnabled eq true" in first_url
    assert "$select=id,displayName,mail,jobTitle" in first_url
    assert "$top=999" in first_url


@pytest.mark.asyncio
async def test_paging_link_to_another_host_is_not_followed(graph):
    other_host_url = "https://other.example.com/users?$skiptoken=page-2"
    graph.get(
        USERS_URL,
        payload={"value": [user("1")], "@odata.nextLink": other_host_url},
    )
    graph.get(other_host_url, payload={"value": [user("2")]})

    async with create_outlook_cloud_source() as source:
        with pytest.raises(ValueError, match="other.example.com"):
            [u async for u in source.client.get_users()]

    assert not requests_to(graph, other_host_url)


@pytest.mark.asyncio
async def test_get_users_raises_when_users_cannot_be_listed(graph):
    graph.get(USERS_URL, status=403)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(PermissionsMissing):
            [u async for u in source.client.get_users()]


@pytest.mark.asyncio
async def test_throttled_request_waits_for_retry_after(graph, patch_cancellable_sleeps):
    graph.get(PING_URL, status=429, headers={"Retry-After": "7"})
    graph.get(PING_URL, payload={"value": []})

    async with create_outlook_cloud_source() as source:
        await source.ping()

    patch_cancellable_sleeps.assert_awaited_once_with(7)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [429, 502, 503, 504])
async def test_retryable_status_without_retry_after_uses_doubling_default(
    graph, patch_cancellable_sleeps, status
):
    graph.get(PING_URL, status=status)
    graph.get(PING_URL, status=status)
    graph.get(PING_URL, payload={"value": []})

    async with create_outlook_cloud_source() as source:
        await source.ping()

    delays = [call.args[0] for call in patch_cancellable_sleeps.await_args_list]
    assert delays == [DEFAULT_RETRY_SECONDS, DEFAULT_RETRY_SECONDS * 2]


@pytest.mark.asyncio
async def test_retries_are_limited_then_the_error_is_raised(
    graph, patch_cancellable_sleeps
):
    graph.get(PING_URL, status=503, repeat=True)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(ClientResponseError) as error:
            await source.ping()

    assert error.value.status == 503
    assert len(requests_to(graph, PING_URL)) == RETRIES
    assert patch_cancellable_sleeps.await_count == RETRIES - 1


@pytest.mark.asyncio
async def test_other_errors_are_not_retried(graph, patch_cancellable_sleeps):
    graph.get(PING_URL, status=500)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(ClientResponseError):
            await source.ping()

    assert len(requests_to(graph, PING_URL)) == 1
    patch_cancellable_sleeps.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        ClientOSError(),
        ServerDisconnectedError(),
        ClientPayloadError(),
        asyncio.TimeoutError(),
    ],
)
async def test_network_faults_are_retried(graph, patch_cancellable_sleeps, error):
    graph.get(PING_URL, exception=error)
    graph.get(PING_URL, payload={"value": []})

    async with create_outlook_cloud_source() as source:
        await source.ping()

    patch_cancellable_sleeps.assert_awaited_once_with(NETWORK_RETRY_SECONDS)


@pytest.mark.asyncio
async def test_network_faults_are_raised_when_retries_run_out(
    graph, patch_cancellable_sleeps
):
    graph.get(PING_URL, exception=ClientOSError(), repeat=True)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(ClientOSError):
            await source.ping()

    assert len(requests_to(graph, PING_URL)) == RETRIES
    assert patch_cancellable_sleeps.await_count == RETRIES - 1


@pytest.mark.asyncio
async def test_unauthorized_response_is_reported_as_missing_permissions(
    graph, patch_cancellable_sleeps
):
    graph.get(PING_URL, status=401)
    graph.get(mailbox_url("1"), status=401)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(PermissionsMissing, match="client secret"):
            await source.ping()
        with pytest.raises(PermissionsMissing, match="client secret"):
            await source.client.check_mailbox_access("1")

    patch_cancellable_sleeps.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, expected",
    [
        (200, MAILBOX_ACCESSIBLE),
        (403, MAILBOX_OUT_OF_SCOPE),
        (404, MAILBOX_MISSING),
    ],
)
async def test_check_mailbox_access(graph, status, expected):
    graph.get(mailbox_url("1"), status=status, payload={})

    async with create_outlook_cloud_source() as source:
        assert await source.client.check_mailbox_access("1") == expected

    assert len(requests_to(graph, mailbox_url("1"))) == 1


@pytest.mark.asyncio
async def test_check_mailbox_access_raises_on_other_errors(graph):
    graph.get(mailbox_url("1"), status=500)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(ClientResponseError):
            await source.client.check_mailbox_access("1")


@pytest.mark.asyncio
async def test_get_accessible_mailboxes_skips_unreadable_users(graph):
    graph.get(
        USERS_URL,
        payload={
            "value": [
                user("ok"),
                user("denied"),
                user("no-mailbox"),
                user("no-mail", mail=None),
            ]
        },
    )
    graph.get(mailbox_url("ok"), payload={})
    graph.get(mailbox_url("denied"), status=403)
    graph.get(mailbox_url("no-mailbox"), status=404)

    async with create_outlook_cloud_source() as source:
        source.client.set_logger(MagicMock())
        mailboxes = [u async for u in source.client.get_accessible_mailboxes()]
        summary = source.client._logger.info.call_args.args[0]

    assert [u["id"] for u in mailboxes] == ["ok"]
    assert summary == (
        "Mailboxes: 1 readable, 1 outside the granted scope, 2 without a mailbox."
    )
    assert not requests_to(graph, mailbox_url("no-mail"))


@pytest.mark.asyncio
async def test_get_accessible_mailboxes_fails_when_none_is_readable(graph):
    graph.get(USERS_URL, payload={"value": [user("1"), user("2")]})
    graph.get(mailbox_url("1"), status=403)
    graph.get(mailbox_url("2"), status=403)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(NoAccessibleMailboxes, match="2 users"):
            [u async for u in source.client.get_accessible_mailboxes()]


@pytest.mark.asyncio
async def test_get_accessible_mailboxes_fails_when_there_are_no_users(graph):
    graph.get(USERS_URL, payload={"value": []})

    async with create_outlook_cloud_source() as source:
        with pytest.raises(NoAccessibleMailboxes, match="no enabled users"):
            [u async for u in source.client.get_accessible_mailboxes()]


@pytest.mark.asyncio
async def test_get_accessible_mailboxes_fails_when_no_user_has_a_mailbox(graph):
    graph.get(
        USERS_URL, payload={"value": [user("1", mail=None), user("2", mail=None)]}
    )

    async with create_outlook_cloud_source() as source:
        with pytest.raises(NoAccessibleMailboxes) as error:
            [u async for u in source.client.get_accessible_mailboxes()]

    assert "0 outside the granted scope, 2 without a mailbox" in str(error.value)
    assert "Mail.Read" not in str(error.value)


@pytest.mark.asyncio
async def test_get_accessible_mailboxes_waits_for_all_probes_before_raising(graph):
    graph.get(USERS_URL, payload={"value": [user(str(i)) for i in range(5)]})
    finished = []

    async def check_mailbox_access(user_id):
        await asyncio.sleep(0)
        if user_id == "0":
            msg = "boom"
            raise RuntimeError(msg)
        for _ in range(5):  # slower than the failing probe
            await asyncio.sleep(0)
        finished.append(user_id)
        return MAILBOX_ACCESSIBLE

    async with create_outlook_cloud_source() as source:
        source.client.check_mailbox_access = check_mailbox_access
        with pytest.raises(RuntimeError, match="boom"):
            [u async for u in source.client.get_accessible_mailboxes()]
        # Checked before the source closes, while a leftover probe could still be running.
        finished_when_raised = sorted(finished)

    assert finished_when_raised == ["1", "2", "3", "4"]


@pytest.mark.asyncio
async def test_get_accessible_mailboxes_limits_concurrent_probes(graph):
    graph.get(USERS_URL, payload={"value": [user(str(i)) for i in range(8)]})
    running = 0
    peak = 0

    async def check_mailbox_access(_user_id):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0)
        running -= 1
        return MAILBOX_ACCESSIBLE

    async with create_outlook_cloud_source() as source:
        source.client.check_mailbox_access = check_mailbox_access
        with patch.object(outlook_cloud_client, "MAX_CONCURRENT_MAILBOXES", 3):
            mailboxes = [u async for u in source.client.get_accessible_mailboxes()]

    assert len(mailboxes) == 8
    assert peak == 3


@pytest.mark.asyncio
async def test_close_closes_the_session(graph):
    graph.get(PING_URL, payload={"value": []})

    async with create_outlook_cloud_source() as source:
        await source.ping()
        session = source.client.session

        await source.close()

        assert session.closed


@pytest.mark.asyncio
async def test_close_does_not_create_a_client():
    async with create_outlook_cloud_source() as source:
        await source.close()

        assert "client" not in source.__dict__


def messages_url(user_id, folder_segment):
    return (
        f"{GRAPH_BASE_URL}/users/{user_id}/mailFolders/{folder_segment}/messages"
        f"?$select={','.join(MESSAGE_FIELDS)}&$expand={EXPAND_ATTACHMENTS}&$top=100"
    )


def events_url(user_id, calendar_id=None):
    path = "calendar" if calendar_id is None else f"calendars/{calendar_id}"
    return f"{GRAPH_BASE_URL}/users/{user_id}/{path}/events?$select={','.join(EVENT_FIELDS)}&$expand={EXPAND_ATTACHMENTS}&$top=100"


def calendars_url(user_id):
    return f"{GRAPH_BASE_URL}/users/{user_id}/calendars?$select={','.join(CALENDAR_FIELDS)}&$top=100"


def contacts_url(user_id):
    return f"{GRAPH_BASE_URL}/users/{user_id}/contacts?$select={','.join(CONTACT_FIELDS)}&$top=100"


def distribution_lists_url(user_id):
    return f"{GRAPH_BASE_URL}/users/{user_id}/distributionLists?$select={','.join(DISTRIBUTION_LIST_FIELDS)}&$expand={DISTRIBUTION_LIST_EXPAND}"


def todo_lists_url(user_id):
    return f"{GRAPH_BASE_URL}/users/{user_id}/todo/lists?$top=100"


def todo_tasks_url(user_id, list_id="list-1"):
    return f"{GRAPH_BASE_URL}/users/{user_id}/todo/lists/{list_id}/tasks?$top=100"


def graph_message(**overrides):
    message = {
        "id": "msg-1",
        "subject": "Dummy Subject",
        "from": {"emailAddress": {"address": "from@example.com"}},
        "sender": {"emailAddress": {"address": "sender@example.com"}},
        "replyTo": [],
        "toRecipients": [{"emailAddress": {"address": "to@example.com"}}],
        "ccRecipients": [],
        "bccRecipients": [],
        "sentDateTime": "2023-12-12T01:01:01Z",
        "lastModifiedDateTime": "2023-12-12T01:01:01Z",
        "internetMessageId": "<id@example.com>",
        "importance": "high",
        "categories": ["Outlook"],
        "body": {"contentType": "html", "content": "<p>This is a dummy mail</p>"},
    }
    message.update(overrides)
    return message


RAW_MIME = b"Subject: raw\r\nReceived: from mx.example.com\r\n\r\nraw body"


def decode_eml(document):
    return message_from_bytes(base64.b64decode(document["_attachment"]))


def register_accessible_user(
    graph,
    user_id="user-1",
    mail="user@example.com",
    empty_calendars=True,
    contacts=None,
    distribution_lists=None,
    todo_lists=None,
):
    """`contacts` / `distribution_lists`: aioresponses kwargs (payload, status); empty by default."""
    graph.get(USERS_URL, payload={"value": [user(user_id, mail=mail)]})
    graph.get(mailbox_url(user_id), payload={"id": "inbox-id"})
    graph.get(contacts_url(user_id), **(contacts or {"payload": {"value": []}}))
    graph.get(
        distribution_lists_url(user_id),
        **(distribution_lists or {"payload": {"value": []}}),
    )
    graph.get(todo_lists_url(user_id), **(todo_lists or {"payload": {"value": []}}))
    if empty_calendars:
        graph.get(events_url(user_id), payload={"value": []})
        graph.get(calendars_url(user_id), payload={"value": []})


def register_default_folders_empty(graph, user_id="user-1"):
    for folder in ("inbox", "sentitems", "junkemail", "archive"):
        graph.get(messages_url(user_id, folder), payload={"value": []})


@pytest.mark.asyncio
async def test_get_docs_yields_inbox_mail_document(graph):
    register_accessible_user(graph)
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    graph.get(
        messages_url("user-1", "inbox"),
        payload={"value": [graph_message()]},
    )

    async with create_outlook_cloud_source() as source:
        documents = [document async for document, _ in source.get_docs()]

    assert len(documents) == 1
    assert documents[0]["type"] == INBOX_MAIL_OBJECT
    assert documents[0]["sender"] == "sender@example.com"
    assert documents[0]["importance"] == "High"
    assert documents[0]["message"] == "This is a dummy mail"
    eml = decode_eml(documents[0])
    assert eml["Subject"] == "Dummy Subject"
    assert eml["From"] == "from@example.com"
    assert eml["To"] == "to@example.com"
    assert eml["Message-ID"] == "<id@example.com>"
    assert eml.get_payload(decode=True).strip() == b"This is a dummy mail"
    assert_conforms(documents[0])


@pytest.mark.asyncio
async def test_get_docs_skips_junk_when_folder_missing(graph):
    register_accessible_user(graph)
    graph.get(messages_url("user-1", "inbox"), payload={"value": []})
    graph.get(messages_url("user-1", "sentitems"), payload={"value": []})
    graph.get(messages_url("user-1", "junkemail"), status=404)
    graph.get(messages_url("user-1", "archive"), payload={"value": []})

    async with create_outlook_cloud_source() as source:
        source.client.set_logger(MagicMock())
        documents = [document async for document, _ in source.get_docs()]

    assert documents == []
    source.client._logger.warning.assert_any_call(
        "Could not read mail folder 'Junk Mails' for user user-1, skipping: ClientResponseError (404)."
    )


@pytest.mark.asyncio
async def test_get_docs_include_full_raw_message_fetches_value(graph):
    register_accessible_user(graph)
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    graph.get(messages_url("user-1", "inbox"), payload={"value": [graph_message()]})
    raw_url = f"{GRAPH_BASE_URL}/users/user-1/messages/msg-1/$value"
    graph.get(raw_url, body=RAW_MIME)

    async with create_outlook_cloud_source(
        include_full_raw_message=True,
    ) as source:
        documents = [document async for document, _ in source.get_docs()]

    assert len(documents) == 1
    assert base64.b64decode(documents[0]["_attachment"]) == RAW_MIME
    assert requests_to(graph, raw_url)
    headers = requests_to(graph, raw_url)[0].kwargs["headers"]
    assert headers["Prefer"] == 'IdType="ImmutableId", outlook.timezone="UTC"'


@pytest.mark.asyncio
async def test_get_docs_raw_message_404_falls_back_to_minimal_eml(graph):
    register_accessible_user(graph)
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    graph.get(messages_url("user-1", "inbox"), payload={"value": [graph_message()]})
    raw_url = f"{GRAPH_BASE_URL}/users/user-1/messages/msg-1/$value"
    graph.get(raw_url, status=404)

    async with create_outlook_cloud_source(
        include_full_raw_message=True,
    ) as source:
        documents = [document async for document, _ in source.get_docs()]

    assert len(documents) == 1
    eml = decode_eml(documents[0])
    assert eml["Subject"] == "Dummy Subject"
    assert eml["Received"] is None
    assert eml.get_payload(decode=True).strip() == b"This is a dummy mail"


@pytest.mark.asyncio
async def test_get_docs_raw_message_500_raises(graph):
    register_accessible_user(graph)
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    graph.get(messages_url("user-1", "inbox"), payload={"value": [graph_message()]})
    raw_url = f"{GRAPH_BASE_URL}/users/user-1/messages/msg-1/$value"
    graph.get(raw_url, status=500)

    async with create_outlook_cloud_source(
        include_full_raw_message=True,
    ) as source:
        with pytest.raises(ClientResponseError):
            [document async for document, _ in source.get_docs()]


@pytest.mark.asyncio
async def test_graph_datetime_to_iso_utc_handles_fractional_seconds():
    from connectors.sources.outlook_cloud.utils import graph_datetime_to_iso_utc

    assert (
        graph_datetime_to_iso_utc("2023-12-12T01:01:01.1234567Z")
        == "2023-12-12T01:01:01Z"
    )


@pytest.mark.parametrize(
    "value, expected",
    [
        ("2023-12-12T01:01:01.1Z", "2023-12-12T01:01:01Z"),
        ("2023-12-12T01:01:01.12Z", "2023-12-12T01:01:01Z"),
        ("2023-12-12T01:01:01.123Z", "2023-12-12T01:01:01Z"),
        ("2023-12-12T01:01:01Z", "2023-12-12T01:01:01Z"),
        ("2023-12-12T03:01:01+02:00", "2023-12-12T01:01:01Z"),
        ("2023-12-12T03:01:01.5+0200", "2023-12-12T01:01:01Z"),
        ("", ""),
        (None, None),
    ],
)
def test_graph_datetime_to_iso_utc_accepts_graph_shapes(value, expected):
    from connectors.sources.outlook_cloud.utils import graph_datetime_to_iso_utc

    assert graph_datetime_to_iso_utc(value) == expected


def test_graph_datetime_to_iso_utc_rejects_garbage():
    from connectors.sources.outlook_cloud.utils import graph_datetime_to_iso_utc

    with pytest.raises(ValueError):
        graph_datetime_to_iso_utc("yesterday")


def test_minimal_eml_survives_newlines_and_bad_values():
    from email import message_from_bytes

    from connectors.sources.outlook_cloud.mail_eml import (
        build_minimal_eml_from_graph_message,
    )

    eml = build_minimal_eml_from_graph_message(
        graph_message(
            subject="line one\r\nBcc: evil@example.com",
            sentDateTime="not a date",
            **{"from": None},
        )
    )
    parsed = message_from_bytes(eml)

    assert parsed["Subject"] == "line one Bcc: evil@example.com"
    assert parsed["Bcc"] is None
    assert parsed["From"] == "sender@example.com"
    assert parsed["Date"] is None


@pytest.mark.asyncio
async def test_get_docs_handles_null_fields(graph):
    register_accessible_user(graph)
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    graph.get(
        messages_url("user-1", "inbox"),
        payload={
            "value": [
                graph_message(
                    subject=None,
                    importance=None,
                    categories=None,
                    body=None,
                    toRecipients=None,
                    **{"from": None, "sender": None},
                )
            ]
        },
    )

    async with create_outlook_cloud_source() as source:
        documents = [document async for document, _ in source.get_docs()]

    assert len(documents) == 1
    assert_conforms(documents[0])


@pytest.mark.asyncio
async def test_get_docs_follows_message_pages_with_headers(graph):
    register_accessible_user(graph)
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    next_url = f"{GRAPH_BASE_URL}/users/user-1/mailFolders/inbox/messages?$skiptoken=2"
    graph.get(
        messages_url("user-1", "inbox"),
        payload={"value": [graph_message()], "@odata.nextLink": next_url},
    )
    graph.get(next_url, payload={"value": [graph_message(id="msg-2")]})

    async with create_outlook_cloud_source() as source:
        documents = [document async for document, _ in source.get_docs()]

    assert [document["_id"] for document in documents] == ["msg-1", "msg-2"]
    for call in requests_to(graph, next_url):
        assert (
            call.kwargs["headers"]["Prefer"]
            == 'IdType="ImmutableId", outlook.timezone="UTC"'
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [403, 404])
async def test_get_docs_keeps_pages_read_when_a_later_page_is_refused(graph, status):
    register_accessible_user(graph)
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    next_url = f"{GRAPH_BASE_URL}/users/user-1/mailFolders/inbox/messages?$skiptoken=2"
    graph.get(
        messages_url("user-1", "inbox"),
        payload={"value": [graph_message()], "@odata.nextLink": next_url},
    )
    graph.get(next_url, status=status)

    async with create_outlook_cloud_source() as source:
        source.client.set_logger(MagicMock())
        documents = [document async for document, _ in source.get_docs()]

    assert [document["_id"] for document in documents] == ["msg-1"]
    source.client._logger.warning.assert_any_call(
        f"Could not read mail folder 'Inbox Mails' for user user-1, skipping: ClientResponseError ({status})."
    )


@pytest.mark.asyncio
async def test_get_docs_fails_when_no_folder_can_be_read(graph):
    register_accessible_user(graph)
    for folder in ("inbox", "sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), status=403)

    async with create_outlook_cloud_source() as source:
        source.client.set_logger(MagicMock())
        with pytest.raises(NoAccessibleMailboxes):
            [document async for document, _ in source.get_docs()]


@pytest.mark.asyncio
async def test_get_docs_does_not_list_folders_by_default(graph):
    register_accessible_user(graph)
    register_default_folders_empty(graph)

    async with create_outlook_cloud_source() as source:
        [document async for document, _ in source.get_docs()]

    assert not [url for (_, url) in graph.requests if "childFolders" in str(url)]


# --- sync_all_mail_folders ---

ROOTS_URL = f"{GRAPH_BASE_URL}/users/user-1/mailFolders?$select={','.join(FOLDER_FIELDS)}&$top=100"


def children_url(folder_id):
    return (
        f"{GRAPH_BASE_URL}/users/user-1/mailFolders/{folder_id}"
        f"/childFolders?$select={','.join(FOLDER_FIELDS)}&$top=100"
    )


def folder(folder_id, name=None, children=1, **extra):
    return {
        "id": folder_id,
        "displayName": name or folder_id,
        "childFolderCount": children,
        **extra,
    }


def register_well_known_ids(graph, overrides=None):
    """Every well-known folder resolves to `id-<name>`, unless overridden by a status."""
    overrides = overrides or {}
    names = [e["well_known"] for e in DEFAULT_MAIL_FOLDERS] + list(
        EXCLUDED_WELL_KNOWN_FOLDERS
    )
    for name in names:
        url = f"{GRAPH_BASE_URL}/users/user-1/mailFolders/{name}?$select=id"
        if name in overrides:
            graph.get(url, status=overrides[name])
        else:
            graph.get(url, payload={"id": f"id-{name}"})


@pytest.mark.asyncio
async def test_sync_all_mail_folders_indexes_only_user_folders(graph):
    register_accessible_user(graph)
    register_default_folders_empty(graph)
    register_well_known_ids(graph)
    graph.get(
        ROOTS_URL,
        payload={
            "value": [
                folder("id-inbox"),
                folder("id-deleteditems", children=0),
                folder("id-drafts", children=1),
                folder("id-searchfolders", children=1),
                folder("proj", "Projects"),
                folder(
                    "saved",
                    "Saved",
                    children=0,
                    **{"@odata.type": "#microsoft.graph.mailSearchFolder"},
                ),
            ]
        },
    )
    # Subfolder of a default folder is user mail; the default itself is not repeated.
    graph.get(children_url("id-inbox"), payload={"value": [folder("sub", "Sub", 0)]})
    graph.get(children_url("proj"), payload={"value": [folder("deep", "Deep", 0)]})
    for folder_id in ("sub", "proj", "deep"):
        graph.get(
            messages_url("user-1", folder_id),
            payload={"value": [graph_message(id=f"msg-{folder_id}")]},
        )

    async with create_outlook_cloud_source(sync_all_mail_folders=True) as source:
        source._dls_enabled = MagicMock(return_value=True)
        documents = [document async for document, _ in source.get_docs()]

    assert {d["_id"]: d["folder_name"] for d in documents} == {
        "msg-sub": "Sub",
        "msg-proj": "Projects",
        "msg-deep": "Deep",
    }
    assert {d["type"] for d in documents} == {"Mail"}
    for document in documents:
        assert_conforms(document)
        assert document[ACCESS_CONTROL] == ["user_id:user-1"]
    # Excluded subtrees are never entered, and folders without children are not listed.
    for skipped in ("id-drafts", "id-searchfolders", "id-deleteditems", "sub", "deep"):
        assert not requests_to(graph, children_url(skipped))


@pytest.mark.asyncio
async def test_sync_all_mail_folders_follows_folder_pages(graph):
    register_accessible_user(graph)
    register_default_folders_empty(graph)
    register_well_known_ids(graph)
    next_url = f"{GRAPH_BASE_URL}/users/user-1/mailFolders?$skiptoken=2"
    graph.get(
        ROOTS_URL,
        payload={"value": [folder("a", children=0)], "@odata.nextLink": next_url},
    )
    graph.get(next_url, payload={"value": [folder("b", children=0)]})
    for folder_id in ("a", "b"):
        graph.get(
            messages_url("user-1", folder_id),
            payload={"value": [graph_message(id=f"msg-{folder_id}")]},
        )

    async with create_outlook_cloud_source(sync_all_mail_folders=True) as source:
        documents = [document async for document, _ in source.get_docs()]

    assert [d["_id"] for d in documents] == ["msg-a", "msg-b"]


@pytest.mark.asyncio
async def test_sync_all_mail_folders_skips_unreadable_folder(graph):
    register_accessible_user(graph)
    register_default_folders_empty(graph)
    register_well_known_ids(graph)
    graph.get(
        ROOTS_URL,
        payload={"value": [folder("bad", children=0), folder("good", children=0)]},
    )
    graph.get(messages_url("user-1", "bad"), status=403)
    graph.get(messages_url("user-1", "good"), payload={"value": [graph_message()]})

    async with create_outlook_cloud_source(sync_all_mail_folders=True) as source:
        source.client.set_logger(MagicMock())
        documents = [document async for document, _ in source.get_docs()]

    assert len(documents) == 1
    source.client._logger.warning.assert_any_call(
        "Could not read mail folder 'bad' for user user-1, skipping: ClientResponseError (403)."
    )


@pytest.mark.asyncio
async def test_sync_all_mail_folders_tolerates_missing_system_folder(graph):
    register_accessible_user(graph)
    register_default_folders_empty(graph)
    register_well_known_ids(graph, overrides={"archive": 404, "outbox": 404})
    graph.get(ROOTS_URL, payload={"value": [folder("a", children=0)]})
    graph.get(messages_url("user-1", "a"), payload={"value": [graph_message()]})

    async with create_outlook_cloud_source(sync_all_mail_folders=True) as source:
        documents = [document async for document, _ in source.get_docs()]

    assert len(documents) == 1


@pytest.mark.asyncio
async def test_sync_all_mail_folders_skips_extras_when_system_folders_are_unknown(
    graph,
):
    """A refused lookup must not turn Deleted Items or Drafts into indexed mail."""
    register_accessible_user(graph)
    for folder_name in ("inbox", "sentitems", "junkemail"):
        graph.get(
            messages_url("user-1", folder_name), payload={"value": [graph_message()]}
        )
    graph.get(messages_url("user-1", "archive"), payload={"value": []})
    register_well_known_ids(graph, overrides={"deleteditems": 403})

    async with create_outlook_cloud_source(sync_all_mail_folders=True) as source:
        source.client.set_logger(MagicMock())
        documents = [document async for document, _ in source.get_docs()]

    assert len(documents) == 3  # the default folders are still synced
    assert not requests_to(graph, ROOTS_URL)


@pytest.mark.asyncio
async def test_sync_all_mail_folders_raises_on_server_errors(graph):
    register_accessible_user(graph)
    register_default_folders_empty(graph)
    register_well_known_ids(graph)
    graph.get(ROOTS_URL, status=500)

    async with create_outlook_cloud_source(sync_all_mail_folders=True) as source:
        with pytest.raises(ClientResponseError):
            [document async for document, _ in source.get_docs()]


def graph_event(**overrides):
    event = {
        "id": "event-1",
        "subject": "Planning",
        "type": "singleInstance",
        "recurrence": None,
        "organizer": {"emailAddress": {"address": "boss@example.com"}},
        "attendees": [
            {"type": "required", "emailAddress": {"address": "a@example.com"}},
            {"type": "optional", "emailAddress": {"address": "b@example.com"}},
            {"type": "resource", "emailAddress": {"address": "room@example.com"}},
            {"type": "required", "emailAddress": {"address": None}},
        ],
        "start": {"dateTime": "2023-12-12T09:00:00.0000000", "timeZone": "UTC"},
        "end": {"dateTime": "2023-12-12T10:30:00.0000000", "timeZone": "UTC"},
        "location": {"displayName": "Room 1"},
        "body": {"contentType": "html", "content": "<p>Agenda</p>"},
        "lastModifiedDateTime": "2023-12-10T08:00:00.1234567Z",
    }
    event.update(overrides)
    return event


def graph_calendar(calendar_id, name, owner="user@example.com", **extra):
    return {
        "id": calendar_id,
        "name": name,
        "owner": {"address": owner},
        "isDefaultCalendar": False,
    } | extra


async def get_documents(**config):
    async with create_outlook_cloud_source(**config) as source:
        return [document async for document, _ in source.get_docs()]


@pytest.mark.asyncio
async def test_get_docs_yields_root_calendar_event(graph):
    register_accessible_user(graph, empty_calendars=False)
    register_default_folders_empty(graph)
    graph.get(events_url("user-1"), payload={"value": [graph_event()]})
    graph.get(calendars_url("user-1"), payload={"value": []})

    documents = await get_documents()

    assert documents == [
        {
            "_id": "event-1",
            "_timestamp": "2023-12-10T08:00:00Z",
            "type": "Calendar",
            "title": "Planning",
            "meeting_type": "Single",
            "organizer": "boss@example.com",
            "attendees": ["a@example.com"],
            "start_date": "2023-12-12T09:00:00Z",
            "end_date": "2023-12-12T10:30:00Z",
            "location": "Room 1",
            "content": "Agenda",
        }
    ]
    assert_conforms(documents[0])


@pytest.mark.asyncio
async def test_get_docs_follows_event_pages(graph):
    register_accessible_user(graph, empty_calendars=False)
    register_default_folders_empty(graph)
    next_url = f"{GRAPH_BASE_URL}/users/user-1/calendar/events?$skiptoken=2"
    graph.get(
        events_url("user-1"),
        payload={"value": [graph_event()], "@odata.nextLink": next_url},
    )
    graph.get(next_url, payload={"value": [graph_event(id="event-2")]})
    graph.get(calendars_url("user-1"), payload={"value": []})

    documents = await get_documents()

    assert [document["_id"] for document in documents] == ["event-1", "event-2"]


@pytest.mark.asyncio
async def test_get_docs_syncs_only_calendars_owned_by_the_user(graph):
    register_accessible_user(graph, empty_calendars=False)
    register_default_folders_empty(graph)
    graph.get(events_url("user-1"), payload={"value": []})
    graph.get(
        calendars_url("user-1"),
        payload={
            "value": [
                graph_calendar("default", "Calendar", isDefaultCalendar=True),
                graph_calendar("team", "Team", owner="User@Example.com"),
                graph_calendar("shared", "Shared", owner="other@example.com"),
                graph_calendar("ownerless", "Ownerless", owner=None),
            ]
        },
    )
    graph.get(events_url("user-1", "team"), payload={"value": [graph_event()]})

    documents = await get_documents()

    assert [document["_id"] for document in documents] == ["event-1"]
    assert documents[0]["meeting_type"] == "Single"
    assert_conforms(documents[0])
    for calendar_id in ("default", "shared", "ownerless"):
        assert not requests_to(graph, events_url("user-1", calendar_id))


@pytest.mark.asyncio
async def test_get_docs_formats_birthdays_with_the_date_only(graph):
    register_accessible_user(graph, empty_calendars=False)
    register_default_folders_empty(graph)
    graph.get(events_url("user-1"), payload={"value": []})
    graph.get(
        calendars_url("user-1"),
        payload={"value": [graph_calendar("bday", "Birthdays")]},
    )
    graph.get(
        events_url("user-1", "bday"),
        payload={
            "value": [
                graph_event(
                    id="bday-1",
                    subject="Ann's birthday",
                    type="seriesMaster",
                    recurrence={
                        "pattern": {
                            "type": "absoluteYearly",
                            "interval": 1,
                            "dayOfMonth": 14,
                            "month": 3,
                        }
                    },
                    isAllDay=True,
                    start={
                        "dateTime": "2024-03-14T00:00:00.0000000",
                        "timeZone": "UTC",
                    },
                ),
                graph_event(id="bday-2", start=None),
            ]
        },
    )

    documents = await get_documents()

    assert documents[0] == {
        "_id": "bday-1",
        "_timestamp": "2023-12-10T08:00:00Z",
        "type": "Calendar",
        "title": "Ann's birthday",
        "meeting_type": "Recurring Occurs on day 14 of March",
        "organizer": "boss@example.com",
        "date": "2024-03-14",
    }
    assert documents[1]["date"] is None
    for document in documents:
        assert_conforms(document)


@pytest.mark.asyncio
async def test_get_docs_handles_null_event_fields(graph):
    register_accessible_user(graph, empty_calendars=False)
    register_default_folders_empty(graph)
    graph.get(
        events_url("user-1"),
        payload={
            "value": [
                {
                    "id": "event-1",
                    "attendees": None,
                    "location": None,
                    "organizer": None,
                    "start": None,
                    "end": None,
                    "body": None,
                }
            ]
        },
    )
    graph.get(calendars_url("user-1"), payload={"value": []})

    [document] = await get_documents()

    assert document["title"] is None
    assert document["meeting_type"] is None
    assert document["organizer"] is None
    assert document["attendees"] == []
    assert document["start_date"] is None
    assert document["location"] is None
    assert document["content"] is None
    assert_conforms(document)


def test_empty_strings_from_graph_are_indexed_as_null_like_legacy():
    formatter = OutlookCloudDocFormatter()
    empty_body = {"contentType": "html", "content": ""}

    event = formatter.calendar_doc_formatter(
        {"id": "1", "location": {"displayName": ""}, "body": empty_body}
    )
    task = formatter.task_doc_formatter(
        {"id": "2", "body": {"contentType": "text", "content": ""}}, "Owner"
    )
    mail = formatter.mail_doc_formatter(
        {"id": "3", "body": empty_body}, {"constant": "Inbox Mails"}
    )

    assert event["location"] is None
    assert event["content"] is None
    assert task["content"] is None
    assert mail["message"] is None


def test_non_empty_text_is_not_turned_into_null():
    formatter = OutlookCloudDocFormatter()

    event = formatter.calendar_doc_formatter(
        {
            "id": "1",
            "location": {"displayName": "Room 1"},
            "body": {"contentType": "html", "content": "<p>Agenda</p>"},
        }
    )

    assert event["location"] == "Room 1"
    assert event["content"] == "Agenda"


def test_calendar_attendees_ignore_malformed_entries():
    event = {
        "id": "1",
        "attendees": [None, "a@example.com", *graph_event()["attendees"]],
    }

    document = OutlookCloudDocFormatter().calendar_doc_formatter(event)

    assert document["attendees"] == ["a@example.com"]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [403, 404])
async def test_get_docs_skips_calendars_that_are_refused(graph, status):
    register_accessible_user(graph, empty_calendars=False)
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    graph.get(messages_url("user-1", "inbox"), payload={"value": [graph_message()]})
    graph.get(events_url("user-1"), status=status)
    graph.get(
        calendars_url("user-1"),
        payload={"value": [graph_calendar("team", "Team")]},
    )
    graph.get(events_url("user-1", "team"), status=status)

    async with create_outlook_cloud_source() as source:
        source.set_logger(MagicMock())
        documents = [document async for document, _ in source.get_docs()]

    assert [document["type"] for document in documents] == ["Inbox Mails"]
    assert source.client.calendar_stats["skipped"] == 2
    source._logger.warning.assert_any_call(
        f"Could not read calendar 'Team' for user user-1, skipping: ClientResponseError ({status})."
    )
    source._logger.info.assert_any_call("Calendars: 2 skipped.")


@pytest.mark.asyncio
async def test_get_docs_skips_child_calendars_when_listing_is_refused(graph):
    register_accessible_user(graph, empty_calendars=False)
    register_default_folders_empty(graph)
    graph.get(events_url("user-1"), payload={"value": [graph_event()]})
    graph.get(calendars_url("user-1"), status=403)

    async with create_outlook_cloud_source() as source:
        source.client.set_logger(MagicMock())
        documents = [document async for document, _ in source.get_docs()]

    assert len(documents) == 1
    source.client._logger.warning.assert_any_call(
        "Could not read calendars for user user-1, skipping: ClientResponseError (403)."
    )


@pytest.mark.asyncio
async def test_get_docs_raises_on_calendar_server_errors(graph):
    register_accessible_user(graph, empty_calendars=False)
    register_default_folders_empty(graph)
    graph.get(events_url("user-1"), status=500)

    async with create_outlook_cloud_source() as source:
        with pytest.raises(ClientResponseError):
            [document async for document, _ in source.get_docs()]


@pytest.mark.parametrize(
    ("event", "expected"),
    [
        ({"type": "singleInstance"}, "Single"),
        # Single events never carry a pattern text, whatever else is sent.
        (
            {"type": "singleInstance", "recurrence": {"pattern": {"type": "daily"}}},
            "Single",
        ),
        ({"type": "occurrence"}, "Occurrence"),
        ({"type": "exception"}, "Exception"),
        ({"type": "seriesMaster"}, "RecurringMaster"),
        ({"type": "seriesMaster", "recurrence": None}, "RecurringMaster"),
        ({"type": "seriesMaster", "recurrence": {"pattern": None}}, "RecurringMaster"),
        (
            {"type": "seriesMaster", "recurrence": {"pattern": {"type": "unknown"}}},
            "RecurringMaster",
        ),
        # An incomplete pattern must not drop the event.
        (
            {"type": "seriesMaster", "recurrence": {"pattern": {"type": "weekly"}}},
            "RecurringMaster",
        ),
        (
            {
                "type": "seriesMaster",
                "recurrence": {"pattern": {"type": "daily", "interval": 2}},
            },
            "Recurring Occurs every 2 day(s)",
        ),
        ({"type": "futureType"}, "futureType"),
        ({}, None),
    ],
)
def test_calendar_meeting_type(event, expected):
    document = OutlookCloudDocFormatter().calendar_doc_formatter({"id": "1"} | event)

    assert document["meeting_type"] == expected


def _relative_days(days):
    return {"daysOfWeek": days, "index": "second"}


# Each Graph pattern is paired with the exchangelib pattern legacy Outlook indexed, so
# the wording cannot drift from the legacy text (design #4346 §4.4).
RECURRENCE_PARITY = [
    (
        {"type": "daily", "interval": 3},
        DailyPattern(interval=3),
    ),
    (
        {
            "type": "weekly",
            "interval": 2,
            "daysOfWeek": ["wednesday", "monday"],
            "firstDayOfWeek": "sunday",
        },
        WeeklyPattern(interval=2, weekdays=[1, 3], first_day_of_week=7),
    ),
    (
        {"type": "absoluteMonthly", "interval": 2, "dayOfMonth": 15},
        AbsoluteMonthlyPattern(interval=2, day_of_month=15),
    ),
    (
        {"type": "relativeMonthly", "interval": 1, **_relative_days(["friday"])},
        RelativeMonthlyPattern(interval=1, weekday=5, week_number=2),
    ),
    (
        {
            "type": "relativeMonthly",
            "interval": 3,
            "daysOfWeek": ["monday", "tuesday", "wednesday", "thursday", "friday"],
            "index": "last",
        },
        RelativeMonthlyPattern(interval=3, weekday=9, week_number=5),
    ),
    (
        {
            "type": "relativeMonthly",
            "interval": 1,
            "daysOfWeek": ["saturday", "sunday"],
            "index": "first",
        },
        RelativeMonthlyPattern(interval=1, weekday=10, week_number=1),
    ),
    (
        {
            "type": "relativeMonthly",
            "interval": 1,
            "daysOfWeek": [
                "sunday",
                "monday",
                "tuesday",
                "wednesday",
                "thursday",
                "friday",
                "saturday",
            ],
            "index": "fourth",
        },
        RelativeMonthlyPattern(interval=1, weekday=8, week_number=4),
    ),
    (
        {"type": "absoluteYearly", "interval": 1, "dayOfMonth": 29, "month": 2},
        AbsoluteYearlyPattern(day_of_month=29, month=2),
    ),
    (
        {
            "type": "relativeYearly",
            "interval": 1,
            "month": 11,
            "daysOfWeek": ["thursday"],
            "index": "fourth",
        },
        RelativeYearlyPattern(weekday=4, week_number=4, month=11),
    ),
]


@pytest.mark.parametrize(("graph_pattern", "ews_pattern"), RECURRENCE_PARITY)
def test_recurrence_text_matches_legacy_wording(graph_pattern, ews_pattern):
    assert graph_recurrence_to_legacy(graph_pattern) == str(ews_pattern)


@pytest.mark.parametrize(
    "pattern",
    [
        {"type": "daily", "interval": None},
        {"type": "daily", "interval": 0},
        {"type": "daily", "interval": True},
        {"type": "daily", "interval": "2"},
        {"type": "weekly", "interval": 1, "daysOfWeek": [], "firstDayOfWeek": "sunday"},
        {
            "type": "weekly",
            "interval": 1,
            "daysOfWeek": ["funday"],
            "firstDayOfWeek": "sunday",
        },
        {
            "type": "weekly",
            "interval": 1,
            "daysOfWeek": ["monday"],
            "firstDayOfWeek": "x",
        },
        {"type": "absoluteMonthly", "interval": 1, "dayOfMonth": 0},
        {
            "type": "relativeMonthly",
            "interval": 1,
            "daysOfWeek": ["friday"],
            "index": "x",
        },
        {"type": "absoluteYearly", "interval": 1, "dayOfMonth": 1, "month": 0},
        {"type": "absoluteYearly", "interval": 1, "dayOfMonth": 1, "month": 13},
        {
            "type": "relativeYearly",
            "interval": 1,
            "daysOfWeek": "friday",
            "index": "first",
            "month": 1,
        },
    ],
)
def test_invalid_recurrence_falls_back_to_event_type(pattern):
    document = OutlookCloudDocFormatter().calendar_doc_formatter(
        {"id": "1", "type": "seriesMaster", "recurrence": {"pattern": pattern}}
    )

    assert document["meeting_type"] == "RecurringMaster"


@pytest.mark.asyncio
async def test_get_docs_raises_when_a_later_contact_page_is_refused(graph):
    next_url = f"{GRAPH_BASE_URL}/users/user-1/contacts?$skiptoken=2"
    register_accessible_user(
        graph,
        contacts={"payload": {"value": [graph_contact()], "@odata.nextLink": next_url}},
    )
    register_default_folders_empty(graph)
    graph.get(next_url, status=403)

    with pytest.raises(ClientResponseError):
        await get_documents()


@pytest.mark.asyncio
async def test_distribution_list_pages_are_followed(graph):
    next_url = f"{GRAPH_BASE_URL}/users/user-1/distributionLists?$skiptoken=2"
    dl = {
        "displayName": "Team",
        "lastModifiedDateTime": "2023-12-10T08:00:00Z",
        "members": [],
    }
    register_accessible_user(
        graph,
        distribution_lists={
            "payload": {
                "value": [{"id": "dl-1", **dl}],
                "@odata.nextLink": next_url,
            }
        },
    )
    register_default_folders_empty(graph)
    graph.get(next_url, payload={"value": [{"id": "dl-2", **dl}]})

    assert [d["_id"] for d in await get_documents()] == ["dl-1", "dl-2"]


def graph_contact(**overrides):
    return {
        "id": "contact-1",
        "displayName": "Ann Contact",
        "emailAddresses": [
            {"name": "Ann", "address": "ann@example.com"},
            {"name": "None", "address": None},
        ],
        "businessPhones": ["111"],
        "homePhones": ["222"],
        "mobilePhone": "333",
        "companyName": "Acme",
        "birthday": "1980-02-03T00:00:00Z",
        "lastModifiedDateTime": "2023-12-10T08:00:00Z",
    } | overrides


async def sync_contacts(graph, contacts):
    """Run get_docs for one user with empty mail and calendars."""
    register_accessible_user(graph, contacts={"payload": {"value": contacts}})
    register_default_folders_empty(graph)
    return await get_documents()


@pytest.mark.asyncio
async def test_get_docs_yields_contact_document(graph):
    documents = await sync_contacts(graph, [graph_contact()])

    assert documents == [
        {
            "_id": "contact-1",
            "_timestamp": "2023-12-10T08:00:00Z",
            "type": "Contact",
            "name": "Ann Contact",
            "email_addresses": ["ann@example.com"],
            "contact_numbers": ["111", "222", "333"],
            "company_name": "Acme",
            "birthday": "1980-02-03T00:00:00Z",
        }
    ]
    assert_conforms(documents[0])


@pytest.mark.asyncio
async def test_get_docs_handles_null_contact_fields(graph):
    documents = await sync_contacts(
        graph,
        [
            {
                "id": "c",
                "displayName": None,
                "emailAddresses": None,
                "businessPhones": None,
                "homePhones": None,
                "mobilePhone": None,
                "companyName": None,
                "birthday": None,
                "lastModifiedDateTime": "2023-12-10T08:00:00Z",
            }
        ],
    )

    assert documents[0]["email_addresses"] == []
    assert documents[0]["contact_numbers"] == []
    assert documents[0]["birthday"] is None
    assert_conforms(documents[0])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "birthday",
    ["0001-01-01T00:00:00Z", "0001-01-01T00:00:00+02:00", "not a date", ""],
)
async def test_get_docs_indexes_no_birthday_for_placeholder_or_unreadable_values(
    graph, birthday
):
    documents = await sync_contacts(graph, [graph_contact(birthday=birthday)])

    assert documents[0]["birthday"] is None
    assert_conforms(documents[0])


@pytest.mark.asyncio
@pytest.mark.parametrize("page", [{}, {"value": None}, {"value": {}}])
async def test_get_docs_raises_on_malformed_contact_page(graph, page):
    register_accessible_user(graph, contacts={"payload": page})
    register_default_folders_empty(graph)

    with pytest.raises(ValueError):
        await get_documents()


@pytest.mark.asyncio
async def test_get_docs_raises_on_malformed_later_contact_page(graph):
    next_url = f"{GRAPH_BASE_URL}/users/user-1/contacts?$skiptoken=2"
    register_accessible_user(
        graph,
        contacts={"payload": {"value": [graph_contact()], "@odata.nextLink": next_url}},
    )
    register_default_folders_empty(graph)
    graph.get(next_url, payload={"value": None})

    with pytest.raises(ValueError):
        await get_documents()


@pytest.mark.asyncio
async def test_get_docs_follows_contact_pages(graph):
    next_url = f"{GRAPH_BASE_URL}/users/user-1/contacts?$skiptoken=2"
    register_accessible_user(
        graph,
        contacts={"payload": {"value": [graph_contact()], "@odata.nextLink": next_url}},
    )
    register_default_folders_empty(graph)
    graph.get(next_url, payload={"value": [graph_contact(id="contact-2")]})

    documents = await get_documents()

    assert [d["_id"] for d in documents] == ["contact-1", "contact-2"]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [403, 404])
async def test_get_docs_skips_unreadable_contacts(graph, status):
    register_accessible_user(graph, contacts={"status": status})
    register_default_folders_empty(graph)

    assert await get_documents() == []


@pytest.mark.asyncio
async def test_get_docs_raises_on_contact_server_error(graph):
    register_accessible_user(graph, contacts={"status": 500})
    register_default_folders_empty(graph)

    with pytest.raises(ClientResponseError):
        await get_documents()


@pytest.mark.asyncio
async def test_get_docs_yields_distribution_list_document(graph):
    register_accessible_user(
        graph,
        distribution_lists={
            "payload": {
                "value": [
                    {
                        "id": "dl-1",
                        "displayName": "Team",
                        "lastModifiedDateTime": "2023-12-10T08:00:00Z",
                        "members": [
                            {
                                "id": "a@example.com",
                                "displayName": "A",
                                "type": "oneOff",
                                "memberId": "",
                            },
                            {"emailAddress": {"address": "b@example.com"}},
                            {"id": "not-an-email", "memberId": ""},
                            {"emailAddress": {"address": None}},
                            None,
                        ],
                    }
                ]
            }
        },
    )
    register_default_folders_empty(graph)

    documents = await get_documents()

    assert documents == [
        {
            "_id": "dl-1",
            "_timestamp": "2023-12-10T08:00:00Z",
            "type": "Distribution List",
            "name": "Team",
            "email_addresses": ["a@example.com", "b@example.com"],
        }
    ]
    assert_conforms(documents[0])


@pytest.mark.asyncio
async def test_get_docs_raises_when_a_later_distribution_list_page_is_refused(graph):
    next_url = f"{GRAPH_BASE_URL}/users/user-1/distributionLists?$skiptoken=2"
    register_accessible_user(
        graph,
        distribution_lists={
            "payload": {
                "value": [{"id": "dl-1", "displayName": "Team", "members": []}],
                "@odata.nextLink": next_url,
            }
        },
    )
    register_default_folders_empty(graph)
    graph.get(next_url, status=403)

    with pytest.raises(ClientResponseError):
        await get_documents()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value",
    [
        [{"id": "dl-1", "members": []}, {}],
        [
            {"id": "dl-1", "members": []},
            {"id": "dl-2", "members": [], "lastModifiedDateTime": "garbage"},
        ],
        [{"id": "dl-1", "members": "x"}],
        [{"id": "dl-1", "members": {}}],
        [{"id": "dl-1"}],
        {},
        None,
    ],
)
async def test_malformed_distribution_lists_raise(graph, value):
    register_accessible_user(graph, distribution_lists={"payload": {"value": value}})
    register_default_folders_empty(graph)

    with pytest.raises(ValueError):
        await get_documents()


@pytest.mark.asyncio
async def test_distribution_list_without_id_raises_like_a_contact(graph):
    register_accessible_user(
        graph, distribution_lists={"payload": {"value": [{"members": []}]}}
    )
    register_default_folders_empty(graph)

    with pytest.raises(KeyError):
        await get_documents()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [403, 404])
async def test_get_docs_skips_unreadable_distribution_lists(graph, status):
    graph.get(USERS_URL, payload={"value": [user("u1"), user("u2", "b@example.com")]})
    for user_id in ("u1", "u2"):
        graph.get(mailbox_url(user_id), payload={"id": "inbox-id"})
        graph.get(events_url(user_id), payload={"value": []})
        graph.get(calendars_url(user_id), payload={"value": []})
        graph.get(todo_lists_url(user_id), payload={"value": []})
        graph.get(contacts_url(user_id), payload={"value": [graph_contact(id=user_id)]})
        register_default_folders_empty(graph, user_id)
    graph.get(distribution_lists_url("u1"), status=status)
    graph.get(
        distribution_lists_url("u2"),
        payload={"value": [{"id": "dl-2", "displayName": "Team", "members": []}]},
    )

    async with create_outlook_cloud_source() as source:
        documents = [document async for document, _ in source.get_docs()]
        assert source.client.distribution_list_stats["skipped"] == 1

    assert [d["_id"] for d in documents] == ["u1", "u2", "dl-2"]


@pytest.mark.asyncio
async def test_get_docs_raises_on_distribution_list_client_error(graph):
    register_accessible_user(graph, distribution_lists={"status": 400})
    register_default_folders_empty(graph)

    with pytest.raises(ClientResponseError):
        await get_documents()


@pytest.mark.asyncio
async def test_get_docs_raises_when_a_later_task_page_is_refused(graph):
    next_url = f"{GRAPH_BASE_URL}/users/user-1/todo/lists/list-1/tasks?$skiptoken=2"
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(
        todo_tasks_url("user-1"),
        payload={"value": [graph_task()], "@odata.nextLink": next_url},
    )
    graph.get(next_url, status=404)

    with pytest.raises(ClientResponseError):
        await get_documents()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [403, 404])
async def test_get_docs_skips_tasks_when_the_task_list_is_refused(graph, status):
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(todo_tasks_url("user-1"), status=status)

    assert await get_documents() == []


@pytest.mark.parametrize(
    ("date_time", "zone", "expected"),
    [
        ("2023-12-05T08:00:00.0000000", "UTC", "2023-12-05T08:00:00Z"),
        ("2023-12-05T08:00:00.0000000", None, "2023-12-05T08:00:00Z"),
        ("2023-12-05T08:00:00.0000000", "America/New_York", "2023-12-05T13:00:00Z"),
        ("2023-07-05T08:00:00.0000000", "Europe/Kyiv", "2023-07-05T05:00:00Z"),
        # shortcut: no IANA match, so no date rather than a wrong one
        ("2023-12-05T08:00:00.0000000", "Pacific Standard Time", None),
    ],
)
def test_task_dates_are_converted_to_utc(date_time, zone, expected):
    task = graph_task(dueDateTime={"dateTime": date_time, "timeZone": zone})

    assert (
        OutlookCloudDocFormatter().task_doc_formatter(task, "me")["due_date"]
        == expected
    )


TODO_LISTS = {
    "payload": {
        "value": [
            {"id": "flagged", "wellknownListName": "flaggedEmails"},
            {"id": "list-1", "wellknownListName": "defaultList"},
        ]
    }
}


def graph_task(**overrides):
    return {
        "id": "task-1",
        "title": "Write report",
        "body": {"contentType": "text", "content": "Details"},
        "importance": "high",
        "status": "notStarted",
        "startDateTime": {"dateTime": "2023-12-01T08:00:00.0000000", "timeZone": "UTC"},
        "dueDateTime": {"dateTime": "2023-12-05T08:00:00.0000000", "timeZone": "UTC"},
        "completedDateTime": None,
        "categories": ["Blue"],
        "lastModifiedDateTime": "2023-12-10T08:00:00.1234567Z",
        "hasAttachments": False,
    } | overrides


@pytest.mark.asyncio
async def test_get_docs_yields_task_from_default_list_only(graph):
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(todo_tasks_url("user-1"), payload={"value": [graph_task()]})

    documents = await get_documents()

    assert documents == [
        {
            "_id": "task-1",
            "_timestamp": "2023-12-10T08:00:00Z",
            "type": "Task",
            "title": "Write report",
            "owner": "user-1",
            "start_date": "2023-12-01T08:00:00Z",
            "due_date": "2023-12-05T08:00:00Z",
            "complete_date": None,
            "categories": ["Blue"],
            "importance": "High",
            "content": "Details",
            "status": "NotStarted",
        }
    ]
    assert_conforms(documents[0])
    assert not requests_to(graph, todo_tasks_url("user-1", "flagged"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("graph_status", "legacy"),
    [
        ("notStarted", "NotStarted"),
        ("inProgress", "InProgress"),
        ("completed", "Completed"),
        ("waitingOnOthers", "WaitingOnOthers"),
        ("deferred", "Deferred"),
    ],
)
async def test_task_status_uses_legacy_vocabulary(graph, graph_status, legacy):
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(
        todo_tasks_url("user-1"), payload={"value": [graph_task(status=graph_status)]}
    )

    assert (await get_documents())[0]["status"] == legacy


@pytest.mark.asyncio
async def test_get_docs_handles_null_task_fields(graph):
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(
        todo_tasks_url("user-1"),
        payload={
            "value": [
                {
                    "id": "t",
                    "title": None,
                    "body": None,
                    "importance": "normal",
                    "status": "completed",
                    "startDateTime": None,
                    "dueDateTime": None,
                    "completedDateTime": {"dateTime": "2023-12-06T08:00:00.0000000"},
                    "categories": None,
                    "lastModifiedDateTime": "2023-12-10T08:00:00Z",
                }
            ]
        },
    )

    documents = await get_documents()

    assert documents[0]["categories"] == []
    assert documents[0]["complete_date"] == "2023-12-06T08:00:00Z"
    assert_conforms(documents[0])


@pytest.mark.asyncio
async def test_get_docs_follows_task_pages(graph):
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    next_url = f"{GRAPH_BASE_URL}/users/user-1/todo/lists/list-1/tasks?$skiptoken=2"
    graph.get(
        todo_tasks_url("user-1"),
        payload={"value": [graph_task()], "@odata.nextLink": next_url},
    )
    graph.get(next_url, payload={"value": [graph_task(id="task-2")]})

    assert [d["_id"] for d in await get_documents()] == ["task-1", "task-2"]


@pytest.mark.asyncio
async def test_get_docs_without_default_list_has_no_tasks(graph):
    register_accessible_user(
        graph,
        todo_lists={"payload": {"value": [{"id": "x", "wellknownListName": "none"}]}},
    )
    register_default_folders_empty(graph)

    assert await get_documents() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [403, 404])
async def test_get_docs_skips_tasks_when_to_do_is_refused(graph, status):
    register_accessible_user(graph, todo_lists={"status": status})
    register_default_folders_empty(graph)

    assert await get_documents() == []


@pytest.mark.asyncio
async def test_get_docs_raises_on_task_server_error(graph):
    register_accessible_user(graph, todo_lists={"status": 500})
    register_default_folders_empty(graph)

    with pytest.raises(ClientResponseError):
        await get_documents()


@pytest.mark.asyncio
async def test_task_requests_prefer_utc_and_mail_requests_keep_immutable_ids(graph):
    next_url = f"{GRAPH_BASE_URL}/users/user-1/todo/lists/list-1/tasks?$skiptoken=2"
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(
        todo_tasks_url("user-1"),
        payload={"value": [graph_task()], "@odata.nextLink": next_url},
    )
    graph.get(next_url, payload={"value": []})

    await get_documents()

    for url in (todo_lists_url("user-1"), todo_tasks_url("user-1"), next_url):
        for call in requests_to(graph, url):
            assert call.kwargs["headers"]["Prefer"] == 'outlook.timezone="UTC"'
    for call in requests_to(graph, messages_url("user-1", "inbox")):
        assert "ImmutableId" in call.kwargs["headers"]["Prefer"]


@pytest.mark.asyncio
async def test_task_list_pages_are_followed_and_cleaned_up(graph):
    next_url = f"{GRAPH_BASE_URL}/users/user-1/todo/lists?$skiptoken=2"
    register_accessible_user(
        graph,
        todo_lists={
            "payload": {
                "value": [{"id": "flagged", "wellknownListName": "flaggedEmails"}],
                "@odata.nextLink": next_url,
            }
        },
    )
    register_default_folders_empty(graph)
    graph.get(
        next_url,
        payload={"value": [{"id": "list-1", "wellknownListName": "defaultList"}]},
    )
    graph.get(todo_tasks_url("user-1"), payload={"value": [graph_task()]})

    assert [d["_id"] for d in await get_documents()] == ["task-1"]
    assert requests_to(graph, next_url)


@pytest.mark.asyncio
async def test_task_list_pagination_stops_after_default_list_is_found(graph):
    next_url = f"{GRAPH_BASE_URL}/users/user-1/todo/lists?$skiptoken=2"
    register_accessible_user(
        graph,
        todo_lists={
            "payload": {
                "value": [{"id": "list-1", "wellknownListName": "defaultList"}],
                "@odata.nextLink": next_url,
            }
        },
    )
    register_default_folders_empty(graph)
    graph.get(todo_tasks_url("user-1"), payload={"value": []})

    await get_documents()

    assert not requests_to(graph, next_url)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [None, 5, ["completed"], "unheard-of"])
async def test_unknown_task_status_passes_through(graph, status):
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(todo_tasks_url("user-1"), payload={"value": [graph_task(status=status)]})

    assert (await get_documents())[0]["status"] == status


@pytest.mark.parametrize("zone", ["/etc/passwd", "../UTC", "Not/A_Zone", 5])
def test_malformed_task_time_zone_gives_no_date_and_is_logged(zone):
    task = graph_task(
        dueDateTime={"dateTime": "2023-12-05T08:00:00.0000000", "timeZone": zone}
    )

    with patch.object(outlook_cloud_formatter.logger, "debug") as debug:
        document = OutlookCloudDocFormatter().task_doc_formatter(task, "me")

    assert document["due_date"] is None
    debug.assert_called_once()
    assert repr(zone) in debug.call_args.args[0]


@pytest.mark.asyncio
async def test_get_docs_logs_when_to_do_is_refused(graph):
    register_accessible_user(graph, todo_lists={"status": 403})
    register_default_folders_empty(graph)

    async with create_outlook_cloud_source() as source:
        with patch.object(source._logger, "info") as info:
            [document async for document, _ in source.get_docs()]

    messages = [call.args[0] for call in info.call_args_list]
    assert any(
        "403/404 for 1 users" in message and "Tasks.Read.All" in message
        for message in messages
    )


@pytest.mark.asyncio
async def test_throttled_task_request_waits_for_retry_after(
    graph, patch_cancellable_sleeps
):
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(todo_tasks_url("user-1"), status=429, headers={"Retry-After": "3"})
    graph.get(todo_tasks_url("user-1"), payload={"value": [graph_task()]})

    assert [d["_id"] for d in await get_documents()] == ["task-1"]
    patch_cancellable_sleeps.assert_awaited_once_with(3)


def task_attachments_url(task_id="task-1"):
    return (
        f"{GRAPH_BASE_URL}/users/user-1/todo/lists/list-1/tasks/{task_id}/attachments"
    )


async def sync_task_with_attachments(graph, **listing):
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(
        todo_tasks_url("user-1"), payload={"value": [graph_task(hasAttachments=True)]}
    )
    graph.get(task_attachments_url(), **listing)
    async with create_outlook_cloud_source() as source:
        documents = [document async for document, _ in source.get_docs()]
        return documents, source.client.task_stats


@pytest.mark.asyncio
async def test_deleted_task_attachment_listing_is_not_a_to_do_permission_gap(graph):
    documents, task_stats = await sync_task_with_attachments(graph, status=404)

    assert [d["type"] for d in documents] == ["Task"]
    assert "attachments" not in documents[0]
    assert not task_stats["skipped"]
    assert task_stats["attachments_gone"] == 1


@pytest.mark.asyncio
async def test_task_attachment_listing_has_no_select_and_asks_for_utc(graph):
    await sync_task_with_attachments(graph, payload={"value": []})

    (call,) = requests_to(graph, task_attachments_url())
    assert call.kwargs["headers"]["Prefer"] == 'outlook.timezone="UTC"'


@pytest.mark.asyncio
async def test_refused_task_attachment_listing_raises(graph):
    with pytest.raises(ClientResponseError):
        await sync_task_with_attachments(graph, status=403)


@pytest.mark.asyncio
async def test_inline_attachments_are_kept(graph):
    register_accessible_user(graph)
    graph.get(
        messages_url("user-1", "inbox"),
        payload={
            "value": [graph_message(attachments=[graph_attachment(isInline=True)])]
        },
        repeat=False,
    )
    register_default_folders_empty(graph)

    documents = await get_documents()

    assert [d["type"] for d in documents] == ["Inbox Mails", "Mail Attachment"]


FILE = "#microsoft.graph.fileAttachment"


def graph_attachment(attachment_id="att-1", **overrides):
    return {
        "@odata.type": FILE,
        "id": attachment_id,
        "name": "notes.txt",
        "size": 5,
        "lastModifiedDateTime": "2023-12-11T08:00:00Z",
        "isInline": False,
    } | overrides


def attachment_value_url(parent_path, attachment_id="att-1"):
    return f"{GRAPH_BASE_URL}/users/user-1/{parent_path}/attachments/{attachment_id}/$value"


async def get_documents_with_downloads(**config):
    async with create_outlook_cloud_source(**config) as source:
        return [item async for item in source.get_docs()]


def attachments_of(documents, attachment_type):
    return [d for d in documents if d.get("type") == attachment_type]


@pytest.mark.asyncio
async def test_mail_file_attachments_become_documents_with_parent_link(graph):
    register_accessible_user(graph)
    graph.get(
        messages_url("user-1", "inbox"),
        payload={
            "value": [
                graph_message(
                    attachments=[
                        graph_attachment(),
                        graph_attachment(
                            "item-1",
                            **{"@odata.type": "#microsoft.graph.itemAttachment"},
                        ),
                        graph_attachment(
                            "ref-1",
                            **{"@odata.type": "#microsoft.graph.referenceAttachment"},
                        ),
                    ]
                )
            ]
        },
        repeat=False,
    )
    register_default_folders_empty(graph)

    items = await get_documents_with_downloads()
    documents = [document for document, _ in items]

    mail, attachment = documents
    assert mail["attachments"] == [{"id": "att-1", "title": "notes.txt"}]
    assert attachment == {
        "_id": "att-1",
        "title": "notes.txt",
        "type": "Mail Attachment",
        "parent_id": mail["_id"],
        "_timestamp": "2023-12-11T08:00:00Z",
        "size": 5,
    }
    assert_conforms(attachment)
    assert_conforms(mail)


@pytest.mark.asyncio
async def test_calendar_file_attachments_become_documents(graph):
    register_accessible_user(graph, empty_calendars=False)
    register_default_folders_empty(graph)
    graph.get(
        events_url("user-1"),
        payload={"value": [graph_event(attachments=[graph_attachment()])]},
    )
    graph.get(calendars_url("user-1"), payload={"value": []})

    documents = await get_documents()

    assert [d["type"] for d in documents] == ["Calendar", "Calendar Attachment"]
    assert documents[0]["attachments"] == [{"id": "att-1", "title": "notes.txt"}]
    assert documents[1]["parent_id"] == "event-1"
    assert_conforms(documents[1])


@pytest.mark.asyncio
async def test_task_attachments_are_listed_only_for_tasks_that_have_them(graph):
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(
        todo_tasks_url("user-1"),
        payload={
            "value": [
                graph_task(hasAttachments=True),
                graph_task(id="task-2", hasAttachments=False),
            ]
        },
    )
    graph.get(
        f"{GRAPH_BASE_URL}/users/user-1/todo/lists/list-1/tasks/task-1/attachments",
        payload={
            "value": [
                graph_attachment(
                    **{"@odata.type": "#microsoft.graph.taskFileAttachment"}
                )
            ]
        },
    )

    documents = await get_documents()

    assert [d["type"] for d in documents] == ["Task", "Task Attachment", "Task"]
    assert documents[1]["parent_id"] == "task-1"
    assert documents[0]["attachments"] == [{"id": "att-1", "title": "notes.txt"}]
    assert "attachments" not in documents[2]
    assert_conforms(documents[1])


@asynccontextmanager
async def first_attachment_download(graph, config=None, **document_overrides):
    register_accessible_user(graph)
    graph.get(
        messages_url("user-1", "inbox"),
        payload={
            "value": [
                graph_message(attachments=[graph_attachment(**document_overrides)])
            ]
        },
        repeat=False,
    )
    register_default_folders_empty(graph)
    async with create_outlook_cloud_source(**(config or {})) as source:
        items = [item async for item in source.get_docs()]
        yield items[1][1]


@pytest.mark.asyncio
async def test_attachment_content_is_downloaded_only_on_request(graph):
    graph.get(attachment_value_url("messages/msg-1"), body=b"hello", repeat=True)
    async with first_attachment_download(graph) as download:
        assert await download() is None
        assert not requests_to(graph, attachment_value_url("messages/msg-1"))

        content = await download(doit=True, timestamp="ignored")

    assert content["_id"] == "att-1"
    assert content["_timestamp"] == "2023-12-11T08:00:00Z"
    assert base64.b64decode(content["_attachment"]) == b"hello"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [{"size": 0}, {"size": None}, {"name": None}, {"name": "malware.exe"}],
)
async def test_attachment_content_is_skipped_by_filters(graph, overrides):
    async with first_attachment_download(graph, **overrides) as download:
        assert await download(doit=True) is None
    assert not requests_to(graph, attachment_value_url("messages/msg-1"))


@pytest.mark.asyncio
async def test_attachment_content_is_skipped_when_it_was_deleted(graph):
    graph.get(attachment_value_url("messages/msg-1"), status=404)
    async with first_attachment_download(graph) as download:
        assert await download(doit=True) is None


@pytest.mark.asyncio
async def test_task_attachment_listing_follows_next_link(graph):
    second_page = f"{task_attachments_url()}?$skiptoken=2"
    graph.get(
        task_attachments_url(),
        payload={
            "value": [graph_attachment("att-1", **{"@odata.type": TASK_FILE})],
            "@odata.nextLink": second_page,
        },
    )
    graph.get(
        second_page,
        payload={"value": [graph_attachment("att-2", **{"@odata.type": TASK_FILE})]},
    )
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(
        todo_tasks_url("user-1"), payload={"value": [graph_task(hasAttachments=True)]}
    )

    documents = await get_documents()

    assert [d["_id"] for d in documents if d["type"] == "Task Attachment"] == [
        "att-1",
        "att-2",
    ]


@pytest.mark.asyncio
async def test_task_attachment_listing_error_on_later_page_raises(graph):
    second_page = f"{task_attachments_url()}?$skiptoken=2"
    graph.get(
        task_attachments_url(),
        payload={
            "value": [graph_attachment("att-1", **{"@odata.type": TASK_FILE})],
            "@odata.nextLink": second_page,
        },
    )
    graph.get(second_page, status=404)
    register_accessible_user(graph, todo_lists=TODO_LISTS)
    register_default_folders_empty(graph)
    graph.get(
        todo_tasks_url("user-1"), payload={"value": [graph_task(hasAttachments=True)]}
    )

    with pytest.raises(ClientResponseError):
        await get_documents()


TASK_FILE = "#microsoft.graph.taskFileAttachment"


@pytest.mark.asyncio
@pytest.mark.parametrize("page", [{}, {"value": None}, {"value": {}}])
async def test_malformed_task_attachment_page_raises(graph, page):
    with pytest.raises(ValueError, match="task attachments"):
        await sync_task_with_attachments(graph, payload=page)


@pytest.mark.parametrize(
    "attachment",
    [
        {"id": "att-1"},
        {"@odata.type": FILE},
        {"@odata.type": FILE, "id": ""},
        "not-a-dict",
    ],
)
def test_attachments_without_id_or_file_type_are_ignored(attachment):
    assert OutlookCloudDocFormatter.file_attachments([attachment]) == []
    assert OutlookCloudDocFormatter.file_attachments(None) == []


@pytest.mark.asyncio
async def test_attachment_content_uses_text_extraction_service(graph):
    graph.get(attachment_value_url("messages/msg-1"), body=b"hello", repeat=True)
    with (
        patch(
            "connectors_sdk.content_extraction.ContentExtraction.extract_text",
            return_value="extracted text",
        ),
        patch(
            "connectors_sdk.content_extraction.ContentExtraction.get_extraction_config",
            return_value={"host": "http://localhost:8090"},
        ),
    ):
        async with first_attachment_download(
            graph, config={"use_text_extraction_service": True}
        ) as download:
            content = await download(doit=True)

    assert content["body"] == "extracted text"
    assert "_attachment" not in content


@pytest.mark.asyncio
async def test_attachment_content_is_skipped_when_the_download_fails(graph):
    graph.get(attachment_value_url("messages/msg-1"), status=403)
    async with first_attachment_download(graph) as download:
        assert await download(doit=True) is None


def test_outlook_cloud_declares_dls_support():
    assert OutlookCloudDataSource.dls_enabled is True


@pytest.mark.parametrize(
    "features_enabled, configured, expected",
    [
        (True, True, True),
        (True, False, False),
        (False, True, False),
        (None, True, False),
    ],
)
async def test_dls_is_enabled_only_when_feature_and_toggle_are_on(
    features_enabled, configured, expected
):
    async with create_outlook_cloud_source(
        use_document_level_security=configured
    ) as source:
        if features_enabled is not None:
            source.set_features(
                MagicMock(
                    document_level_security_enabled=MagicMock(
                        return_value=features_enabled
                    )
                )
            )

        assert source._dls_enabled() is expected


async def get_identity_documents(graph, users):
    graph.get(USERS_URL, payload={"value": users})
    async with create_outlook_cloud_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        return [document async for document in source.get_access_control()]


@pytest.mark.asyncio
async def test_get_access_control_skips_when_dls_is_disabled(graph):
    async with create_outlook_cloud_source() as source:
        assert [document async for document in source.get_access_control()] == []
    assert not requests_to(graph, USERS_URL)


@pytest.mark.asyncio
async def test_get_access_control_yields_one_identity_per_user(graph):
    documents = await get_identity_documents(
        graph,
        [
            {
                "id": "u1",
                "displayName": "Alex Wilber",
                "mail": "Alex.Wilber@Example.COM",
                "jobTitle": "Engineer",
            },
            {"id": "u2", "displayName": "Bob", "mail": None, "jobTitle": None},
        ],
    )

    assert [d["_id"] for d in documents] == ["u1", "u2"]
    for document in documents:
        assert_identity_document(document)
    assert documents[0]["identity"] == {
        "user_id": "user_id:u1",
        "display_name": "name:Alex Wilber",
        "email": "email:alex.wilber@example.com",
        "job_title": "job_title:Engineer",
    }
    assert granted_identities(documents[0]) == {
        "user_id:u1",
        "name:Alex Wilber",
        "email:alex.wilber@example.com",
    }
    # A user without a mail address still gets an identity; the null is dropped.
    assert documents[1]["identity"]["email"] is None
    assert granted_identities(documents[1]) == {"user_id:u2", "name:Bob"}


@pytest.mark.asyncio
async def test_documents_have_no_access_control_when_dls_is_disabled(graph):
    register_accessible_user(graph)
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    graph.get(messages_url("user-1", "inbox"), payload={"value": [graph_message()]})

    documents = await get_documents()

    assert documents
    assert all(ACCESS_CONTROL not in document for document in documents)


async def get_dls_documents(graph, mail):
    """Every document type of one mailbox, plus the identity document of its owner."""
    owner = user("user-1", mail=mail)
    register_accessible_user(
        graph,
        mail=mail,
        empty_calendars=False,
        contacts={"payload": {"value": [graph_contact()]}},
        distribution_lists={
            "payload": {
                "value": [
                    {
                        "id": "dl-1",
                        "displayName": "Team",
                        "lastModifiedDateTime": "2023-12-10T08:00:00Z",
                        "members": [{"id": "a@example.com", "type": "oneOff"}],
                    }
                ]
            }
        },
        todo_lists=TODO_LISTS,
    )
    for folder in ("sentitems", "junkemail", "archive"):
        graph.get(messages_url("user-1", folder), payload={"value": []})
    graph.get(
        messages_url("user-1", "inbox"),
        payload={"value": [graph_message(attachments=[graph_attachment("m-att")])]},
    )
    graph.get(
        events_url("user-1"),
        payload={"value": [graph_event(attachments=[graph_attachment("e-att")])]},
    )
    graph.get(calendars_url("user-1"), payload={"value": []})
    graph.get(
        todo_tasks_url("user-1"), payload={"value": [graph_task(hasAttachments=True)]}
    )
    graph.get(task_attachments_url(), payload={"value": [graph_attachment("t-att")]})

    async with create_outlook_cloud_source(use_document_level_security=True) as source:
        source._dls_enabled = MagicMock(return_value=True)
        graph.get(USERS_URL, payload={"value": [owner]})
        content = [document async for document, _ in source.get_docs()]
        identities = [document async for document in source.get_access_control()]
    return identities, content


@pytest.mark.asyncio
@pytest.mark.parametrize("mail", ["alex.wilber@example.com", "Alex.Wilber@EXAMPLE.com"])
async def test_every_document_type_is_reachable_by_its_owner(graph, mail):
    # The content ACL is the Graph user id, so the casing of `mail` cannot matter.
    identities, content = await get_dls_documents(graph, mail)

    assert {d["type"] for d in content} == {
        "Inbox Mails",
        "Mail Attachment",
        "Calendar",
        "Calendar Attachment",
        "Contact",
        "Distribution List",
        "Task",
        "Task Attachment",
    }
    for document in content:
        assert_conforms(document)
        assert document[ACCESS_CONTROL] == ["user_id:user-1"]
    assert_identity_document(identities[0])
    assert_reachable_by_owner(identities[0], content)
    assert "email:alex.wilber@example.com" in granted_identities(identities[0])


@pytest.mark.asyncio
async def test_decorate_with_access_control_drops_unknown_identities():
    async with create_outlook_cloud_source() as source:
        source._dls_enabled = MagicMock(return_value=True)

        document = source._decorate_with_access_control(
            {"_id": "1"}, [None, "user_id:user-1"]
        )

    assert document[ACCESS_CONTROL] == ["user_id:user-1"]


@pytest.mark.asyncio
async def test_users_outside_the_mailbox_scope_still_get_an_identity_document(graph):
    # Identity documents come from the user listing, not from the mailbox probe,
    # so no mailbox is read here.
    documents = await get_identity_documents(graph, [user("u1"), user("u2")])

    assert [d["_id"] for d in documents] == ["u1", "u2"]


@pytest.mark.asyncio
async def test_a_user_without_mail_property_gets_no_email_identity(graph):
    documents = await get_identity_documents(
        graph, [{"id": "u1", "displayName": "Bob"}]
    )

    assert documents[0]["identity"]["email"] is None
    assert granted_identities(documents[0]) == {"user_id:u1", "name:Bob"}


@pytest.mark.asyncio
@pytest.mark.parametrize("page", [{}, {"value": None}, {"value": {"id": "u1"}}])
async def test_get_access_control_fails_when_a_users_page_is_malformed(graph, page):
    # A partial user list would make the access-control sync delete identities.
    graph.get(USERS_URL, payload=page)

    async with create_outlook_cloud_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        with pytest.raises(ValueError, match="unexpected users response"):
            [document async for document in source.get_access_control()]


@pytest.mark.asyncio
async def test_an_empty_users_page_is_not_malformed(graph):
    assert await get_identity_documents(graph, []) == []


@pytest.mark.asyncio
async def test_each_mailbox_is_reachable_only_by_its_own_identity(graph):
    owners = [
        user("user-1", mail="one@example.com"),
        user("user-2", mail="two@example.com"),
    ]
    graph.get(USERS_URL, payload={"value": owners})
    for owner in owners:
        user_id = owner["id"]
        graph.get(mailbox_url(user_id), payload={"id": "inbox-id"})
        graph.get(contacts_url(user_id), payload={"value": []})
        graph.get(distribution_lists_url(user_id), payload={"value": []})
        graph.get(todo_lists_url(user_id), payload={"value": []})
        graph.get(events_url(user_id), payload={"value": []})
        graph.get(calendars_url(user_id), payload={"value": []})
        for folder in ("sentitems", "junkemail", "archive"):
            graph.get(messages_url(user_id, folder), payload={"value": []})
        graph.get(
            messages_url(user_id, "inbox"),
            payload={"value": [graph_message(id=f"msg-{user_id}")]},
        )

    async with create_outlook_cloud_source() as source:
        source._dls_enabled = MagicMock(return_value=True)
        graph.get(USERS_URL, payload={"value": owners})
        content = [document async for document, _ in source.get_docs()]
        identities = {d["_id"]: d async for d in source.get_access_control()}

    assert sorted(d["_id"] for d in content) == ["msg-user-1", "msg-user-2"]
    for owner in owners:
        own = [d for d in content if d["_id"] == f"msg-{owner['id']}"]
        other = [d for d in content if d not in own]
        granted = granted_identities(identities[owner["id"]])
        assert_reachable_by_owner(identities[owner["id"]], own)
        assert not [d for d in other if granted & set(d[ACCESS_CONTROL])]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_user",
    [{"displayName": "No id"}, {"id": ""}, {"id": "  "}, {"id": None}, {"id": 7}, None],
)
async def test_get_users_fails_when_a_user_has_no_valid_id(graph, bad_user):
    # Without an id the identity document would get an empty `_id`, and the real one would be deleted.
    graph.get(USERS_URL, payload={"value": [user("u1"), bad_user]})

    async with create_outlook_cloud_source() as source:
        with pytest.raises(ValueError, match="no id"):
            [u async for u in source.client.get_users()]
