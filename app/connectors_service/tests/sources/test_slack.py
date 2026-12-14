#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import time
from unittest import mock
from unittest.mock import ANY, AsyncMock, Mock, patch

import pytest
import pytest_asyncio
from aiohttp.client_exceptions import ClientError
from connectors_sdk.logger import logger
from yarl import URL

from connectors.sources.slack import SlackClient, SlackDataSource
from tests.commons import AsyncIterator
from tests.sources.support import create_source

configuration = {
    "token": "fake_token",
    "auto_join_channels": False,
    "fetch_last_n_days": 180,
    "sync_users": True,
}


@pytest_asyncio.fixture
async def slack_client():
    client = SlackClient(configuration)
    client.set_logger(logger)
    yield client
    await client.close()


@pytest_asyncio.fixture
async def slack_data_source():
    async with create_source(SlackDataSource, **configuration) as source:
        source.set_logger(logger)
        yield source
        await source.close()


# Tests for SlackClient


@pytest.mark.asyncio
async def test_slack_client_list_channels(slack_client, mock_responses):
    page1 = {
        "ok": True,
        "channels": [{"name": "channel1", "is_member": True}],
        "response_metadata": {"next_cursor": "abc"},
    }
    mock_responses.get(
        "https://slack.com/api/conversations.list?limit=200",
        payload=page1,
    )
    page2 = {
        "ok": True,
        "channels": [
            {"name": "channel2", "id": "2", "is_member": False},
            {"name": "channel3", "is_member": True},
        ],
    }
    mock_responses.get(
        "https://slack.com/api/conversations.list?limit=200&cursor=abc",
        payload=page2,
    )

    docs = []
    async for channel in slack_client.list_channels(True):
        docs.append(channel)
    assert len(docs) == 2
    assert docs[0]["name"] == "channel1"
    assert docs[1]["name"] == "channel3"


@pytest.mark.asyncio
async def test_slack_client_list_messages(slack_client, mock_responses):
    timestamp1 = 1690674765
    timestamp2 = 1690665000
    timestamp3 = 1690761165
    channel = {"id": 1, "name": "test"}
    message1 = {
        "text": "message1",
        "type": "message",
        "reply_count": 1,
        "ts": timestamp1,
    }
    message2 = {"text": "message2", "type": "message", "ts": timestamp2}
    message3 = {"text": "message3", "type": "message", "ts": timestamp3}
    reply = {"text": "reply", "type": "message"}

    page1 = {"ok": True, "messages": [message1, message2], "has_more": True}
    mock_responses.get(
        f"https://slack.com/api/conversations.history?channel=1&limit=200&oldest={timestamp1}&latest={timestamp3}",
        payload=page1,
    )
    replies = {"ok": True, "messages": [message1, reply]}
    mock_responses.get(
        f"https://slack.com/api/conversations.replies?channel=1&limit=200&ts={timestamp1}",
        payload=replies,
    )

    page2 = {"ok": True, "messages": [message3]}
    mock_responses.get(
        f"https://slack.com/api/conversations.history?channel=1&limit=200&oldest={timestamp1}&latest={timestamp2}",
        payload=page2,
    )

    messages = []
    async for message in slack_client.list_messages(channel, timestamp1, timestamp3):
        messages.append(message)

    assert len(messages) == 4
    assert messages[0]["text"] == "message1"
    assert messages[1]["text"] == "reply"
    assert messages[2]["text"] == "message2"
    assert messages[3]["text"] == "message3"


@pytest.mark.asyncio
async def test_slack_client_list_users(slack_client, mock_responses):
    response_data = {"ok": True, "members": [{"id": "user1"}]}
    mock_responses.get(
        "https://slack.com/api/users.list?limit=200",
        payload=response_data,
    )

    users = []
    async for user in slack_client.list_users():
        users.append(user)

    assert len(users) == 1
    assert users[0]["id"] == "user1"


@pytest.mark.parametrize(
    "cursor",
    ["dXNlcjpVMP+vvg==", "dXNlcjpVMPv/Pj8=", "abc"],
)
def test_slack_client_add_cursor_keeps_cursor_intact(slack_client, cursor):
    # Cursors are base64: a server reads an unencoded "+" as a space
    url = slack_client._add_cursor("https://slack.com/api/users.list?limit=200", cursor)

    assert URL(url).query["cursor"] == cursor


@pytest.mark.asyncio
async def test_slack_client_list_users_follows_cursor_with_plus(
    slack_client, mock_responses
):
    mock_responses.get(
        "https://slack.com/api/users.list?limit=200",
        payload={
            "ok": True,
            "members": [{"id": "user1"}],
            "response_metadata": {"next_cursor": "dXNlcjpVMP+vvg=="},
        },
    )
    mock_responses.get(
        "https://slack.com/api/users.list?limit=200&cursor=dXNlcjpVMP%2Bvvg%3D%3D",
        payload={"ok": True, "members": [{"id": "user2"}]},
    )

    users = [user async for user in slack_client.list_users()]

    assert [user["id"] for user in users] == ["user1", "user2"]


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_handle_throttled_error(slack_client, mock_responses):
    channel = {"id": 1, "name": "test"}
    error_response_data = {"ok": False, "error": "rate_limited"}
    response_data = {"ok": True, "messages": [{"text": "message", "type": "message"}]}
    mock_responses.get(
        "https://slack.com/api/conversations.history?channel=1&latest=456&limit=200&oldest=123",
        status=429,
        payload=error_response_data,
    )
    mock_responses.get(
        "https://slack.com/api/conversations.history?channel=1&latest=456&limit=200&oldest=123",
        status=200,
        payload=response_data,
    )

    docs = []
    with patch.object(slack_client, "_sleeps") as mock_sleeps:
        async for doc in slack_client.list_messages(channel, 123, 456):
            docs.append(doc)
        mock_sleeps.sleep.assert_called_once_with(ANY)  # Verify that sleep was called
    assert len(docs) == 1
    assert docs[0]["text"] == "message"


@pytest.mark.asyncio
async def test_ping(slack_client, mock_responses):
    response_data = {"ok": True}
    mock_responses.get(
        "https://slack.com/api/auth.test",
        status=200,
        payload=response_data,
    )
    assert await slack_client.ping()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_bad_ping(slack_client, mock_responses):
    response_data = {"ok": False, "error": "not_authed"}
    mock_responses.get(
        "https://slack.com/api/auth.test",
        status=401,
        payload=response_data,
    )
    with pytest.raises(ClientError):
        await slack_client.ping()


# Tests for SlackDataSource


@pytest.mark.asyncio
async def test_slack_data_source_get_docs(slack_data_source, mock_responses):
    users_response = [{"id": "user1"}]
    channels_response = [{"id": "1", "name": "channel1", "is_member": True}]
    messages_response = [{"text": "message1", "type": "message", "ts": 123456}]

    # A bit weird, but Slack connector actually inits client in its __init__
    # So we need to close it before redefining
    original_client = slack_data_source.slack_client
    await original_client.close()

    mock_client = AsyncMock()
    mock_client.list_users = AsyncIterator(users_response)
    mock_client.list_channels = AsyncIterator(channels_response)
    mock_client.list_messages = AsyncIterator(messages_response)
    mock_client.close = AsyncMock()
    slack_data_source.slack_client = mock_client

    current_timestamp = time.time()
    with mock.patch("time.time", return_value=current_timestamp):
        old_timestamp = int(
            current_timestamp - configuration["fetch_last_n_days"] * 24 * 3600
        )
        current_timestamp = int(current_timestamp)
        docs = []
        async for doc, _ in slack_data_source.get_docs():
            docs.append(doc)

        for channel in channels_response:
            mock_client.list_messages.assert_called_once_with(
                channel, old_timestamp, current_timestamp
            )
        assert len(docs) == 3
        assert docs[0]["type"] == "user"
        assert docs[1]["type"] == "channel"
        assert docs[2]["type"] == "message"


@pytest.mark.asyncio
async def test_slack_data_source_convert_usernames(slack_data_source):
    usernames = {"USERID1": "user_one"}
    message = {"text": "<@USERID1> Hello, <@USERID2>", "ts": 1}
    channel = {"id": 12345, "name": "channel"}
    slack_data_source.usernames = usernames
    remapped_message = slack_data_source.remap_message(message, channel)

    assert remapped_message["text"] == "<@user_one> Hello, <@USERID2>"


@pytest.mark.asyncio
async def test_channels_and_messages_uses_integer_timestamps(slack_data_source):
    """
    Regression test for #3032
    Slack conversations.history API returns no messages when timestamps
    include decimal places. Verify timestamps are truncated to int.
    """
    original_client = slack_data_source.slack_client
    await original_client.close()

    mock_client = AsyncMock()
    mock_client.list_channels = AsyncIterator(
        [{"id": "1", "name": "channel1", "is_member": True}]
    )
    mock_client.list_messages = AsyncIterator([])
    mock_client.close = AsyncMock()
    slack_data_source.slack_client = mock_client

    float_timestamp = 1745123456.561659
    with mock.patch("time.time", return_value=float_timestamp):
        async for _ in slack_data_source.channels_and_messages():
            pass

        call_args = mock_client.list_messages.call_args
        oldest = call_args[0][1]
        latest = call_args[0][2]

        assert isinstance(oldest, int), (
            f"oldest timestamp should be int, got {type(oldest)}"
        )
        assert isinstance(latest, int), (
            f"latest timestamp should be int, got {type(latest)}"
        )
