#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
# ruff: noqa: T201
import base64
import io
import json
import os

from flask import Flask
from flask_limiter import HeaderNames, Limiter
from flask_limiter.util import get_remote_address

from tests.commons import WeightedFakeProvider

fake_provider = WeightedFakeProvider()

THROTTLING = os.environ.get("THROTTLING", False)

DOC_ID_SIZE = 36

DATA_SIZE = os.environ.get("DATA_SIZE", "medium").lower()

match DATA_SIZE:
    case "small":
        TEAMS = 2
        MEMBERS = 3
        CHANNELS = 2
        CHANNEL_MESSAGES = 10
        REPLIES = 1
        FILES = 3
        CHATS = 3
        CHAT_MESSAGES = 10
    case "medium":
        TEAMS = 3
        MEMBERS = 5
        CHANNELS = 3
        CHANNEL_MESSAGES = 50
        REPLIES = 2
        FILES = 10
        CHATS = 10
        CHAT_MESSAGES = 50
    case "large":
        TEAMS = 5
        MEMBERS = 10
        CHANNELS = 5
        CHANNEL_MESSAGES = 100
        REPLIES = 3
        FILES = 20
        CHATS = 20
        CHAT_MESSAGES = 100
    case _:
        msg = f"Unknown DATA_SIZE: {DATA_SIZE}. Expecting 'small', 'medium' or 'large'"
        raise Exception(msg)


def adjust_document_id_size(doc_id):
    """Ensure document ids are at least DOC_ID_SIZE bytes."""
    bytesize = len(doc_id)
    if bytesize >= DOC_ID_SIZE:
        return doc_id
    addition = "".join(["0" for _ in range(DOC_ID_SIZE - bytesize - 1)])
    return f"{doc_id}-{addition}"


def expected_docs_count():
    teams = TEAMS
    # Unique Entra users across teams (same user ids on every team in this fixture)
    users = MEMBERS
    channels = TEAMS * CHANNELS
    channel_messages = TEAMS * CHANNELS * CHANNEL_MESSAGES
    channel_replies = TEAMS * CHANNELS * CHANNEL_MESSAGES * REPLIES
    channel_files = TEAMS * CHANNELS * FILES
    chats = CHATS
    chat_messages = CHATS * CHAT_MESSAGES
    # every chat message carries a single reference attachment resolving to one file
    chat_files = CHATS * CHAT_MESSAGES
    return (
        teams
        + users
        + channels
        + channel_messages
        + channel_replies
        + channel_files
        + chats
        + chat_messages
        + chat_files
    )


def get_num_docs():
    print(expected_docs_count())


def _message(message_id):
    return {
        "id": adjust_document_id_size(message_id),
        "messageType": "message",
        "createdDateTime": "2023-08-16T04:47:55.794Z",
        "lastModifiedDateTime": "2023-08-16T04:47:55.794Z",
        "deletedDateTime": None,
        "subject": None,
        "summary": None,
        "webUrl": f"https://teams.microsoft.com/l/message/{message_id}",
        "eventDetail": None,
        "from": {"user": {"id": "sender-1", "displayName": "Dummy"}},
        "body": {"contentType": "html", "content": fake_provider.get_html()},
        "attachments": [],
    }


def _fake_access_token(roles):
    """Build an unsigned JWT whose payload includes the given application roles."""
    header = (
        base64.urlsafe_b64encode(b'{"alg":"none","typ":"JWT"}').rstrip(b"=").decode()
    )
    payload = (
        base64.urlsafe_b64encode(json.dumps({"roles": roles}).encode())
        .rstrip(b"=")
        .decode()
    )
    return f"{header}.{payload}.sig"


def _file(file_id, drive_id):
    return {
        "id": adjust_document_id_size(file_id),
        "name": "list.txt",
        "webUrl": f"{ROOT}/download/{file_id}",
        "size": 45441,
        "createdDateTime": "2023-08-16T04:47:26Z",
        "lastModifiedDateTime": "2023-08-16T04:47:29Z",
        "file": {"mimeType": "text/plain"},
        "parentReference": {"driveId": drive_id, "driveType": "documentLibrary"},
    }


ROOT = os.environ.get("OVERRIDE_URL", "http://127.0.0.1:10971")


class MicrosoftTeamsAPI:
    def __init__(self):
        self.app = Flask(__name__)

        if THROTTLING:
            limiter = Limiter(
                get_remote_address,
                app=self.app,
                storage_uri="memory://",
                application_limits=["6000 per minute", "6000000 per day"],
                retry_after="delta-seconds",
                headers_enabled=True,
                header_name_mapping={
                    HeaderNames.LIMIT: "RateLimit-Limit",
                    HeaderNames.RESET: "RateLimit-Reset",
                    HeaderNames.REMAINING: "RateLimit-Remaining",
                },
            )
            limiter.init_app(self.app)

        self.app.route("/<string:tenant_id>/oauth2/v2.0/token", methods=["POST"])(
            self.get_token
        )

        self.app.route("/teams", methods=["GET"])(self.get_teams)
        self.app.route("/teams/<string:team_id>/members", methods=["GET"])(
            self.get_team_members
        )
        self.app.route("/teams/<string:team_id>/channels", methods=["GET"])(
            self.get_channels
        )
        self.app.route(
            "/teams/<string:team_id>/channels/<string:channel_id>/messages",
            methods=["GET"],
        )(self.get_channel_messages)
        self.app.route(
            "/teams/<string:team_id>/channels/<string:channel_id>/messages/"
            "<string:message_id>/replies",
            methods=["GET"],
        )(self.get_channel_message_replies)
        self.app.route(
            "/teams/<string:team_id>/channels/<string:channel_id>/filesFolder",
            methods=["GET"],
        )(self.get_channel_files_folder)

        self.app.route("/chats", methods=["GET"])(self.get_chats)
        self.app.route("/users", methods=["GET"])(self.get_users)
        self.app.route("/users/<string:user_id>/chats", methods=["GET"])(
            self.get_user_chats
        )
        self.app.route("/chats/<string:chat_id>/members", methods=["GET"])(
            self.get_chat_members
        )
        self.app.route("/chats/<string:chat_id>/messages", methods=["GET"])(
            self.get_chat_messages
        )

        self.app.route(
            "/drives/<string:drive_id>/items/<string:item_id>/children",
            methods=["GET"],
        )(self.get_drive_children)
        self.app.route(
            "/drives/<string:drive_id>/items/<string:item_id>/content",
            methods=["GET"],
        )(self.download_file)
        self.app.route(
            "/shares/<path:share_id>/driveItem",
            methods=["GET"],
        )(self.get_share_drive_item)

    def get_token(self, tenant_id):
        return {
            "access_token": _fake_access_token(
                [
                    "Team.ReadBasic.All",
                    "TeamMember.Read.All",
                    "Channel.ReadBasic.All",
                    "ChannelMember.Read.All",
                    "ChannelMessage.Read.All",
                    "Chat.ReadBasic.All",
                    "Chat.Read.All",
                    "User.ReadBasic.All",
                    "Files.Read.All",
                ]
            ),
            "token_type": "Bearer",
            "expires_in": 3600,
        }

    def get_teams(self):
        teams = []
        for team in range(TEAMS):
            teams.append(
                {
                    "id": adjust_document_id_size(f"team-{team}"),
                    "displayName": f"team{team}",
                    "description": f"team {team} description",
                    "createdDateTime": "2023-08-16T04:46:53.056Z",
                    "webUrl": f"https://teams.microsoft.com/l/team/{team}",
                }
            )
        return {"value": teams}

    def get_team_members(self, team_id):
        members = []
        for member in range(MEMBERS):
            members.append(
                {
                    "id": f"membership-{member}-{team_id}",
                    "displayName": f"Member {member}",
                    "userId": f"user-{member}",
                    "email": f"member{member}@example.onmicrosoft.com",
                    "roles": ["owner"] if member == 0 else [],
                }
            )
        return {"value": members}

    def get_channels(self, team_id):
        channels = []
        for channel in range(CHANNELS):
            channels.append(
                {
                    "id": adjust_document_id_size(f"channel-{channel}-{team_id}"),
                    "displayName": f"General-{channel}",
                    "description": "channel",
                    "webUrl": f"https://teams.microsoft.com/l/channel/{channel}/{team_id}",
                    "createdDateTime": "2023-08-16T04:46:53.056Z",
                }
            )
        return {"value": channels}

    def get_channel_messages(self, team_id, channel_id):
        messages = []
        for message in range(CHANNEL_MESSAGES):
            messages.append(_message(f"message-{team_id}-{channel_id}-{message}"))
        return {"value": messages}

    def get_channel_message_replies(self, team_id, channel_id, message_id):
        replies = []
        for reply in range(REPLIES):
            replies.append(_message(f"{message_id}-reply-{reply}"))
        return {"value": replies}

    def get_channel_files_folder(self, team_id, channel_id):
        drive_id = f"cdrive-{team_id}-{channel_id}"
        return {
            "id": f"cfolder-{team_id}-{channel_id}",
            "name": "root",
            "parentReference": {"driveId": drive_id, "driveType": "documentLibrary"},
        }

    def get_chats(self):
        return {"value": self._chat_list()}

    def get_users(self):
        users = []
        for member in range(MEMBERS):
            users.append(
                {
                    "id": f"user-{member}",
                    "displayName": f"User {member}",
                    "mail": f"member{member}@example.onmicrosoft.com",
                    "userPrincipalName": f"member{member}@example.onmicrosoft.com",
                }
            )
        return {"value": users}

    def get_user_chats(self, user_id):
        # Same catalog for every directory user; the connector dedupes by chat id.
        return {"value": self._chat_list()}

    def _chat_list(self):
        chats = []
        for chat in range(CHATS):
            chats.append(
                {
                    "id": adjust_document_id_size(f"chat-{chat}"),
                    "topic": f"Chat {chat}",
                    "chatType": "group",
                    "webUrl": f"https://teams.microsoft.com/l/chat/{chat}",
                    "createdDateTime": "2023-07-21T21:24:18.338Z",
                    "lastUpdatedDateTime": "2023-07-21T21:24:18.338Z",
                }
            )
        return chats

    def get_chat_members(self, chat_id):
        members = []
        for member in range(MEMBERS):
            members.append(
                {
                    "id": f"cm-{member}-{chat_id}",
                    "displayName": f"Chat member {member}",
                    "userId": f"user-{member}",
                    "email": f"member{member}@example.onmicrosoft.com",
                }
            )
        return {"value": members}

    def get_chat_messages(self, chat_id):
        messages = []
        for message in range(CHAT_MESSAGES):
            doc = _message(f"chat-message-{chat_id}-{message}")
            file_id = adjust_document_id_size(f"chatfile-{chat_id}-{message}")
            doc["attachments"] = [
                {
                    "id": f"att-{chat_id}-{message}",
                    "name": "chat.txt",
                    "contentType": "reference",
                    "contentUrl": f"{ROOT}/download/{file_id}",
                }
            ]
            messages.append(doc)
        return {"value": messages}

    def get_share_drive_item(self, share_id):
        # Decode the Graph sharing token back to contentUrl (fixture uses real encoding).
        token = share_id[2:] if share_id.startswith("u!") else share_id
        padding = "=" * (-len(token) % 4)
        content_url = base64.urlsafe_b64decode(token + padding).decode("utf-8")
        file_id = content_url.rsplit("/", 1)[-1]
        return _file(file_id, "share-drive")

    def get_drive_children(self, drive_id, item_id):
        # Channel drive children (Path B)
        files = [_file(f"file-{i}-{drive_id}", drive_id) for i in range(FILES)]
        return {"value": files}

    def download_file(self, drive_id, item_id):
        return io.BytesIO(bytes(fake_provider.get_html(), encoding="utf-8"))


if __name__ == "__main__":
    MicrosoftTeamsAPI().app.run(host="0.0.0.0", port=10971)
