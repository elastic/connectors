#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A server that speaks enough of the MongoDB wire protocol for the driver to connect and run commands.

It shows what the driver does on its connections, which a mocked client hides.
"""

import asyncio
import struct

import bson
from bson import Int64

OP_REPLY = 1
OP_QUERY = 2004
OP_MSG = 2013
HEADER = struct.Struct("<iiii")
HELLO_COMMANDS = ("hello", "ismaster", "isMaster")
CURSOR_ID = Int64(7)
NAMESPACE = "db.col"

HELLO = {
    "ok": 1,
    "helloOk": True,
    "isWritablePrimary": True,
    "ismaster": True,
    "maxBsonObjectSize": 16 * 1024 * 1024,
    "maxMessageSizeBytes": 48_000_000,
    "maxWriteBatchSize": 100_000,
    "minWireVersion": 0,
    "maxWireVersion": 21,
    "logicalSessionTimeoutMinutes": 30,
}

# The answer of a command the server never answers.
NO_ANSWER = object()


def cursor_reply(batch, cursor_id=CURSOR_ID, first=False, token=None):
    cursor = {
        "id": cursor_id,
        "ns": NAMESPACE,
        "firstBatch" if first else "nextBatch": batch,
    }
    if token is not None:
        cursor["postBatchResumeToken"] = token
    return {"cursor": cursor, "ok": 1}


DEFAULT_ANSWERS = {
    "listCollections": cursor_reply(
        [{"name": "col", "type": "collection"}], cursor_id=0, first=True
    ),
}


class Connection:
    def __init__(self, number):
        self.number = number
        self.commands = []
        self.closed_by_client = False


class WireServer:
    """Answers `hello` and whatever `answers` has for the name of a command, `{"ok": 1}` otherwise.

    An answer is a document, a function of the command, or a list of those that is used up one per command.
    """

    def __init__(self, hello=None, **answers):
        self.hello = HELLO | (hello or {})
        self.answers = DEFAULT_ANSWERS | answers
        self.connections = []
        self._server = None
        self._handlers = set()
        self._seen = asyncio.Condition()

    async def __aenter__(self):
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return self

    async def __aexit__(self, *args):
        self._server.close()
        for handler in self._handlers:
            handler.cancel()
        await asyncio.gather(*self._handlers, return_exceptions=True)
        await self._server.wait_closed()

    @property
    def address(self):
        port = self._server.sockets[0].getsockname()[1]
        return f"127.0.0.1:{port}"

    @property
    def uri(self):
        return f"mongodb://{self.address}"

    def join(self, replica_set, members, primary):
        self.hello |= {
            "isWritablePrimary": primary,
            "ismaster": primary,
            "secondary": not primary,
            "setName": replica_set,
            "hosts": [member.address for member in members],
            "me": self.address,
        }

    @property
    def commands(self):
        """The commands of the driver without its handshakes and server checks, as name and document."""
        return [
            (name, command)
            for connection in self.connections
            for name, command in connection.commands
            if name not in HELLO_COMMANDS
        ]

    def sent(self, name):
        return [command for sent, command in self.commands if sent == name]

    def connection_of(self, name):
        return next(
            connection
            for connection in self.connections
            if any(sent == name for sent, _ in connection.commands)
        )

    async def wait_for(self, condition, seconds=5):
        async with self._seen:
            await asyncio.wait_for(self._seen.wait_for(condition), seconds)

    async def _notify(self):
        async with self._seen:
            self._seen.notify_all()

    def _answer(self, name, command):
        if name in HELLO_COMMANDS:
            return self.hello
        answer = self.answers.get(name, {"ok": 1})
        if isinstance(answer, list):
            answer = answer.pop(0) if len(answer) > 1 else answer[0]
        if callable(answer):
            answer = answer(command)
        return answer

    async def _serve(self, reader, writer):
        self._handlers.add(asyncio.current_task())
        connection = Connection(len(self.connections))
        self.connections.append(connection)
        try:
            while True:
                length, request_id, _, op_code = HEADER.unpack(
                    await reader.readexactly(HEADER.size)
                )
                body = await reader.readexactly(length - HEADER.size)
                if op_code == OP_QUERY:
                    # flags, collection name, skip and limit come before the command.
                    start = body.index(b"\0", 4) + 1 + 8
                else:
                    # flags and the kind of the one section come before the command.
                    start = 5
                (size,) = struct.unpack_from("<i", body, start)
                command = bson.decode(body[start : start + size])
                name = next(iter(command))
                connection.commands.append((name, command))
                answer = self._answer(name, command)
                await self._notify()
                if answer is NO_ANSWER:
                    await reader.read()
                    return
                document = bson.encode(answer)
                if op_code == OP_QUERY:
                    reply = struct.pack("<iqii", 0, 0, 0, 1) + document
                    reply_code = OP_REPLY
                else:
                    reply = struct.pack("<I", 0) + b"\0" + document
                    reply_code = OP_MSG
                writer.write(
                    HEADER.pack(HEADER.size + len(reply), 0, request_id, reply_code)
                    + reply
                )
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            connection.closed_by_client = reader.at_eof()
            writer.close()
            await self._notify()
