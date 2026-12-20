#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""What the MongoDB source and `pymongo.AsyncMongoClient` send and do on real connections."""

import asyncio
import time
from contextlib import asynccontextmanager

import pymongo
import pytest
from bson import Timestamp
from connectors_sdk.filtering.validation import Filter
from connectors_sdk.source import Checkpoint, StreamingResyncRequired
from pymongo.errors import NetworkTimeout, OperationFailure

from connectors.sources.mongo import MongoDataSource
from connectors.sources.mongo.datasource import MajorityReadConcernUnavailable
from tests.sources.mongo_wire import (
    CURSOR_ID,
    NO_ANSWER,
    WireServer,
    cursor_reply,
)
from tests.sources.support import create_source

DATABASE = "db"
COLLECTION = "col"
STREAM = f"{DATABASE}.{COLLECTION}"
TOKEN = {"_data": "8269000000000000012B"}
NEXT_TOKEN = {"_data": "8269000001000000012B"}
OPERATION_TIME = Timestamp(1700000000, 7)


@asynccontextmanager
async def wire_source(server, options="", direct_connection=True):
    async with create_source(
        MongoDataSource,
        host=f"{server.uri}/?{options}",
        user="",
        password="",
        direct_connection=direct_connection,
        database=DATABASE,
        collection=COLLECTION,
    ) as source:
        yield source


def checked_out_connections(client):
    return sum(
        server.pool.active_sockets for server in client._topology._servers.values()
    )


def streaming_checkpoint(source, state):
    source.set_checkpoints({STREAM: Checkpoint(STREAM, state, complete=True)})


@pytest.mark.asyncio
async def test_watch_opens_the_change_stream_and_try_next_reads_it():
    insert = {
        "_id": NEXT_TOKEN,
        "operationType": "insert",
        "documentKey": {"_id": 1},
        "fullDocument": {"_id": 1, "title": "new"},
    }
    async with (
        WireServer(
            aggregate=cursor_reply([], first=True, token=TOKEN),
            getMore=[
                cursor_reply([insert], token=NEXT_TOKEN),
                cursor_reply([], cursor_id=0),
            ],
        ) as server,
        wire_source(server) as source,
    ):
        streaming_checkpoint(source, {"resume_token": TOKEN})
        items = []
        with pytest.raises(StreamingResyncRequired, match="was closed"):
            async for item in source.get_docs_streaming():
                items.append(item)

        assert items[0] == (
            {"_id": 1, "title": "new", "_sync_stream": STREAM},
            None,
            "index",
        )
        (aggregate,) = server.sent("aggregate")
        assert aggregate["pipeline"][0] == {
            "$changeStream": {"fullDocument": "updateLookup", "resumeAfter": TOKEN}
        }
        get_more = server.sent("getMore")
        assert [command["maxTimeMS"] for command in get_more] == [500, 500]
        assert checked_out_connections(source.get_client()) == 0


@pytest.mark.asyncio
async def test_change_stream_the_server_refuses_to_open_needs_a_resync():
    refusal = {
        "ok": 0,
        "code": 286,
        "codeName": "ChangeStreamHistoryLost",
        "errmsg": "Resume of change stream was not possible",
    }
    async with (
        WireServer(aggregate=refusal) as server,
        wire_source(server) as source,
    ):
        streaming_checkpoint(source, {"resume_token": TOKEN})
        with pytest.raises(StreamingResyncRequired, match="can't be resumed"):
            async for _ in source.get_docs_streaming():
                pass

        assert server.sent("getMore") == []
        assert checked_out_connections(source.get_client()) == 0


@pytest.mark.asyncio
async def test_cancelled_change_stream_read_closes_the_stream_and_its_connection():
    async with (
        WireServer(
            aggregate=cursor_reply([], first=True, token=TOKEN),
            getMore=NO_ANSWER,
        ) as server,
        wire_source(server) as source,
    ):
        streaming_checkpoint(source, {"resume_token": TOKEN})

        async def stream():
            async for _ in source.get_docs_streaming():
                pass

        job = asyncio.create_task(stream())
        await server.wait_for(lambda: server.sent("getMore"))
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job

        # The driver can't use a connection again that still waits for an answer.
        interrupted = server.connection_of("getMore")
        await server.wait_for(lambda: interrupted.closed_by_client)
        (kill,) = server.sent("killCursors")
        assert kill["cursors"] == [CURSOR_ID]
        assert server.connection_of("killCursors") is not interrupted
        client = source.get_client()
        assert checked_out_connections(client) == 0

        # The client still works, and closing it leaves the server without connections.
        await source.ping()
        await source.close()
        await server.wait_for(
            lambda: all(
                connection.closed_by_client for connection in server.connections
            )
        )


@pytest.mark.asyncio
async def test_time_limit_ends_a_read_whose_answer_never_arrives():
    async with (
        WireServer(find=NO_ANSWER) as server,
        wire_source(server) as source,
    ):
        client = source.get_client()
        collection = client[DATABASE][COLLECTION]
        await source.ping()

        started = time.monotonic()
        with pytest.raises(NetworkTimeout), pymongo.timeout(0.2):
            await collection.find_one()
        assert 0.15 <= time.monotonic() - started < 0.8

        # The server gets the limit too, and the driver does not read again on its own.
        (find,) = server.sent("find")
        assert 0 < find["maxTimeMS"] <= 200
        unanswered = server.connection_of("find")
        await server.wait_for(lambda: unanswered.closed_by_client)
        assert checked_out_connections(client) == 0
        await source.ping()


@pytest.mark.asyncio
async def test_time_limit_of_one_read_does_not_apply_to_the_next():
    async with (
        WireServer(find=cursor_reply([{"_id": 1}], cursor_id=0, first=True)) as server,
        wire_source(server) as source,
    ):
        collection = source.get_client()[DATABASE][COLLECTION]
        with pymongo.timeout(5):
            await collection.find_one()
        await collection.find_one()

        limited, unlimited = server.sent("find")
        assert "maxTimeMS" in limited
        assert "maxTimeMS" not in unlimited


@pytest.mark.asyncio
async def test_full_sync_reads_a_secondary_in_the_session_of_its_position():
    async with (
        WireServer(ping={"ok": 1, "operationTime": OPERATION_TIME}) as primary,
        WireServer(
            find=cursor_reply([{"_id": 1}], cursor_id=0, first=True)
        ) as secondary,
    ):
        members = [primary, secondary]
        primary.join("rs", members, primary=True)
        secondary.join("rs", members, primary=False)
        async with wire_source(
            primary, "replicaSet=rs&readPreference=secondary", direct_connection=False
        ) as source:
            items = [item async for item in source.get_docs()]

            assert items == [
                ({"_id": 1, "_sync_stream": STREAM}, None),
                Checkpoint(
                    STREAM,
                    {"cluster_time": [OPERATION_TIME.time, OPERATION_TIME.inc]},
                    complete=True,
                ),
            ]
            (ping,) = primary.sent("ping")
            (find,) = secondary.sent("find")
            assert primary.sent("find") == []
            assert find["lsid"] == ping["lsid"]
            # The secondary waits until it has the writes up to the position before it answers,
            # and leaves out writes that a failover can still roll back.
            assert find["readConcern"] == {
                "level": "majority",
                "afterClusterTime": OPERATION_TIME,
            }
            assert find["$readPreference"] == {"mode": "secondary"}

            await source.close()
            (end,) = primary.sent("endSessions") + secondary.sent("endSessions")
            assert end["endSessions"] == [ping["lsid"]]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options", ["", "readConcernLevel=local"], ids=["default", "local in the host"]
)
async def test_full_sync_reads_with_majority_read_concern(options):
    async with (
        WireServer(find=cursor_reply([{"_id": 1}], cursor_id=0, first=True)) as server,
        wire_source(server, options) as source,
    ):
        [item async for item in source.get_docs()]

        (find,) = server.sent("find")
        assert find["find"] == COLLECTION
        assert find["readConcern"] == {"level": "majority"}


@pytest.mark.asyncio
async def test_advanced_rule_reads_use_majority_read_concern():
    reply = cursor_reply([{"_id": 1}], cursor_id=0, first=True)
    async with (
        WireServer(find=reply, aggregate=reply) as server,
        wire_source(server) as source,
    ):
        for rule in ({"find": {"filter": {}}}, {"aggregate": {"pipeline": []}}):
            filtering = Filter({"advanced_snippet": {"value": rule}})
            [item async for item in source.get_docs(filtering)]

        (find,) = server.sent("find")
        (aggregate,) = server.sent("aggregate")
        assert find["readConcern"] == {"level": "majority"}
        assert aggregate["readConcern"] == {"level": "majority"}


@pytest.mark.asyncio
async def test_full_sync_fails_when_the_server_has_no_majority_read_concern():
    refused = {
        "ok": 0,
        "code": 148,
        "codeName": "ReadConcernMajorityNotEnabled",
        "errmsg": "Majority read concern requested, but it is not supported by the storage engine.",
    }
    async with WireServer(find=refused) as server, wire_source(server) as source:
        with pytest.raises(
            MajorityReadConcernUnavailable, match="majority read concern"
        ):
            [item async for item in source.get_docs()]


@pytest.mark.asyncio
async def test_failed_read_is_retried_once_by_the_driver():
    unreachable = {
        "ok": 0,
        "code": 6,
        "codeName": "HostUnreachable",
        "errmsg": "host unreachable",
    }
    async with (
        WireServer(
            find=[unreachable, cursor_reply([{"_id": 1}], cursor_id=0, first=True)]
        ) as server,
        wire_source(server) as source,
    ):
        collection = source.get_client()[DATABASE][COLLECTION]
        assert await collection.find_one() == {"_id": 1}
        assert len(server.sent("find")) == 2

    async with (
        WireServer(find=unreachable) as server,
        wire_source(server, "retryReads=false") as source,
    ):
        collection = source.get_client()[DATABASE][COLLECTION]
        with pytest.raises(OperationFailure):
            await collection.find_one()
        assert len(server.sent("find")) == 1
