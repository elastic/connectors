#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""How much history the oplog keeps, and whether a change stream can still start at a position."""

from dataclasses import dataclass

from bson import Timestamp
from pymongo.errors import OperationFailure, PyMongoError

CHANGE_STREAM_HISTORY_LOST = 286
MAX_TIME_MS_EXPIRED = 50
PROBE_MAX_TIME_MS = 5000
INITIATION_MESSAGE = "initiating set"


@dataclass(frozen=True)
class OplogWindow:
    first: Timestamp
    last: Timestamp
    # An oplog that still starts with the initiation of the replica set never removed an entry.
    truncated: bool

    @property
    def seconds(self):
        return self.last.time - self.first.time


async def oplog_window(client):
    """The first and last entry of the oplog. Raises `PyMongoError` when the user may not read it or the server has none, like `mongos`."""
    oplog = client["local"]["oplog.rs"]
    first = await oplog.find_one(
        sort=[("$natural", 1)], projection={"ts": 1, "o.msg": 1}
    )
    last = await oplog.find_one(sort=[("$natural", -1)], projection={"ts": 1})
    if first is None or last is None:
        msg = "local.oplog.rs is empty"
        raise PyMongoError(msg)
    initiation = (first.get("o") or {}).get("msg") == INITIATION_MESSAGE
    return OplogWindow(first["ts"], last["ts"], truncated=not initiation)


async def change_stream_can_start(collection, cluster_time):
    """Asks the server whether a change stream of `collection` can start at `cluster_time`, which needs no more than streaming does."""
    try:
        response = await collection.database.command(
            {
                "aggregate": collection.name,
                "pipeline": [
                    {"$changeStream": {"startAtOperationTime": cluster_time}},
                    {"$project": {"_id": 1}},
                ],
                "cursor": {"batchSize": 1},
                "maxTimeMS": PROBE_MAX_TIME_MS,
            }
        )
    except OperationFailure as e:
        if e.code == CHANGE_STREAM_HISTORY_LOST:
            return False
        # The server was still reading the oplog from the position, so the position is in it.
        if e.code == MAX_TIME_MS_EXPIRED:
            return True
        raise
    cursor_id = response["cursor"]["id"]
    if cursor_id:
        await collection.database.command(
            {"killCursors": collection.name, "cursors": [cursor_id]}
        )
    return True


def duration(seconds):
    seconds = max(seconds, 0)
    if seconds < 120:
        return f"{seconds:.0f} s"
    if seconds < 7200:
        return f"{seconds / 60:.0f} min"
    return f"{seconds / 3600:.1f} h"
