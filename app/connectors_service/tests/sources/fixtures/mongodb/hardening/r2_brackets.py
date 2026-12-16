#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Resume at every position of a collection with ids of every BSON type, against a real server and without Elasticsearch.

    python r2_brackets.py <mongodb url> [--sharded] [--collation] [--clustered] [--direct]

The source is driven directly: a first sync is cut after every checkpoint, a second one continues from that checkpoint.
With FULL_SYNC_CHECKPOINT_DOCUMENTS set to 1 that is a resume after every document. The ids of both parts together have to be
the ids of the collection, in its order, with no id twice, and all Elasticsearch ids have to differ.
"""

import asyncio
import datetime as dt
import sys
import uuid

import harness as h
from bson import Binary, Code, Decimal128, Int64, MaxKey, MinKey, ObjectId, Timestamp
from bson.datetime_ms import DatetimeMS
from connectors_sdk.source import Checkpoint
from pymongo import MongoClient

import connectors.sources.mongo.datasource as datasource
from connectors.sources.mongo import MongoDataSource
from tests.sources.support import create_source

URL = sys.argv[1]
ZOO = [
    MinKey(), None, float("nan"), float("-inf"), float("inf"), -5, 0, 1, Int64(2**40), 1.5, Decimal128("2.25"), 1000000, Decimal128("1E+400"),
    "", "1", "0", "1.5", "True", "None", "a", "B", "b", "é", "int:1", "string:", "date:0", "null:", "5f1f1f1f1f1f1f1f1f1f1f1f", "2020-01-01T00:00:00", "1577836800000",
    "{'a': 1}", '{"a":{"$numberInt":"1"}}', {"a": 1}, {"a": 1, "b": 2}, {"b": 2, "a": 1}, {"a": "1"}, {}, {"a": {"b": None}}, {"a": [1, "1"]}, {"d": dt.datetime(2020, 1, 1)},
    Binary(b"abc"), b"", Binary(b"abcd", 128), Binary(b"0123456789abcdef", 5), Binary.from_uuid(uuid.UUID("12345678-1234-5678-1234-567812345678")),
    Binary(uuid.UUID("12345678-1234-5678-1234-567812345678").bytes, 3), "12345678-1234-5678-1234-567812345678",
    ObjectId("5f1f1f1f1f1f1f1f1f1f1f1f"), ObjectId("000000000000000000000000"), ObjectId("ffffffffffffffffffffffff"),
    False, True, "true", "false", "bool:true",
    dt.datetime(2020, 1, 1), dt.datetime(1960, 1, 1), DatetimeMS(-(2**50)), DatetimeMS(2**50), dt.datetime(1970, 1, 1),
    Timestamp(1, 2), Timestamp(5, 0), Code("function(){}"), MaxKey(),
]  # fmt: skip


async def collect(checkpoint=None, stop_after=None, **config):
    """Runs get_docs, optionally from a checkpoint and only until its n-th checkpoint. Returns (ids, checkpoints)."""
    ids, checkpoints = [], []
    async with create_source(
        MongoDataSource,
        host=URL,
        database="r2",
        collection="zoo",
        direct_connection="--direct" in sys.argv,
        user="",
        password="",
        **config,
    ) as source:
        if checkpoint is not None:
            source.set_checkpoints({checkpoint.stream: checkpoint})
        docs = source.get_docs()
        try:
            async for item in docs:
                if isinstance(item, Checkpoint):
                    checkpoints.append(item)
                    if stop_after is not None and len(checkpoints) == stop_after:
                        break
                else:
                    ids.append(item[0]["_id"])
        finally:
            await docs.aclose()
    return ids, checkpoints


async def main():
    client = MongoClient(URL, datetime_conversion="DATETIME_AUTO")
    db = client["r2"]
    db.drop_collection("zoo")
    if "--collation" in sys.argv:
        db.create_collection("zoo", collation={"locale": "en", "strength": 2})
    elif "--clustered" in sys.argv:
        db.create_collection("zoo", clusteredIndex={"key": {"_id": 1}, "unique": True})
    if "--sharded" in sys.argv:
        client.admin.command("enableSharding", "r2")
        client.admin.command("shardCollection", "r2.zoo", key={"_id": "hashed"})
    coll = db["zoo"]
    inserted = 0
    for i, value in enumerate(ZOO):
        try:
            coll.insert_one({"_id": value, "n": i})
            inserted += 1
        except Exception as e:
            h.log(f"not inserted {value!r}: {str(e)[:90]}")
    if "--big" in sys.argv:
        # Two of these do not fit into one answer of the server.
        for i in range(6):
            coll.insert_one({"_id": f"big-{i}", "pad": "x" * 9_000_000})
            inserted += 1
    order = [
        h.expected_id(doc["_id"]) for doc in coll.find({}, {"_id": 1}).sort("_id", 1)
    ]
    version = client.server_info()["version"]

    datasource.FULL_SYNC_CHECKPOINT_DOCUMENTS = (
        int(sys.argv[sys.argv.index("--chunk") + 1]) if "--chunk" in sys.argv else 1
    )
    full, checkpoints = await collect()
    problems = []
    if full != order:
        problems.append(
            f"full read differs from the collection: {[x for x in order if x not in full][:5]} {[x for x in full if x not in order][:5]}"
        )
    if len(set(full)) != len(full):
        problems.append(
            f"ids collide: {sorted(x for x in full if full.count(x) > 1)[:6]}"
        )
    resumes = 0
    for n in range(1, len(checkpoints)):
        first, saved = await collect(stop_after=n)
        rest, _ = await collect(checkpoint=saved[-1])
        resumes += 1
        if first + rest != order:
            problems.append(
                f"resume after {saved[-1].state['after']}: {len(first)}+{len(rest)} ids, missing {[x for x in order if x not in first + rest][:4]}, twice {sorted({x for x in first + rest if (first + rest).count(x) > 1})[:4]}"
            )
    position = checkpoints[-1].state
    h.record(
        "r2.brackets",
        not problems,
        url=URL.split("@")[-1],
        version=version,
        flags=sys.argv[2:],
        docs=inserted,
        resumes=resumes,
        final_state=position,
        problems=problems[:8],
    )


asyncio.run(main())
