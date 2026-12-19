#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Resume of the chunked _id read on random string ids, driven at the source (nothing is written to Elasticsearch).

    python m5_resume_source.py <url> <docs> <cuts>
Reads the first <docs> documents of big.rand through MongoDataSource.get_docs, cut <cuts> times at a random checkpoint and
continued from the saved state by a new source object, and compares the ids with the order of the _id index.
"""

import asyncio
import random
import sys
import time

from connectors_sdk.source import Checkpoint, DataSourceConfiguration
from pymongo import MongoClient

from connectors.sources.mongo.datasource import MongoDataSource

URL, DOCS, CUTS = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
STREAM = "big.rand"


def source(state):
    conf = MongoDataSource.get_default_configuration()
    values = {k: v.get("value", "") for k, v in conf.items()} | {
        "host": URL,
        "database": "big",
        "collection": "rand",
        "direct_connection": True,
        "user": "",
        "password": "",
        "ssl_ca": "",
    }
    for k, v in values.items():
        conf[k]["value"] = v
    src = MongoDataSource(DataSourceConfiguration(conf))
    src.set_checkpoints({STREAM: Checkpoint(STREAM, state)} if state else {})
    return src


async def main():
    rng = random.Random(7)
    cuts = sorted(rng.sample(range(5, DOCS // 1000 - 5), CUTS))
    ids, state, checkpoints, attempts, reread = [], None, 0, 0, 0
    t = time.monotonic()
    while len(ids) < DOCS:
        src = source(state)
        attempts += 1
        pending = []
        gen = src.get_docs()
        async for item in gen:
            if isinstance(item, Checkpoint):
                checkpoints += 1
                ids += pending
                pending = []
                state = item.state
                if (cuts and checkpoints == cuts[0]) or len(ids) >= DOCS:
                    if cuts and checkpoints == cuts[0]:
                        cuts.pop(0)
                    break
                if item.complete:
                    break
            else:
                pending.append(item[0]["_id"])
                # A kill loses what was read after the last checkpoint: read 300 more and drop them.
                if cuts and checkpoints + 1 == cuts[0] and len(pending) == 300:
                    reread += len(pending)
                    pending = []
                    cuts.pop(0)
                    break
        await gen.aclose()
        await src.close()
    d = time.monotonic() - t
    ids = ids[:DOCS]
    expected = [
        doc["_id"]
        for doc in MongoClient(URL)["big"]["rand"].find(
            {}, {"_id": 1}, sort=[("_id", 1)], hint=[("_id", 1)], limit=DOCS
        )
    ]
    ok = ids == expected
    print(
        {
            "ok": ok,
            "docs": len(ids),
            "attempts": attempts,
            "dropped_and_read_again": reread,
            "seconds": round(d),
            "docs_per_s": round(len(ids) / d),
            "duplicates": len(ids) - len(set(ids)),
            "missing": len(set(expected) - set(ids)),
            "last_state": {
                k: (v if k != "after" else v[:60]) for k, v in (state or {}).items()
            },
        }
    )


asyncio.run(main())
