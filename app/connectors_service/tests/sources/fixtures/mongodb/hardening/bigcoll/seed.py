#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Seeds big.rand (random string ids, random insert order) and big.oid (ObjectIds). python seed.py <url> <count> [which]"""

import secrets
import sys
import time

from bson import ObjectId
from pymongo import MongoClient, WriteConcern

url, count = sys.argv[1], int(sys.argv[2])
which = sys.argv[3:] or ["rand", "oid"]
db = MongoClient(url)["big"]
for name in which:
    coll = db.get_collection(name, write_concern=WriteConcern(w=1))
    have = coll.estimated_document_count()
    t = time.monotonic()
    for start in range(have, count, 10000):
        docs = [
            {
                "_id": secrets.token_hex(14) if name == "rand" else ObjectId(),
                "name": f"seed {i}",
                "v": 0,
                "tags": [f"t{i % 7}"],
                "nested": {"n": i},
                "pad": "x" * 60,
            }
            for i in range(start, min(start + 10000, count))
        ]
        coll.insert_many(docs, ordered=False)
        if start % 500000 == 0:
            print(f"{name} {start} {time.monotonic() - t:.0f}s", flush=True)
    print(
        f"{name} done {coll.estimated_document_count()} in {time.monotonic() - t:.0f}s",
        flush=True,
    )
