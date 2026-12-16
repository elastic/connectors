#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Is a natural-order scan stable under concurrent writes? python m4_natural.py <url> [rounds]

Documents that exist from before the scan to after it must be seen exactly once. A writer updates (also growing
documents a lot), deletes and inserts while the scan runs slowly in small batches.
"""

import random
import sys
import threading
import time

from pymongo import MongoClient, WriteConcern

N = 200_000
url = sys.argv[1]
rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 3
c = MongoClient(url)
coll = c["m4"].get_collection("c", write_concern=WriteConcern(w=1))


def writer(seed, stop, stats):
    rng = random.Random(seed)
    w = MongoClient(url)["m4"].get_collection("c", write_concern=WriteConcern(w=1))
    nxt = N
    while not stop.is_set():
        k = rng.random()
        i = rng.randrange(N)
        if k < 0.4:
            w.update_one({"_id": i}, {"$inc": {"v": 1}})
            stats["update"] += 1
        elif k < 0.7:
            w.update_one({"_id": i}, {"$set": {"pad": "y" * rng.randrange(10, 20000)}})
            stats["grow"] += 1
        elif k < 0.85:
            w.delete_one({"_id": rng.randrange(1, N, 2)})
            stats["delete"] += 1
        else:
            w.insert_one({"_id": nxt, "v": 0})
            nxt += 1
            stats["insert"] += 1


for r in range(rounds):
    coll.drop()
    for s in range(0, N, 10000):
        coll.insert_many(
            [{"_id": i, "v": 0, "pad": "x" * 50} for i in range(s, s + 10000)]
        )
    # Even ids are never deleted.
    stable = set(range(0, N, 2))
    stop = threading.Event()
    stats = {"update": 0, "grow": 0, "delete": 0, "insert": 0}
    t = threading.Thread(target=writer, args=(r, stop, stats), daemon=True)
    t.start()
    seen = {}
    for mode in ("default", "hint"):
        seen.clear()
        cur = (
            coll.find({}, {"_id": 1}, batch_size=500)
            if mode == "default"
            else coll.find({}, {"_id": 1}, batch_size=500, hint=[("$natural", 1)])
        )
        n = 0
        for d in cur:
            seen[d["_id"]] = seen.get(d["_id"], 0) + 1
            n += 1
            if n % 500 == 0:
                time.sleep(0.02)
        missed = [i for i in stable if i not in seen]
        twice = [i for i, k in seen.items() if k > 1]
        print(
            f"round {r} {mode}: scanned {n}, stable documents missed {len(missed)}, documents seen twice {len(twice)}, writes so far {stats}",
            flush=True,
        )
    stop.set()
    t.join()
