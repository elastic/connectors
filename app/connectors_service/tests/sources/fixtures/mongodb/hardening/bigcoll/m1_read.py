#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Read a collection one way and record rate, cache statistics, block IO and the latency of a concurrent workload.

    python m1_read.py <url> <coll> <mode> [--seconds N] [--container NAME] [--label L] [--no-workload]
modes: idle (workload only), natural, cursor (find sort _id hint _id), chunks (as the connector reads), recordid (natural, resumed by record id every 1000)
"""

import json
import os
import random
import subprocess
import sys
import threading
import time

import bson
from pymongo import MongoClient, WriteConcern

url, name, mode = sys.argv[1:4]


def arg(n, d, cast=int):
    return cast(sys.argv[sys.argv.index(n) + 1]) if n in sys.argv else d


SECONDS = arg("--seconds", 0)
CONTAINER = arg(
    "--container", f"{os.environ.get('MDBH_PREFIX', 'mdbh')}-big-mongo", str
)
LABEL = arg("--label", "", str)
client = MongoClient(url)
coll = client["big"][name]
ID = [("_id", 1)]
HERE = os.path.dirname(os.path.abspath(__file__))


def cache():
    c = client.admin.command("serverStatus")["wiredTiger"]["cache"]
    return {
        "read_bytes": c["bytes read into cache"],
        "read_pages": c["pages read into cache"],
        "evicted": c["unmodified pages evicted"] + c["modified pages evicted"],
        "in_cache": c["bytes currently in the cache"],
        "max": c["maximum bytes configured"],
        "app_evict": c.get("pages evicted by application threads", 0),
    }


def blockio():
    out = subprocess.run(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.BlockIO}} {{.MemUsage}}",
            CONTAINER,
        ],
        capture_output=True,
        text=True,
    ).stdout.strip()
    return out


class Workload(threading.Thread):
    """Point reads and updates by _id on random documents at 40 operations per second."""

    def __init__(self, ids):
        super().__init__(daemon=True)
        self.ids = ids
        self.stop = False
        self.reads = []
        self.updates = []
        self.c = MongoClient(url)["big"].get_collection(
            name, write_concern=WriteConcern(w=1)
        )

    def run(self):
        rng = random.Random(1)
        n = 0
        nxt = time.monotonic()
        while not self.stop:
            i = rng.choice(self.ids)
            t = time.monotonic()
            if n % 2 and "--read-only" not in sys.argv:
                self.c.update_one({"_id": i}, {"$inc": {"v": 1}})
                self.updates.append(time.monotonic() - t)
            else:
                self.c.find_one({"_id": i})
                self.reads.append(time.monotonic() - t)
            n += 1
            nxt += 0.025
            time.sleep(max(nxt - time.monotonic(), 0))


def pct(xs, p):
    xs = sorted(xs)
    return round(xs[min(int(len(xs) * p), len(xs) - 1)] * 1000, 1) if xs else None


deadline = None


def expired():
    return deadline is not None and time.monotonic() > deadline


def natural():
    n = 0
    for _ in coll.find():
        n += 1
        if n % 1000 == 0 and expired():
            break
    return n


def cursor():
    n = 0
    for _ in coll.find(sort=ID, hint=ID):
        n += 1
        if n % 1000 == 0 and expired():
            break
    return n


def chunks(size=1000):
    n, after = 0, None
    while True:
        kw = {"min": {"_id": after}} if after is not None else {}
        limit = size + 1 if after is not None else size
        cur = coll.find_raw_batches(
            sort=ID, hint=ID, limit=limit, batch_size=limit, **kw
        )
        raw = next(iter(cur), b"")
        alive = cur.alive
        cur.close()
        docs = bson.decode_all(raw, coll.codec_options) if raw else []
        more = alive or len(docs) >= limit
        if after is not None and docs and docs[0]["_id"] == after:
            docs = docs[1:]
        n += len(docs)
        if docs:
            after = docs[-1]["_id"]
        if not more or expired():
            return n


def recordid(size=1000):
    """Natural order in chunks, each started after the record id of the last document."""
    n, after = 0, None
    while True:
        kw = {"min": {"$recordId": after}} if after is not None else {}
        docs = list(
            coll.find(
                hint=[("$natural", 1)],
                show_record_id=True,
                limit=size + (after is not None),
                **kw,
            )
        )
        if after is not None and docs and docs[0]["$recordId"] == after:
            docs = docs[1:]
        n += len(docs)
        if not docs or expired():
            return n
        after = docs[-1]["$recordId"]


def idle():
    time.sleep(SECONDS or 30)
    return 0


ids = [
    d["_id"]
    for d in coll.aggregate([{"$sample": {"size": 3000}}, {"$project": {"_id": 1}}])
]
wl = None
if "--no-workload" not in sys.argv:
    wl = Workload(ids)
    wl.start()
time.sleep(2)
c0, b0 = cache(), blockio()
t0 = time.monotonic()
if SECONDS:
    deadline = t0 + SECONDS
samples = []


def sampler():
    prev, pt = c0, t0
    while not done:
        time.sleep(10)
        c = cache()
        t = time.monotonic()
        samples.append(
            {
                "read_mb_s": round(
                    (c["read_bytes"] - prev["read_bytes"]) / 1e6 / (t - pt), 1
                ),
                "evicted_s": round((c["evicted"] - prev["evicted"]) / (t - pt)),
            }
        )
        prev, pt = c, t


done = False
threading.Thread(target=sampler, daemon=True).start()
n = {
    "natural": natural,
    "cursor": cursor,
    "chunks": chunks,
    "recordid": recordid,
    "idle": idle,
}[mode]()
d = time.monotonic() - t0
done = True
c1, b1 = cache(), blockio()
if wl:
    wl.stop = True
    time.sleep(0.2)
total = coll.estimated_document_count()
res = {
    "label": LABEL,
    "coll": name,
    "mode": mode,
    "docs": n,
    "of": total,
    "seconds": round(d, 1),
    "docs_per_s": round(n / d) if n else 0,
    "full_pass_estimate_s": round(total / (n / d)) if n else None,
    "cache_read_mb": round((c1["read_bytes"] - c0["read_bytes"]) / 1e6),
    "cache_read_mb_s": round((c1["read_bytes"] - c0["read_bytes"]) / 1e6 / d, 1),
    "pages_read_s": round((c1["read_pages"] - c0["read_pages"]) / d),
    "evicted_s": round((c1["evicted"] - c0["evicted"]) / d),
    "app_thread_evictions": c1["app_evict"] - c0["app_evict"],
    "in_cache_mb": round(c1["in_cache"] / 1e6),
    "cache_max_mb": round(c1["max"] / 1e6),
    "blockio_before": b0,
    "blockio_after": b1,
    "last_samples": samples[-3:],
    "workload": wl
    and {
        "reads": len(wl.reads),
        "read_p50_ms": pct(wl.reads, 0.5),
        "read_p99_ms": pct(wl.reads, 0.99),
        "read_max_ms": pct(wl.reads, 1),
        "updates": len(wl.updates),
        "update_p50_ms": pct(wl.updates, 0.5),
        "update_p99_ms": pct(wl.updates, 0.99),
        "update_max_ms": pct(wl.updates, 1),
    },
}
print(json.dumps(res), flush=True)
with open(os.path.join(HERE, "results.jsonl"), "a") as f:
    f.write(json.dumps(res) + "\n")
