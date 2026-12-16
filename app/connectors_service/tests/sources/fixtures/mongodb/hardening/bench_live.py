#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Live before/after numbers for the write path: same-id storms, plain streaming, full sync.

    python bench_live.py <label> [--full N] [--repeat N]

Writes use w=1 so the writer is not what is measured. MDBH_BASE=1 MDBH_BASE_DIR=<dir> runs other code.
"""

import sys
import time

import harness as h
from bson import ObjectId
from pymongo import DeleteOne, InsertOne, UpdateOne, WriteConcern

PORT = h.port(10)
label = sys.argv[1]


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


FULL = arg("--full", 300000)
REPEAT = arg("--repeat", 2)


def flap(coll):
    ids = [f"flap-{ObjectId()}-{i}" for i in range(200)]
    coll.insert_many([{"_id": i, "round": -1} for i in ids])
    for r in range(40):
        ops = []
        for n, i in enumerate(ids):
            ops.append(DeleteOne({"_id": i}))
            if r < 39 or n % 2:
                ops.append(InsertOne({"_id": i, "round": r}))
        coll.bulk_write(ops, ordered=True)
    return 16000


def insert_delete(coll):
    ops = []
    for i in range(3000):
        d = ObjectId()
        ops.append(InsertOne({"_id": d, "n": i}))
        if i % 3 == 0:
            ops.append(UpdateOne({"_id": d}, {"$set": {"u": 1}}))
        ops.append(DeleteOne({"_id": d}))
    coll.bulk_write(ops, ordered=True)
    return len(ops)


def one_doc(coll):
    d = ObjectId()
    coll.insert_one({"_id": d, "v": 0})
    for _ in range(20):
        coll.bulk_write(
            [UpdateOne({"_id": d}, {"$inc": {"v": 1}}) for _ in range(1000)]
        )
    return 20000


def plain(coll):
    for s in range(0, 50000, 5000):
        coll.insert_many([{"n": i, "pad": "x" * 80} for i in range(s, s + 5000)])
    return 50000


STEPS = {
    "flap": flap,
    "insert_delete": insert_delete,
    "one_doc": one_doc,
    "plain": plain,
}


def converged(conn, timeout=600):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        d = h.check(conn)
        if d.ok:
            return True
        time.sleep(0.25)
    return False


def main():
    topology = h.Topology(
        f"{h.PREFIX}-exp",
        f"mongodb://localhost:{PORT}/?directConnection=true",
        [f"{h.PREFIX}-exp"],
        direct=True,
    )
    topology.connect()
    conn = h.Conn(f"{h.PREFIX}-bench", topology, "bench", "c0")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 2000)
    service = h.Service("bench", [conn.id], checkpoint_interval=30).start(
        truncate_log=True
    )
    fast = conn.coll.with_options(write_concern=WriteConcern(w=1))
    try:
        conn.configure()
        conn.full_sync()
        conn.start_streaming()
        time.sleep(3)
        for _ in range(REPEAT):
            for name, step in STEPS.items():
                t0 = time.monotonic()
                n = step(fast)
                t1 = time.monotonic()
                ok = converged(conn)
                t2 = time.monotonic()
                h.record(
                    f"bench.{name}",
                    ok,
                    label=label,
                    events=n,
                    write_s=round(t1 - t0, 2),
                    after_write_s=round(t2 - t1, 2),
                    total_s=round(t2 - t0, 2),
                    events_per_s=round(n / (t2 - t0)),
                )
        service.stop()
        if FULL:
            big = h.Conn(f"{h.PREFIX}-bench-full", topology, "bench", "big")
            if big.coll.estimated_document_count() != FULL:
                big.coll.drop()
                h.seed(big.coll, FULL, payload=100)
            for _ in range(REPEAT):
                big.reset()
                service = h.Service("bench", [big.id], checkpoint_interval=30).start()
                big.configure()
                t0 = time.monotonic()
                job = big.full_sync(timeout=3600)
                t = time.monotonic() - t0
                service.stop()
                h.record(
                    "bench.full",
                    job["status"] == "completed",
                    label=label,
                    docs=FULL,
                    seconds=round(t, 1),
                    docs_per_s=round(FULL / t),
                    indexed=job.get("indexed_document_count"),
                )
    finally:
        service.stop()


main()
