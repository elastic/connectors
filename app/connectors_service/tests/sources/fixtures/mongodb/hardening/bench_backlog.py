#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Catch-up throughput: changes written while the service is down, time from service start to convergence.

python bench_backlog.py <label> [--rounds N]
"""

import sys
import time

import harness as h
from bson import ObjectId
from pymongo import WriteConcern

PORT = h.port(10)
label = sys.argv[1]


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def flap(coll, rounds=150):
    """200 ids deleted and inserted again `rounds` times, one command per round and operation type."""
    ids = [f"flap-{ObjectId()}-{i}" for i in range(200)]
    coll.insert_many([{"_id": i, "round": -1} for i in ids])
    for r in range(rounds):
        coll.delete_many({"_id": {"$in": ids}})
        coll.insert_many([{"_id": i, "round": r} for i in ids])
    return 200 + rounds * 400


def insert_delete(coll, count=30000):
    for _ in range(0, count, 1000):
        ids = [ObjectId() for _ in range(1000)]
        coll.insert_many([{"_id": i, "n": 1} for i in ids])
        coll.delete_many({"_id": {"$in": ids}})
    return count * 2


def plain(coll, count=150000):
    for s in range(0, count, 5000):
        coll.insert_many([{"n": i, "pad": "x" * 80} for i in range(s, s + 5000)])
    return count


STEPS = {"flap": flap, "insert_delete": insert_delete, "plain": plain}


def main():
    topology = h.Topology(
        f"{h.PREFIX}-exp",
        f"mongodb://localhost:{PORT}/?directConnection=true",
        [f"{h.PREFIX}-exp"],
        direct=True,
    )
    topology.connect()
    conn = h.Conn(f"{h.PREFIX}-backlog", topology, "bench", "backlog")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 2000)
    service = h.Service("backlog", [conn.id], checkpoint_interval=30).start(
        truncate_log=True
    )
    fast = conn.coll.with_options(write_concern=WriteConcern(w=1))
    try:
        conn.configure()
        conn.full_sync()
        conn.set_keep_alive(True)
        h.wait_for(
            "streaming",
            lambda: [j for j in conn.jobs("streaming") if j["status"] == "in_progress"],
            120,
        )
        for rep in range(arg("--rounds", 2)):
            for name, step in STEPS.items():
                time.sleep(3)
                service.stop()
                n = step(fast)
                fast.insert_one(
                    {"_id": f"end-{name}-{rep}-{time.time()}"}
                )  # the index is only equal once the stream reached the end
                runs = service.log_count("Executing streaming sync")
                service.start()
                h.wait_for(
                    "streaming again",
                    lambda runs=runs: (
                        service.log_count("Executing streaming sync") > runs
                    ),
                    180,
                    interval=0.1,
                )
                t0 = time.monotonic()
                deadline = t0 + 900
                ok = False
                while time.monotonic() < deadline:
                    if h.check(conn).ok:
                        ok = True
                        break
                    time.sleep(0.25)
                t = time.monotonic() - t0
                h.record(
                    f"backlog.{name}",
                    ok,
                    label=label,
                    events=n,
                    seconds=round(t, 1),
                    events_per_s=round(n / t),
                )
    finally:
        service.stop()


main()
