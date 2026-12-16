#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Advanced sync rules and resuming: a `find` without a filter is continued, one with a filter and an `aggregate` start again.

    python r6_rules.py [--docs N]

Each rule: full sync, SIGKILL in the middle, next full sync. The oracle compares the index with what the rule selects.
"""

import sys
import time

import harness as h

RULES = {
    "projection": ({"find": {"projection": {"pad": 0}}}, {}, True),
    "filter": ({"find": {"filter": {"tags": "t3"}}}, {"tags": "t3"}, False),
    "aggregate": (
        {
            "aggregate": {
                "pipeline": [
                    {"$match": {"tags": {"$in": ["t1", "t2"]}}},
                    {"$project": {"pad": 0}},
                ]
            }
        },
        {"tags": {"$in": ["t1", "t2"]}},
        False,
    ),
}


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def without_pad(doc):
    return h.canon({k: v for k, v in doc.items() if k != "pad"})


def snapshot(conn):
    return ((conn.doc().get("sync_cursor") or {}).get("checkpoint") or {}).get(
        "snapshot"
    )


def main():
    docs = arg("--docs", 150_000)
    topology = h.start_single(f"{h.PREFIX}-r6-mongo", h.port(36))
    conns = {}
    for name in RULES:
        conn = h.Conn(f"{h.PREFIX}-r6-{name}", topology, "r6", name)
        conn.reset()
        conn.coll.drop()
        h.seed(conn.coll, docs, 300, batch=10000)
        conns[name] = conn
    service = h.Service(
        "r6", [c.id for c in conns.values()], checkpoint_interval=2
    ).start(truncate_log=True)
    try:
        for name, conn in conns.items():
            rule, query, resumable = RULES[name]
            conn.configure()
            conn.set_filtering(advanced=rule)
            time.sleep(5)
            # A first full sync without interruption, then one that is killed after documents were deleted.
            first = conn.full_sync()
            conn.coll.delete_many({"nested.n": {"$mod": [10, 3]}})
            job_id = conn.create_job("full")
            conn.wait_job(job_id, ("in_progress",), 300)
            if resumable:
                # The position is saved at the first check of the job after the interval, which is up to 5 seconds after its start.
                h.wait_for(
                    "a saved position",
                    lambda conn=conn: (snapshot(conn) or {}).get("streams"),
                    120,
                    0.5,
                )
                time.sleep(2)
            else:
                time.sleep(3)
            service.kill()
            snap = snapshot(conn)
            saved = snap["streams"][0]["state"] if snap and snap["streams"] else None
            before = service.log_count("Continuing the full sync")
            service.start()
            conn.wait_job(job_id, ("error", "canceled", "completed"), 900)
            job = conn.full_sync(expect=("completed", "error"))
            continued = service.log_count("Continuing the full sync") - before
            diff = h.Diff(
                h.mongo_state(
                    conn.coll,
                    query=query,
                    canon_of=without_pad if name != "filter" else None,
                ),
                h.index_state(conn.index),
            )
            passed = (
                first["status"] == "completed"
                and job["status"] == "completed"
                and diff.ok
                and conn.position()[0]["state"] is None
                and (continued == 1) == resumable
                and (saved is not None) == resumable
            )
            h.record(f"r6.rules.{name}", passed, saved_at_kill=saved and {k: v for k, v in saved.items() if k != "after"}, continued=continued, indexed=job.get("indexed_document_count"),
                     deleted=job.get("deleted_document_count"), oracle=diff.summary(), position=conn.position()[0]["state"])  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
