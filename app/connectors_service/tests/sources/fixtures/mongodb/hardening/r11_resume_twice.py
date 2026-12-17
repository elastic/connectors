#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A full sync next to streaming is killed, continued, killed again and continued, under writes.

    python r11_resume_twice.py <rounds> [--docs N] [--payload N] [--seed N] [--select]

Per round: the full sync is killed after it saved a position, the stream runs again, the next full sync continues
the unfinished one and is killed a moment later, the stream runs again. The oracle runs with the full sync unfinished
and again after a full sync completed it. `--select` selects the stream, so the full syncs read the change stream.
"""

import json
import random
import sys
import time

import bson
import harness as h

PORT = h.port(19)


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def unfinished(conn):
    checkpoint = (conn.doc().get("sync_cursor") or {}).get("checkpoint") or {}
    return (checkpoint.get("snapshot") or {}).get("streams")


def dump(conn, diff):
    job = conn.streaming_job() or {}
    cursor = (conn.doc().get("sync_cursor") or {}).get("checkpoint")
    fields = ("status", "generation", "write_epoch", "position", "streams", "events")
    h.log(f"job {json.dumps({k: job.get(k) for k in fields}, default=str)[:3000]}")
    h.log(f"cursor {json.dumps(cursor, default=str)[:1500]}")
    for kind in ("missing", "resurrected", "stale"):
        for doc_id in getattr(diff, kind)[:5]:
            hit = h.es.options(ignore_status=404).get(index=conn.index, id=doc_id)
            source = hit.get("_source") or {}
            shown = {k: source.get(k) for k in ("_timestamp", "_sync_snapshot", "name", "v")}  # fmt: skip
            mongo = conn.coll.find_one({"_id": bson.ObjectId(doc_id)}, {"name": 1, "v": 1})  # fmt: skip
            h.log(
                f"{kind} {doc_id}: version {hit.get('_version')} epoch {(hit.get('_version') or 0) >> 38} {shown} mongo {mongo}"
            )


def streaming(conn, timeout=300):
    h.wait_for(
        "the stream to run",
        lambda: (conn.streaming_job() or {}).get("status") == "in_progress",
        timeout,
    )


def main():
    rounds = int(sys.argv[1])
    rng = random.Random(arg("--seed", 3))
    topology = h.start_single(f"{h.PREFIX}-mongo-r11", PORT)
    conn = h.Conn(f"{h.PREFIX}-r11", topology, "r11", "c0")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, arg("--docs", 30000), arg("--payload", 2000))
    service = h.Service("r11", [conn.id], checkpoint_interval=1).start(
        truncate_log=True
    )
    try:
        conn.configure(streaming=True)
        if "--select" in sys.argv:
            conn.select("streaming")
        conn.full_sync()
        streaming(conn)
        for i in range(rounds):
            writer = h.Writer(conn.coll, rate=300, seed=100 + i, payload=arg("--payload", 2000))  # fmt: skip
            writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1})]
            writer.start()
            time.sleep(rng.uniform(1, 4))
            first = conn.create_job("full")
            h.wait_for(
                "a saved position",
                lambda first=first: (
                    unfinished(conn)
                    or conn.job(first)["status"] in ("completed", "error")
                ),
                300,
                0.1,
            )
            if not unfinished(conn):
                h.log(f"#{i}: the full sync ended before a position was seen, again")
                writer.stop()
                continue
            time.sleep(rng.uniform(0, 1))
            service.kill()
            service.start()
            conn.wait_job(first, ("error", "canceled", "completed"), 300)
            streaming(conn)
            time.sleep(rng.uniform(2, 10))
            second = conn.create_job("full")
            conn.wait_job(second, ("in_progress", "completed", "error"), 300)
            time.sleep(rng.uniform(0.2, 3))
            at_kill = conn.job(second)["status"]
            service.kill()
            service.start()
            conn.wait_job(second, ("error", "canceled", "completed"), 300)
            streaming(conn)
            time.sleep(rng.uniform(2, 8))
            applied = writer.stop()
            before = h.wait_converged(conn, 120, label=f"#{i} unfinished")
            if not before.ok:
                dump(conn, before)
            left = bool(unfinished(conn))
            full = conn.full_sync(expect=("completed", "error"))
            streaming(conn)
            after = h.wait_converged(conn, 120, label=f"#{i} completed")
            if not after.ok:
                dump(conn, after)
            h.record(
                "r11.resume_twice",
                before.ok and after.ok and full["status"] == "completed",
                round=i,
                second_at_kill=at_kill,
                unfinished_at_check=left,
                with_full_sync_unfinished=before.summary(),
                after_full_sync=after.summary(),
                deleted_by_full_sync=full.get("deleted_document_count"),
                applied=sum(v for k, v in applied.items() if k != "errors"),
            )
            if not after.ok:
                conn.full_sync()
                streaming(conn)
                h.wait_converged(conn, 120, label=f"#{i} repaired")
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
