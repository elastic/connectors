#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""More upgrade scenarios, after typed ids were turned on: a kill while the old ids are deleted, and an old id that is another document's new id.

python u3.py old       # released code syncs the two collections
python u3.py sweepkill collide
"""

import json
import sys
import time

import harness as h
import u1

NAMES = ("sweepkill", "collide")


def old():
    t = u1.topology()
    conns = {n: u1.conn_of(n, t) for n in NAMES}
    u1.seed_ints(conns["sweepkill"].coll, 40000)
    c = conns["collide"].coll
    c.drop()
    c.insert_one({"_id": None, "k": "null", "v": 0})
    for start in range(0, 30000, 5000):
        c.insert_many(
            [
                {"_id": n, "k": f"i{n}", "v": 0, "pad": "x" * 200}
                for n in range(start + 1, start + 5001)
            ]
        )
    c.insert_many(
        [
            {"_id": "int:1", "k": "s_int1", "v": 0},
            {"_id": "int:30000", "k": "s_int30000", "v": 0},
            {"_id": "null:", "k": "s_null", "v": 0},
            {"_id": "double:1.5", "k": "s_double", "v": 0},
            {"_id": 1.5, "k": "double", "v": 0},
        ]
    )
    for conn in conns.values():
        conn.reset()
    service = u1.OldService(
        "old3",
        [c.id for c in conns.values()],
        service={"max_concurrent_content_syncs": 2},
    ).start(truncate_log=True)
    try:
        for conn in conns.values():
            conn.configure()
            conn.full_sync()
    finally:
        service.stop()
    state = u1.load_state()
    for n, conn in conns.items():
        by_k, other = u1.index_by_k(conn.index)
        state[n] = {
            "old_ids": by_k,
            "other": other,
            "not_indexed": sorted(
                d["k"] for d in conn.coll.find({}, {"k": 1}) if d["k"] not in by_k
            ),
        }
        h.record(
            f"up.old.{n}", True, index=len(by_k), not_indexed=state[n]["not_indexed"]
        )
    with open(u1.STATE, "w") as f:
        json.dump(state, f, indent=1, default=str)


def sweepkill():
    """SIGKILL while the first full sync deletes the old ids: the next attempt only deletes, nothing is missing."""
    conn = u1.conn_of("sweepkill")
    new_ids = u1.expected_new(conn.coll)
    total_old = h.es.count(index=conn.index)["count"]
    service = u1.new_service(
        "sweepkill",
        [conn.id],
        bulk=u1.SLOW,
        checkpoint_interval=2,
        service={"idle_job_timeout": 60},
    ).start(truncate_log=True)
    try:
        conn.wait_connected()
        was = u1.turn_on(conn)
        job_id = conn.create_job("full")

        def sweeping():
            h.es.indices.refresh(index=conn.index)
            stamped = h.es.count(
                index=conn.index, query={"exists": {"field": "_sync_snapshot"}}
            )["count"]
            unstamped = h.es.count(index=conn.index)["count"] - stamped
            return stamped >= len(new_ids) and unstamped < 39000

        h.wait_for("the sweep to delete old ids", sweeping, 600, interval=0.2)
        service.kill()
        by_k, _ = u1.index_by_k(conn.index)
        at_kill = {
            "missing": sum(1 for k in new_ids if k not in by_k),
            "old_left": h.es.count(index=conn.index)["count"] - len(new_ids),
            "snapshot_complete": [
                s.get("complete")
                for s in (
                    (u1.raw_connector(conn).get("sync_cursor") or {})
                    .get("checkpoint", {})
                    .get("snapshot")
                    or {}
                ).get("streams", [])
            ],
        }
        service.start()
        job = conn.wait_job(job_id, ("error", "canceled", "completed"), 400)
        next_job = conn.full_sync(timeout=900)
        diff = h.check(conn)
        by_k, _ = u1.index_by_k(conn.index)
        leftovers = sorted(set(sum(by_k.values(), [])) - set(new_ids.values()))
        h.record(
            "up.sweepkill",
            was is False
            and at_kill["missing"] == 0
            and 0 < at_kill["old_left"]
            and diff.ok
            and not leftovers,
            setting_after_upgrade=was,
            at_kill=at_kill,
            killed_job=job["status"],
            diff=diff.summary(),
            leftovers=leftovers[:5],
            not_read_again=service.log_count("the interrupted sync read all of it"),
            indexed_by_next=next_job.get("indexed_document_count"),
            deleted_by_next=next_job.get("deleted_document_count"),
            total_old=total_old,
        )
    finally:
        service.stop()


def collide():
    """A string whose old id is the new id of a number: is it in the index at every poll?"""
    state = u1.load_state()["collide"]
    conn = u1.conn_of("collide")
    new_ids = u1.expected_new(conn.coll)
    service = u1.new_service("collide", [conn.id], bulk=u1.SLOW).start(
        truncate_log=True
    )
    try:
        conn.wait_connected()
        was = u1.turn_on(conn)
        job_id = conn.create_job("full")
        watched = ("s_int1", "s_int30000", "s_null", "s_double")
        gaps = dict.fromkeys(watched, 0)
        polls = 0
        while True:
            done = conn.job(job_id)["status"] in ("completed", "error", "canceled")
            h.es.indices.refresh(index=conn.index)
            hits = h.es.search(
                index=conn.index,
                query={"terms": {"k.keyword": list(watched)}},
                size=20,
                source=["k"],
            )["hits"]["hits"]
            found = {hit["_source"]["k"] for hit in hits}
            polls += 1
            for k in watched:
                gaps[k] += k not in found
            if done:
                break
            time.sleep(0.3)
        diff = h.check(conn)
        h.record(
            "up.collide",
            was is False and diff.ok,
            setting_after_upgrade=was,
            polls=polls,
            polls_without_the_document=gaps,
            old_ids={k: state["old_ids"].get(k) for k in watched},
            new_ids={k: new_ids[k] for k in watched},
            diff=diff.summary(),
        )
    finally:
        service.stop()


if __name__ == "__main__":
    for step in sys.argv[1:]:
        globals()[step]()
