#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Resumable full sync: kill the service at random points of a full sync under writes, resume every time, compare.

    python r1_resume.py [--docs N] [--kills K] [--payload BYTES] [--rate OPS] [--seed S] [--port P] [--name NAME]
                        [--zoo] [--nostream] [--checkpoint SECONDS] [--action kill|term|mongo|mix]

Per kill it records how many documents were written beyond the saved position (the work that is read again).
With streaming the run ends when the stream replayed the changes made during the full sync and the oracle is equal.
"""

import datetime as dt
import random
import sys
import time
import uuid

import harness as h
from bson import Binary, Decimal128, Int64, MaxKey, MinKey, ObjectId, Timestamp
from bson.datetime_ms import DatetimeMS


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def zoo_docs(n=3000):
    """Ids of every BSON type an `_id` can have, spread over the whole order, with groups that had the same text."""
    ids = [
        MinKey(), None, float("nan"), float("-inf"), float("inf"), -5, 0, 1, Int64(2**40), 1.5, Decimal128("2.25"), 1000000,
        "", "1", "0", "1.5", "True", "None", "a", "B", "é", "int:1", "string:", "date:0", "5f1f1f1f1f1f1f1f1f1f1f1f", "2020-01-01T00:00:00",
        "{'a': 1}", {"a": 1}, {"a": 1, "b": 2}, {"b": 2, "a": 1}, {"a": "1"}, {}, {"a": {"b": None}},
        Binary(b"abc"), Binary(b"abcd", 128), Binary.from_uuid(uuid.UUID("12345678-1234-5678-1234-567812345678")), "12345678-1234-5678-1234-567812345678",
        ObjectId("5f1f1f1f1f1f1f1f1f1f1f1f"), False, True, dt.datetime(2020, 1, 1), dt.datetime(1960, 1, 1), DatetimeMS(-(2**50)), DatetimeMS(2**50),
        Timestamp(1, 2), MaxKey(),
    ]  # fmt: skip
    ids += list(range(2, n // 3))
    ids += [f"s{i:06d}" for i in range(n // 3)]
    ids += [{"tenant": i % 7, "key": f"k{i}"} for i in range(n // 3)]
    return [{"_id": value, "name": f"zoo {i}", "v": 0} for i, value in enumerate(ids)]


def snapshot(conn):
    cursor = conn.doc().get("sync_cursor") or {}
    return (cursor.get("checkpoint") or {}).get("snapshot")


def snapshot_state(conn):
    snap = snapshot(conn)
    if not snap or not snap["streams"]:
        return None, None
    return snap["id"], snap["streams"][0]["state"]


def written(conn, snapshot_id):
    if snapshot_id is None or not h.es.indices.exists(index=conn.index):
        return 0
    h.es.indices.refresh(index=conn.index)
    return h.es.count(
        index=conn.index, query={"term": {"_sync_snapshot": snapshot_id}}
    )["count"]


def main():
    rng = random.Random(arg("--seed", 11))
    docs = arg("--docs", 200_000)
    kills = arg("--kills", 5)
    payload = arg("--payload", 200)
    rate = arg("--rate", 150)
    port = arg("--port", h.port(16))
    name = arg("--name", f"{h.PREFIX}-r1", str)
    action = arg("--action", "kill", str)
    stream = "--nostream" not in sys.argv
    topology = h.start_single(
        f"{name}-mongo", port, args=("--wiredTigerCacheSizeGB", "1.5")
    )
    conn = h.Conn(name, topology, "r1", "big")
    conn.reset()
    conn.coll.drop()
    started = time.monotonic()
    h.seed(conn.coll, docs, payload, batch=10000)
    if "--zoo" in sys.argv:
        # The oracle and the seed read dates outside the years 1 to 9999.
        from pymongo import MongoClient

        topology.client = MongoClient(topology.url, datetime_conversion="DATETIME_AUTO")
        conn.coll.insert_many(zoo_docs())
    h.log(
        f"seeded {conn.coll.estimated_document_count()} documents in {time.monotonic() - started:.0f}s"
    )
    service = h.Service(
        name, [conn.id], checkpoint_interval=arg("--checkpoint", 5)
    ).start(truncate_log=True)
    reread = []
    positions = set()
    try:
        conn.configure(datetime_conversion="DATETIME_AUTO")
        tail = "--tail" in sys.argv
        if tail:
            # The full sync reads the change stream itself when the stream is selected for streaming.
            conn.select("streaming")
        tokens = states = 0
        start_failures = 0
        snaps = set()
        writer = h.Writer(
            conn.coll, rate=rate, seed=arg("--seed", 11), payload=payload, keep=docs
        )
        # Ids from the whole range, so that writes land before and after the position of the read.
        writer.ids = [
            d["_id"]
            for d in conn.coll.find(
                {
                    "_id": {"$type": "objectId"},
                    "nested.n": {"$mod": [max(docs // 50_000, 1), 0]},
                },
                {"_id": 1},
            )
        ]
        if rate:
            writer.start()
        sync_started = time.monotonic()
        job_id = conn.create_job("full")
        estimate = docs / 6000
        for k in range(kills):
            conn.wait_job(job_id, ("in_progress", "completed", "error"), 600)
            time.sleep(rng.uniform(2, arg("--gap", max(estimate * 0.6, 4), float)))
            if conn.job(job_id)["status"] != "in_progress":
                h.log(f"kill #{k}: the job already ended {conn.job(job_id)['status']}")
                break
            kind = (
                rng.choice(["kill", "kill", "term", "mongo"])
                if action == "mix"
                else action
            )
            if kind == "mongo":
                h.sh("docker", "restart", "-t", "0", topology.containers[0])
                time.sleep(3)
                snap_id, state = snapshot_state(conn)
                status = conn.job(job_id)["status"]
                h.log(
                    f"#{k} mongod restarted under the sync, job {status}, saved read {state and state.get('read')}"
                )
                if status == "error":
                    # A sync that starts while the server restarts fails at its first command, which is not retried.
                    h.log(
                        f"#{k} the job failed: {(conn.job(job_id).get('error') or '')[:160]}"
                    )
                    start_failures += 1
                    job_id = conn.create_job("full")
                continue
            if kind == "kill":
                service.kill()
            else:
                service.stop()
            snap_id, state = snapshot_state(conn)
            saved = state["read"] if state else 0
            done = written(conn, snap_id)
            if state:
                snaps.add(snap_id)
                states += 1
                positions.add(tuple(state["cluster_time"] or ()))
                tokens += bool(state.get("resume_token"))
            reread.append(max(done - saved, 0) if state else done)
            h.log(
                f"#{k} {kind}: saved position after {saved} documents, {done} written, snapshot {snap_id}, cluster_time {state and state['cluster_time']}"
            )
            time.sleep(rng.uniform(0, 5))
            service.start()
            if kind == "term":
                # A clean stop suspends the job, the service continues it.
                old = conn.wait_job(
                    job_id, ("in_progress", "error", "canceled", "completed"), 900
                )
            else:
                old = conn.wait_job(job_id, ("error", "canceled", "completed"), 900)
            h.log(
                f"#{k} the interrupted job is {old['status']}: {(old.get('error') or '')[:100]}"
            )
            if old["status"] in ("error", "canceled"):
                job_id = conn.create_job("full")
        job = conn.wait_job(job_id, ("completed", "error", "canceled"), 7200)
        seconds = time.monotonic() - sync_started
        h.log(
            f"final full sync {job['status']} after {seconds:.0f}s: indexed {job.get('indexed_document_count')} deleted {job.get('deleted_document_count')} error {job.get('error')}"
        )
        final_position = (conn.position() or [{}])[0].get("state")
        h.log(
            f"stored position {final_position}, positions during the snapshot {sorted(positions)}, resumes logged {service.log_count('Continuing the full sync')}"
        )
        if tail:
            # The position is the token of the change stream the sync read, every saved state has one.
            kept = (
                job["status"] == "completed"
                and bool(final_position and final_position.get("resume_token"))
                and tokens == states
            )
        else:
            kept = job["status"] == "completed" and all(
                final_position and tuple(final_position["cluster_time"]) == p
                for p in positions
                if p
            )
        if stream:
            conn.set_keep_alive(True)
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                300,
            )
        time.sleep(5)
        applied = writer.stop() if rate else {}
        if docs <= 400_000:
            diff = h.wait_converged(conn, 600, label="end")
            ok, summary = diff is not None and diff.ok, diff and diff.summary()
        else:
            deadline = time.monotonic() + 1800
            while True:
                summary = h.check_sorted(conn)
                ok = summary["ok"]
                if ok or time.monotonic() > deadline or not stream:
                    break
                time.sleep(20)
        errors = [
            (j["status"], (j.get("error") or "")[:160])
            for j in conn.jobs("streaming")
            if j["status"] == "error"
        ]
        h.record(
            f"r1.resume.{action}{'.zoo' if '--zoo' in sys.argv else ''}{'.tail' if tail else ''}", ok and kept and not errors and len(snaps) <= 1, docs=docs, kills=len(reread), reread=reread, reread_total=sum(reread),
            position_kept=kept, seconds=round(seconds), oracle=summary, applied=applied, streaming_errors=errors, image=h.IMAGE,
            resumes=service.log_count("Continuing the full sync"), snapshots=len(snaps), failed_at_start=start_failures, new_clients=service.log_count("Sessions are not supported"),
        )  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
