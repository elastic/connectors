#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A full sync that reads the change stream itself does not need an oplog that covers it.

    python r7_tail.py [steps ...] [--docs N] [--port P] [--name NAME] [--rate N]

A filler keeps the oplog rolling, so that it covers much less than a full sync takes.
  legacy  stream not selected: the sync loses its start position and stores none (the constraint as it was)
  tail    stream selected: full sync under writes with a clean stop and restart, oplog of about 30 s. It completes with a
          resume token, streaming continues from it and the index converges
  kills   the same with SIGKILLs and an oplog that covers the recovery of a killed job (--window seconds, default 200)
  lost    killed and down for longer than the oplog covers: the resumed sync fails at once, deletes nothing, the next
          one starts from the beginning and converges
"""

import random
import sys
import time

import harness as h
import streamjob
from pymongo import WriteConcern
from r3_oplog import Filler, index_count, snapshot, window


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def token_time(state):
    token = (state or {}).get("resume_token")
    return int(token["_data"][2:10], 16) if token else None


def streaming_converges(conn, writer, seconds=20, watch=None):
    """Streaming is turned on after the full sync: the stream is selected, so the full sync prepared it."""
    watch = watch or streamjob.Watch([conn])
    conn.set_keep_alive(True)
    try:
        streamjob.running(conn, 300)
    except TimeoutError:
        h.log(f"the streaming job does not run: {streamjob.claim(conn)}")
    time.sleep(seconds)
    applied = writer.stop() if writer else {}
    deadline = time.monotonic() + 600
    while True:
        diff = h.check_sorted(conn)
        if diff["ok"] or time.monotonic() > deadline:
            break
        time.sleep(10)
    errors = watch.since().get(conn.id, [])
    job = conn.streaming_job() or {}
    if job.get("status") != "in_progress":
        errors.append(
            ("not running", job.get("status"), (job.get("error") or "")[:200])
        )
    ended = streamjob.turn_off(conn)
    if ended != "canceled":
        errors.append(("not canceled", ended))
    return diff, applied, errors


def start_writer(conn, docs, rate, seed):
    # With the default write concern the journal of the test machine limits the writer to tens of writes per second while the filler runs.
    writer = h.Writer(
        conn.coll.with_options(write_concern=WriteConcern(w=1)),
        rate=rate,
        seed=seed,
        payload=100,
        keep=docs,
    )
    writer.ids = [
        d["_id"]
        for d in conn.coll.find(
            {"nested.n": {"$mod": [max(docs // 50_000, 1), 0]}}, {"_id": 1}
        )
    ]
    writer.start()
    return writer


def main():
    steps = [a for a in sys.argv[1:] if a in ("legacy", "tail", "kills", "lost")] or [
        "legacy",
        "tail",
        "kills",
        "lost",
    ]
    docs = arg("--docs", 1_000_000)
    rate = arg("--rate", 600)
    port = arg("--port", h.port(33))
    name = arg("--name", f"{h.PREFIX}-r7", str)
    rng = random.Random(arg("--seed", 3))
    topology = h.start_single(
        f"{name}-mongo",
        port,
        oplog_mb=990,
        args=(
            "--setParameter",
            "minSnapshotHistoryWindowInSeconds=1",
            "--wiredTigerCacheSizeGB",
            "1.5",
        ),
    )
    client = topology.client
    conn = h.Conn(name, topology, "r7", "big")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, docs, 100, batch=10000)
    first = window(client)[0]
    filler = Filler(client, arg("--filler", 60))
    filler.start()
    h.wait_for(
        "the oplog to remove its first entries",
        lambda: window(client)[0] != first,
        600,
        2,
    )
    filler.stop()
    h.log(f"oplog rolled, it covers {window(client)[2]} s")
    patch = "import connectors.sources.mongo.datasource as d; d.OPLOG_CHECK_SECONDS=5; d.OPLOG_RATE_SECONDS=5; d.OPLOG_WARNING_SECONDS=20"
    service = h.Service(name, [conn.id], checkpoint_interval=5, patch=patch).start(
        truncate_log=True
    )
    try:
        conn.configure()

        if "legacy" in steps:
            filler = Filler(client, arg("--filler", 60))
            filler.start()
            started = time.monotonic()
            job = conn.full_sync(timeout=3600)
            seconds = time.monotonic() - started
            covers = window(client)[2]
            filler.stop()
            lost = service.log_grep("no longer has the position", 1)
            h.record("r7.legacy", job["status"] == "completed" and bool(lost) and conn.position()[0]["state"] is None,
                     seconds=round(seconds), oplog_seconds=covers, position=conn.position(), lost=(lost or [""])[0][-300:])  # fmt: skip

        conn.select("streaming")

        if "tail" in steps:
            conn.coll.delete_many({"nested.n": {"$lt": 200}})
            filler = Filler(client, arg("--filler", 60))
            filler.start()
            writer = start_writer(conn, docs, rate, 21)
            started = time.monotonic()
            job_id = conn.create_job("full")
            covers = []
            stops = 0
            for _ in range(arg("--stops", 2)):
                conn.wait_job(job_id, ("in_progress", "completed", "error"), 600)
                time.sleep(rng.uniform(20, 45))
                if conn.job(job_id)["status"] != "in_progress":
                    break
                covers.append(window(client)[2])
                service.stop()
                state = (snapshot(conn) or {"streams": [{}]})["streams"][0].get("state")
                h.log(
                    f"tail: stopped after {state and state.get('read')} documents, token {token_time(state)}, oplog covers {covers[-1]} s"
                )
                stops += 1
                time.sleep(rng.uniform(1, 5))
                service.start()
            job = conn.wait_job(job_id, ("completed", "error", "canceled"), 3600)
            seconds = time.monotonic() - started
            # Turned on at once: the token the full sync ended with leaves this oplog within seconds.
            watch = streamjob.Watch([conn])
            conn.set_keep_alive(True)
            covers.append(window(client)[2])
            filler.stop()
            position = (conn.position() or [{}])[0].get("state")
            h.log(
                f"tail: full sync {job['status']} in {seconds:.0f}s, oplog covered {covers} s, error {(job.get('error') or '')[:300]}"
            )
            diff, applied, errors = streaming_converges(conn, writer, watch=watch)
            h.record("r7.tail", job["status"] == "completed" and bool(position and position.get("resume_token")) and diff["ok"] and not errors and seconds > 3 * max(covers),
                     seconds=round(seconds), oplog_seconds=covers, stops=stops, resumes=service.log_count("Continuing the full sync"), oracle=diff, applied=applied,
                     streaming_errors=errors, deleted=job.get("deleted_document_count"), indexed=job.get("indexed_document_count"), error=(job.get("error") or "")[:300],
                     behind=service.log_count("did not reach the end"))  # fmt: skip

        if "kills" in steps:
            # The oplog has to cover the time a killed job needs to be failed and started again.
            target = arg("--window", 200)
            mb = max(990 / target, 3)
            conn.coll.delete_many({"nested.n": {"$gte": 200, "$lt": 400}})
            filler = Filler(client, mb)
            filler.start()
            h.wait_for(
                "the oplog to cover the recovery of a killed job",
                lambda: window(client)[2] >= target * 0.7,
                900,
                5,
            )
            writer = start_writer(conn, docs, rate, 22)
            started = time.monotonic()
            job_id = conn.create_job("full")
            kills, covers, snaps = 0, [], set()
            for _ in range(arg("--kills", 4)):
                conn.wait_job(job_id, ("in_progress", "completed", "error"), 900)
                time.sleep(rng.uniform(15, 50))
                if conn.job(job_id)["status"] != "in_progress":
                    break
                service.kill()
                kills += 1
                covers.append(window(client)[2])
                snap = snapshot(conn)
                state = (
                    snap["streams"][0]["state"] if snap and snap["streams"] else None
                )
                if snap:
                    snaps.add(snap["id"])
                h.log(
                    f"kills: #{kills} after {state and state.get('read')} documents, token {token_time(state)}, oplog covers {covers[-1]} s"
                )
                time.sleep(rng.uniform(0, 5))
                service.start()
                old = conn.wait_job(job_id, ("error", "canceled", "completed"), 900)
                if old["status"] != "completed":
                    job_id = conn.create_job("full")
            job = conn.wait_job(job_id, ("completed", "error", "canceled"), 3600)
            seconds = time.monotonic() - started
            watch = streamjob.Watch([conn])
            conn.set_keep_alive(True)
            filler.stop()
            position = (conn.position() or [{}])[0].get("state")
            h.log(
                f"kills: full sync {job['status']} in {seconds:.0f}s after {kills} kills, error {(job.get('error') or '')[:300]}"
            )
            diff, applied, errors = streaming_converges(conn, writer, watch=watch)
            h.record("r7.kills", job["status"] == "completed" and bool(position and position.get("resume_token")) and diff["ok"] and not errors and len(snaps) <= 1 and kills > 0,
                     seconds=round(seconds), oplog_seconds=covers, kills=kills, snapshots=len(snaps), resumes=service.log_count("Continuing the full sync"), oracle=diff,
                     applied=applied, streaming_errors=errors, error=(job.get("error") or "")[:300])  # fmt: skip

        if "lost" in steps:
            conn.coll.delete_many({"nested.n": {"$gte": 400, "$lt": 500}})
            job_id = conn.create_job("full")
            conn.wait_job(job_id, ("in_progress",), 300)
            h.wait_for(
                "a saved position",
                lambda: (snapshot(conn) or {}).get("streams"),
                300,
                0.5,
            )
            time.sleep(8)
            service.kill()
            state = snapshot(conn)["streams"][0]["state"]
            at = token_time(state)
            h.log(f"lost: killed after {state['read']} documents, token time {at}")
            filler = Filler(client, arg("--filler", 60))
            filler.start()
            h.wait_for(
                "the token to leave the oplog",
                lambda: window(client)[0].time > at,
                900,
                2,
            )
            filler.stop()
            before = index_count(conn)
            resumes_before = service.log_count("Continuing the full sync")
            service.start()
            conn.wait_job(job_id, ("error", "canceled", "completed"), 900)
            started = time.monotonic()
            resumed = conn.create_job("full")
            job = conn.wait_job(resumed, ("completed", "error", "canceled"), 900)
            failed_after = time.monotonic() - started
            # The job is marked as failed before its cursor is saved.
            try:
                h.wait_for(
                    "the snapshot to be dropped",
                    lambda: snapshot(conn) is None,
                    20,
                    0.5,
                )
            except TimeoutError:
                pass
            snap_after = snapshot(conn)
            after = index_count(conn)
            resumes = service.log_count("Continuing the full sync") - resumes_before
            h.log(
                f"lost: resumed full sync {job['status']} after {failed_after:.0f}s: {(job.get('error') or '')[:400]}"
            )
            job3 = conn.full_sync(timeout=3600, expect=("completed", "error"))
            fresh = (
                service.log_count("Continuing the full sync") - resumes_before
                == resumes
            )
            diff, _, errors = streaming_converges(conn, None, seconds=10)
            h.record("r7.lost", job["status"] == "error" and "no longer has the position" in (job.get("error") or "") and snap_after is None and resumes == 1
                     and after >= before and not job.get("deleted_document_count") and job3["status"] == "completed" and fresh and diff["ok"] and not errors and failed_after < 60,
                     failed_after=round(failed_after), error=(job.get("error") or "")[:400], index_before=before, index_after=after, snapshot_left=bool(snap_after),
                     next_full=job3["status"], next_started_over=fresh, oracle=diff, streaming_errors=errors)  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
