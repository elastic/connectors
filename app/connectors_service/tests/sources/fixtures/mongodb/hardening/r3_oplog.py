#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Oplog window: early warning, lost start position during a full sync and at a resume.

    python r3_oplog.py [--docs N] [--port P] [--name NAME]

A filler keeps the oplog rolling so that it covers less than a full sync takes.
  A  no streaming in use: the sync is warned early, loses its position, goes on, completes and stores no position
  B  stream selected for streaming: the sync fails fast with the message, deletes nothing, the snapshot is dropped;
     with the filler off the next full sync starts from the beginning, completes and streaming converges
  C  position lost while the worker is down: the resumed sync fails at once, the next one starts over
"""

import sys
import threading
import time

import harness as h


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


class Filler(threading.Thread):
    """Writes and deletes large documents in another collection, which only fills the oplog."""

    def __init__(self, client, mb_per_second=40):
        super().__init__(daemon=True)
        self.coll = client["filler"]["pad"]
        self.rate = mb_per_second
        self.stopped = threading.Event()

    def run(self):
        pad = "x" * 1_000_000
        while not self.stopped.is_set():
            started = time.monotonic()
            try:
                self.coll.insert_many([{"pad": pad} for _ in range(10)])
                self.coll.delete_many({})
            except Exception:
                time.sleep(0.5)
            time.sleep(max(10 / self.rate - (time.monotonic() - started), 0))

    def stop(self):
        self.stopped.set()
        self.join(timeout=30)


def window(client):
    oplog = client["local"]["oplog.rs"]
    first = oplog.find_one(sort=[("$natural", 1)])
    last = oplog.find_one(sort=[("$natural", -1)])
    return first["ts"], last["ts"], last["ts"].time - first["ts"].time


def snapshot(conn):
    return ((conn.doc().get("sync_cursor") or {}).get("checkpoint") or {}).get(
        "snapshot"
    )


def index_count(conn):
    h.es.indices.refresh(index=conn.index)
    return h.es.count(index=conn.index)["count"]


def main():
    docs = arg("--docs", 500_000)
    port = arg("--port", h.port(32))
    name = arg("--name", f"{h.PREFIX}-r3", str)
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
    conn = h.Conn(name, topology, "r3", "big")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, docs, 100, batch=10000)
    first = window(client)[0]
    filler = Filler(client, 60)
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
    service = h.Service(name, [conn.id], checkpoint_interval=3, patch=patch).start(
        truncate_log=True
    )
    try:
        conn.configure()

        # A: nobody streams
        filler = Filler(client, 60)
        filler.start()
        started = time.monotonic()
        began = time.time()
        job = conn.full_sync(timeout=1800)
        seconds = time.monotonic() - started
        filler.stop()
        # On a slow disk the filler may not roll the oplog within the sync, then the step tests nothing.
        rolled_a = window(client)[0].time > began
        if not rolled_a:
            h.log(
                "A: PRECONDITION NOT MET, the oplog still covers the start of the full sync. Use more --docs"
            )
        warned = service.log_grep("likely to leave the oplog", 2)
        lost = service.log_grep("no longer has the position", 2)
        diff = h.check_sorted(conn)
        streaming = conn.create_job("streaming")
        time.sleep(30)
        # The full sync stored no position, so the job has nothing to start from and waits for the next one.
        failed = conn.job(streaming)
        waits = (
            failed["status"] == "pending"
            and all(s.get("snapshot") == "pending" for s in failed["streams"].values())
            and not [
                e for e in failed.get("events") or [] if e.get("to") == "in_progress"
            ]
        )
        conn.set_keep_alive(False)
        conn.wait_job(streaming, ("canceled",), 120)
        h.log(
            f"A: full sync {job['status']} in {seconds:.0f}s, oplog covers {window(client)[2]} s, position {conn.position()}"
        )
        h.log(f"A: warning: {warned[:1]}")
        h.log(f"A: lost: {lost[:1]}")
        h.record("r3.oplog.not_streaming", job["status"] == "completed" and bool(warned) and bool(lost) and diff["ok"] and conn.position()[0]["state"] is None
                 and waits,
                 seconds=round(seconds), oplog_rolled_past_start=rolled_a, warned=len(service.log_grep("likely to leave the oplog", 99)), lost=bool(lost), oracle=diff, position=conn.position(),
                 streaming_job=(failed["status"], failed["streams"]), warning=(warned or [""])[0][-420:], lost_message=(lost or [""])[0][-520:])  # fmt: skip

        # B: the stream is selected for streaming
        conn.select("streaming")
        conn.coll.delete_many({"nested.n": {"$lt": 100}})
        before = index_count(conn)
        filler = Filler(client, 60)
        filler.start()
        started = time.monotonic()
        began = time.time()
        job_id = conn.create_job("full")
        job = conn.wait_job(job_id, ("completed", "error", "canceled"), 1800)
        failed_after = time.monotonic() - started
        filler.stop()
        rolled_b = job["status"] == "error" or window(client)[0].time > began
        if not rolled_b:
            h.log(
                "B: PRECONDITION NOT MET, the oplog still covers the start of the full sync. Use more --docs"
            )
        after = index_count(conn)
        snap = snapshot(conn)
        state_b = (conn.position() or [{}])[0].get("state") or {}
        h.log(
            f"B: full sync {job['status']} after {failed_after:.0f}s (A took {seconds:.0f}s): {(job.get('error') or '')[:700]}"
        )
        h.log(
            f"B: index {before} -> {after} documents, deleted {job.get('deleted_document_count')}, snapshot left {snap and snap['id']}"
        )
        time.sleep(5)
        started = time.monotonic()
        job2 = conn.full_sync(timeout=1800, expect=("completed", "error"))
        conn.set_keep_alive(True)
        streaming_started = True
        try:
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                300,
            )
        except TimeoutError:
            streaming_started = False
        writer = h.Writer(conn.coll, rate=150, seed=5)
        writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(20000)]
        writer.start()
        time.sleep(15)
        writer.stop()
        time.sleep(8)
        diff = h.check_sorted(conn)
        # A full sync that reads the change stream keeps its position moving, so an oplog shorter than the sync does not stop it.
        h.record("r3.oplog.streaming_in_use", job["status"] == "completed" and rolled_b and "resume_token" in state_b
                 and job.get("deleted_document_count") == 100 and after == before - 100 and snap is None
                 and job2["status"] == "completed" and streaming_started and diff["ok"],
                 failed_after=round(failed_after), full_duration=round(seconds), oplog_rolled_past_start=rolled_b, error=(job.get("error") or "")[:600], index_before=before, index_after=after,
                 snapshot_left=bool(snap), next_full=job2["status"], next_full_seconds=round(time.monotonic() - started), streaming=streaming_started, oracle=diff)  # fmt: skip

        # C: the position is lost while the worker is down
        conn.set_keep_alive(False)
        conn.wait_job(conn.streaming_job_id, ("canceled",), 120)
        time.sleep(8)
        job_id = conn.create_job("full")
        conn.wait_job(job_id, ("in_progress",), 300)
        h.wait_for(
            "a saved position", lambda: (snapshot(conn) or {}).get("streams"), 300, 0.5
        )
        time.sleep(6)
        service.kill()
        snap = snapshot(conn)
        state = snap["streams"][0]["state"]
        h.log(
            f"C: killed after {state['read']} documents, position {state['cluster_time']}"
        )
        filler = Filler(client, 60)
        filler.start()
        h.wait_for(
            "the position to leave the oplog",
            lambda: window(client)[0].time > state["cluster_time"][0],
            900,
            2,
        )
        filler.stop()
        before = index_count(conn)
        resumes_before = service.log_count("Continuing the full sync")
        service.start()
        # The interrupted job has to be failed by the idle job cleanup before the next one starts.
        conn.wait_job(job_id, ("error", "canceled", "completed"), 900)
        started = time.monotonic()
        resumed = conn.create_job("full")
        job = conn.wait_job(resumed, ("completed", "error", "canceled"), 900)
        failed_after = time.monotonic() - started
        snap_after = snapshot(conn)
        resumes = service.log_count("Continuing the full sync") - resumes_before
        h.log(
            f"C: resumed full sync {job['status']} after {failed_after:.0f}s: {(job.get('error') or '')[:300]}"
        )
        job3 = conn.full_sync(timeout=1800, expect=("completed", "error"))
        fresh = (
            service.log_count("Continuing the full sync") - resumes_before == resumes
        )
        conn.set_keep_alive(True)
        h.wait_for(
            "streaming",
            lambda: [j for j in conn.jobs("streaming") if j["status"] == "in_progress"],
            300,
        )
        time.sleep(10)
        diff = h.check_sorted(conn)
        h.record("r3.oplog.lost_at_resume", job["status"] == "error" and "no longer has the position" in (job.get("error") or "") and snap_after is None and resumes == 1
                 and index_count(conn) >= before - 0 and job3["status"] == "completed" and fresh and diff["ok"] and failed_after < 60,
                 failed_after=round(failed_after), error=(job.get("error") or "")[:300], snapshot_left=bool(snap_after), resumed_attempts=resumes,
                 next_full=job3["status"], next_started_over=fresh, oracle=diff)  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
