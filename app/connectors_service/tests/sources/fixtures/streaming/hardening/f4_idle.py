#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A full sync whose worker hangs for longer than the idle job timeout, then comes back.

    python f4_idle.py <iterations> [--idle N] [--seed N]

Service A runs a full sync through a slow proxy and is frozen with SIGSTOP. The job cleanup of
service B fails the job after `service.idle_job_timeout`, B resumes the streaming job, a writer
changes the collection, B converges. Then A continues with the rows it read before it was frozen.
Set MDBH_BASE=1 and MDBH_BASE_DIR for the code of another checkout (before the fence the timeout is 300 seconds).
"""

import atexit
import json
import os
import random
import subprocess
import sys
import time

import harness as h

MONGO_PORT = h.port(12)
PROXY_PORT = h.port(5)
CONTROL = os.path.join(h.WORK, "run", f"esproxy-{PROXY_PORT}.json")
STOPPED = (
    "no longer runs the sync job",
    "took the sync job over",
    "is not running but in status",
    "Sync ended with status",
)


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def faults(**values):
    with open(CONTROL + ".tmp", "w") as f:
        json.dump(values, f)
    os.replace(CONTROL + ".tmp", CONTROL)


def log_since(service, offset):
    with open(service.log_path, errors="replace") as f:
        f.seek(offset)
        return f.read()


def claim(conn):
    job = conn.streaming_job() or {}
    return {k: job.get(k) for k in ("worker_id", "write_epoch", "status")}


def content_writes(conn):
    """Write operations the index applied, counted by Elasticsearch."""
    indexing = h.es.indices.stats(index=conn.index, metric="indexing")["_all"][
        "primaries"
    ]["indexing"]
    return indexing["index_total"] + indexing["delete_total"]


def main():
    iterations = int(sys.argv[1])
    idle = arg("--idle", 60)
    rng = random.Random(arg("--seed", 3))
    label = f"f4.idle_full_sync{'.base' if h.BASE else ''}"
    faults()
    proxy = subprocess.Popen(
        [sys.executable, os.path.join(h.HERE, "esproxy.py"), str(PROXY_PORT), h.ES_URL.split("//")[1], CONTROL],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )  # fmt: skip
    # A setup step that fails before the scenario starts would leave the proxy on its port.
    atexit.register(proxy.kill)
    topology = h.start_single(f"{h.PREFIX}-mongo-f4", MONGO_PORT)
    conn = h.Conn(f"{h.PREFIX}-f4", topology, "f4", "c0")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 6000)
    service = {
        "idle_job_timeout": idle,
        "job_cleanup_interval": 10,
        "max_concurrent_content_syncs": 2,
    }
    bulk = {"chunk_size": 50, "max_concurrency": 2}
    a = h.Service(
        "f4-a",
        [conn.id],
        idling=2,
        checkpoint_interval=1,
        service=service,
        bulk=bulk,
        es_url=f"http://localhost:{PROXY_PORT}",
    ).start(truncate_log=True)
    b = h.Service(
        "f4-b", [conn.id], idling=2, checkpoint_interval=1, service=service, bulk=bulk
    )
    open(b.log_path, "w").close()
    passed = 0
    try:
        conn.configure(streaming=True)
        conn.full_sync()
        h.wait_for(
            "streaming job",
            lambda: [j for j in conn.jobs("streaming") if j["status"] == "in_progress"],
            120,
        )
        for i in range(iterations):
            a_offset = os.path.getsize(a.log_path)
            # Every document changes, so the full sync holds versions that the writer makes old.
            conn.coll.update_many({}, {"$inc": {"v": 1}})
            h.wait_converged(conn, timeout=120, label=f"#{i} before the full sync")
            faults(bulk_delay=1.0)
            claim_of_a = claim(conn)
            full_id = conn.create_job("full")
            h.wait_for(
                "A to run the full sync",
                lambda a_offset=a_offset: (
                    "Executing full sync" in log_since(a, a_offset)
                ),
                120,
            )
            time.sleep(rng.uniform(6, 14))
            a.pause()
            faults()
            frozen_at = time.monotonic()
            b_offset = os.path.getsize(b.log_path)
            b.start()
            failed = conn.wait_job(
                full_id, ("error", "completed", "canceled"), idle + 400
            )
            h.log(
                f"#{i} the cleanup ended the full sync as {failed['status']} after {time.monotonic() - frozen_at:.0f} seconds: {(failed.get('error') or '')[:80]}"
            )
            h.wait_for(
                "B to stream",
                lambda b_offset=b_offset, claim_of_a=claim_of_a: (
                    "Executing streaming sync" in log_since(b, b_offset)
                    and claim(conn)["status"] == "in_progress"
                    and claim(conn)["worker_id"] != claim_of_a["worker_id"]
                ),
                240,
            )
            claim_of_b = claim(conn)
            writer = h.Writer(
                conn.coll, rate=400, seed=2000 + i, mix=(1, 6, 1, 3), keep=7000
            )
            writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1})]
            writer.start()
            time.sleep(rng.uniform(10, 15))
            applied = writer.stop()
            before = h.wait_converged(conn, timeout=240, label=f"#{i} before A returns")
            writes_before = content_writes(conn)
            a.resume()
            try:
                h.wait_for(
                    "A to stop the full sync",
                    lambda a_offset=a_offset: any(
                        text in log_since(a, a_offset) for text in STOPPED
                    ),
                    90,
                )
            except TimeoutError:
                pass
            time.sleep(8)
            after = h.check(conn)
            a_log = log_since(a, a_offset)
            job = (
                conn.job(full_id)
                if not h.STOCK
                else next(j for j in conn.jobs("full") if j["id"] == full_id)
            )
            detail = {
                "iteration": i, "idle_job_timeout": idle, "seconds_until_failed": round(time.monotonic() - frozen_at),
                "converged_before": bool(before and before.ok), "applied": sum(v for k, v in applied.items() if k != "errors"),
                "a_stopped_as_stale": a_log.count("no longer runs the sync job") + a_log.count("took the sync job over"),
                "rejected_by_version": a_log.count("because a later claim of the connector wrote it"),
                "full_job_status_after": job["status"], "connector_last_sync_status": conn.doc().get("last_sync_status"),
                "claim_of_a": claim_of_a, "claim_of_b": claim_of_b, "claim_after": claim(conn),
                "content_writes_after_a_returned": content_writes(conn) - writes_before,
                "after": after.summary(),
                "samples": {k: getattr(after, k)[:2] for k in ("missing", "resurrected", "stale") if getattr(after, k)},
            }  # fmt: skip
            # Nothing writes to MongoDB since B converged, so every write the index applied after that is one of A.
            ok = (
                detail["converged_before"]
                and after.ok
                and job["status"] == "error"
                and claim_of_b["write_epoch"] > claim_of_a["write_epoch"]
                and detail["claim_after"] == claim_of_b
                and detail["content_writes_after_a_returned"] == 0
            )
            passed += ok
            h.record(label, ok, **detail)
            b.stop()
            if not after.ok:
                conn.full_sync(expect=("completed", "error"))
            h.wait_for(
                "A to stream again",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                300,
            )
        h.log(f"SUMMARY {label}: {passed} of {iterations} passed")
    finally:
        a.resume() if a.alive() else None
        a.stop()
        b.stop()
        proxy.kill()
        faults()
        topology.remove()


if __name__ == "__main__":
    main()
