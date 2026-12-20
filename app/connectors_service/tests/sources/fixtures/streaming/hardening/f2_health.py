#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Rejected documents, lag and health of a streaming sync.

    python f2_health.py <poison|breaker|blocked|lag> [...]

poison   A burst of documents Elasticsearch rejects while streaming, then the same in a full sync.
breaker  Only rejected documents, with low thresholds: the job fails with the error monitor message.
blocked  The index refuses writes: the job fails without moving its position and recovers afterwards.
lag      Lag while idle, while Elasticsearch is slow, and while MongoDB is frozen.

Set MDBH_BASE=1 and MDBH_BASE_DIR to run the code of another checkout.
"""

import atexit
import json
import os
import subprocess
import sys
import time

import harness as h

MONGO_PORT = h.port(11)
PROXY_PORT = h.port(4)
CONTROL = os.path.join(h.WORK, "run", f"esproxy-{PROXY_PORT}.json")
JOBS = ".elastic-connectors-sync-jobs"
CONNECTORS = ".elastic-connectors"


def faults(**values):
    with open(CONTROL + ".tmp", "w") as f:
        json.dump(values, f)
    os.replace(CONTROL + ".tmp", CONTROL)


def job_doc(job_id):
    return h.es.get(index=JOBS, id=job_id)["_source"]


def connector_doc(conn):
    return h.es.get(index=CONNECTORS, id=conn.id)["_source"]


def streaming_jobs(conn, status=None):
    return [
        j for j in conn.jobs("streaming") if status is None or j["status"] == status
    ]


def running_job(conn, timeout=180):
    return h.wait_for(
        "a running streaming job", lambda: streaming_jobs(conn, "in_progress"), timeout
    )[0]["id"]


def health(doc):
    return doc.get("sync_health") or {}


def setup(name, service=None, bulk=None, proxied=False):
    topology = h.start_single(f"{h.PREFIX}-mongo-{name}", MONGO_PORT)
    conn = h.Conn(f"{h.PREFIX}-{name}", topology, name, "c0")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 1000)
    svc = h.Service(
        f"{name}-a", [conn.id], idling=2, checkpoint_interval=1, service=service, bulk=bulk,
        es_url=f"http://localhost:{PROXY_PORT}" if proxied else None,
    ).start(truncate_log=True)  # fmt: skip
    conn.configure(streaming=True)
    conn.full_sync()
    return topology, conn, svc


def poison(conn, count, start=0):
    """`v` is a number in every other document, so Elasticsearch mapped it as one."""
    docs = [
        {"_id": f"poison-{start + i}", "name": "poison", "v": f"not a number {i}"}
        for i in range(count)
    ]
    conn.coll.insert_many(docs)
    return {d["_id"] for d in docs}


def good(conn, count, start):
    docs = [{"_id": f"good-{start + i}", "name": "good", "v": i} for i in range(count)]
    conn.coll.insert_many(docs)


def scenario_poison():
    label = f"f2.poison{'.base' if h.BASE else ''}"
    topology, conn, svc = setup("f2p")
    try:
        job_id = running_job(conn)
        good(conn, 20, 0)
        bad = poison(conn, 60)
        good(conn, 20, 100)
        conn.coll.update_many({"name": {"$regex": "^seed 1"}}, {"$inc": {"v": 1}})
        time.sleep(1)
        diff = h.wait_converged(
            conn,
            timeout=90,
            query={"name": {"$ne": "poison"}},
            label="without the rejected documents",
        )
        time.sleep(12)
        index_ids = set(h.index_state(conn.index))
        jobs = streaming_jobs(conn)
        doc = job_doc(job_id) if not h.BASE else {}
        record = doc.get("rejected_documents") or []
        detail = {
            "applied_everything_else": bool(diff and diff.ok),
            "rejected_in_index": len(bad & index_ids),
            "streaming_jobs": {j["id"]: j["status"] for j in jobs},
            "job_errors": [
                (j.get("error") or "")[:160] for j in jobs if j["status"] == "error"
            ],
            "rejected_document_count": doc.get("rejected_document_count"),
            "recorded": len(record),
            "recorded_ids_are_the_rejected": {r["id"] for r in record} == bad,
            "sample": record[:1],
            "job_health": health(doc),
            "connector_health": {
                k: health(connector_doc(conn)).get(k)
                for k in (
                    "status",
                    "issues",
                    "rejected_document_count",
                    "recently_rejected_document_count",
                    "lag_seconds",
                )
            },
            "position_saved": bool(conn.position()),
            "warnings": svc.log_count("Skipping document"),
        }
        ok = (
            detail["applied_everything_else"] and not detail["job_errors"] and len(jobs) == 1
            and detail["rejected_document_count"] == 60 and detail["recorded_ids_are_the_rejected"]
            and detail["job_health"].get("issues") == ["rejected_documents"]
        )  # fmt: skip
        h.record(f"{label}.streaming", ok, **detail)

        # The same documents are in the way of every full sync.
        full_id = conn.create_job("full")
        full = conn.wait_job(full_id, ("completed", "error", "canceled"), 300)
        full_doc = job_doc(full_id)
        diff = h.wait_converged(
            conn,
            timeout=120,
            query={"name": {"$ne": "poison"}},
            label="after the full sync",
        )
        streaming_again = bool(
            h.wait_for(
                "streaming again", lambda: streaming_jobs(conn, "in_progress"), 120
            )
        )
        detail = {
            "full_sync": full["status"],
            "error": (full.get("error") or "")[:200],
            "rejected_document_count": full_doc.get("rejected_document_count"),
            "recorded": len(full_doc.get("rejected_documents") or []),
            "health": {
                k: health(full_doc).get(k) for k in ("status", "issues", "job_status")
            },
            "converged_without_rejected": bool(diff and diff.ok),
            "streaming_again": streaming_again,
        }
        h.record(
            f"{label}.full",
            full["status"] == "completed"
            and detail["rejected_document_count"] == 60
            and detail["converged_without_rejected"],
            **detail,
        )
    finally:
        svc.stop()
        topology.remove()


def scenario_breaker():
    label = "f2.breaker"
    bulk = {
        "error_monitor": {
            "max_total_errors": 50,
            "max_error_rate": 0.5,
            "error_window_seconds": 60,
        }
    }
    topology, conn, svc = setup("f2b", bulk=bulk)
    try:
        job_id = running_job(conn)
        # The stream can apply the 500 seeded documents again when it starts, and they count in the error rate of the window.
        time.sleep(bulk["error_monitor"]["error_window_seconds"] + 5)
        failures = failure_count(conn)
        poison(conn, 300)
        job = conn_wait_failed(conn, failures)
        detail = {
            "status": job["status"],
            "error": last_error(job)[:260],
            "restart": job.get("restart"),
            "rejected_document_count": job.get("rejected_document_count"),
            "job_id": job_id,
        }
        h.record(
            label,
            "Elasticsearch rejected" in last_error(job)
            and job["restart"].get("next_attempt_at") is not None,
            **detail,
        )
    finally:
        svc.stop()
        topology.remove()


def failure_count(conn):
    return ((conn.streaming_job() or {}).get("restart") or {}).get("count") or 0


def last_error(job):
    return (job.get("restart") or {}).get("last_error") or ""


def conn_wait_failed(conn, failures, timeout=120):
    """The streaming job once it failed again. The scheduler restarts it, so its status may already have moved on from `error`."""
    return h.wait_for(
        "the streaming job to fail",
        lambda: (
            lambda job: (
                job
                if ((job.get("restart") or {}).get("count") or 0) > failures
                else None
            )
        )(conn.streaming_job()),
        timeout,
    )


def scenario_blocked():
    label = "f2.blocked"
    topology, conn, svc = setup("f2w")
    try:
        job_id = running_job(conn)
        good(conn, 5, 0)
        h.wait_converged(conn, timeout=60, label="before the block")
        failures = failure_count(conn)
        h.es.indices.put_settings(
            index=conn.index, settings={"index.blocks.write": True}
        )
        good(conn, 50, 100)
        job = conn_wait_failed(conn, failures)
        blocked = h.check(conn)
        detail = {
            "status": job["status"],
            "error": last_error(job)[:260],
            "restart": job.get("restart"),
            "rejected_document_count": job_doc(job_id).get("rejected_document_count"),
            "missing_while_blocked": len(blocked.missing),
        }
        h.es.indices.put_settings(
            index=conn.index, settings={"index.blocks.write": False}
        )
        diff = h.wait_converged(conn, timeout=180, label="after the block was removed")
        detail["converged_after"] = bool(diff and diff.ok)
        detail["jobs"] = [j["status"] for j in conn.jobs("streaming")]
        # The position moves with every idle checkpoint before the blocked changes, so what counts is that none of them is missing afterwards.
        h.record(
            label,
            "can't be written" in last_error(job)
            and detail["missing_while_blocked"] == 50
            and not detail["rejected_document_count"]
            and detail["jobs"] == ["in_progress"]
            and detail["converged_after"],
            **detail,
        )
    finally:
        svc.stop()
        topology.remove()


def sample(conn, job_id, seconds, every=2.0):
    rows = []
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        job, connector = health(job_doc(job_id)), health(connector_doc(conn))
        rows.append({
            "lag": job.get("lag_seconds"), "age": job.get("last_checkpoint_age_seconds"),
            "status": job.get("status"), "issues": job.get("issues"),
            "connector": (connector.get("status"), connector.get("issues"), connector.get("lag_seconds")),
        })  # fmt: skip
        time.sleep(every)
    return rows


def lags(rows):
    values = [r["lag"] for r in rows if r["lag"] is not None]
    return {
        "samples": len(rows),
        "min": min(values, default=None),
        "max": max(values, default=None),
        "issues": sorted({i for r in rows for i in r["issues"] or []}),
        "connector_issues": sorted({i for r in rows for i in r["connector"][1] or []}),
    }


def scenario_lag():
    label = "f2.lag"
    faults()
    proxy = subprocess.Popen(
        [sys.executable, os.path.join(h.HERE, "esproxy.py"), str(PROXY_PORT), h.ES_URL.split("//")[1], CONTROL],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )  # fmt: skip
    # A setup step that fails before the scenario starts would leave the proxy on its port.
    atexit.register(proxy.kill)
    time.sleep(1)
    topology, conn, svc = setup(
        "f2l", proxied=True,
        service={"streaming_lag_warning_threshold": 10},
        bulk={"chunk_size": 50, "max_concurrency": 1},
    )  # fmt: skip
    try:
        job_id = running_job(conn)
        time.sleep(15)
        idle = lags(sample(conn, job_id, 30))
        h.record(
            f"{label}.idle",
            # An idle replica set writes to its oplog every 10 seconds and the job reports every 10, so up to 20 seconds is no lag.
            idle["max"] is not None
            and idle["max"] < 25
            and idle["issues"] == (["lagging"] if idle["max"] > 10 else []),
            **idle,
        )

        # Probe: how long after a write is it searchable, against the lag the job reports at that time.
        writer = h.Writer(conn.coll, rate=100, seed=5)
        writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1})]
        writer.start()
        steady = lags(sample(conn, job_id, 20))
        h.record(
            f"{label}.steady",
            steady["max"] is not None and steady["max"] < 15,
            **steady,
        )
        writer.stop()

        # The health of a streaming job is on its job document, the connector document has none.
        # Elasticsearch takes 1.5 seconds per bulk request of 50 operations: 33 operations per second against 400 written.
        faults(bulk_delay=1.5)
        writer = h.Writer(conn.coll, rate=400, seed=6)
        writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1})]
        writer.start()
        slow = lags(sample(conn, job_id, 50))
        applied = writer.stop()
        faults()
        behind_warnings = svc.log_count("Streaming sync is behind")
        recovering = sample(conn, job_id, 60)
        recovered = lags(recovering[-5:])
        diff = h.wait_converged(conn, timeout=120, label="after Elasticsearch was slow")
        h.record(
            f"{label}.slow_elasticsearch",
            slow["max"] is not None and slow["max"] > 10 and "lagging" in slow["issues"] and "sync_health" not in connector_doc(conn)
            and behind_warnings >= 1 and recovered["max"] is not None and recovered["max"] < 15 and bool(diff and diff.ok),
            slow=slow, recovered=recovered, written=sum(v for k, v in applied.items() if k != "errors"),
            behind_warnings=behind_warnings, caught_up_logged=svc.log_count("Streaming sync caught up"),
            lag_over_time=[r["lag"] for r in recovering[::3]],
        )  # fmt: skip

        # MongoDB does not answer: no checkpoints, the last one ages.
        h.sh("docker", "pause", topology.containers[0])
        frozen = sample(conn, job_id, 30)
        h.sh("docker", "unpause", topology.containers[0])
        after = sample(conn, job_id, 30)
        ages = [r["age"] for r in frozen if r["age"] is not None]
        h.record(
            f"{label}.source_frozen",
            "stalled" in lags(frozen)["issues"] and not lags(after[-4:])["issues"],
            max_checkpoint_age=max(ages, default=None), frozen=lags(frozen), after=lags(after[-4:]),
            jobs=[j["status"] for j in conn.jobs("streaming")],
        )  # fmt: skip
        h.log("log lines: " + json.dumps(svc.log_grep("Streaming sync", 6)))
    finally:
        svc.stop()
        proxy.kill()
        faults()
        h.sh("docker", "unpause", topology.containers[0], check=False)
        topology.remove()


if __name__ == "__main__":
    {
        "poison": scenario_poison,
        "breaker": scenario_breaker,
        "blocked": scenario_blocked,
        "lag": scenario_lag,
    }[sys.argv[1]]()
