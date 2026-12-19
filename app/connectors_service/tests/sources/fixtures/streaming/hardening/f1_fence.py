#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Write-path fencing: a worker that lost its streaming job comes back with old operations.

    python f1_fence.py <freeze|partition> <iterations> [--takeover N] [--seed N] [--hold N] [--rate N]

freeze     Service A reaches Elasticsearch through a slow proxy, so it holds a queue of operations.
           It is frozen with SIGSTOP for longer than the takeover timeout. Service B takes the job
           over and catches up, the writer stops, B converges. Then A continues.
partition  Every request of A hangs in the proxy for longer than the takeover timeout, with bulk
           requests in flight. B takes over and converges. Then the requests of A are delivered.
           --hold N keeps them N more seconds after B converged.

The oracle runs when B converged and again after A came back. Nothing writes to MongoDB in between,
so every difference of the second run was written by A.
Set MDBH_BASE=1 and MDBH_BASE_DIR to run the code of another checkout (before the fence the takeover is 60 seconds).
"""

import atexit
import json
import os
import random
import subprocess
import sys
import time
import urllib.request

import harness as h

MONGO_PORT = h.port(10)
PROXY_PORT = h.port(3)
CONTROL = os.path.join(h.WORK, "run", f"esproxy-{PROXY_PORT}.json")
STOPPED = (
    "no longer runs the sync job",
    "no longer runs the streaming sync",
    "Another worker took over",
    "took the sync job over",
    "took the streaming job over",
)
CLAIM = ("worker_id", "write_epoch")


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def faults(**values):
    with open(CONTROL + ".tmp", "w") as f:
        json.dump(values, f)
    os.replace(CONTROL + ".tmp", CONTROL)


def proxy_stats():
    with urllib.request.urlopen(
        f"http://localhost:{PROXY_PORT}/_proxy_stats", timeout=10
    ) as r:
        return json.load(r)


def log_size(service):
    return os.path.getsize(service.log_path)


def log_since(service, offset):
    with open(service.log_path, errors="replace") as f:
        f.seek(offset)
        return f.read()


def owner_runs(service, offset):
    return log_since(service, offset).count("Executing streaming sync")


def claim(conn):
    job = conn.streaming_job() or {}
    return {k: job.get(k) for k in (*CLAIM, "status")}


def content_writes(conn):
    """Write operations the index applied, counted by Elasticsearch."""
    indexing = h.es.indices.stats(index=conn.index, metric="indexing")["_all"][
        "primaries"
    ]["indexing"]
    return indexing["index_total"] + indexing["delete_total"]


def main():
    mode, iterations = sys.argv[1], int(sys.argv[2])
    takeover = arg("--takeover", 10)
    hold = arg("--hold", 0)
    rate = arg("--rate", 600)
    rng = random.Random(arg("--seed", 7))
    label = f"f1.{mode}{'.base' if h.BASE else ''}{'.hold' if hold else ''}{'' if h.STOCK else '.es97'}"

    faults()
    proxy = subprocess.Popen(
        [sys.executable, os.path.join(h.HERE, "esproxy.py"), str(PROXY_PORT), h.ES_URL.split("//")[1], CONTROL],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )  # fmt: skip
    # A setup step that fails before the scenario starts would leave the proxy on its port.
    atexit.register(proxy.kill)
    topology = h.start_single(f"{h.PREFIX}-mongo-f1", MONGO_PORT)
    conn = h.Conn(f"{h.PREFIX}-f1", topology, "f1", "c0")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 2000)
    service = {
        "streaming_takeover_timeout": takeover,
        "max_concurrent_content_syncs": 2,
    }
    bulk = {"chunk_size": 50, "max_concurrency": 2}
    a = h.Service(
        "f1-a",
        [conn.id],
        idling=2,
        checkpoint_interval=1,
        service=service,
        bulk=bulk,
        es_url=f"http://localhost:{PROXY_PORT}",
    ).start(truncate_log=True)
    b = h.Service(
        "f1-b", [conn.id], idling=2, checkpoint_interval=1, service=service, bulk=bulk
    )
    open(b.log_path, "w").close()
    passed = 0
    try:
        conn.configure(streaming=True)
        conn.full_sync()
        if "--gc-deletes" in sys.argv:
            h.es.indices.put_settings(
                index=conn.index,
                settings={"index.gc_deletes": arg("--gc-deletes", "60s", str)},
            )
            label += ".gc_deletes"
        h.wait_for(
            "streaming job",
            lambda: [j for j in conn.jobs("streaming") if j["status"] == "in_progress"],
            120,
        )
        b.start()
        h.log(f"{label}: streaming, starting {iterations} iterations")
        for i in range(iterations):
            detail = {"iteration": i, "takeover": takeover}
            a_offset, b_offset = log_size(a), log_size(b)
            writer = h.Writer(
                conn.coll, rate=rate, seed=1000 + i, mix=(2, 6, 1, 2), keep=2500
            )
            writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1})]
            faults(bulk_delay=0.3)
            writer.start()
            time.sleep(rng.uniform(4, 9))
            bulk_before = proxy_stats()["bulk"]
            claim_of_a = claim(conn)
            if mode == "freeze":
                a.pause()
                faults()
            else:
                faults(hang=True)
            h.log(f"#{i} A is out")
            h.wait_for(
                "B to take the job over",
                lambda b_offset=b_offset, claim_of_a=claim_of_a: (
                    owner_runs(b, b_offset) > 0
                    and claim(conn)["worker_id"] != claim_of_a["worker_id"]
                ),
                takeover + 90,
            )
            claim_of_b = claim(conn)
            h.log(f"#{i} B took over: {claim_of_a} -> {claim_of_b}")
            time.sleep(rng.uniform(3, 8))
            applied = writer.stop()
            before = h.wait_converged(conn, timeout=180, label=f"#{i} before A returns")
            detail["converged_before"] = bool(before and before.ok)
            if hold:
                time.sleep(hold)
            # The position of B is saved every second while idle, so the document is read again right before A returns.
            job_before = conn.streaming_job()
            writes_before = content_writes(conn)
            returned_at = time.monotonic()
            if mode == "freeze":
                a.resume()
            else:
                faults()
            try:
                h.wait_for(
                    "A to notice",
                    lambda a_offset=a_offset: any(
                        text in log_since(a, a_offset) for text in STOPPED
                    ),
                    60,
                )
            except TimeoutError:
                detail["a_never_noticed"] = True
            detail["a_noticed_after"] = round(time.monotonic() - returned_at, 1)
            time.sleep(6)
            after = h.check(conn)
            a_log = log_since(a, a_offset)
            job_after = conn.streaming_job()
            # Nothing writes to MongoDB since B converged, so B sends no operations and every applied write is one of A.
            detail.update(
                claim_of_a=claim_of_a,
                claim_of_b=claim_of_b,
                claim_after={k: job_after.get(k) for k in (*CLAIM, "status")},
                b_took_a_higher_epoch=(
                    claim_of_b["worker_id"] != claim_of_a["worker_id"]
                    and claim_of_b["write_epoch"] > claim_of_a["write_epoch"]
                ),
                job_still_names_b=all(
                    job_after.get(k) == claim_of_b[k] == job_before.get(k)
                    for k in CLAIM
                )
                and job_after["status"] == "in_progress",
                generation_kept=job_after.get("generation")
                == job_before.get("generation"),
                content_writes_after_a_returned=content_writes(conn) - writes_before,
                restart_count=(job_after.get("restart") or {}).get("count"),
            )
            detail.update(
                applied=sum(v for k, v in applied.items() if k != "errors"),
                bulk_of_a_after_freeze=proxy_stats()["bulk"] - bulk_before,
                held_back=a_log.count("Holding back writes"),
                rejected_by_version=a_log.count(
                    "because a later claim of the connector wrote it"
                ),
                after=after.summary(),
                samples={
                    k: getattr(after, k)[:2]
                    for k in ("missing", "resurrected", "stale")
                    if getattr(after, k)
                },
            )
            ok = (
                detail["converged_before"]
                and after.ok
                and detail["b_took_a_higher_epoch"]
                and detail["job_still_names_b"]
                and detail["generation_kept"]
                and detail["content_writes_after_a_returned"] == 0
                and not detail.get("a_never_noticed")
            )
            passed += ok
            h.record(label, ok, **detail)

            # A gets the job back for the next iteration.
            b.stop()
            if not after.ok or not detail["converged_before"]:
                h.log("repairing with a full sync")
                conn.full_sync(expect=("completed", "error"))
            h.wait_for(
                "A to run the job again",
                lambda a_offset=a_offset: (
                    owner_runs(a, a_offset) > 0
                    and [
                        j
                        for j in conn.jobs("streaming")
                        if j["status"] == "in_progress"
                    ]
                ),
                240,
            )
            b.start()
        h.log(f"SUMMARY {label}: {passed} of {iterations} passed")
    finally:
        a.resume() if a.alive() else None
        a.stop()
        b.stop()
        proxy.kill()
        faults()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
