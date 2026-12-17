#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Ladder step 3b: two service instances compete for the same streaming jobs.

    python s3_compete.py <iterations> [action ...] [--seed N]

Actions:
  both_start  both instances stopped cleanly, started at the same moment
  zombie      instance A frozen (SIGSTOP) for longer than the takeover threshold, then continued
  kill_one    one instance killed while both run
  cancel      streaming jobs canceled through the API while both run: the jobs end as canceled, streaming is off on
              the connectors and no instance starts them. Turned on again they continue from their position
Every iteration ends with writers stopped, the oracle, the failures of the streaming jobs since its start, a check
that every job runs under one claim, and a count of the runners each instance started.
"""

import os
import random
import sys
import time

import harness as h
import streamjob

PORT = h.port(17)


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def runners(service, since):
    """Streaming runs a service started after byte offset `since` of its log."""
    with open(service.log_path, errors="replace") as f:
        f.seek(since)
        text = f.read()
    return text.count("Executing streaming sync")


def main():
    positional = [
        a
        for i, a in enumerate(sys.argv[1:], 1)
        if not a.startswith("--") and not sys.argv[i - 1].startswith("--")
    ]
    iterations = int(positional[0])
    actions = positional[1:] or ["both_start", "zombie", "kill_one", "cancel"]
    rng = random.Random(arg("--seed", 11))
    topology = h.start_single(f"{h.PREFIX}-mongo-s3b", PORT)
    fleet = h.Fleet(
        f"{h.PREFIX}-s3b", topology, "s3b", count=4, seed_docs=3000, rate=150
    )
    fleet.reset()
    options = {
        "checkpoint_interval": 1,
        "service": {"max_concurrent_content_syncs": 10},
    }
    a = h.Service("s3b-a", fleet.ids, **options).start(truncate_log=True)
    b = h.Service("s3b-b", fleet.ids, **options)
    open(b.log_path, "w").close()
    try:
        fleet.setup()
        b.start()
        watch = streamjob.Watch(fleet.conns)
        for i in range(iterations):
            action = rng.choice(actions)
            watch.mark()
            offsets = (os.path.getsize(a.log_path), os.path.getsize(b.log_path))
            fleet.start_writers()
            time.sleep(rng.uniform(1, 5))
            detail = {}
            if action == "both_start":
                a.stop()
                b.stop()
                time.sleep(rng.uniform(0, 2))
                a.start()
                b.start()
            elif action == "zombie":
                a.pause()
                time.sleep(rng.uniform(65, 100))
                a.resume()
            elif action == "kill_one":
                victim = rng.choice((a, b))
                victim.kill()
                time.sleep(rng.uniform(0, 70))
                victim.start()
            elif action == "cancel":
                before = {c.id: c.streaming_job() for c in fleet.conns}
                for conn in fleet.conns:
                    conn.cancel(conn.streaming_job_id)
                canceled = {}
                for conn in fleet.conns:
                    try:
                        conn.wait_job(conn.streaming_job_id, ("canceled",), 90)
                    except TimeoutError:
                        pass
                time.sleep(rng.uniform(10, 20))
                for conn in fleet.conns:
                    job = conn.streaming_job()
                    flag = conn.doc()["scheduling"].get("streaming") or {}
                    canceled[conn.id] = (
                        job["status"] == "canceled"
                        and flag.get("enabled") is False
                        and job.get("release_at") is not None
                        and job.get("position") is not None
                    )
                    if not canceled[conn.id]:
                        h.log(
                            f"{conn.id} after the cancel: status {job['status']}, flag {flag}, release_at {job.get('release_at')}, position {job.get('position')}"
                        )
                for conn in fleet.conns:
                    conn.set_keep_alive(True)
                fleet.wait_streaming()
                # A job that is turned on again starts a new generation and keeps its snapshots.
                continued = {
                    c.id: (
                        lambda j, old: (
                            j["generation"] > old["generation"]
                            and all(
                                s.get("snapshot") == "done"
                                and s.get("start_position")
                                == old["streams"][name].get("start_position")
                                for name, s in j["streams"].items()
                            )
                        )
                    )(c.streaming_job(), before[c.id])
                    for c in fleet.conns
                }
                detail["canceled"] = all(canceled.values())
                detail["continued"] = all(continued.values())
            time.sleep(rng.uniform(5, 20))
            applied = fleet.stop_writers()
            ok, summaries, seconds = fleet.converge(timeout=240, label=f"#{i} {action}")
            errors = watch.since()
            # Two instances that both think they run a job take it from each other, which shows as claims that keep changing.
            unsettled = streamjob.unsettled(fleet.conns)
            started = (runners(a, offsets[0]), runners(b, offsets[1]))
            h.record(f"s3.compete.{action}", ok and not errors and not unsettled and all(v is not False for v in detail.values()), iteration=i, converge_seconds=seconds,
                     applied=sum(v for k, v in applied.items() if k != "errors"), runners_started=started, unsettled=unsettled,
                     streaming_errors=errors, diffs=None if ok else summaries, **detail)  # fmt: skip
            if errors or not ok:
                h.log("recovering with a full sync")
                for c in fleet.conns:
                    c.set_keep_alive(True)
                    c.full_sync(expect=("completed", "error"))
                fleet.wait_streaming()
    finally:
        a.stop()
        b.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
