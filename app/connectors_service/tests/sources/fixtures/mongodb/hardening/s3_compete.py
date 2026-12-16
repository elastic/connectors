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
  cancel      streaming jobs canceled through the API while both run (the keep-alive flag starts new ones)
Every iteration ends with writers stopped, the oracle, and a count of the runners each instance started.
"""

import random
import sys
import time

import harness as h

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
        for i in range(iterations):
            action = rng.choice(actions)
            import os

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
                for conn in fleet.conns:
                    for job in conn.jobs("streaming"):
                        if job["status"] == "in_progress":
                            conn.cancel(job["id"])
            time.sleep(rng.uniform(5, 20))
            applied = fleet.stop_writers()
            ok, summaries, seconds = fleet.converge(timeout=240, label=f"#{i} {action}")
            errors = {k: v for k, v in fleet.streaming_errors().items() if v}
            active = {
                c.id: [
                    j["status"]
                    for j in c.jobs("streaming")
                    if j["status"]
                    in ("pending", "in_progress", "suspended", "canceling")
                ]
                for c in fleet.conns
            }
            started = (runners(a, offsets[0]), runners(b, offsets[1]))
            h.record(f"s3.compete.{action}", ok and not errors and all(len(v) == 1 for v in active.values()), iteration=i, converge_seconds=seconds,
                     applied=sum(v for k, v in applied.items() if k != "errors"), runners_started=started, active=active,
                     streaming_errors=errors, diffs=None if ok else summaries, **detail)  # fmt: skip
            if errors or not ok:
                h.log("recovering with a full sync and fresh job history")
                for c in fleet.conns:
                    c.full_sync(expect=("completed", "error"))
                    for job in c.jobs("streaming"):
                        if job["status"] == "error":
                            h.api(
                                "DELETE",
                                f"/_connector/_sync_job/{job['id']}",
                                ignore=(404, 409),
                            )
                fleet.wait_streaming()
    finally:
        a.stop()
        b.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
