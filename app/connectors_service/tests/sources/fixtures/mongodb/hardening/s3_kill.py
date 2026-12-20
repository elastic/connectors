#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Ladder step 3a: kill the connector service at random moments, many times.

    python s3_kill.py <iterations> [action ...] [--seed N] [--docs N]

Actions (picked at random per iteration from the ones named, default all but `snapshot`):
  stream     SIGKILL while streaming under load, restart after a random delay
  double     SIGKILL, restart, SIGKILL again before the takeover
  term       SIGINT (clean stop), restart
  handoff    full sync requested under load, SIGKILL around the moment it completes
  snapshot   full sync requested under load, SIGKILL while it runs (recovery takes the 5 minute idle job cleanup)
Every iteration ends with writers stopped and the oracle on every connector.
"""

import json
import random
import sys
import time

import bson
import harness as h

PORT = h.port(18)


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def main():
    positional = [
        a
        for i, a in enumerate(sys.argv[1:], 1)
        if not a.startswith("--") and not sys.argv[i - 1].startswith("--")
    ]
    iterations = int(positional[0])
    actions = positional[1:] or ["stream", "double", "term", "handoff"]
    rng = random.Random(arg("--seed", 7))
    docs = arg("--docs", 20000)
    topology = h.start_single(f"{h.PREFIX}-mongo-s3", PORT)
    fleet = h.Fleet(
        f"{h.PREFIX}-s3",
        topology,
        "s3",
        count=4,
        seed_docs=docs,
        rate=150,
        payload=arg("--payload", 0),
    )
    fleet.reset()
    service = h.Service(
        "s3",
        fleet.ids,
        checkpoint_interval=1,
        service={"max_concurrent_content_syncs": 10},
    ).start(truncate_log=True)
    failures = 0
    try:
        fleet.setup()
        for i in range(iterations):
            action = rng.choice(actions)
            fleet.start_writers()
            detail = {}
            time.sleep(rng.uniform(1, 8))
            if action == "stream":
                service.kill()
                time.sleep(rng.uniform(0, 6))
                service.start()
            elif action == "double":
                service.kill()
                service.start()
                time.sleep(rng.uniform(5, 75))
                service.kill()
                service.start()
            elif action == "term":
                detail["clean_stop"] = service.stop()
                time.sleep(rng.uniform(0, 4))
                service.start()
            elif action in ("handoff", "snapshot"):
                jobs = {c.id: c.create_job("full") for c in fleet.conns}
                if action == "snapshot":
                    h.wait_for(
                        "a full sync to run",
                        lambda jobs=jobs: any(
                            c.job(jobs[c.id])["status"] == "in_progress"
                            for c in fleet.conns
                        ),
                        120,
                        0.2,
                    )
                    time.sleep(rng.uniform(0.2, 4))
                else:
                    h.wait_for(
                        "a full sync to complete",
                        lambda jobs=jobs: any(
                            c.job(jobs[c.id])["status"] == "completed"
                            for c in fleet.conns
                        ),
                        300,
                        0.1,
                    )
                    time.sleep(rng.uniform(0, 3))
                detail["full_at_kill"] = [
                    c.job(jobs[c.id])["status"] for c in fleet.conns
                ]
                service.kill()
                time.sleep(rng.uniform(0, 3))
                service.start()
            time.sleep(rng.uniform(2, 10))
            applied = fleet.stop_writers()
            ok, summaries, seconds = fleet.converge(
                timeout=480 if action in ("snapshot", "handoff") else 240,
                label=f"#{i} {action}",
            )
            errors = {k: v for k, v in fleet.streaming_errors().items() if v}
            failures += not ok
            h.record(f"s3.kill.{action}", ok and not errors, iteration=i, converge_seconds=seconds, applied=sum(v for k, v in applied.items() if k != "errors"),
                     streaming_errors=errors, diffs=None if ok else summaries, **detail)  # fmt: skip
            if not ok:
                for c in fleet.conns:
                    diff = h.check(c)
                    if diff.ok:
                        continue
                    job = c.streaming_job() or {}
                    cursor = (c.doc().get("sync_cursor") or {}).get("checkpoint")
                    h.log(f"{c.id}: streaming job {json.dumps({k: job.get(k) for k in ('status', 'generation', 'write_epoch', 'position', 'streams', 'events', 'restart')}, default=str)[:3000]}")  # fmt: skip
                    h.log(f"{c.id}: cursor {json.dumps(cursor, default=str)[:1500]}")
                    for kind in ("missing", "resurrected", "stale"):
                        for doc_id in getattr(diff, kind)[:4]:
                            hit = h.es.options(ignore_status=404).get(index=c.index, id=doc_id)  # fmt: skip
                            source = hit.get("_source") or {}
                            h.log(
                                f"{c.id}: {kind} {doc_id}: index version {hit.get('_version')} epoch {(hit.get('_version') or 0) >> 40} "
                                f"{ {k: source.get(k) for k in ('_timestamp', '_sync_snapshot', 'name', 'v')} } "
                                f"mongo {c.coll.find_one({'_id': bson.ObjectId(doc_id)}, {'name': 1, 'v': 1})}"
                            )
                h.log(
                    "not converged, running a full sync to continue from a clean state"
                )
                for c in fleet.conns:
                    c.full_sync(expect=("completed", "error"))
        h.log(f"done: {iterations} iterations, {failures} did not converge")
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
