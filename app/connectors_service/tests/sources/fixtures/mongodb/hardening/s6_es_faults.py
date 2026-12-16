#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Ladder step 3c: Elasticsearch failures, injected by esproxy.py between the service and Elasticsearch.

    python s6_es_faults.py <iterations> [fault ...] [--seed N]

Faults: bulk_429, item_429, lost_reply, 502_after, slow, down_short, down_long, hang_short, hang_long.
Each iteration picks a fault and whether a full sync runs at the same time, then clears the fault,
stops the writers and runs the oracle. A failed read or write must never delete documents.
"""

import json
import os
import random
import subprocess
import sys
import time

import harness as h

PORT = h.port(19)
PROXY_PORT = h.port(2)
CONTROL = os.path.join(h.WORK, "run", "esproxy.json")
FAULTS = {
    "bulk_429": ({"bulk_429": 0.5}, (15, 40)),
    "item_429": ({"item_429": 0.3}, (15, 40)),
    "lost_reply": ({"bulk_lost_reply": 0.3}, (15, 40)),
    "502_after": ({"bulk_502_after": 0.3}, (15, 40)),
    "slow": ({"bulk_delay": 4}, (30, 60)),
    "down_short": ({"down": True}, (10, 30)),
    "down_long": ({"down": True}, (80, 150)),
    "hang_short": ({"hang": True}, (10, 30)),
    "hang_long": ({"hang": True}, (80, 150)),
}


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def set_faults(faults):
    with open(CONTROL, "w") as f:
        json.dump(faults, f)


def main():
    positional = [
        a
        for i, a in enumerate(sys.argv[1:], 1)
        if not a.startswith("--") and not sys.argv[i - 1].startswith("--")
    ]
    iterations = int(positional[0])
    names = positional[1:] or list(FAULTS)
    rng = random.Random(arg("--seed", 3))
    set_faults({})
    proxy = subprocess.Popen(
        [
            sys.executable,
            os.path.join(h.HERE, "esproxy.py"),
            str(PROXY_PORT),
            h.ES_URL.split("//")[1],
            CONTROL,
        ]
    )
    topology = h.start_single(f"{h.PREFIX}-mongo-s6", PORT)
    fleet = h.Fleet(
        f"{h.PREFIX}-s6",
        topology,
        "s6",
        count=3,
        seed_docs=arg("--docs", 20000),
        rate=150,
        payload=arg("--payload", 0),
    )
    fleet.reset()
    service = h.Service(
        "s6",
        fleet.ids,
        checkpoint_interval=2,
        es_url=f"http://localhost:{PROXY_PORT}",
        service={"max_concurrent_content_syncs": 10},
    ).start(truncate_log=True)
    try:
        fleet.setup()
        for i in range(iterations):
            name = rng.choice(names)
            faults, (low, high) = FAULTS[name]
            with_full = rng.random() < 0.4
            seconds = round(rng.uniform(low, high))
            fleet.start_writers()
            time.sleep(rng.uniform(2, 6))
            jobs = {}
            if with_full:
                jobs = {c.id: c.create_job("full") for c in fleet.conns}
                time.sleep(rng.uniform(4, 12))
            set_faults(faults)
            time.sleep(seconds)
            set_faults({})
            full = None
            if with_full:
                ended = [
                    c.wait_job(jobs[c.id], ("completed", "error", "canceled"), 900)
                    for c in fleet.conns
                ]
                full = [(j["status"], (j.get("error") or "")[:100]) for j in ended]
            time.sleep(rng.uniform(5, 15))
            applied = fleet.stop_writers()
            ok, summaries, converge_seconds = fleet.converge(
                timeout=420, label=f"#{i} {name}{' +full' if with_full else ''}"
            )
            errors = {k: v for k, v in fleet.streaming_errors().items() if v}
            # A job fails when Elasticsearch still answers 5xx after the retries, and the scheduler starts it again.
            injected = (
                {
                    k: v
                    for k, v in errors.items()
                    if all("proxy_down" in e[1] or "503" in e[1] for e in v)
                }
                if faults.get("down") and seconds > 60
                else {}
            )
            failed_on_outage = sum(len(v) for v in injected.values())
            errors = {k: v for k, v in errors.items() if k not in injected}
            active = {
                c.id: [
                    j["status"]
                    for j in c.jobs("streaming")
                    if j["status"]
                    in ("pending", "in_progress", "suspended", "canceling")
                ]
                for c in fleet.conns
            }
            stats = json.loads(
                subprocess.run(
                    ["curl", "-s", f"localhost:{PROXY_PORT}/_proxy_stats"],
                    capture_output=True,
                    text=True,
                ).stdout
                or "{}"
            )
            h.record(f"s6.es.{name}{'.full' if with_full else ''}", ok and not errors and all(len(v) == 1 for v in active.values()), iteration=i, fault_seconds=seconds,
                     converge_seconds=converge_seconds, failed_on_outage=failed_on_outage, applied=sum(v for k, v in applied.items() if k != "errors"), full=full, streaming_errors=errors,
                     active=None if all(len(v) == 1 for v in active.values()) else active, diffs=None if ok else summaries, proxy=stats, takeovers=service.log_count("Taking over a streaming sync"))  # fmt: skip
            for c in fleet.conns:
                for job in c.jobs("streaming"):
                    if job["status"] == "error":
                        h.api(
                            "DELETE",
                            f"/_connector/_sync_job/{job['id']}",
                            ignore=(404, 409),
                        )
            if not ok:
                for c in fleet.conns:
                    c.full_sync(expect=("completed", "error"))
    finally:
        set_faults({})
        service.stop()
        proxy.terminate()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
