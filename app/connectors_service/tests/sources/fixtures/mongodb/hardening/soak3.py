#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Soak: mixed workload for hours on a three-member replica set, with periodic faults and oracle checks.

    python soak3.py --hours 4 [--rate 150] [--docs 30000] [--seed 1] [--faults a,b,...] [--cycle] [--rounds N]

Three connectors on one service that reaches Elasticsearch through a proxy. One of them has its stream selected for
streaming, so its full syncs read the change stream. Every round: writers run, one fault is injected, the writers
stop and the oracle compares every index with its collection. A round records its fault, the writes, the oracle,
the seconds to converge, the failures of the streaming jobs and the memory of the service.

--faults limits the faults, --cycle takes them in order, --rounds ends after N rounds if the hours are not over.
"""

import json
import os
import random
import subprocess
import sys
import time

import harness as h
import streamjob

PROXY_PORT = h.port(39)
CONTROL = os.path.join(h.WORK, "run", f"esproxy-{PROXY_PORT}.json")


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def faults(**values):
    with open(CONTROL + ".tmp", "w") as f:
        json.dump(values, f)
    os.replace(CONTROL + ".tmp", CONTROL)


def docker(*args):
    return h.sh("docker", *args, check=False)


def main():
    hours = arg("--hours", 4, float)
    rng = random.Random(arg("--seed", 1))
    faults()
    proxy = subprocess.Popen(
        [
            sys.executable,
            os.path.join(h.HERE, "esproxy.py"),
            str(PROXY_PORT),
            h.ES_URL.split("//")[1],
            CONTROL,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    topology = h.start_rs3(
        prefix=f"{h.PREFIX}-soak", ports=(h.port(44), h.port(45), h.port(46))
    )
    fleet = h.Fleet(
        f"{h.PREFIX}-soak",
        topology,
        "soak",
        count=3,
        seed_docs=arg("--docs", 30000),
        rate=arg("--rate", 150),
        payload=500,
    )
    fleet.reset()
    options = {"max_concurrent_content_syncs": 10, "idle_job_timeout": 60}
    service = h.Service(
        "soak",
        fleet.ids,
        checkpoint_interval=5,
        es_url=f"http://localhost:{PROXY_PORT}",
        service=options,
    ).start(truncate_log=True)
    actions = [
        "sigkill",
        "sigint",
        "stepdown",
        "kill_primary",
        "pause_primary",
        "pause_secondary",
        "es_hang",
        "es_down",
        "es_429",
        "es_slow",
        "full",
        "full_sigkill",
        "full_stepdown",
        "full_es_hang",
        "none",
    ]
    chosen = arg("--faults", "", str)
    if chosen:
        unknown = [a for a in chosen.split(",") if a not in actions]
        if unknown:
            raise SystemExit(f"unknown faults {unknown}, known: {actions}")
        actions = chosen.split(",")
    cycle = "--cycle" in sys.argv
    max_rounds = arg("--rounds", 0)
    started = time.monotonic()
    rounds = passed = 0
    counts = {}
    rss = []
    stops = []
    try:
        fleet.conns[0].select("streaming")
        fleet.setup()
        watch = streamjob.Watch(fleet.conns)
        while time.monotonic() - started < hours * 3600 and not (
            max_rounds and rounds >= max_rounds
        ):
            action = actions[rounds % len(actions)] if cycle else rng.choice(actions)
            counts[action] = counts.get(action, 0) + 1
            rounds += 1
            watch.mark()
            fleet.start_writers()
            time.sleep(rng.uniform(20, 60))
            detail = {}
            jobs = {}
            if action.startswith("full"):
                jobs = {c.id: c.create_job("full") for c in fleet.conns}
                try:
                    h.wait_for(
                        "a full sync to run",
                        lambda jobs=jobs: any(
                            c.job(jobs[c.id])["status"] == "in_progress"
                            for c in fleet.conns
                        ),
                        180,
                        0.2,
                    )
                except TimeoutError:
                    detail["full_not_started"] = True
                time.sleep(rng.uniform(0.5, 6))
            primary = h.wait_for("a primary", lambda: h.primary_of(topology), 180)
            secondaries = [n for n in topology.members if n != primary[0]]
            if action in ("sigkill", "full_sigkill"):
                service.kill()
                time.sleep(rng.uniform(0, 8))
                service.start()
            elif action == "sigint":
                stop_started = time.monotonic()
                detail["clean_stop"] = service.stop()
                detail["stop_seconds"] = round(time.monotonic() - stop_started, 1)
                stops.append(detail["stop_seconds"])
                time.sleep(rng.uniform(0, 8))
                service.start()
            elif action in ("stepdown", "full_stepdown"):
                h.mongosh(
                    primary[0],
                    primary[1],
                    "try { rs.stepDown(20) } catch (e) { print(e) }",
                    check=False,
                )
            elif action == "kill_primary":
                docker("kill", primary[0])
                time.sleep(rng.uniform(5, 40))
                docker("start", primary[0])
            elif action == "pause_primary":
                docker("pause", primary[0])
                time.sleep(rng.uniform(15, 45))
                docker("unpause", primary[0])
            elif action == "pause_secondary":
                victim = rng.choice(secondaries)
                docker("pause", victim)
                time.sleep(rng.uniform(5, 30))
                docker("unpause", victim)
            elif action in ("es_hang", "full_es_hang"):
                faults(hang=True)
                time.sleep(rng.uniform(15, 100))
                faults()
            elif action == "es_down":
                faults(down=True)
                time.sleep(rng.uniform(15, 100))
                faults()
            elif action == "es_429":
                faults(bulk_429=0.4, item_429=0.2)
                time.sleep(rng.uniform(20, 50))
                faults()
            elif action == "es_slow":
                faults(bulk_delay=3)
                time.sleep(rng.uniform(30, 60))
                faults()
            if jobs:
                # A killed full sync is failed by the job cleanup, the next one continues it.
                for c in fleet.conns:
                    job_id = jobs[c.id]
                    for _ in range(3):
                        job = c.wait_job(
                            job_id, ("completed", "error", "canceled"), 1200
                        )
                        if job["status"] == "completed":
                            break
                        job_id = c.create_job("full")
                    detail.setdefault("full", []).append(job["status"])
            time.sleep(rng.uniform(10, 30))
            h.wait_for("a primary", lambda: h.primary_of(topology), 180)
            applied = fleet.stop_writers()
            try:
                fleet.wait_streaming(300)
            except TimeoutError:
                detail["not_streaming"] = [
                    c.id
                    for c in fleet.conns
                    if not [
                        j for j in c.jobs("streaming") if j["status"] == "in_progress"
                    ]
                ]
            ok, summaries, seconds = fleet.converge(
                timeout=600, label=f"#{rounds} {action}"
            )
            errors = watch.since()
            rss.append(round(service.rss_mb()))
            good = ok and not errors and "not_streaming" not in detail
            passed += good
            h.record(f"soak.{action}", good, round=rounds, fault=action, minutes=round((time.monotonic() - started) / 60), converge_seconds=seconds,
                     applied=sum(v for k, v in applied.items() if k != "errors"), writer_errors=applied.get("errors"), streaming_errors=errors,
                     oracle="equal" if ok else "different", diffs=None if ok else summaries, rss_mb=rss[-1],
                     positions=[bool(((c.position() or [{}])[0].get("state") or {}).get("resume_token")) for c in fleet.conns],
                     restarts=[streamjob.claim(c)["restarts"] for c in fleet.conns], **detail)  # fmt: skip
            if not ok:
                for c in fleet.conns:
                    c.full_sync(expect=("completed", "error"))
        h.record("soak.summary", rounds > 0 and passed == rounds, rounds=rounds, rounds_passed=passed, hours=round((time.monotonic() - started) / 3600, 2), faults=counts,
                 rss_first=rss[:5], rss_last=rss[-5:], rss_max=max(rss or [0]), sigint_stop_seconds=stops,
                 documents=[c.coll.estimated_document_count() for c in fleet.conns])  # fmt: skip
    finally:
        faults()
        stop_started = time.monotonic()
        clean = service.stop()
        h.log(
            f"service stopped {'cleanly' if clean else 'by SIGKILL after the timeout'} in {time.monotonic() - stop_started:.1f}s"
        )
        proxy.terminate()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
