#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Ladder steps 3 and 4 on a three-member replica set.

    python s4_rs3.py failover <iterations> [action ...] [--seed N]
    python s4_rs3.py secondary_lag

failover actions: stepdown, kill_primary, pause_primary, pause_secondary, full_stepdown (step-down while a full sync runs),
pause_all (every member frozen for longer than the driver's server selection timeout).
secondary_lag: connector reads with readPreference=secondary while the secondaries are behind.
"""

import random
import sys
import time

import harness as h
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from pymongo.write_concern import WriteConcern


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def docker(*args):
    return h.sh("docker", *args, check=False)


def failover():
    positional = [
        a
        for i, a in enumerate(sys.argv[2:], 2)
        if not a.startswith("--") and not sys.argv[i - 1].startswith("--")
    ]
    iterations = int(positional[0])
    actions = positional[1:] or [
        "stepdown",
        "kill_primary",
        "pause_primary",
        "pause_secondary",
        "full_stepdown",
    ]
    rng = random.Random(arg("--seed", 5))
    topology = h.start_rs3()
    fleet = h.Fleet(
        f"{h.PREFIX}-s4",
        topology,
        "s4",
        count=3,
        seed_docs=arg("--docs", 20000),
        rate=150,
        payload=arg("--payload", 0),
    )
    fleet.reset()
    service = h.Service(
        "s4",
        fleet.ids,
        checkpoint_interval=2,
        service={"max_concurrent_content_syncs": 10},
    ).start(truncate_log=True)
    try:
        fleet.setup()
        for i in range(iterations):
            action = rng.choice(actions)
            fleet.start_writers()
            time.sleep(rng.uniform(2, 6))
            detail = {}
            primary = h.wait_for("a primary", lambda: h.primary_of(topology), 120)
            secondaries = [n for n in topology.members if n != primary[0]]
            if action == "stepdown":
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
            elif action == "pause_all":
                for name in topology.members:
                    docker("pause", name)
                time.sleep(rng.uniform(40, 80))
                for name in topology.members:
                    docker("unpause", name)
            elif action == "full_stepdown":
                jobs = {c.id: c.create_job("full") for c in fleet.conns}
                h.wait_for(
                    "a full sync to run",
                    lambda jobs=jobs: any(
                        c.job(jobs[c.id])["status"] == "in_progress"
                        for c in fleet.conns
                    ),
                    120,
                    0.2,
                )
                time.sleep(rng.uniform(0.3, 3))
                h.mongosh(
                    primary[0],
                    primary[1],
                    "try { rs.stepDown(20) } catch (e) { print(e) }",
                    check=False,
                )
                ended = {
                    c.id: c.wait_job(
                        jobs[c.id], ("completed", "error", "canceled"), 600
                    )
                    for c in fleet.conns
                }
                detail["full"] = [
                    (j["status"], (j.get("error") or "")[:120]) for j in ended.values()
                ]
            time.sleep(rng.uniform(5, 15))
            h.wait_for("a primary", lambda: h.primary_of(topology), 120)
            applied = fleet.stop_writers()
            ok, summaries, seconds = fleet.converge(timeout=300, label=f"#{i} {action}")
            errors = {k: v for k, v in fleet.streaming_errors().items() if v}
            h.record(f"s4.failover.{action}", ok and not errors, iteration=i, converge_seconds=seconds, applied=sum(v for k, v in applied.items() if k != "errors"),
                     writer_errors=applied.get("errors"), streaming_errors=errors, diffs=None if ok else summaries, **detail)  # fmt: skip
            if errors:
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
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


def set_apply(topology, primary, stop):
    for name, port in topology.members.items():
        if name == primary[0]:
            continue
        mode = "alwaysOn" if stop else "off"
        r = h.mongosh(
            name,
            port,
            f"db.adminCommand({{configureFailPoint: 'rsSyncApplyStop', mode: '{mode}'}}).ok",
            check=False,
        )
        h.log(
            f"  rsSyncApplyStop {mode} on {name}: {(r.stdout + r.stderr).strip()[:80]}"
        )


def secondary_lag():
    """The snapshot of a full sync is read from a secondary that is behind the position the stream starts from."""
    topology = h.start_rs3(
        args=("--setParameter", "enableTestCommands=1"), read_preference="secondary"
    )
    conn = h.Conn(f"{h.PREFIX}-s4-lag", topology, "s4", "lag")
    conn.reset()
    writer = MongoClient(topology.write_url)["s4"].get_collection(
        "lag", write_concern=WriteConcern(w=1)
    )
    writer.drop()
    h.seed(MongoClient(topology.write_url)["s4"]["lag"], 1000)
    service = h.Service("s4lag", [conn.id]).start(truncate_log=True)
    try:
        conn.configure(streaming=True)
        primary = h.primary_of(topology)
        set_apply(topology, primary, stop=True)
        ids = [d["_id"] for d in writer.find({}, {"_id": 1})]
        writer.update_many(
            {"_id": {"$in": ids[:200]}},
            {"$set": {"v": 1, "changed": "while the secondaries were behind"}},
        )
        writer.delete_many({"_id": {"$in": ids[200:300]}})
        writer.insert_many([{"_id": f"lag-insert-{i}"} for i in range(100)])
        h.log(
            "300 changes applied on the primary only; requesting a full sync that reads from a secondary"
        )
        job_id = conn.create_job("full")
        time.sleep(20)
        status_while_behind = conn.job(job_id)["status"]
        set_apply(topology, primary, stop=False)
        job = conn.wait_job(job_id, ("completed", "error"), 300)
        h.log(
            f"full sync was {status_while_behind} while the secondaries were behind, ended {job['status']} {job.get('error') or ''}"
        )
        after_full = h.check(conn)
        h.log(f"after the full sync: {after_full}")
        conn.start_streaming()
        writer.insert_one({"_id": "after"})
        diff = h.wait_converged(conn, 60, label="after streaming caught up")
        h.record(
            "s4.secondary_lag",
            diff.ok,
            full=job["status"],
            full_while_behind=status_while_behind,
            after_full=after_full.summary(),
            after_streaming=diff.summary(),
        )
    finally:
        try:
            set_apply(topology, h.primary_of(topology), stop=False)
        except (PyMongoError, TypeError):
            pass
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    {"failover": failover, "secondary_lag": secondary_lag}[sys.argv[1]]()
