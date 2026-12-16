#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Ladder step 4: sharded cluster (mongos, two shards).

    python s5_sharded.py [step ...]

Steps: migrate_full_legacy, baseline, migrate, migrate_full, shard_down_stream, shard_down_full, mongos_restart. Each ends with the oracle.
c0 is sharded on a hashed _id, c1 on the range key nested.n (the writer's replaces and updates move documents between shards).
"""

import sys
import threading
import time

import harness as h
from pymongo.errors import PyMongoError


def docker(*args):
    return h.sh("docker", *args, check=False)


class Migrator(threading.Thread):
    """Moves chunks of both collections back and forth between the shards."""

    def __init__(self, client):
        super().__init__(daemon=True)
        self.client = client
        self.moves = 0
        self.errors = 0
        self._stop_event = threading.Event()

    def run(self):
        target = "shB"
        while not self._stop_event.is_set():
            for ns, find in (
                ("s5.c1", {"nested.n": 0}),
                ("s5.c1", {"nested.n": 15000}),
                ("s5.c0", None),
            ):
                try:
                    if find is None:
                        chunk = self.client["config"]["chunks"].find_one(
                            {
                                "uuid": self.client["config"]["collections"].find_one(
                                    {"_id": ns}
                                )["uuid"],
                                "shard": {"$ne": target},
                            }
                        )
                        if chunk is None:
                            continue
                        self.client.admin.command(
                            "moveChunk",
                            ns,
                            bounds=[chunk["min"], chunk["max"]],
                            to=target,
                            _waitForDelete=False,
                        )
                    else:
                        self.client.admin.command(
                            "moveChunk", ns, find=find, to=target, _waitForDelete=False
                        )
                    self.moves += 1
                except PyMongoError:
                    self.errors += 1
                if self._stop_event.is_set():
                    break
            target = "shA" if target == "shB" else "shB"
            time.sleep(0.5)

    def stop(self):
        self._stop_event.set()
        self.join(timeout=120)
        return {"moves": self.moves, "errors": self.errors}


def result(name, fleet, timeout=300, **detail):
    applied = fleet.stop_writers()
    ok, summaries, seconds = fleet.converge(timeout=timeout, label=name)
    errors = {k: v for k, v in fleet.streaming_errors().items() if v}
    h.record(f"s5.{name}", ok and not errors, image=h.IMAGE, converge_seconds=seconds, applied=sum(v for k, v in applied.items() if k != "errors"), writer_errors=applied.get("errors"),
             streaming_errors=errors, diffs=None if ok else summaries, **detail)  # fmt: skip
    for c in fleet.conns:
        for job in c.jobs("streaming"):
            if job["status"] == "error":
                h.api("DELETE", f"/_connector/_sync_job/{job['id']}", ignore=(404, 409))
    return ok


def main():
    steps = [a for a in sys.argv[1:] if not a.startswith("--")] or [
        "migrate_full_legacy",
        "baseline",
        "migrate",
        "migrate_full",
        "shard_down_stream",
        "shard_down_full",
        "mongos_restart",
    ]
    topology = h.start_sharded()
    client = topology.client
    client.admin.command("enableSharding", "s5")
    fleet = h.Fleet(
        f"{h.PREFIX}-m6-s5",
        topology,
        "s5",
        count=2,
        seed_docs=20000,
        rate=150,
        payload=1500,
    )
    for conn in fleet.conns:
        conn.reset()
        conn.coll.drop()
    client.admin.command("shardCollection", "s5.c0", key={"_id": "hashed"})
    client["s5"]["c1"].create_index("nested.n")
    client.admin.command("shardCollection", "s5.c1", key={"nested.n": 1})
    for conn in fleet.conns:
        h.seed(conn.coll, fleet.seed_docs, fleet.payload)
    client.admin.command("split", "s5.c1", middle={"nested.n": 10000})
    client.admin.command("moveChunk", "s5.c1", find={"nested.n": 15000}, to="shB")
    h.log(
        f"shard distribution c1: {[(s['shard'], s['count']) for s in client['s5']['c1'].aggregate([{'$collStats': {'count': {}}}])]}"
    )
    legacy = h.Conn(f"{h.PREFIX}-m6-s5-legacy", topology, "s5", "c1")
    legacy.reset()
    service = h.Service(
        "s5",
        [*fleet.ids, legacy.id],
        checkpoint_interval=2,
        service={"max_concurrent_content_syncs": 10},
    ).start(truncate_log=True)
    try:
        if "migrate_full_legacy" in steps:
            # A full sync that does not read the change stream, with chunks moving and writes: the stream from its start position repairs it.
            legacy.configure()
            for round_ in range(2):
                writer = h.Writer(legacy.coll, rate=150, seed=70 + round_, payload=1500)
                writer.ids = [d["_id"] for d in legacy.coll.find({}, {"_id": 1})]
                writer.start()
                migrator = Migrator(client)
                migrator.start()
                time.sleep(3)
                job = legacy.full_sync(expect=("completed", "error"))
                moves = migrator.stop()
                position = legacy.position()
                legacy.set_keep_alive(True)
                h.wait_for(
                    "streaming",
                    lambda: [
                        j
                        for j in legacy.jobs("streaming")
                        if j["status"] == "in_progress"
                    ],
                    240,
                )
                time.sleep(5)
                writer.stop()
                diff = h.wait_converged(legacy, 300, label="migrate_full_legacy")
                errors = [
                    (j["status"], (j.get("error") or "")[:160])
                    for j in legacy.jobs("streaming")
                    if j["status"] == "error"
                ]
                h.record(
                    "s5.migrate_full_legacy",
                    bool(diff and diff.ok)
                    and job["status"] == "completed"
                    and not errors,
                    round=round_,
                    full=job["status"],
                    position=str(position)[:120],
                    oracle=diff and diff.summary(),
                    streaming_errors=errors,
                    image=h.IMAGE,
                    **moves,
                )
                legacy.set_keep_alive(False)
                for j in legacy.jobs("streaming"):
                    if j["status"] in ("in_progress", "pending", "suspended"):
                        legacy.cancel(j["id"])
                time.sleep(8)
                # back to a connector that is not known to stream
                legacy.reset()
                legacy.configure()
        fleet.setup()
        if "baseline" in steps:
            fleet.start_writers()
            time.sleep(20)
            result("baseline", fleet)
        if "migrate" in steps:
            fleet.start_writers()
            migrator = Migrator(client)
            migrator.start()
            time.sleep(60)
            moves = migrator.stop()
            result("migrate", fleet, **moves)
        if "migrate_full" in steps:
            for round_ in range(3):
                fleet.start_writers()
                migrator = Migrator(client)
                migrator.start()
                time.sleep(3)
                jobs = {c.id: c.create_job("full") for c in fleet.conns}
                full = [
                    c.wait_job(jobs[c.id], ("completed", "error"), 900)
                    for c in fleet.conns
                ]
                moves = migrator.stop()
                time.sleep(5)
                result(
                    "migrate_full",
                    fleet,
                    round=round_,
                    positions=[str(c.position())[:60] for c in fleet.conns],
                    tail_resumes=service.log_count("opening it again"),
                    full=[
                        (
                            j["status"],
                            (j.get("error") or "")[:100],
                            j["indexed_document_count"],
                        )
                        for j in full
                    ],
                    **moves,
                )
        if "shard_down_stream" in steps:
            for round_, (how, seconds) in enumerate(
                (("pause", 20), ("kill", 20), ("pause", 90))
            ):
                fleet.start_writers()
                time.sleep(5)
                before = {c.id: h.es.count(index=c.index)["count"] for c in fleet.conns}
                name = topology.shards["shB"][0]
                docker(how, name)
                time.sleep(seconds)
                during = {c.id: h.es.count(index=c.index)["count"] for c in fleet.conns}
                jobs_during = {
                    c.id: [
                        (j["status"], (j.get("error") or "")[:100])
                        for j in c.jobs("streaming")
                    ]
                    for c in fleet.conns
                }
                docker("unpause" if how == "pause" else "start", name)
                time.sleep(20)
                h.log(
                    f"index counts before {before} during {during}; jobs during: {jobs_during}"
                )
                result(
                    "shard_down_stream",
                    fleet,
                    round=round_,
                    how=how,
                    seconds=seconds,
                    counts_before=before,
                    counts_during=during,
                )
        if "shard_down_full" in steps:
            name = topology.shards["shB"][0]
            before = {c.id: h.es.count(index=c.index)["count"] for c in fleet.conns}
            docker("kill", name)
            time.sleep(3)
            jobs = {c.id: c.create_job("full") for c in fleet.conns}
            full = [
                c.wait_job(jobs[c.id], ("completed", "error"), 600) for c in fleet.conns
            ]
            for c in fleet.conns:
                h.es.indices.refresh(index=c.index)
            after = {c.id: h.es.count(index=c.index)["count"] for c in fleet.conns}
            docker("start", name)
            statuses = [
                (
                    j["status"],
                    (j.get("error") or "")[:160],
                    j.get("deleted_document_count"),
                )
                for j in full
            ]
            h.log(
                f"full sync with a shard down: {statuses}; index counts before {before} after {after}"
            )
            safe = all(j["status"] == "error" for j in full) and before == after
            h.record(
                "s5.shard_down_full.no_delete",
                safe,
                full=statuses,
                counts_before=before,
                counts_after=after,
            )
            time.sleep(30)
            fleet.start_writers()
            time.sleep(10)
            result("shard_down_full.recovery", fleet, timeout=420)
        if "mongos_restart" in steps:
            fleet.start_writers()
            time.sleep(5)
            docker("restart", f"{topology.name}-mongos")
            time.sleep(25)
            result("mongos_restart", fleet)
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
