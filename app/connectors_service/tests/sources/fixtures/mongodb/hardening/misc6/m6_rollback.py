#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Writes the connector read are rolled back.

    python m6_rollback.py [legacy] [tail] [majority] [stream]

Three-member replica set with an election timeout of 3 minutes. Both secondaries are killed, the primary accepts w:1 writes
that never replicate (50 inserts, 50 updates, 50 deletes). The connector reads them (full sync) or must not see them (stream,
readConcernLevel=majority). Then the primary is frozen, the others elect a primary and take writes, the old primary rejoins and
rolls its writes back.
"""

import sys
import time

import harness as h
from pymongo import MongoClient
from pymongo.write_concern import WriteConcern


def docker(*a):
    return h.sh("docker", *a, check=False)


def state_of(topology, port):
    for p in topology.members.values():
        try:
            c = MongoClient(
                f"mongodb://localhost:{p}/?directConnection=true",
                serverSelectionTimeoutMS=1500,
            )
            for m in c.admin.command("replSetGetStatus")["members"]:
                if m["name"].endswith(str(port)):
                    return m["stateStr"]
        except Exception:
            continue


def partition_writes(topology, conn, primary):
    """Freezes the secondaries and writes to the primary alone. Returns the ids by kind."""
    secondaries = [n for n in topology.members if n != primary[0]]
    # A frozen secondary still receives the oplog in its socket buffer, a killed one does not.
    for s in secondaries:
        docker("kill", s)
    time.sleep(1)
    alone = MongoClient(f"mongodb://localhost:{primary[1]}/?directConnection=true")[
        conn.database
    ].get_collection(conn.collection_name, write_concern=WriteConcern(w=1))
    ids = [d["_id"] for d in alone.find({}, {"_id": 1}).sort("_id", -1).limit(100)]
    updated, deleted = ids[:50], ids[50:]
    alone.update_many(
        {"_id": {"$in": updated}}, {"$set": {"name": "rolled back update", "v": 777}}
    )
    alone.delete_many({"_id": {"$in": deleted}})
    inserted = [f"rolledback-{i}" for i in range(50)]
    alone.insert_many(
        [{"_id": i, "name": "rolled back insert", "v": 1} for i in inserted]
    )
    return secondaries, {
        "inserted": inserted,
        "updated": [str(i) for i in updated],
        "deleted": [str(i) for i in deleted],
    }


def fail_over_and_roll_back(topology, conn, primary, secondaries):
    docker("pause", primary[0])
    for s in secondaries:
        docker("start", s)
    new = secondaries[0]
    for _ in range(40):
        r = h.mongosh(
            new,
            topology.members[new],
            "try { printjson(db.adminCommand({replSetStepUp: 1}).ok) } catch (e) { print(e) }; sleep(1500); print(db.hello().isWritablePrimary)",
            check=False,
        )
        if "true" in r.stdout:
            break
        time.sleep(2)
    client = MongoClient(topology.write_url, serverSelectionTimeoutMS=60000)
    client[conn.database][conn.collection_name].insert_many(
        [
            {"_id": f"after-failover-{time.time()}-{i}", "name": "new primary", "v": 2}
            for i in range(20)
        ]
    )
    docker("unpause", primary[0])
    h.wait_for(
        "the old primary to be a secondary again",
        lambda: state_of(topology, primary[1]) == "SECONDARY",
        300,
        2,
    )
    r = docker(
        "exec",
        primary[0],
        "bash",
        "-c",
        "ls -R /data/db/rollback 2>/dev/null | head -5",
    )
    return r.stdout.strip()[:200]


def in_index(conn, groups):
    if not h.es.indices.exists(index=conn.index):
        return {
            "inserted_present": 0,
            "updated_with_rolled_back_value": 0,
            "deleted_missing": 0,
        }
    h.es.indices.refresh(index=conn.index)
    docs = {}
    for kind, ids in groups.items():
        found = h.es.mget(index=conn.index, ids=ids)["docs"]
        docs[kind] = [d for d in found if d.get("found")]
    return {
        "inserted_present": len(docs["inserted"]),
        "updated_with_rolled_back_value": sum(
            d["_source"].get("v") == 777 for d in docs["updated"]
        ),
        "deleted_missing": len(groups["deleted"]) - len(docs["deleted"]),
    }


def main():
    steps = [a for a in sys.argv[1:] if not a.startswith("--")] or [
        "legacy",
        "tail",
        "majority",
        "stream",
    ]
    topology = h.start_rs3(prefix=f"{h.PREFIX}-m6-rb")
    primary = h.wait_for("a primary", lambda: h.primary_of(topology), 120)
    h.mongosh(
        primary[0],
        primary[1],
        "c = rs.conf(); c.settings = c.settings || {}; c.settings.electionTimeoutMillis = 180000; printjson(rs.reconfig(c))",
    )
    ids = [f"{h.PREFIX}-m6-rb-{s}" for s in steps]
    service = h.Service(
        "rb", ids, checkpoint_interval=2, service={"max_concurrent_content_syncs": 10}
    ).start(truncate_log=True)
    try:
        for step in steps:
            primary = h.wait_for("a primary", lambda: h.primary_of(topology), 300)
            h.wait_for(
                "all members up",
                lambda: all(
                    state_of(topology, p) in ("PRIMARY", "SECONDARY")
                    for p in topology.members.values()
                ),
                300,
                2,
            )
            conn = h.Conn(f"{h.PREFIX}-m6-rb-{step}", topology, "rb", step)
            conn.reset()
            conn.coll.drop()
            h.seed(conn.coll, 20000, payload=200)
            if step == "majority":
                conn.topology = h.Topology(
                    "rbm", topology.url + "&readConcernLevel=majority", [], direct=False
                )
                conn.topology.client = topology.client
            conn.configure()
            if step in ("tail", "stream"):
                conn.select("streaming")
            if step == "stream":
                conn.full_sync()
                conn.set_keep_alive(True)
                h.wait_for(
                    "streaming",
                    lambda conn=conn: [
                        j
                        for j in conn.jobs("streaming")
                        if j["status"] == "in_progress"
                    ],
                    180,
                )
                conn.coll.update_many(
                    {"nested.n": {"$lt": 30}}, {"$set": {"touched": 1}}
                )
                h.wait_converged(conn, 60, label="stream before")
            secondaries, groups = partition_writes(topology, conn, primary)
            job = None
            job_id = None
            if step == "stream":
                time.sleep(10)
            elif step == "majority":
                # A majority read waits for the writes before it to be replicated, which they never are.
                job_id = conn.create_job("full")
                time.sleep(25)
                job = conn.job(job_id)
                h.log(
                    f"majority: full sync on the partitioned primary is {job['status']} after 25 s"
                )
            else:
                started = time.monotonic()
                job = conn.full_sync(timeout=170, expect=("completed", "error"))
                h.log(
                    f"{step}: full sync on the partitioned primary {job['status']} in {time.monotonic() - started:.0f}s {(job.get('error') or '')[:200]}"
                )
            read = in_index(conn, groups)
            h.log(
                f"{step}: unreplicated writes in the index before the rollback: {read}"
            )
            rollback_files = fail_over_and_roll_back(
                topology, conn, primary, secondaries
            )
            if job_id is not None:
                job = conn.wait_job(job_id, ("completed", "error", "canceled"), 600)
                h.log(
                    f"majority: full sync {job['status']} after the failover {(job.get('error') or '')[:200]}"
                )
            after = in_index(conn, groups)
            if step == "majority":
                # what counts is what the sync read: after the rollback the deleted documents are back and belong in the index
                read = dict(
                    after,
                    deleted_missing=0
                    if after["deleted_missing"] == 0
                    else after["deleted_missing"],
                )
            diff0 = h.check(conn)
            h.log(
                f"{step}: after the rollback {after}, oracle {diff0}, rollback files {rollback_files!r}"
            )
            # the stream
            conn.set_keep_alive(True)
            streaming = True
            try:
                h.wait_for(
                    "streaming",
                    lambda conn=conn: [
                        j
                        for j in conn.jobs("streaming")
                        if j["status"] == "in_progress"
                    ],
                    240,
                )
            except TimeoutError:
                streaming = False
            time.sleep(30)
            by_stream = in_index(conn, groups)
            diff1 = h.check(conn)
            errors = [
                (j["status"], (j.get("error") or "")[:200])
                for j in conn.jobs("streaming")
                if j["status"] == "error"
            ]
            h.log(
                f"{step}: after 30 s of streaming {by_stream}, oracle {diff1}, errors {errors}"
            )
            full = conn.full_sync(expect=("completed", "error"), timeout=600)
            time.sleep(5)
            diff2 = h.wait_converged(
                conn, 120, label=f"{step} after the next full sync"
            )
            expect_read = step in ("legacy", "tail")
            got_read = (
                read["inserted_present"] > 0
                or read["updated_with_rolled_back_value"] > 0
                or read["deleted_missing"] > 0
            )
            passed = (
                bool(diff2 and diff2.ok)
                and (got_read == expect_read)
                and (expect_read or diff1.ok)
            )
            h.record(
                f"m6.rollback.{step}",
                passed,
                full_on_partitioned_primary=job and job["status"],
                read_before_rollback=read,
                after_rollback=after,
                oracle_after_rollback=diff0.summary(),
                after_streaming=by_stream,
                oracle_after_streaming=diff1.summary(),
                streaming=streaming,
                streaming_errors=errors,
                next_full=full["status"],
                oracle_after_full=diff2 and diff2.summary(),
                rollback_files=rollback_files,
                position=conn.position(),
            )
            conn.set_keep_alive(False)
            for j in conn.jobs("streaming"):
                if j["status"] in ("in_progress", "pending", "suspended"):
                    conn.cancel(j["id"])
            time.sleep(6)
    finally:
        for n in topology.members:
            docker("unpause", n)
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


main()
