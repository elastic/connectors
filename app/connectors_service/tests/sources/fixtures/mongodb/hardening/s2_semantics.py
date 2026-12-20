#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Ladder step 2: change stream semantics on a single-member replica set.

    python s2_semantics.py [step ...]

`main` steps share one streaming connector; every step ends with the oracle. The other steps use their own collection.
"""

import sys
import time

import harness as h
from bson import ObjectId
from pymongo import DeleteOne, InsertOne, ReplaceOne, UpdateOne
from pymongo.errors import PyMongoError

PORT = h.port(14)


def storm(conn):
    coll = conn.coll
    doc_id = ObjectId()
    coll.insert_one({"_id": doc_id, "v": 0})
    for _ in range(0, 20000, 1000):
        coll.bulk_write(
            [UpdateOne({"_id": doc_id}, {"$inc": {"v": 1}}) for _ in range(1000)]
        )
    coll.update_many({}, {"$inc": {"bulk": 1}})


def insert_delete(conn):
    coll = conn.coll
    ops = []
    for i in range(3000):
        doc_id = ObjectId()
        ops.append(InsertOne({"_id": doc_id, "n": i}))
        if i % 3 == 0:
            ops.append(UpdateOne({"_id": doc_id}, {"$set": {"u": 1}}))
        ops.append(DeleteOne({"_id": doc_id}))
    coll.bulk_write(ops, ordered=True)


def flap(conn):
    """The same ids are deleted and inserted again and again, half of them end deleted."""
    coll = conn.coll
    ids = [f"flap-{i}" for i in range(200)]
    coll.insert_many([{"_id": i, "round": -1} for i in ids])
    for round_ in range(40):
        ops = []
        for n, i in enumerate(ids):
            ops.append(DeleteOne({"_id": i}))
            if round_ < 39 or n % 2:
                ops.append(InsertOne({"_id": i, "round": round_}))
        coll.bulk_write(ops, ordered=True)


def replace(conn):
    coll = conn.coll
    ids = [d["_id"] for d in coll.find({}, {"_id": 1}).limit(2000)]
    coll.bulk_write(
        [
            ReplaceOne({"_id": i}, {"replaced": n, "only": "this"})
            for n, i in enumerate(ids)
        ]
    )
    coll.update_many(
        {"replaced": {"$exists": True}},
        {"$unset": {"only": ""}, "$rename": {"replaced": "renamed"}},
    )


def transactions(conn):
    coll = conn.coll
    client = conn.topology.client
    ids = [d["_id"] for d in coll.find({}, {"_id": 1}).limit(300)]
    with client.start_session() as s:
        with s.start_transaction():
            coll.insert_many(
                [{"_id": f"txn-{i}", "t": 1} for i in range(100)], session=s
            )
            coll.update_many(
                {"_id": {"$in": ids[:100]}}, {"$set": {"txn": "committed"}}, session=s
            )
            coll.delete_many({"_id": {"$in": ids[100:150]}}, session=s)
            # the same document twice in one transaction
            coll.update_one({"_id": "txn-0"}, {"$set": {"t": 2}}, session=s)
            coll.delete_one({"_id": "txn-1"}, session=s)
    with client.start_session() as s:
        s.start_transaction()
        coll.insert_many([{"_id": f"aborted-{i}"} for i in range(100)], session=s)
        coll.update_many(
            {"_id": {"$in": ids[150:250]}}, {"$set": {"txn": "aborted"}}, session=s
        )
        coll.delete_many({"_id": {"$in": ids[250:300]}}, session=s)
        s.abort_transaction()
    # more than 16 MB of oplog in one transaction
    with client.start_session() as s:
        with s.start_transaction():
            coll.insert_many(
                [{"_id": f"bigtxn-{i}", "pad": "p" * 1_000_000} for i in range(40)],
                session=s,
            )
            coll.update_many(
                {"_id": {"$regex": "^bigtxn-"}}, {"$set": {"after": True}}, session=s
            )


def big_event(conn):
    """An update whose event (description plus looked up document) is over 16 MB."""
    coll = conn.coll
    coll.insert_one({"_id": "big-event", "a": "a" * 8_300_000, "b": "b" * 100})
    coll.update_one({"_id": "big-event"}, {"$set": {"b": "c" * 8_300_000}})
    coll.insert_one({"_id": "after-big-event", "ok": True})


def near_limit_doc(conn):
    coll = conn.coll
    coll.insert_one({"_id": "near-16mb", "pad": "x" * (16 * 1024 * 1024 - 300)})
    coll.update_one({"_id": "near-16mb"}, {"$set": {"small": 1}})
    coll.insert_one({"_id": "after-near-16mb", "ok": True})


# Documents over `elasticsearch.bulk.max_text_document_size`, which the service drops and records. They stay in the collection for the later steps.
TOO_LARGE = {"near_limit_doc": ["near-16mb"], "big_event": ["big-event", "near-16mb"]}

MAIN_STEPS = {
    "storm": storm, "insert_delete": insert_delete, "flap": flap, "replace": replace,
    "transactions": transactions, "near_limit_doc": near_limit_doc, "big_event": big_event,
}  # fmt: skip


def run_main(topology, service_factory, steps):
    conn = h.Conn(f"{h.PREFIX}-s2-main", topology, "s2", "main")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 5000)
    service = service_factory([conn.id])
    try:
        conn.configure(streaming=True)
        conn.full_sync()
        job_id = conn.start_streaming()
        for name in steps:
            started = time.monotonic()
            MAIN_STEPS[name](conn)
            h.log(f"{name}: writes done after {time.monotonic() - started:.1f}s")
            dropped = [
                i
                for i in TOO_LARGE.get(name, [])
                if conn.coll.count_documents({"_id": i})
            ]
            if dropped:
                # The oracle never converges on a document that is dropped, so this waits until only those differ.
                deadline = time.monotonic() + 180
                while True:
                    diff = h.check(conn)
                    if diff.missing == sorted(dropped) or time.monotonic() > deadline:
                        break
                    time.sleep(1)
                h.log(f"{conn.id} {name}: {diff}")
            else:
                diff = h.wait_converged(conn, 180, label=name)
            as_documented = diff.missing == sorted(dropped) and not (
                diff.resurrected or diff.stale or diff.duplicate
            )
            job = conn.job(job_id)
            if job["status"] != "in_progress":
                active = [
                    j
                    for j in conn.jobs("streaming")
                    if j["status"] in ("in_progress", "pending", "suspended")
                ]
                h.log(
                    f"streaming job is {job['status']}: {job.get('error')}; active jobs now: {len(active)}"
                )
            h.record(f"s2.{name}", as_documented and job["status"] == "in_progress", diff=diff.summary(), dropped=dropped, job=job["status"], error=(job.get("error") or "")[:300],
                     seconds=round(time.monotonic() - started, 1), rejected=job.get("rejected_document_count"))  # fmt: skip
            if job["status"] != "in_progress":
                # get back to a clean state for the next step
                conn.full_sync()
                job_id = conn.start_streaming()
    finally:
        service.stop()


def special_collections(topology, service_factory):
    """Capped, time series and view collections: what do full sync and streaming do?"""
    db = topology.client["s2"]
    for name in ("capped", "ts", "view", "viewsrc"):
        db.drop_collection(name)
    db.create_collection("capped", capped=True, size=64 * 1024, max=100)
    db.create_collection("ts", timeseries={"timeField": "at", "metaField": "m"})
    db["viewsrc"].insert_many(
        [{"_id": i, "keep": i % 2 == 0, "n": i} for i in range(100)]
    )
    db.create_collection(
        "view", viewOn="viewsrc", pipeline=[{"$match": {"keep": True}}]
    )
    import datetime as dt

    db["capped"].insert_many([{"_id": i, "n": i} for i in range(50)])
    db["ts"].insert_many(
        [
            {"at": dt.datetime(2024, 1, 1, 0, 0, i % 60), "m": i % 3, "val": i}
            for i in range(100)
        ]
    )
    conns = {
        name: h.Conn(f"{h.PREFIX}-s2-{name}", topology, "s2", name)
        for name in ("capped", "ts", "view")
    }
    for conn in conns.values():
        conn.reset()
    service = service_factory([c.id for c in conns.values()])
    try:
        for name, conn in conns.items():
            try:
                conn.configure(streaming=True)
                job = conn.full_sync(expect=("completed", "error"))
            except (TimeoutError, AssertionError) as e:
                h.record(f"s2.{name}.full", False, error=str(e)[:300])
                continue
            diff = h.check(conn)
            h.log(
                f"{name}: full {job['status']} {job.get('error')} | {diff} | position {conn.position()}"
            )
            h.record(
                f"s2.{name}.full",
                job["status"] == "completed" and diff.ok,
                job=job["status"],
                error=(job.get("error") or "")[:300],
                diff=diff.summary(),
            )
            if job["status"] != "completed":
                continue
            job_id = conn.create_job("streaming")
            try:
                conn.wait_job(job_id, ("in_progress", "error"), 60)
            except TimeoutError:
                h.log(
                    f"{name}: the streaming job did not start: {conn.job(job_id)['streams']}"
                )
            time.sleep(4)
            if name == "capped":
                # the cap removes the oldest documents without delete events
                db["capped"].insert_many([{"_id": i, "n": i} for i in range(50, 400)])
            elif name == "ts":
                db["ts"].insert_many(
                    [
                        {
                            "at": dt.datetime(2024, 1, 2, 0, 0, i % 60),
                            "m": i % 3,
                            "val": i,
                        }
                        for i in range(50)
                    ]
                )
            else:
                db["viewsrc"].insert_many(
                    [{"_id": i, "keep": i % 2 == 0, "n": i} for i in range(100, 150)]
                )
                db["viewsrc"].delete_many({"_id": {"$lt": 20}})
            time.sleep(15)
            diff = h.wait_converged(conn, 20, label=f"{name} streaming")
            job = conn.job(job_id)
            h.log(
                f"{name}: streaming {job['status']} {job.get('error')} position {conn.position()}"
            )
            if name == "capped":
                passed = job["status"] == "in_progress" and diff.ok
            else:
                # MongoDB opens no change stream on a view or a time series collection: the catalog offers a full sync only and the job waits.
                catalog = (conn.doc().get("catalog") or {}).get("streams") or []
                passed = (
                    job["status"] == "pending"
                    and all(
                        s.get("snapshot") == "pending" for s in job["streams"].values()
                    )
                    and not [
                        e
                        for e in job.get("events") or []
                        if e.get("to") == "in_progress"
                    ]
                    and [c.get("supported_sync_modes") for c in catalog] == [["full"]]
                    and conn.position()[0]["state"] is None
                )
            h.record(
                f"s2.{name}.streaming",
                passed,
                job=job["status"],
                error=(job.get("error") or "")[:300],
                diff=diff.summary(),
            )
    finally:
        service.stop()


def invalidations(topology, service_factory):
    """rename, drop, drop database, rename onto the collection: resync required, no loop, and a full sync recovers."""
    kinds = ("rename", "drop", "dropdb", "rename_onto", "drop_recreate_down")
    conns = {
        k: h.Conn(
            f"{h.PREFIX}-s2-inv-{k.replace('_', '-')}",
            topology,
            f"s2inv_{k}" if k == "dropdb" else "s2",
            f"inv_{k}",
        )
        for k in kinds
    }
    for conn in conns.values():
        conn.reset()
        conn.coll.drop()
        h.seed(conn.coll, 500)
    service = service_factory([c.id for c in conns.values()])
    try:
        jobs = {}
        for conn in conns.values():
            conn.configure(streaming=True)
            conn.full_sync()
        for k, conn in conns.items():
            jobs[k] = h.wait_for(
                f"{k} streaming job",
                lambda c=conn: [
                    j["id"] for j in c.jobs("streaming") if j["status"] == "in_progress"
                ],
                120,
            )[0]
        db = topology.client["s2"]
        conns["rename"].coll.rename("inv_rename_moved", dropTarget=True)
        conns["drop"].coll.drop()
        topology.client.drop_database("s2inv_dropdb")
        db["inv_other"].drop()
        db["inv_other"].insert_many(
            [{"_id": f"other-{i}", "from": "other"} for i in range(50)]
        )
        db["inv_other"].rename("inv_rename_onto", dropTarget=True)
        for k in ("rename", "drop", "dropdb", "rename_onto"):
            conn = conns[k]
            job = conn.wait_job(jobs[k], ("error", "canceled", "suspended"), 120)
            time.sleep(25)  # several scheduler passes
            streaming = conn.jobs("streaming")
            # The one job has to stay failed until a full sync, a job that is started again and again counts its restarts.
            waits = (
                len(streaming) == 1
                and streaming[0]["status"] == "error"
                and (streaming[0].get("restart") or {}).get("count")
                == (job.get("restart") or {}).get("count")
            )
            diff = h.check(conn)
            h.log(
                f"{k}: job {job['status']} {job.get('error')} | streaming jobs {[(j['status']) for j in streaming]} | position {conn.position()} | {diff}"
            )
            no_loop = waits
            # A full sync has to bring the index back in line and streaming has to start again by itself.
            if k in ("rename", "drop", "dropdb"):
                conn.coll.insert_many([{"_id": f"recreated-{i}"} for i in range(20)])
            full = conn.full_sync(expect=("completed", "error"))
            restarted = None
            try:
                restarted = h.wait_for(
                    "streaming restart",
                    lambda c=conn: [
                        j for j in c.jobs("streaming") if j["status"] == "in_progress"
                    ],
                    90,
                )
            except TimeoutError:
                pass
            conn.coll.insert_one({"_id": "after-recovery"})
            after = h.wait_converged(conn, 60, label=f"{k} after recovery")
            h.record(f"s2.invalidate.{k}", job["status"] == "error" and "Run a full sync" in (job.get("error") or "") and no_loop and full["status"] == "completed" and bool(restarted) and after.ok,
                     job=job["status"], error=(job.get("error") or "")[:200], streaming_jobs=len(streaming), full=full["status"], full_error=full.get("error"), restarted=bool(restarted), after=after.summary())  # fmt: skip

        # drop and recreate while the service is down: the resume token is from the old incarnation
        k = "drop_recreate_down"
        conn = conns[k]
        service.stop()
        conn.coll.drop()
        conn.coll.insert_many(
            [{"_id": f"new-{i}", "incarnation": 2} for i in range(100)]
        )
        service.start()
        time.sleep(40)
        streaming = conn.jobs("streaming")
        diff = h.check(conn)
        h.log(
            f"{k}: streaming jobs {[(j['status'], (j.get('error') or '')[:80]) for j in streaming]} | {diff}"
        )
        full = conn.full_sync(expect=("completed", "error"))
        after = h.wait_converged(conn, 60, label=f"{k} after full")
        h.record(
            f"s2.invalidate.{k}",
            any(j["status"] == "error" for j in streaming)
            and len(streaming) == 1
            and after.ok,
            streaming=[j["status"] for j in streaming],
            before_full=diff.summary(),
            after=after.summary(),
        )
    finally:
        service.stop()


def ttl(topology, service_factory):
    conn = h.Conn(f"{h.PREFIX}-s2-ttl", topology, "s2", "ttl")
    conn.reset()
    conn.coll.drop()
    import datetime as dt

    topology.client.admin.command("setParameter", 1, ttlMonitorSleepSecs=5)
    conn.coll.create_index("at", expireAfterSeconds=20)
    conn.coll.insert_many(
        [{"_id": i, "at": dt.datetime.now(dt.timezone.utc)} for i in range(500)]
    )
    conn.coll.insert_many([{"_id": f"keep-{i}"} for i in range(50)])
    service = service_factory([conn.id])
    try:
        conn.configure(streaming=True)
        conn.full_sync()
        conn.start_streaming()
        h.wait_for("ttl deletes", lambda: conn.coll.count_documents({}) == 50, 120)
        diff = h.wait_converged(conn, 60, label="ttl")
        h.record("s2.ttl", diff.ok, diff=diff.summary())
    finally:
        service.stop()


def main():
    steps = [a for a in sys.argv[1:] if not a.startswith("--")] or [
        *MAIN_STEPS,
        "special",
        "invalidations",
        "ttl",
    ]
    topology = h.start_single(f"{h.PREFIX}-mongo-s2", PORT)

    def service_factory(ids):
        return h.Service(
            "s2",
            ids,
            service={"max_concurrent_content_syncs": 10},
            log_level=__import__("os").environ.get("S2_LOG", "INFO"),
        ).start(truncate_log=True)

    main_steps = [s for s in steps if s in MAIN_STEPS]
    try:
        if main_steps:
            run_main(topology, service_factory, main_steps)
        if "special" in steps:
            special_collections(topology, service_factory)
        if "invalidations" in steps:
            invalidations(topology, service_factory)
        if "ttl" in steps:
            ttl(topology, service_factory)
    except PyMongoError as e:
        h.log(f"MongoDB error in scenario: {e}")
        raise
    finally:
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
