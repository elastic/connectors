#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Ladder steps 3 and 6: lost oplog history, sync rules and configuration changes combined with streaming.

    python s8_misc.py [step ...]

Steps: oplog, advanced_rules, incremental, basic_rules, config_change. Each ends with the oracle.
"""

import sys
import time

import harness as h

PORT = h.port(31)


def streaming_jobs(conn):
    return [(j["status"], (j.get("error") or "")[:140]) for j in conn.jobs("streaming")]


def active(conn):
    return [
        j
        for j in conn.jobs("streaming")
        if j["status"] in ("pending", "in_progress", "suspended", "canceling")
    ]


def oplog():
    """The service is down while the oplog rolls over the saved resume token."""
    # Without the parameter the server keeps five minutes of history whatever the size of the oplog.
    topology = h.start_single(
        f"{h.PREFIX}-mongo-s8-oplog",
        PORT + 1,
        oplog_mb=50,
        args=("--setParameter", "minSnapshotHistoryWindowInSeconds=1"),
    )
    conn = h.Conn(f"{h.PREFIX}-s8-oplog", topology, "s8", "oplog")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 2000)
    service = h.Service("s8", [conn.id]).start(truncate_log=True)
    try:
        conn.configure(streaming=True)
        conn.full_sync()
        h.wait_for(
            "streaming",
            lambda: [j for j in conn.jobs("streaming") if j["status"] == "in_progress"],
            120,
        )
        conn.coll.insert_one({"_id": "before-stop"})
        h.wait_converged(conn, 60, label="before the stop")
        service.stop()
        first = topology.client["local"]["oplog.rs"].find_one(sort=[("$natural", 1)])[
            "ts"
        ]
        filler = topology.client["s8"]["filler"]
        pad = "x" * 1_000_000
        written = 0
        while (
            topology.client["local"]["oplog.rs"].find_one(sort=[("$natural", 1)])["ts"]
            == first
            or written < 100
        ):
            filler.insert_many([{"pad": pad} for _ in range(10)])
            filler.delete_many({})
            written += 10
            time.sleep(0.5)
            if written > 1500:
                break
        h.log(
            f"wrote {written} MB of oplog, first entry moved: {topology.client['local']['oplog.rs'].find_one(sort=[('$natural', 1)])['ts'] != first}"
        )
        conn.coll.insert_many([{"_id": f"while-down-{i}"} for i in range(50)])
        conn.coll.delete_one({"_id": "before-stop"})
        service.start()
        time.sleep(60)
        jobs = streaming_jobs(conn)
        diff = h.check(conn)
        h.log(
            f"after restart: streaming jobs {jobs} | position {conn.position()} | {diff}"
        )
        lost = any(
            j["status"] == "error" and "Run a full sync" in (j.get("error") or "")
            for j in conn.jobs("streaming")
        )
        full = conn.full_sync(expect=("completed", "error"))
        restarted = None
        try:
            restarted = h.wait_for(
                "streaming restart",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                120,
            )
        except TimeoutError:
            pass
        conn.coll.insert_one({"_id": "after-recovery"})
        after = h.wait_converged(conn, 60, label="after the full sync")
        h.record("s8.oplog_history_lost", lost and len(jobs) == 1 and full["status"] == "completed" and bool(restarted) and after.ok,
                 jobs=jobs, before_full=diff.summary(), full=full["status"], restarted=bool(restarted), after=after.summary())  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


def standalone():
    """A server that is no replica set: full syncs work, streaming says why it can't."""
    topology = h.start_standalone()
    conn = h.Conn(f"{h.PREFIX}-s8-standalone", topology, "s8", "standalone")
    conn.reset()
    conn.coll.drop()
    conn.coll.insert_many([{"_id": i, "v": i} for i in range(300)])
    service = h.Service("s8sa", [conn.id]).start(truncate_log=True)
    try:
        conn.configure()
        full = conn.full_sync(expect=("completed", "error"))
        diff = h.check(conn)
        job_id = conn.create_job("streaming")
        time.sleep(30)
        # A full sync on a standalone server stores no position, so the job has nothing to start from and waits.
        job = conn.job(job_id)
        waiting = job["status"] == "pending" and all(
            s.get("snapshot") == "pending" for s in job["streams"].values()
        )
        ran = [e for e in job.get("events") or [] if e.get("to") == "in_progress"]
        conn.coll.delete_many({"_id": {"$lt": 50}})
        second = conn.full_sync(expect=("completed", "error"))
        after = h.check(conn)
        catalog = (conn.doc().get("catalog") or {}).get("streams") or []
        modes = catalog[0].get("supported_sync_modes") if catalog else None
        h.log(
            f"standalone: full {full['status']} {full.get('error')}, position {conn.position()}, streaming {job['status']} {job.get('error')}, jobs {streaming_jobs(conn)}, modes {modes}"
        )
        h.record("s8.standalone", full["status"] == "completed" and diff.ok and second["status"] == "completed" and after.ok and waiting and not ran and modes == ["full"] and conn.job(job_id)["status"] == "pending",
                 full=full["status"], full_error=full.get("error"), streaming=job["status"], streams=job["streams"], ran=ran, modes=modes, diff=after.summary())  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


def shared(steps):
    topology = h.start_single(f"{h.PREFIX}-mongo-s8", PORT)
    names = [s for s in steps if s not in ("oplog", "standalone")]
    conns = {
        name: h.Conn(f"{h.PREFIX}-s8-{name.replace('_', '-')}", topology, "s8", name)
        for name in names
    }
    for conn in conns.values():
        conn.reset()
        conn.coll.drop()
        conn.coll.insert_many(
            [
                {"_id": i, "v": i, "group": "a" if i % 2 else "b", "name": f"n{i}"}
                for i in range(1, 201)
            ]
        )
    service = h.Service(
        "s8",
        [c.id for c in conns.values()],
        service={"max_concurrent_content_syncs": 10},
    ).start(truncate_log=True)
    try:
        for conn in conns.values():
            conn.configure(wait=False)
        for conn in conns.values():
            conn.wait_connected()
        for name, conn in conns.items():
            # The stream starts from the first full sync that completes while streaming is on.
            if name != "advanced_rules":
                conn.set_keep_alive(True)

        if "advanced_rules" in conns:
            conn = conns["advanced_rules"]
            query = {"group": "a"}
            conn.set_filtering(advanced={"find": {"filter": query}})
            time.sleep(8)
            full = conn.full_sync(expect=("completed", "error"))
            diff = h.check(conn, query=query)
            h.log(
                f"advanced rule full sync: {full['status']} {full.get('error')} | {diff} | position {conn.position()}"
            )
            conn.set_keep_alive(True)
            time.sleep(45)
            jobs = streaming_jobs(conn)
            job = conn.streaming_job() or {}
            ran = [e for e in job.get("events") or [] if e.get("to") == "in_progress"]
            restarts = (job.get("restart") or {}).get("count") or 0
            conn.coll.insert_many(
                [{"_id": 1000, "group": "a"}, {"_id": 1001, "group": "b"}]
            )
            conn.coll.update_one({"_id": 1}, {"$set": {"group": "b"}})
            time.sleep(10)
            after = h.check(conn, query=query)
            h.log(f"advanced rule with the streaming flag: jobs {jobs} | {after}")
            h.record(
                "s8.advanced_rules.no_streaming_loop",
                full["status"] == "completed" and diff.ok and not ran and restarts == 0,
                full=full["status"],
                jobs=jobs,
                ran=ran,
                restarts=restarts,
                after_changes=after.summary(),
            )
            # Without the rule a full sync has to bring everything back and streaming has to start.
            conn.set_filtering()
            time.sleep(8)
            conn.full_sync()
            restarted = h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                180,
            )
            conn.coll.insert_one({"_id": 1002, "group": "b"})
            final = h.wait_converged(conn, 60, label="rule removed")
            h.record(
                "s8.advanced_rules.removed",
                final.ok and bool(restarted),
                diff=final.summary(),
            )

        if "incremental" in conns:
            conn = conns["incremental"]
            conn.full_sync()
            job_id = conn.start_streaming()
            assert conn.job(job_id)["status"] == "in_progress", conn.job(job_id)
            incremental = conn.create_job("incremental")
            ended = conn.wait_job(incremental, ("completed", "error", "canceled"), 180)
            conn.coll.insert_one({"_id": 2000})
            resumed = h.wait_for(
                "streaming again",
                lambda: conn.job(job_id)["status"] == "in_progress",
                120,
            )
            diff = h.wait_converged(conn, 60, label="after an incremental job")
            h.log(f"incremental job: {ended['status']} {ended.get('error')}")
            h.record(
                "s8.incremental",
                ended["status"] == "error" and diff.ok and resumed,
                incremental=ended["status"],
                error=(ended.get("error") or "")[:120],
                diff=diff.summary(),
            )

        if "basic_rules" in conns:
            conn = conns["basic_rules"]
            rule = {"id": "r1", "policy": "exclude", "field": "group", "rule": "equals", "value": "b", "order": 0,
                    "created_at": "2024-01-01T00:00:00Z", "updated_at": "2024-01-01T00:00:00Z"}  # fmt: skip
            conn.set_filtering(rules=[rule])
            time.sleep(8)
            conn.full_sync()
            query = {"group": {"$ne": "b"}}
            first = h.check(conn, query=query)
            conn.set_keep_alive(True)
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                120,
            )
            conn.coll.update_many({"_id": {"$lte": 20}}, {"$set": {"group": "b"}})
            conn.coll.update_many({"_id": {"$gt": 180}}, {"$set": {"group": "a"}})
            conn.coll.insert_many(
                [{"_id": 3000, "group": "a"}, {"_id": 3001, "group": "b"}]
            )
            diff = h.wait_converged(
                conn, 60, query=query, label="basic rule while streaming"
            )
            h.record(
                "s8.basic_rules",
                first.ok and diff.ok,
                after_full=first.summary(),
                after_changes=diff.summary(),
            )
            # The rule is removed while the streaming job runs.
            conn.set_filtering()
            time.sleep(25)
            conn.coll.update_many({"_id": {"$lte": 20}}, {"$set": {"touched": True}})
            time.sleep(15)
            changed = h.check(conn, query={"$or": [query, {"_id": {"$lte": 20}}]})
            h.log(
                f"rule removed while streaming, the 20 touched documents should be indexed now: {changed} | jobs {streaming_jobs(conn)}"
            )
            h.record(
                "s8.basic_rules.changed_while_streaming",
                changed.ok,
                diff=changed.summary(),
                jobs=streaming_jobs(conn),
            )

        if "config_change" in conns:
            conn = conns["config_change"]
            other = topology.client["s8"]["config_change_other"]
            other.drop()
            other.insert_many(
                [{"_id": f"other-{i}", "from": "other"} for i in range(50)]
            )
            conn.full_sync()
            conn.set_keep_alive(True)
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                120,
            )
            h.api(
                "PUT",
                f"/_connector/{conn.id}/_configuration",
                {"values": {"collection": "config_change_other"}},
            )
            time.sleep(20)
            jobs_after_change = streaming_jobs(conn)
            # Writes to both collections: only the newly configured one may reach the index.
            conn.coll.insert_one({"_id": "old-collection-write"})
            other.insert_one({"_id": "other-new"})
            time.sleep(10)
            leaked = (
                h.es.options(ignore_status=404)
                .exists(index=conn.index, id="old-collection-write")
                .body
            )
            full = conn.full_sync(expect=("completed", "error"))
            time.sleep(30)
            conn.coll.insert_one({"_id": "old-collection-write-2"})
            other.insert_one({"_id": "other-new-2"})
            new = h.Conn(conn.id, topology, "s8", "config_change_other")
            diff = h.wait_converged(new, 60, label="after the collection changed")
            h.log(
                f"collection changed while streaming: jobs after change {jobs_after_change}, write to the old collection indexed: {leaked}, full {full['status']}, jobs now {streaming_jobs(conn)}, position {conn.position()}"
            )
            h.record(
                "s8.config_change",
                diff.ok and not leaked and len(active(conn)) == 1,
                leaked_old_collection_write=leaked,
                diff=diff.summary(),
                jobs=streaming_jobs(conn),
                position=str(conn.position())[:200],
            )

        if "full_read_fails" in conns:
            conn = conns["full_read_fails"]
            h.seed(conn.coll, 150_000, payload=400)
            conn.full_sync()
            conn.set_keep_alive(True)
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                120,
            )
            outcomes = []
            for round_ in range(5):
                # Deleted documents make the sweep of a full sync that wrongly completes visible, and a failed one must keep them.
                conn.coll.delete_many(
                    {"_id": {"$lte": 200}, "v": {"$mod": [5, round_]}}
                )
                h.wait_converged(conn, 60, label="before the failed full sync")
                before = h.es.count(index=conn.index)["count"]
                job_id = conn.create_job("full")
                conn.wait_job(job_id, ("in_progress",), 120)
                time.sleep(0.3 + round_ * 0.5)
                # mongod restarts under the read: the cursor is gone
                h.sh(
                    "docker", "restart", "-t", "0", topology.containers[0], check=False
                )
                job = conn.wait_job(job_id, ("completed", "error"), 600)
                topology.connect()
                h.es.indices.refresh(index=conn.index)
                after = h.es.count(index=conn.index)["count"]
                outcomes.append(
                    (
                        job["status"],
                        (job.get("error") or "")[:80],
                        before,
                        after,
                        job.get("deleted_document_count"),
                    )
                )
                time.sleep(10)
            diff = h.wait_converged(conn, 120, label="after failed full syncs")
            h.log(f"full syncs whose cursor was killed: {outcomes}")
            failed = [o for o in outcomes if o[0] == "error"]
            h.record(
                "s8.full_read_fails",
                diff.ok and all(o[3] >= o[2] for o in failed),
                failed=len(failed),
                outcomes=outcomes,
                diff=diff.summary(),
            )

        if "poison_date" in conns:
            import bson
            from bson.codec_options import CodecOptions, DatetimeConversion

            conn = conns["poison_date"]
            conn.full_sync()
            conn.set_keep_alive(True)
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                120,
            )
            raw = conn.coll.with_options(
                codec_options=CodecOptions(
                    datetime_conversion=DatetimeConversion.DATETIME_AUTO
                )
            )
            raw.insert_one(
                {"_id": "year-10000", "t": bson.DatetimeMS(253402300800000 + 86400000)}
            )
            conn.coll.insert_one({"_id": "after-poison"})
            time.sleep(30)
            jobs = streaming_jobs(conn)
            stalled = (
                not h.es.options(ignore_status=404)
                .exists(index=conn.index, id="after-poison")
                .body
            )
            indexed = (
                h.es.options(ignore_status=404)
                .get(index=conn.index, id="year-10000")
                .body.get("_source", {})
                .get("t")
            )
            warned = service.log_grep("'year-10000' of", 1)
            full = conn.full_sync(expect=("completed", "error"))
            h.log(
                f"out-of-range date with the default conversion: jobs {jobs[:2]}, stream stalled: {stalled}, indexed as {indexed}, full sync {full['status']}, warning {warned}"
            )
            h.record("s8.poison_date", not stalled and indexed == "9999-12-31T23:59:59.999000" and bool(warned) and full["status"] == "completed" and not [j for j in jobs if j[0] == "error"],
                     jobs=jobs[:3], stalled=stalled, indexed=indexed, warning=[w[-260:] for w in warned], full=full["status"], full_error=(full.get("error") or "")[:200])  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    steps = [a for a in sys.argv[1:] if not a.startswith("--")] or [
        "advanced_rules",
        "incremental",
        "basic_rules",
        "config_change",
        "full_read_fails",
        "poison_date",
        "standalone",
        "oplog",
    ]
    if [s for s in steps if s not in ("oplog", "standalone")]:
        shared(steps)
    if "standalone" in steps:
        standalone()
    if "oplog" in steps:
        oplog()
