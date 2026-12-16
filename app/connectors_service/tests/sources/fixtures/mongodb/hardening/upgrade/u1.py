#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Upgrade path: indices written by the released connector (`main`), then the new code on the same connectors.

    python u1.py old                      # phase 1: released code syncs every collection
    python u1.py zoo|plain|window|kill|block|mstop|foreign   # phase 2 scenarios on the new code

Every document has a unique field `k`, so index documents are matched to MongoDB documents whatever their id.
"""

import datetime as dt
import json
import os
import subprocess
import sys
import time
import uuid

import harness as h
from bson import Binary, Decimal128, Int64, ObjectId, Timestamp

OLD_DIR = os.environ.get("MDBH_OLD_DIR")
NEW_DIR = os.environ.get("MDBH_NEW_DIR") or h.SERVICE_DIR
h.BASE = True
h.BASE_DIR = NEW_DIR
PORT = h.port(30)
MONGO = f"{h.PREFIX}-up-mongo"
STATE = os.path.join(h.WORK, "run", "old_state.json")
NAMES = ("zoo", "plain", "window", "kill", "block", "mstop", "foreign")
SLOW = {"chunk_size": 100, "max_concurrency": 1}


class OldService(h.Service):
    """`elastic-ingest` of the released code in its own virtual environment."""

    def start(self, truncate_log=False):
        if not OLD_DIR:
            msg = "MDBH_OLD_DIR has to name app/connectors_service of a checkout of the released code, with its .venv"
            raise SystemExit(msg)
        self.log_file = open(self.log_path, "w" if truncate_log else "a")
        self.process = subprocess.Popen(
            [os.path.join(OLD_DIR, ".venv/bin/elastic-ingest"), "-c", self.config],
            stdout=self.log_file, stderr=subprocess.STDOUT, cwd=OLD_DIR,
            env={**os.environ, "ALLOW_ES_VERSION_MISMATCH": "true"},
        )  # fmt: skip
        return self


def topology():
    t = h.Topology(
        MONGO,
        f"mongodb://localhost:{PORT}/?directConnection=true",
        [MONGO],
        direct=True,
    )
    t.port = PORT
    t.connect()
    return t


def conn_of(name, t=None):
    return h.Conn(f"{h.PREFIX}-up-{name}", t or topology(), "up", name)


OID = ObjectId("65f0c0ffee0000000000abcd")
ZOO_IDS = [
    ("oid", OID), ("oid2", ObjectId()), ("plain", "order-17"), ("plain_digits", "123"), ("hex24", "65f0c0ffee0000000000abcd"),
    ("prefixed_int", "int:1"), ("prefixed_string", "string:x"), ("prefixed_date", "date:1577836800000"),
    ("int", 1), ("int7", 7), ("str7", "7"), ("long", Int64(2**40)), ("double", 1.5), ("date", dt.datetime(2020, 1, 1)),
    ("date_text", "2020-01-01T00:00:00"), ("uuid", Binary.from_uuid(uuid.UUID("12345678-1234-5678-1234-567812345678"))),
    ("uuid_text", "12345678-1234-5678-1234-567812345678"), ("bin0", Binary(b"abc", 0)), ("bin128", Binary(b"xyz", 128)),
    ("object", {"tenant": 7, "key": "k1"}), ("object_date", {"at": dt.datetime(2021, 5, 5)}), ("decimal", Decimal128("2.50")),
    ("timestamp", Timestamp(5, 1)), ("true", True), ("zero", 0), ("false", False), ("null", None), ("empty", ""),
]  # fmt: skip


def seed_zoo(coll):
    coll.drop()
    coll.insert_many([{"_id": i, "k": k, "v": 0} for k, i in ZOO_IDS])
    coll.insert_many([{"_id": ObjectId(), "k": f"o{n}", "v": 0} for n in range(1500)])
    coll.insert_many([{"_id": f"s-{n}", "k": f"s{n}", "v": 0} for n in range(1500)])


def seed_plain(coll):
    coll.drop()
    coll.insert_many([{"_id": ObjectId(), "k": f"o{n}", "v": 0} for n in range(1500)])
    coll.insert_many([{"_id": f"sku-{n}", "k": f"s{n}", "v": 0} for n in range(1500)])


def seed_ints(coll, count):
    coll.drop()
    for start in range(0, count, 5000):
        coll.insert_many(
            [
                {"_id": n, "k": f"i{n}", "v": 0, "pad": "x" * 200}
                for n in range(start + 1, min(start + 5000, count) + 1)
            ]
        )
    coll.insert_many([{"_id": ObjectId(), "k": f"o{n}", "v": 0} for n in range(3000)])
    coll.insert_many(
        [
            {
                "_id": dt.datetime(2020, 1, 1) + dt.timedelta(seconds=n),
                "k": f"d{n}",
                "v": 0,
            }
            for n in range(2000)
        ]
    )


def index_by_k(index):
    """k -> sorted ids of the index documents with that `k`, and the ids of documents without `k`."""
    by_k, other = {}, []
    if not h.es.indices.exists(index=index):
        return by_k, other
    h.es.indices.refresh(index=index)
    pit = h.es.open_point_in_time(index=index, keep_alive="2m")["id"]
    search_after = None
    try:
        while True:
            page = h.es.search(
                pit={"id": pit, "keep_alive": "2m"},
                size=10000,
                sort=["_shard_doc"],
                search_after=search_after,
                source=["k"],
            )["hits"]["hits"]
            if not page:
                break
            for hit in page:
                k = hit["_source"].get("k")
                if k is None:
                    other.append(hit["_id"])
                else:
                    by_k.setdefault(k, []).append(hit["_id"])
            search_after = page[-1]["sort"]
    finally:
        h.es.close_point_in_time(id=pit)
    return by_k, other


def index_meta(index):
    """id -> (version, seq_no, source without framework fields), to see what was written."""
    h.es.indices.refresh(index=index)
    out = {}
    pit = h.es.open_point_in_time(index=index, keep_alive="2m")["id"]
    search_after = None
    try:
        while True:
            page = h.es.search(
                pit={"id": pit, "keep_alive": "2m"},
                size=5000,
                sort=["_shard_doc"],
                search_after=search_after,
                version=True,
                seq_no_primary_term=True,
            )["hits"]["hits"]
            if not page:
                break
            for hit in page:
                out[hit["_id"]] = (hit["_version"], hit["_seq_no"], hit["_source"])
            search_after = page[-1]["sort"]
    finally:
        h.es.close_point_in_time(id=pit)
    return out


def expected_new(coll):
    """k -> the id the new code gives the document."""
    return {d["k"]: h.expected_id(d["_id"]) for d in coll.find({}, {"k": 1})}


def load_state():
    with open(STATE) as f:
        return json.load(f)


def raw_connector(conn):
    return h.es.get(index=".elastic-connectors", id=conn.id)["_source"]


def new_service(name, ids, **kwargs):
    return h.Service(
        f"new-{name}", ids, env={"ALLOW_ES_VERSION_MISMATCH": "true"}, **kwargs
    )


# ---------------------------------------------------------------- phase 1


def old():
    h.docker_rm(MONGO)
    t = h.start_single(MONGO, PORT)
    conns = {name: conn_of(name, t) for name in NAMES}
    seed_zoo(conns["zoo"].coll)
    seed_plain(conns["plain"].coll)
    seed_ints(conns["window"].coll, 40000)
    seed_ints(conns["kill"].coll, 40000)
    seed_ints(conns["block"].coll, 5000)
    seed_ints(conns["mstop"].coll, 20000)
    seed_ints(conns["foreign"].coll, 500)
    for c in conns.values():
        c.reset()
    service = OldService(
        "old",
        [c.id for c in conns.values()],
        service={"max_concurrent_content_syncs": 4},
    ).start(truncate_log=True)
    state = {}
    try:
        for c in conns.values():
            c.configure(wait=False)
        for c in conns.values():
            c.wait_connected()
        jobs = {name: c.create_job("full") for name, c in conns.items()}
        for name, c in conns.items():
            job = c.wait_job(jobs[name], ("completed", "error"), 900)
            assert job["status"] == "completed", (name, job.get("error"))
        # A second full sync with the released code: does it delete a document nobody synced?
        f = conns["foreign"]
        h.es.index(
            index=f.index,
            id="foreign-1",
            document={"note": "not written by the connector"},
            refresh=True,
        )
        before = h.es.count(index=f.index)["count"]
        f.full_sync()
        h.es.indices.refresh(index=f.index)
        gone = not h.es.exists(index=f.index, id="foreign-1")
        h.record(
            "up.old.foreign_document",
            True,
            deleted_by_released_full_sync=gone,
            count_before=before,
            count_after=h.es.count(index=f.index)["count"],
        )
        # For the new code: again one document that nobody synced.
        h.es.index(
            index=f.index,
            id="foreign-2",
            document={"note": "not written by the connector"},
            refresh=True,
        )
    finally:
        service.stop()
    for name, c in conns.items():
        by_k, other = index_by_k(c.index)
        mongo_ks = [d["k"] for d in c.coll.find({}, {"k": 1})]
        doc = raw_connector(c)
        state[name] = {
            "old_ids": by_k,
            "other": other,
            "not_indexed": sorted(k for k in mongo_ks if k not in by_k),
            "connector": {
                k: doc.get(k)
                for k in (
                    "sync_cursor",
                    "last_sync_status",
                    "last_synced",
                    "last_indexed_document_count",
                    "last_deleted_document_count",
                    "status",
                    "scheduling",
                    "features",
                )
            },
        }
        mapping = h.es.indices.get_mapping(index=c.index)[c.index]["mappings"].get(
            "properties", {}
        )
        h.record(f"up.old.{name}", True, mongo=len(mongo_ks), index=sum(len(v) for v in by_k.values()) + len(other), not_indexed=state[name]["not_indexed"][:12],
                 sync_cursor=doc.get("sync_cursor"), has_checkpoint_fields=[f for f in ("_sync_snapshot", "_sync_stream") if f in mapping])  # fmt: skip
    zoo = conns["zoo"]
    ids = {k: state["zoo"]["old_ids"].get(k) for k, _ in ZOO_IDS}
    new = expected_new(zoo.coll)
    h.log("zoo ids released -> new:")
    for k, _ in ZOO_IDS:
        h.log(f"  {k:16} {ids[k]} -> {new[k]}")
    with open(STATE, "w") as f:
        json.dump(state, f, indent=1, default=str)


# ---------------------------------------------------------------- phase 2


def poll_presence(conn, old_ids, new_ids, until, interval=0.5):
    """Polls the index until `until()`: every MongoDB document has to be there under its old or its new id at every poll."""
    timeline = []
    worst = 0
    started = time.monotonic()
    while True:
        done = until()
        by_k, _ = index_by_k(conn.index)
        present_old = present_new = both = missing = 0
        missing_sample = []
        for k, new_id in new_ids.items():
            ids = by_k.get(k, [])
            has_new = new_id in ids
            has_old = any(i in ids for i in old_ids.get(k, []) if i != new_id) or (
                new_id in old_ids.get(k, []) and has_new
            )
            present_new += has_new
            present_old += has_old
            both += has_new and has_old
            if not ids:
                missing += 1
                missing_sample.append(k)
        worst = max(worst, missing)
        timeline.append(
            (
                round(time.monotonic() - started, 1),
                present_old,
                present_new,
                both,
                missing,
            )
        )
        if missing:
            h.log(f"MISSING at {timeline[-1]}: {missing_sample[:5]}")
        if done:
            return timeline, worst
        time.sleep(interval)


def changed_ks(state, new_ids):
    return [
        k
        for k, new_id in new_ids.items()
        if state["old_ids"].get(k) and state["old_ids"][k] != [new_id]
    ]


def zoo():
    """State from before checkpoints, streaming before the first full sync, incremental job, first full sync, streaming after it."""
    state = load_state()["zoo"]
    conn = conn_of("zoo")
    new_ids = expected_new(conn.coll)
    before = index_meta(conn.index)
    service = new_service("zoo", [conn.id]).start(truncate_log=True)
    try:
        time.sleep(15)
        doc = raw_connector(conn)
        h.record("up.zoo.state_accepted", doc["status"] in ("connected", "configured") and service.alive() and not service.log_count("Traceback"),
                 status=doc["status"], sync_cursor=doc.get("sync_cursor"), error=doc.get("error"), tracebacks=service.log_count("Traceback"),
                 streaming_feature=(doc.get("features") or {}).get("streaming_sync"))  # fmt: skip

        # Streaming before any full sync of the new code, while documents with changed ids change in MongoDB.
        on_demand = conn.create_job("streaming")
        job = conn.wait_job(
            on_demand, ("error", "canceled", "in_progress", "suspended"), 120
        )
        if job["status"] == "in_progress":
            # The job is claimed first and fails when its source finds no position, which takes longer on a busy machine.
            job = conn.wait_job(on_demand, ("error", "canceled", "suspended"), 60)
        if job["status"] == "in_progress":
            time.sleep(10)
            job = conn.job(on_demand)
        conn.coll.update_one({"k": "int"}, {"$set": {"v": 1}})
        conn.coll.update_one({"k": "date"}, {"$set": {"v": 1}})
        conn.coll.delete_one({"k": "object"})
        conn.coll.insert_one({"_id": 4242, "k": "inserted_before_full", "v": 0})
        conn.set_keep_alive(True)
        time.sleep(45)
        streaming = conn.jobs("streaming")
        after = index_meta(conn.index)
        h.record("up.zoo.streaming_before_full_sync", job["status"] == "error" and "full sync" in (job.get("error") or "").lower() and after == before,
                 on_demand=job["status"], error=(job.get("error") or "")[:200], jobs=[j["status"] for j in streaming], index_unchanged=after == before,
                 written=sorted(set(after) - set(before))[:5], removed=sorted(set(before) - set(after))[:5], position=conn.position())  # fmt: skip
        conn.set_keep_alive(False)
        time.sleep(5)

        incremental = conn.create_job("incremental")
        job = conn.wait_job(incremental, ("error", "canceled", "completed"), 120)
        h.record(
            "up.zoo.incremental",
            job["status"] == "error" and index_meta(conn.index) == before,
            status=job["status"],
            error=(job.get("error") or "")[:200],
        )

        new_ids = expected_new(conn.coll)
        job = conn.full_sync()
        by_k, other = index_by_k(conn.index)
        diff = h.check(conn)
        wrong = {k: by_k.get(k) for k, i in new_ids.items() if by_k.get(k) != [i]}
        kept = [k for k, i in new_ids.items() if state["old_ids"].get(k) == [i]]
        changed = changed_ks(state, new_ids)
        newly = [k for k in new_ids if k in state["not_indexed"]]
        leftovers = sorted(set(sum(by_k.values(), [])) - set(new_ids.values()))
        h.record("up.zoo.first_full_sync", diff.ok and not wrong and not leftovers and not other, diff=diff.summary(), kept=len(kept), changed=len(changed), changed_ks=changed,
                 never_indexed_before=newly, leftovers=leftovers[:10], wrong=dict(list(wrong.items())[:5]), indexed=job.get("indexed_document_count"),
                 deleted=job.get("deleted_document_count"), position=conn.position(), sync_cursor_keys=sorted((raw_connector(conn).get("sync_cursor") or {}).keys()))  # fmt: skip

        # Streaming after the full sync: changes of documents whose id changed go to the new ids only.
        job_id = conn.start_streaming()
        time.sleep(3)
        conn.coll.update_one({"k": "int"}, {"$set": {"v": 2}})
        conn.coll.update_one({"k": "uuid"}, {"$set": {"v": 2}})
        conn.coll.update_one({"k": "object_date"}, {"$set": {"v": 2}})
        conn.coll.delete_one({"k": "long"})
        conn.coll.delete_one({"k": "date"})
        conn.coll.delete_one({"k": "int7"})
        conn.coll.insert_one({"_id": 99, "k": "inserted_streaming", "v": 0})
        diff = h.wait_converged(conn, 90, label="zoo streaming")
        by_k, other = index_by_k(conn.index)
        new_ids = expected_new(conn.coll)
        old_like = sorted(
            i
            for i in sum(by_k.values(), [])
            if i in sum((v for k, v in state["old_ids"].items() if k in changed), [])
            and i not in new_ids.values()
        )
        h.record("up.zoo.streaming_after_full_sync", diff.ok and not old_like and by_k.get("str7") == ["7"], diff=diff.summary(), job=conn.job(job_id)["status"],
                 old_ids_present=old_like, str7=by_k.get("str7"), int7=by_k.get("int7"), int=by_k.get("int"))  # fmt: skip
    finally:
        service.stop()


def plain():
    """Only ObjectIds and plain strings: no id changes."""
    state = load_state()["plain"]
    conn = conn_of("plain")
    before = index_meta(conn.index)
    service = new_service("plain", [conn.id]).start(truncate_log=True)
    try:
        job = conn.full_sync()
        after = index_meta(conn.index)
        diff = h.check(conn)
        new_ids = expected_new(conn.coll)
        same_ids = set(before) == set(after)
        unchanged_map = all(state["old_ids"].get(k) == [i] for k, i in new_ids.items())
        h.record("up.plain.first_full_sync", diff.ok and same_ids and unchanged_map, diff=diff.summary(), ids_before=len(before), ids_after=len(after), same_id_set=same_ids,
                 every_document_kept_its_id=unchanged_map, deleted=job.get("deleted_document_count"), indexed=job.get("indexed_document_count"),
                 rewritten_in_place=sum(after[i][0] > before[i][0] for i in before if i in after))  # fmt: skip
    finally:
        service.stop()


def window():
    """The first full sync on the new code, polled: no document is missing under both ids at any time, old ids go at the end."""
    state = load_state()["window"]
    conn = conn_of("window")
    new_ids = expected_new(conn.coll)
    changed = changed_ks(state, new_ids)
    service = new_service("window", [conn.id], bulk=SLOW).start(truncate_log=True)
    try:
        conn.wait_connected()
        job_id = conn.create_job("full")
        timeline, worst = poll_presence(
            conn,
            state["old_ids"],
            new_ids,
            lambda: conn.job(job_id)["status"] in ("completed", "error", "canceled"),
        )
        job = conn.job(job_id)
        total = len(new_ids)
        # Old ids may only start to go once every new id is there.
        early = [
            t
            for t in timeline
            if t[1] < total - (total - len(changed)) * 0
            and t[1] < len(new_ids)
            and t[2] < total
        ]
        old_shrunk_before_new_complete = [
            t for t in timeline if t[1] < timeline[0][1] and t[2] < total
        ]
        diff = h.check(conn)
        by_k, other = index_by_k(conn.index)
        leftovers = sorted(set(sum(by_k.values(), [])) - set(new_ids.values()))
        h.record("up.window", job["status"] == "completed" and worst == 0 and not old_shrunk_before_new_complete and diff.ok and not leftovers,
                 job=job["status"], polls=len(timeline), most_missing_at_a_poll=worst, changed=len(changed), old_removed_before_new_complete=old_shrunk_before_new_complete[:3],
                 timeline_sample=timeline[:: max(len(timeline) // 12, 1)] + timeline[-2:], diff=diff.summary(), leftovers=leftovers[:5], deleted=job.get("deleted_document_count"))  # fmt: skip
        del early
    finally:
        service.stop()


def kill():
    """SIGKILL in the middle of the first full sync: nothing is deleted, the next full sync finishes the job."""
    state = load_state()["kill"]
    conn = conn_of("kill")
    new_ids = expected_new(conn.coll)
    changed = changed_ks(state, new_ids)
    old_all = set(sum(state["old_ids"].values(), []))
    h.IDLE_SECONDS = "20"
    service = new_service("kill", [conn.id], bulk=SLOW, checkpoint_interval=2).start(
        truncate_log=True
    )
    try:
        conn.wait_connected()
        job_id = conn.create_job("full")
        detail = {}
        for n in range(2):
            h.wait_for(
                "new ids in the index",
                lambda n=n: (
                    h.es.count(
                        index=conn.index, query={"exists": {"field": "_sync_snapshot"}}
                    )["count"]
                    >= 6000 * (n + 1) + 2000
                ),
                300,
                interval=0.3,
            )
            service.kill()
            ids_now = set(index_meta(conn.index))
            detail[f"kill{n}"] = {
                "old_ids_missing": len(old_all - ids_now),
                "new_ids": len(ids_now - old_all),
                "position": bool(
                    (raw_connector(conn).get("sync_cursor") or {})
                    .get("checkpoint", {})
                    .get("snapshot")
                ),
            }
            service.start()
            if n == 0:
                job = conn.wait_job(job_id, ("error", "canceled", "completed"), 400)
                detail["job_after_kill"] = job["status"]
                job_id = conn.create_job("full")
        timeline, worst = poll_presence(
            conn,
            state["old_ids"],
            new_ids,
            lambda: conn.job(job_id)["status"] in ("completed", "error", "canceled"),
            interval=1,
        )
        job = conn.job(job_id)
        if job["status"] != "completed":
            detail["second_job"] = (job["status"], (job.get("error") or "")[:200])
            job = conn.full_sync(timeout=900)
        diff = h.check(conn)
        by_k, _ = index_by_k(conn.index)
        leftovers = sorted(set(sum(by_k.values(), [])) - set(new_ids.values()))
        resumed = service.log_count("Continuing the full sync")
        ok = (
            all(
                d["old_ids_missing"] == 0
                for k, d in detail.items()
                if k.startswith("kill")
            )
            and worst == 0
            and diff.ok
            and not leftovers
        )
        h.record(
            "up.kill",
            ok,
            **detail,
            changed=len(changed),
            most_missing_at_a_poll=worst,
            resumed=resumed,
            diff=diff.summary(),
            leftovers=leftovers[:5],
            deleted=job.get("deleted_document_count"),
        )
    finally:
        h.IDLE_SECONDS = None
        service.stop()


def block():
    """A first full sync that fails (the index can't be written) deletes nothing."""
    state = load_state()["block"]
    conn = conn_of("block")
    new_ids = expected_new(conn.coll)
    before = index_meta(conn.index)
    service = new_service("block", [conn.id]).start(truncate_log=True)
    try:
        conn.wait_connected()
        h.es.indices.put_settings(
            index=conn.index, settings={"index.blocks.write": True}
        )
        job = conn.full_sync(expect=("completed", "error"), timeout=300)
        h.es.indices.put_settings(
            index=conn.index, settings={"index.blocks.write": None}
        )
        after = index_meta(conn.index)
        failed = {
            "status": job["status"],
            "error": (job.get("error") or "")[:200],
            "ids_unchanged": set(after) == set(before),
        }
        job = conn.full_sync()
        diff = h.check(conn)
        by_k, _ = index_by_k(conn.index)
        leftovers = sorted(set(sum(by_k.values(), [])) - set(new_ids.values()))
        h.record("up.block", failed["status"] == "error" and failed["ids_unchanged"] and diff.ok and not leftovers, failed=failed, diff=diff.summary(), leftovers=leftovers[:5],
                 deleted=job.get("deleted_document_count"), changed=len(changed_ks(state, new_ids)))  # fmt: skip
    finally:
        h.es.indices.put_settings(
            index=conn.index, settings={"index.blocks.write": None}
        )
        service.stop()


def old_mstop2():
    """Released code syncs a collection that does not fit into one cursor batch."""
    conn = conn_of("mstop2")
    conn.coll.drop()
    for start in range(0, 60000, 5000):
        conn.coll.insert_many(
            [
                {"_id": n, "k": f"i{n}", "v": 0, "pad": "x" * 1000}
                for n in range(start + 1, start + 5001)
            ]
        )
    conn.reset()
    service = OldService("old2", [conn.id]).start(truncate_log=True)
    try:
        conn.configure()
        conn.full_sync()
    finally:
        service.stop()
    by_k, other = index_by_k(conn.index)
    state = load_state()
    state["mstop2"] = {"old_ids": by_k, "other": other, "not_indexed": []}
    with open(STATE, "w") as f:
        json.dump(state, f, indent=1, default=str)
    h.record("up.old.mstop2", len(by_k) == 60000, index=len(by_k))


def mstop(name="mstop2"):
    """MongoDB stops in the middle of the first full sync and stays away: the sync fails after its retries and deletes nothing."""
    state = load_state()[name]
    conn = conn_of(name)
    new_ids = expected_new(conn.coll)
    old_all = set(sum(state["old_ids"].values(), []))
    service = new_service("mstop", [conn.id], bulk=SLOW, checkpoint_interval=2).start(
        truncate_log=True
    )
    try:
        conn.wait_connected()
        job_id = conn.create_job("full")
        h.wait_for(
            "new ids in the index",
            lambda: (
                h.es.count(
                    index=conn.index, query={"exists": {"field": "_sync_snapshot"}}
                )["count"]
                >= 4000
            ),
            300,
            interval=0.3,
        )
        h.sh("docker", "stop", "-t", "0", MONGO)
        job = conn.wait_job(job_id, ("error", "canceled", "completed"), 600)
        ids_now = set(index_meta(conn.index))
        failed = {
            "status": job["status"],
            "error": (job.get("error") or "")[:200],
            "old_ids_missing": len(old_all - ids_now),
            "new_ids": len(ids_now - old_all),
        }
        h.sh("docker", "start", MONGO)
        conn.topology.connect()
        # Streaming after a failed first full sync: there is still no position.
        stream_job = conn.wait_job(
            conn.create_job("streaming"), ("error", "canceled", "in_progress"), 120
        )
        if stream_job["status"] == "in_progress":
            # The job is claimed first and fails when its source finds no position.
            stream_job = conn.wait_job(
                stream_job["id"], ("error", "canceled", "suspended"), 90
            )
        time.sleep(8)
        failed["streaming_after_failed_full"] = (
            conn.job(stream_job["id"])["status"],
            (stream_job.get("error") or "")[:120],
        )
        failed["ids_unchanged_by_streaming"] = set(index_meta(conn.index)) == ids_now
        job = conn.full_sync(timeout=900)
        diff = h.check(conn)
        by_k, _ = index_by_k(conn.index)
        leftovers = sorted(set(sum(by_k.values(), [])) - set(new_ids.values()))
        h.record("up.mstop", failed["status"] == "error" and failed["old_ids_missing"] == 0 and failed["streaming_after_failed_full"][0] == "error" and failed["ids_unchanged_by_streaming"] and diff.ok and not leftovers, failed=failed, diff=diff.summary(), leftovers=leftovers[:5],
                 resumed=service.log_count("Continuing the full sync"), deleted=job.get("deleted_document_count"))  # fmt: skip
    finally:
        h.sh("docker", "start", MONGO, check=False)
        service.stop()


def foreign():
    """A document nobody synced: what does the sweep of the first full sync do to it?"""
    conn = conn_of("foreign")
    service = new_service("foreign", [conn.id]).start(truncate_log=True)
    try:
        there = bool(h.es.exists(index=conn.index, id="foreign-2"))
        job = conn.full_sync()
        h.es.indices.refresh(index=conn.index)
        gone = not h.es.exists(index=conn.index, id="foreign-2")
        diff = h.check(conn)
        h.record(
            "up.foreign",
            there and diff.ok,
            there_before=there,
            deleted_by_new_full_sync=gone,
            diff=diff.summary(),
            deleted=job.get("deleted_document_count"),
        )
    finally:
        service.stop()


if __name__ == "__main__":
    for step in sys.argv[1:]:
        globals()[step]()
