#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Full sync of a collection with random ids that is larger than the memory of the server: by _id and as stored.

    python r10_natural.py [--docs N] [--minutes N]

mongod runs with a 256 MB cache in a container limited to 640 MB, so a read that jumps through the files goes to the disk.
  by_id    read_order _id for --minutes (default 4): documents per second from the saved progress, then the job is canceled
  natural  read_order natural under writes: documents per second, index equal to the collection after streaming caught up
  kill     natural order, SIGKILL in the middle: the next full sync starts again and ends equal
"""

import random
import sys
import time

import harness as h
import streamjob
from pymongo import WriteConcern

PORT = h.port(37)
NAME = f"{h.PREFIX}-nat-mongo"


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def start_mongo():
    h.docker_rm(NAME)
    h.sh("docker", "run", "-d", "--name", NAME, "--memory", "640m", "-p", f"127.0.0.1:{PORT}:{PORT}", h.IMAGE,
         "--replSet", "rs0", "--port", str(PORT), "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25")  # fmt: skip
    h._initiate(
        NAME, PORT, {"_id": "rs0", "members": [{"_id": 0, "host": f"localhost:{PORT}"}]}
    )
    topology = h.Topology(
        NAME, f"mongodb://localhost:{PORT}/?directConnection=true", [NAME], direct=True
    )
    topology.port = PORT
    topology.connect()
    return topology


def seed(coll, count):
    rng = random.Random(1)
    fast = coll.with_options(write_concern=WriteConcern(w=1))
    started = time.monotonic()
    for start in range(0, count, 20000):
        # The pad does not compress, so the files on disk are larger than the memory of the container.
        fast.insert_many(
            [
                {
                    "_id": f"{rng.getrandbits(112):028x}",
                    "name": f"seed {start + i}",
                    "v": 0,
                    "pad": f"{rng.getrandbits(1600):0400x}",
                }
                for i in range(min(20000, count - start))
            ],
            ordered=False,
        )
        if start % 200000 == 0:
            h.log(f"seeded {start} in {time.monotonic() - started:.0f}s")


def oracle(conn):
    """Compares ids and the fields `name` and `v` of every document. The ids are strings, so MongoDB and Elasticsearch need no common order."""
    h.es.indices.refresh(index=conn.index)
    mongo = {
        h.expected_id(d["_id"]): (d.get("name"), d.get("v"))
        for d in conn.coll.find({}, {"name": 1, "v": 1}).hint([("$natural", 1)])
    }
    index = {}
    pit = h.es.open_point_in_time(index=conn.index, keep_alive="10m")["id"]
    search_after = None
    while True:
        page = h.es.search(
            pit={"id": pit, "keep_alive": "10m"},
            size=10000,
            sort=[{"_shard_doc": "asc"}],
            search_after=search_after,
            source=["name", "v"],
            track_total_hits=False,
        )["hits"]["hits"]
        if not page:
            break
        for hit in page:
            index[hit["_id"]] = (hit["_source"].get("name"), hit["_source"].get("v"))
        search_after = page[-1]["sort"]
    h.es.close_point_in_time(id=pit)
    missing = [k for k in mongo if k not in index]
    resurrected = [k for k in index if k not in mongo]
    stale = [k for k, v in mongo.items() if k in index and index[k] != v]
    return {"mongo": len(mongo), "index": len(index), "missing": len(missing), "resurrected": len(resurrected), "stale": len(stale),
            "ok": not (missing or resurrected or stale), "samples": (missing[:2], resurrected[:2], stale[:2])}  # fmt: skip


def snapshot_read(conn):
    snap = ((conn.doc().get("sync_cursor") or {}).get("checkpoint") or {}).get(
        "snapshot"
    )
    return snap["streams"][0]["state"]["read"] if snap and snap["streams"] else 0


def cache(client):
    c = client.admin.command("serverStatus")["wiredTiger"]["cache"]
    return {
        "read_mb": c["bytes read into cache"] >> 20,
        "evicted": c["unmodified pages evicted"] + c["modified pages evicted"],
    }


def main():
    steps = [a for a in sys.argv[1:] if a in ("by_id", "natural", "kill")] or [
        "by_id",
        "natural",
        "kill",
    ]
    docs = arg("--docs", 1_200_000)
    topology = start_mongo()
    client = topology.client
    coll = client["r10"]["rand"]
    seed(coll, docs)
    stats = client["r10"].command("collStats", "rand")
    h.log(
        f"collection {stats['size'] >> 20} MB, on disk {stats['storageSize'] >> 20} MB, _id index {stats['totalIndexSize'] >> 20} MB, cache 256 MB, container 640 MB"
    )
    by_id = h.Conn(f"{h.PREFIX}-nat-id", topology, "r10", "rand")
    natural = h.Conn(f"{h.PREFIX}-nat-natural", topology, "r10", "rand")
    for conn in (by_id, natural):
        conn.reset()
    service = h.Service(
        "r10",
        [by_id.id, natural.id],
        checkpoint_interval=5,
        service={"max_concurrent_content_syncs": 2, "idle_job_timeout": 60},
    ).start(truncate_log=True)
    try:
        by_id.configure()
        natural.configure(read_order="natural")

        if "by_id" in steps:
            minutes = arg("--minutes", 4)
            before = cache(client)
            job_id = by_id.create_job("full")
            by_id.wait_job(job_id, ("in_progress", "error"), 300)
            started = time.monotonic()
            time.sleep(minutes * 60)
            read = snapshot_read(by_id)
            seconds = time.monotonic() - started
            after = cache(client)
            ended = by_id.job(job_id)["status"]
            if ended in ("pending", "in_progress", "suspended"):
                by_id.cancel(job_id)
                by_id.wait_job(job_id, ("canceled", "error", "completed"), 300)
                ended = None
            rate = read / seconds
            # A measurement. A job that completed within the minutes read the whole collection, the server was fast enough for it.
            h.record("r10.by_id", ended in (None, "completed"), ended_early=ended, docs=docs, read=read, seconds=round(seconds), docs_per_s=round(rate), full_pass_hours=round(docs / max(rate, 1) / 3600, 1),
                     cache_read_mb_per_s=round((after["read_mb"] - before["read_mb"]) / seconds, 1), evicted_per_s=round((after["evicted"] - before["evicted"]) / seconds))  # fmt: skip

        if "natural" in steps:
            writer = h.Writer(
                coll.with_options(write_concern=WriteConcern(w=1)),
                rate=100,
                seed=4,
                payload=100,
                keep=docs,
            )
            writer.ids = [
                d["_id"]
                for d in coll.find({}, {"_id": 1}).hint([("$natural", 1)]).limit(20000)
            ]
            writer.start()
            before = cache(client)
            started = time.monotonic()
            # The stream starts from the full sync that completes while streaming is on.
            natural.set_keep_alive(True)
            watch = streamjob.Watch([natural])
            job = natural.full_sync(timeout=7200, expect=("completed", "error"))
            seconds = time.monotonic() - started
            after = cache(client)
            streamjob.running(natural, 300)
            time.sleep(10)
            applied = writer.stop()
            time.sleep(15)
            diff = oracle(natural)
            errors = watch.since().get(natural.id, [])
            streamjob.turn_off(natural)
            h.record("r10.natural", job["status"] == "completed" and diff["ok"], docs=docs, streaming_errors=errors, seconds=round(seconds), docs_per_s=round(docs / seconds), error=(job.get("error") or "")[:200],
                     position=natural.position(), oracle=diff, applied=applied, cache_read_mb_per_s=round((after["read_mb"] - before["read_mb"]) / seconds, 1),
                     evicted_per_s=round((after["evicted"] - before["evicted"]) / seconds))  # fmt: skip

        if "kill" in steps:
            time.sleep(8)
            coll.delete_many({"name": {"$regex": "^seed 1[0-9]$"}})
            job_id = natural.create_job("full")
            natural.wait_job(job_id, ("in_progress", "error"), 300)
            time.sleep(40)
            service.kill()
            h.es.indices.refresh(index=natural.index)
            deleted_early = h.es.count(index=natural.index)["count"]
            saved = snapshot_read(natural)
            time.sleep(3)
            service.start()
            old = natural.wait_job(job_id, ("error", "canceled", "completed"), 900)
            started = time.monotonic()
            job = natural.full_sync(timeout=7200, expect=("completed", "error"))
            seconds = time.monotonic() - started
            diff = oracle(natural)
            h.record("r10.kill", job["status"] == "completed" and diff["ok"] and saved == 0 and service.log_count("Continuing the full sync") == 0, killed_job=old["status"],
                     saved_progress=saved, index_at_kill=deleted_early, seconds=round(seconds), docs_per_s=round(diff["mongo"] / seconds), oracle=diff, error=(job.get("error") or "")[:200])  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()
            for conn in (by_id, natural):
                h.es.options(ignore_status=404).indices.delete(index=conn.index)


if __name__ == "__main__":
    main()
