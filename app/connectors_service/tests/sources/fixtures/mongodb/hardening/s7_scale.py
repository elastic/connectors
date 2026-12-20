#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Ladder step 5: scale, backpressure and soak with default bulk and checkpoint settings.

    python s7_scale.py load [--docs 2000000] [--rates 500,2000,5000,10000] [--seconds 60]
    python s7_scale.py soak [--minutes 60] [--rate 300] [--docs 200000] [--interval 10]

load: full sync of a large collection, then streaming at increasing write rates. Reports throughput, lag,
the memory of the service and the time to catch up, and ends with the oracle.
soak: streaming under a steady rate with the oracle every --interval minutes and the memory of the service every
minute. The streaming job has to stay the claim of one worker for the whole run.
"""

import sys
import time

import harness as h
import streamjob
from bson import ObjectId

PORT = h.port(30)


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def lag_probe(conn, timeout=600):
    doc_id = ObjectId()
    start = time.monotonic()
    conn.coll.insert_one({"_id": doc_id, "name": "probe", "v": 0})
    try:
        h.wait_for(
            "probe",
            lambda: h.es.exists(index=conn.index, id=str(doc_id)).body,
            timeout,
            0.05,
        )
    except TimeoutError:
        return None
    return round(time.monotonic() - start, 2)


def setup(docs, name):
    topology = h.start_single(
        f"{h.PREFIX}-mongo-s7", PORT, args=("--wiredTigerCacheSizeGB", "2")
    )
    conn = h.Conn(name, topology, "s7", "big")
    conn.reset()
    conn.coll.drop()
    started = time.monotonic()
    h.seed(conn.coll, docs, batch=10000)
    h.log(f"seeded {docs} documents in {time.monotonic() - started:.0f}s")
    # default bulk and checkpoint settings, default polling
    service = h.Service(name, [conn.id], idling=5, checkpoint_interval=30).start(
        truncate_log=True
    )
    conn.configure(streaming=True)
    started = time.monotonic()
    job = conn.full_sync(timeout=7200)
    seconds = time.monotonic() - started
    h.log(
        f"full sync {job['status']} in {seconds:.0f}s, {docs / seconds:.0f} docs/s, service RSS {service.rss_mb():.0f} MB"
    )
    diff = h.check_sorted(conn)
    h.record(
        f"{name}.full",
        diff["ok"],
        docs=docs,
        seconds=round(seconds),
        docs_per_second=round(docs / seconds),
        rss_mb=round(service.rss_mb()),
        oracle=diff,
    )
    streamjob.running(conn, 300)
    return topology, conn, service


def load():
    docs = arg("--docs", 2_000_000)
    rates = [int(r) for r in arg("--rates", "500,2000,5000,10000", str).split(",")]
    seconds = arg("--seconds", 60)
    topology, conn, service = setup(docs, f"{h.PREFIX}-s7-load")
    watch = streamjob.Watch([conn])
    try:
        for rate in rates:
            # One thread applies about 1000 operations a second, more threads reach the higher rates.
            threads = max(rate // 1000, 1)
            writers = [
                h.BulkWriter(conn.coll, rate // threads, seed=rate + n)
                for n in range(threads)
            ]
            for writer in writers:
                writer.start()
            samples = []
            started = time.monotonic()
            while time.monotonic() - started < seconds:
                time.sleep(10)
                samples.append(round(service.rss_mb()))
            lag_under_load = lag_probe(conn, 900)
            applied = sum(writer.stop() for writer in writers)
            elapsed = time.monotonic() - started
            catch_up_started = time.monotonic()
            lag_after = lag_probe(conn, 3600)
            catch_up = time.monotonic() - catch_up_started
            errors = watch.since().get(conn.id, [])
            h.record(f"{h.PREFIX}-s7-load.rate", lag_after is not None and not errors, target_rate=rate, achieved_rate=round(applied / elapsed), applied=applied,
                     lag_under_load=lag_under_load, catch_up_seconds=round(catch_up, 1), rss_mb=samples, rss_after=round(service.rss_mb()), streaming_errors=errors[:2])  # fmt: skip
        diff = h.check_sorted(conn)
        h.record(f"{h.PREFIX}-s7-load.oracle", diff["ok"], oracle=diff)
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


def soak():
    minutes = arg("--minutes", 60)
    rate = arg("--rate", 300)
    interval = arg("--interval", 10)
    topology, conn, service = setup(arg("--docs", 200_000), f"{h.PREFIX}-s7-soak")
    watch = streamjob.Watch([conn])
    first = streamjob.claim(conn)
    try:
        started = time.monotonic()
        rss = []
        check = 0
        while time.monotonic() - started < minutes * 60:
            writer = h.BulkWriter(conn.coll, rate, seed=check)
            writer.ids = [
                d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(200_000)
            ]
            writer.start()
            for _ in range(interval):
                time.sleep(60)
                rss.append(round(service.rss_mb()))
            applied = writer.stop()
            lag = lag_probe(conn, 600)
            diff = h.check_sorted(conn)
            check += 1
            errors = watch.since().get(conn.id, [])
            now = streamjob.claim(conn)
            # Nothing stops the job in this scenario, so it is still the claim it started with.
            same_claim = all(
                now[k] == first[k]
                for k in ("status", "worker_id", "write_epoch", "generation")
            )
            h.record(f"{h.PREFIX}-s7-soak.check", diff["ok"] and not errors and same_claim, check=check, minutes=round((time.monotonic() - started) / 60), applied=applied, lag_after_stop=lag,
                     rss_mb=rss[-interval:], oracle=diff, streaming_errors=errors[:2], claim=now)  # fmt: skip
        h.record(
            f"{h.PREFIX}-s7-soak.memory",
            True,
            first=rss[:5],
            last=rss[-5:],
            max=max(rss),
        )
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


def burst():
    """Writes arrive much faster than the stream applies them: how far does it fall behind, and what does the service's memory do?"""
    import threading

    docs = arg("--burst", 1_000_000)
    topology, conn, service = setup(arg("--docs", 100_000), f"{h.PREFIX}-s7-burst")
    watch = streamjob.Watch([conn])
    try:
        started = time.monotonic()
        before = h.es.count(index=conn.index)["count"]
        writer = threading.Thread(
            target=h.seed,
            args=(conn.coll, docs),
            kwargs={"payload": arg("--payload", 200), "batch": 10000},
            daemon=True,
        )
        writer.start()
        samples = []
        written_at = None
        while True:
            time.sleep(5)
            if written_at is None and not writer.is_alive():
                written_at = time.monotonic() - started
            indexed = h.es.count(index=conn.index)["count"] - before
            samples.append(
                (round(time.monotonic() - started), indexed, round(service.rss_mb()))
            )
            if indexed >= docs and written_at is not None:
                break
            if time.monotonic() - started > 3600:
                break
        caught_up = time.monotonic() - started
        errors = watch.since().get(conn.id, [])
        diff = h.check_sorted(conn)
        h.record(f"{h.PREFIX}-s7-burst", diff["ok"] and not errors, burst=docs, write_seconds=round(written_at or 0), write_rate=round(docs / (written_at or 1)), caught_up_seconds=round(caught_up),
                 apply_rate=round(docs / caught_up), rss_max=max(s[2] for s in samples), rss_last=samples[-1][2], samples=samples[:: max(len(samples) // 12, 1)], oracle=diff, streaming_errors=errors[:2])  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    {"load": load, "soak": soak, "burst": burst}[sys.argv[1]]()
