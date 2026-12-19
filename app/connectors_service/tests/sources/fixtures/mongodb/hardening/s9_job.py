#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The one streaming job of a connector: `<connector id>-streaming`.

    python s9_job.py <step> [count] [--select] [--takeover N] [--docs N] [--rate N] [--keep]

ladder [rounds]       clean stop and SIGKILL of the service in turn under writes: claimed again, same document
two [rounds]          two services on one connector, the one that streams is killed
pause                 streaming turned off and on again before the deadline, then off past the deadline
pause_lost            turned on again before the deadline when the oplog no longer has the position
cancel                the job is canceled through the sync job API while its worker runs
dead [rounds]         the job is canceled while its worker is dead
deleted               the job document is deleted while it streams and while the service is down
changes               configuration, sync rules, pipeline and selection changed while streaming
destination [name ..] another index: `name`, `deleted`, `recreated`, each with `_live` or `_down`

`--select` selects the stream with the sync mode `streaming`, so the full sync reads the change stream.
`changes` always selects it. Every step ends with the oracle.
"""

import datetime as dt
import sys
import threading
import time

import harness as h
from elasticsearch import helpers

from connectors.protocol.connectors import PIPELINE_DEFAULT

PORT = h.port(40)
CONNECTORS = ".elastic-connectors"
# A version is `epoch * 2^38 + milliseconds since the claim`.
EPOCH_SHIFT = 38


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def positional():
    return [
        a
        for i, a in enumerate(sys.argv[2:], 2)
        if not a.startswith("--") and not sys.argv[i - 1].startswith("--")
    ]


def count(default):
    values = positional()
    return int(values[0]) if values else default


TAKEOVER = arg("--takeover", 10)
SELECT = "--select" in sys.argv
DOCS = arg("--docs", 2000)
RATE = arg("--rate", 200)


class Rig:
    def __init__(
        self, name, services=1, select=SELECT, topology=None, service=None, **config
    ):
        self.name = name
        self.topology = topology or h.start_single(f"{h.PREFIX}-mongo-s9", PORT)
        self.conn = h.Conn(f"{h.PREFIX}-s9{name}", self.topology, "s9", "c0")
        self.conn.reset()
        self.conn.coll.drop()
        h.seed(self.conn.coll, DOCS)
        options = {"streaming_takeover_timeout": TAKEOVER, **(service or {})}
        self.services = [
            h.Service(
                f"s9-{name}-{'ab'[i]}",
                [self.conn.id],
                idling=2,
                checkpoint_interval=1,
                service=options,
            )
            for i in range(services)
        ]
        self.select = select
        self.config = config
        self.writer = None
        self.seed = 0

    @property
    def service(self):
        return self.services[0]

    def start(self):
        conn = self.conn
        for service in self.services:
            open(service.log_path, "w").close()
        self.service.start()
        conn.configure(streaming=True, **self.config)
        if self.select:
            conn.select("streaming")
        conn.full_sync()
        streaming(conn)
        for service in self.services[1:]:
            service.start()
        return self

    def write(self):
        self.seed += 1
        self.writer = h.Writer(
            self.conn.coll, rate=RATE, seed=900 + self.seed, keep=DOCS + 500
        )
        self.writer.ids = [d["_id"] for d in self.conn.coll.find({}, {"_id": 1})]
        self.writer.start()

    def stop_writing(self):
        if self.writer is None:
            return 0
        applied = self.writer.stop()
        self.writer = None
        return sum(v for k, v in applied.items() if k != "errors")

    def close(self, remove=True):
        if self.writer is not None:
            self.writer.stop()
        for service in self.services:
            service.stop()
        if remove and "--keep" not in sys.argv:
            self.topology.remove()


def job(conn):
    return conn.streaming_job()


def raw(conn):
    return h.es.get(index=CONNECTORS, id=conn.id)["_source"]


def flag(conn):
    return ((raw(conn).get("scheduling") or {}).get("streaming") or {}).get("enabled")


def token(doc):
    return ((doc.get("position") or {}).get("resume_token") or {}).get("_data")


def snapshots(doc):
    return {
        name: stream.get("snapshot")
        for name, stream in (doc.get("streams") or {}).items()
    }


def snapshot_ids(doc):
    return {
        name: (stream.get("start_position") or {}).get("snapshot")
        for name, stream in (doc.get("streams") or {}).items()
    }


def all_done(doc):
    values = snapshots(doc).values()
    return bool(values) and all(v == "done" for v in values)


def none_done(doc):
    return all(v == "pending" for v in snapshots(doc).values())


def failures(doc):
    return ((doc or {}).get("restart") or {}).get("count") or 0


def last_error(doc):
    return (doc.get("restart") or {}).get("last_error") or doc.get("error") or ""


def summary(doc):
    if doc is None:
        return None
    return {
        "status": doc["status"],
        "generation": doc.get("generation"),
        "worker_id": doc.get("worker_id"),
        "write_epoch": doc.get("write_epoch"),
        "position": token(doc) or doc.get("position"),
        "restart": failures(doc),
        "release_at": doc.get("release_at"),
        "streams": snapshots(doc),
    }


def events(doc, last=6):
    return [
        (e.get("from"), e.get("to"), (e.get("reason") or "")[:110])
        for e in (doc.get("events") or [])[-last:]
    ]


def job_when(conn, description, condition, timeout=120):
    def _check():
        doc = job(conn)
        return doc if doc is not None and condition(doc) else None

    try:
        return h.wait_for(description, _check, timeout, 0.3)
    except TimeoutError:
        h.log(f"{description}: not reached, the job is {summary(job(conn))}")
        h.log(f"events: {events(job(conn) or {})}")
        raise


def job_is(conn, *statuses, timeout=120):
    return job_when(
        conn, f"the streaming job to be {statuses}", lambda d: d["status"] in statuses, timeout
    )  # fmt: skip


def streaming(conn, timeout=180):
    """The job once it runs and saved a position."""
    return job_when(
        conn,
        "the streaming job to run with a saved position",
        lambda d: d["status"] == "in_progress" and d.get("position"),
        timeout,
    )


def claimed_after(conn, before, timeout=None):
    return job_when(
        conn,
        "another claim of the streaming job",
        lambda d: (
            d["status"] == "in_progress"
            and d.get("worker_id") != before.get("worker_id")
            and d.get("position")
        ),
        timeout or TAKEOVER + 120,
    )


def next_generation(conn, before, timeout=120):
    return job_when(
        conn,
        f"a claim with a generation above {before['generation']}",
        lambda d: (
            d["status"] == "in_progress"
            and d["generation"] > before["generation"]
            and d.get("position")
        ),
        timeout,
    )


def content_writes(conn):
    """Write operations the index applied, counted by Elasticsearch. 0 for an index that does not exist."""
    if not h.es.indices.exists(index=conn.index):
        return 0
    indexing = h.es.indices.stats(index=conn.index, metric="indexing")["_all"][
        "primaries"
    ]["indexing"]
    return indexing["index_total"] + indexing["delete_total"]


def index_docs(conn):
    if not h.es.indices.exists(index=conn.index):
        return None
    h.es.indices.refresh(index=conn.index)
    return h.es.count(index=conn.index)["count"]


def written_during(conn, seconds):
    before = content_writes(conn)
    time.sleep(seconds)
    return content_writes(conn) - before


def highest_version(conn):
    h.es.indices.refresh(index=conn.index)
    return max(
        (
            hit["_version"]
            for hit in helpers.scan(
                h.es, index=conn.index, query={"query": {"match_all": {}}},
                version=True, _source=False, size=2000,
            )
        ),
        default=0,
    )  # fmt: skip


def full_syncs(conn):
    return len(conn.jobs("full"))


def one_document(conn):
    return [j["id"] for j in conn.jobs("streaming")] == [conn.streaming_job_id]


def converged(conn, label, timeout=180, query=None):
    diff = h.wait_converged(conn, timeout=timeout, query=query, label=label)
    return bool(diff and diff.ok), diff.summary() if diff else None


def seconds_until(timestamp):
    at = dt.datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    return (at - dt.datetime.now(dt.timezone.utc)).total_seconds()


def set_streaming(conn, enabled, pause_retention=None):
    streaming_ = {"enabled": enabled}
    if pause_retention is not None:
        streaming_["pause_retention"] = pause_retention
    h.es.update(
        index=CONNECTORS, id=conn.id, doc={"scheduling": {"streaming": streaming_}}, refresh=True
    )  # fmt: skip


# ---------------------------------------------------------------- ladder


def ladder():
    rounds = count(4)
    rig = Rig("ladder").start()
    conn = rig.conn
    try:
        started = streaming(conn)
        rig.write()
        epochs = [started["write_epoch"]]
        passed = 0
        for i in range(rounds):
            clean = i % 2 == 0
            time.sleep(3 + i % 3)
            detail = {"round": i, "action": "SIGINT" if clean else "SIGKILL"}
            if clean:
                detail["clean_stop"] = rig.service.stop()
                before = job(conn)
                detail["status_after_stop"] = before["status"]
            else:
                before = job(conn)
                rig.service.kill()
            time.sleep(i % 4)
            rig.service.start()
            after = claimed_after(conn, before)
            epochs.append(after["write_epoch"])
            detail.update(
                before=summary(before),
                after=summary(after),
                position_continues=bool(token(before))
                and token(after) >= token(before),
                same_snapshots=snapshot_ids(after) == snapshot_ids(before)
                and all_done(after),
                one_document=one_document(conn),
            )
            ok = (
                after["write_epoch"] > before["write_epoch"]
                and after["worker_id"] != before["worker_id"]
                and after["generation"] == started["generation"]
                and failures(after) == 0
                and detail["position_continues"]
                and detail["same_snapshots"]
                and detail["one_document"]
                and (not clean or before["status"] == "suspended")
            )
            passed += ok
            h.record("s9.ladder.claim", ok, **detail)
        time.sleep(3)
        applied = rig.stop_writing()
        ok, diff = converged(conn, f"after {rounds} stops and kills")
        doc = job(conn)
        h.record(
            "s9.ladder",
            ok
            and passed == rounds
            and epochs == sorted(set(epochs))
            and full_syncs(conn) == 1
            and failures(doc) == 0,
            rounds=rounds, claims_ok=passed, epochs=epochs, applied=applied, oracle=diff,
            full_syncs=full_syncs(conn), job=summary(doc),
        )  # fmt: skip
    finally:
        rig.close()


# ---------------------------------------------------------------- two services


def change_stream_readers(client, namespace):
    """Connections that wait in a read of a change stream on the collection."""
    pipeline = [
        {"$currentOp": {"allUsers": True, "idleConnections": False}},
        {"$match": {"ns": namespace, "op": "getmore"}},
    ]
    return {
        op.get("client")
        for op in client.admin.aggregate(pipeline)
        if any(
            "$changeStream" in stage
            for stage in ((op.get("cursor") or {}).get("originatingCommand") or {}).get("pipeline") or []
        )
    }  # fmt: skip


def executions(rig):
    return {s.name: s.log_count("Executing streaming sync") for s in rig.services}


def two():
    rounds = count(3)
    rig = Rig("two", services=2).start()
    conn = rig.conn
    samples = []
    stop = threading.Event()

    def sample():
        while not stop.is_set():
            try:
                doc = job(conn)
                readers = change_stream_readers(rig.topology.client, "s9.c0")
                samples.append((doc["status"], doc.get("worker_id"), len(readers)))
            except Exception as e:
                h.log(f"sample failed: {e}")
            time.sleep(0.2)

    try:
        streaming(conn)
        rig.write()
        sampler = threading.Thread(target=sample, daemon=True)
        sampler.start()
        time.sleep(8)
        passed = 0
        started = sum(executions(rig).values())
        for i in range(rounds):
            before = streaming(conn)
            counts = executions(rig)
            holder = next(
                s for s in rig.services if s.log_count(f"as worker {before['worker_id']}")
            )  # fmt: skip
            other = next(s for s in rig.services if s is not holder)
            killed_at = time.monotonic()
            holder.kill()
            after = claimed_after(conn, before)
            took = time.monotonic() - killed_at
            # The job document names the new worker a moment before its log line is written.
            try:
                h.wait_for("the reader of the new worker", lambda counts=counts: executions(rig) != counts, 5, 0.2)  # fmt: skip
            except TimeoutError:
                pass
            started_by = {name: n - counts[name] for name, n in executions(rig).items()}
            detail = {
                "round": i, "killed": holder.name, "seconds": round(took, 1), "takeover": TAKEOVER,
                "before": summary(before), "after": summary(after), "readers_started": started_by,
                "taking_over_logged": other.log_count("Taking over a streaming sync that stopped reporting"),
            }  # fmt: skip
            ok = (
                TAKEOVER * 0.75 <= took <= TAKEOVER + 15
                and after["write_epoch"] > before["write_epoch"]
                and after["generation"] == before["generation"]
                and failures(after) == failures(before)
                and token(after) >= token(before)
                and started_by == {holder.name: 0, other.name: 1}
            )
            passed += ok
            h.record("s9.two.takeover", ok, **detail)
            time.sleep(2 + i)
            holder.start()
            time.sleep(6)
        applied = rig.stop_writing()
        ok, diff = converged(conn, f"after {rounds} takeovers")
        stop.set()
        sampler.join(timeout=10)
        workers = {worker for status, worker, _ in samples if status == "in_progress"}
        most_readers = max((readers for _, _, readers in samples), default=None)
        total = sum(executions(rig).values()) - started
        h.record(
            "s9.two",
            ok
            and passed == rounds
            and most_readers == 1
            and total == rounds
            and len(workers) == rounds + 1
            and one_document(conn)
            and full_syncs(conn) == 1,
            rounds=rounds, takeovers_ok=passed, samples=len(samples), most_change_stream_readers=most_readers,
            samples_with_a_reader=sum(1 for s in samples if s[2]), readers_started=total, workers_on_the_job=len(workers),
            statuses=sorted({s[0] for s in samples}), applied=applied, oracle=diff, job=summary(job(conn)),
        )  # fmt: skip
    finally:
        stop.set()
        rig.close()


# ---------------------------------------------------------------- pause


def pause():
    retention = arg("--retention", 20)
    rig = Rig("pause").start()
    conn = rig.conn
    try:
        before = streaming(conn)
        rig.write()
        time.sleep(5)
        fulls = full_syncs(conn)

        set_streaming(conn, False)
        paused = job_is(conn, "canceled")
        idle = written_during(conn, 10)
        applied = rig.stop_writing()
        behind = h.check(conn)
        detail = {
            "before": summary(before), "paused": summary(paused), "release_in_hours": round(seconds_until(paused["release_at"]) / 3600, 2) if paused.get("release_at") else None,
            "written_to_the_index_while_paused": idle, "index_while_paused": behind.summary(), "events": events(paused, 3),
        }  # fmt: skip
        ok = (
            bool(token(paused))
            and token(paused) >= token(before)
            and all_done(paused)
            and detail["release_in_hours"] is not None
            and 23.9 <= detail["release_in_hours"] <= 24
            and idle == 0
            and not behind.ok
            and job(conn)["status"] == "canceled"
        )
        h.record("s9.pause.off", ok, applied_while_paused=applied, **detail)

        set_streaming(conn, True)
        resumed = streaming(conn)
        ok, diff = converged(conn, "resumed before the deadline")
        detail = {
            "resumed": summary(resumed), "oracle": diff, "full_syncs": full_syncs(conn) - fulls,
            "same_snapshots": snapshot_ids(resumed) == snapshot_ids(paused), "events": events(resumed, 3),
        }  # fmt: skip
        h.record(
            "s9.pause.on_before_the_deadline",
            ok
            and resumed["generation"] == paused["generation"] + 1
            and resumed["write_epoch"] > paused["write_epoch"]
            and resumed.get("release_at") is None
            and token(resumed) >= token(paused)
            and all_done(resumed)
            and detail["same_snapshots"]
            and detail["full_syncs"] == 0,
            **detail,
        )

        # The deadline of the connector, in seconds.
        rig.write()
        time.sleep(3)
        set_streaming(conn, False, pause_retention=retention)
        paused = job_is(conn, "canceled")
        left = seconds_until(paused["release_at"])
        released = job_when(
            conn,
            "the paused job to be released",
            lambda d: d.get("position") is None and none_done(d) and d.get("release_at") is None,
            retention + 90,
        )  # fmt: skip
        detail = {
            "retention": retention, "seconds_left_when_paused": round(left, 1), "paused": summary(paused), "released": summary(released),
            "events": events(released, 3), "logged": rig.service.log_count("was not turned on again in time"),
        }  # fmt: skip
        h.record(
            "s9.pause.past_the_deadline",
            bool(token(paused))
            and retention - 10 <= left <= retention
            and released["status"] == "canceled"
            and any("not turned on again in time" in e[2] for e in events(released))
            and detail["logged"] >= 1,
            **detail,
        )

        set_streaming(conn, True)
        waiting = job_is(conn, "pending", "suspended", "in_progress", "error")
        idle = written_during(conn, 15)
        waiting = job(conn)
        applied = rig.stop_writing()
        behind = h.check(conn)
        detail = {
            "waiting": summary(waiting), "written_to_the_index": idle, "index": behind.summary(), "full_syncs": full_syncs(conn) - fulls,
        }  # fmt: skip
        h.record(
            "s9.pause.on_after_the_deadline_waits",
            waiting["status"] in ("pending", "suspended")
            and waiting.get("position") is None
            and none_done(waiting)
            and failures(waiting) == 0
            and idle == 0
            and not behind.ok
            and detail["full_syncs"] == 0,
            applied_while_off=applied, **detail,
        )  # fmt: skip

        conn.full_sync()
        again = streaming(conn)
        rig.write()
        time.sleep(6)
        rig.stop_writing()
        ok, diff = converged(conn, "after the full sync")
        h.record(
            "s9.pause.full_sync_starts_it_again",
            ok and all_done(again) and one_document(conn),
            job=summary(again), oracle=diff, events=events(again, 4),
        )  # fmt: skip
    finally:
        rig.close()


def pause_lost():
    from r3_oplog import Filler, window

    topology = h.start_single(
        f"{h.PREFIX}-mongo-s9", PORT, oplog_mb=990,
        args=("--setParameter", "minSnapshotHistoryWindowInSeconds=1", "--wiredTigerCacheSizeGB", "0.5"),
    )  # fmt: skip
    rig = Rig("lost", topology=topology).start()
    conn = rig.conn
    client = topology.client
    try:
        streaming(conn)
        rig.write()
        time.sleep(5)
        fulls = full_syncs(conn)
        set_streaming(conn, False)
        paused = job_is(conn, "canceled")
        time.sleep(2)
        stopped_at = window(client)[1]
        filler = Filler(client, arg("--filler", 60))
        filler.start()
        try:
            h.wait_for(
                "the position to leave the oplog",
                lambda: window(client)[0] > stopped_at,
                600,
                2,
            )
        finally:
            filler.stop()
        covers = window(client)[2]
        applied = rig.stop_writing()
        writes = content_writes(conn)
        before_failures = failures(paused)

        set_streaming(conn, True)
        failed = job_when(
            conn, "the job to fail", lambda d: failures(d) > before_failures, 120
        )
        time.sleep(20)
        waiting = job(conn)
        behind = h.check(conn)
        detail = {
            "paused": summary(paused), "oplog_covers_seconds": covers, "error": last_error(failed)[:300], "failed": summary(failed),
            "waiting": summary(waiting), "written_to_the_index": content_writes(conn) - writes, "index": behind.summary(),
            "full_syncs": full_syncs(conn) - fulls, "events": events(waiting, 4),
        }  # fmt: skip
        h.record(
            "s9.pause_lost.fails",
            bool(token(paused))
            and bool(paused.get("release_at"))
            and "can't continue from the stored position" in last_error(failed)
            and "Run a full sync" in last_error(failed)
            and waiting["status"] == "error"
            and failures(waiting) == before_failures + 1
            and waiting.get("position") is None
            and none_done(waiting)
            and detail["written_to_the_index"] == 0
            and not behind.ok
            and detail["full_syncs"] == 0,
            applied_while_paused=applied, **detail,
        )  # fmt: skip

        conn.full_sync()
        again = streaming(conn)
        rig.write()
        time.sleep(6)
        rig.stop_writing()
        ok, diff = converged(conn, "after the full sync")
        h.record(
            "s9.pause_lost.full_sync_recovers",
            ok and all_done(again) and one_document(conn),
            job=summary(again), oracle=diff, events=events(again, 4),
        )  # fmt: skip
    finally:
        rig.close()


# ---------------------------------------------------------------- cancel


def cancel():
    rig = Rig("cancel").start()
    conn = rig.conn
    try:
        before = streaming(conn)
        rig.write()
        time.sleep(5)
        fulls = full_syncs(conn)
        conn.cancel(conn.streaming_job_id)
        canceled = job_is(conn, "canceled")
        idle = written_during(conn, 10)
        applied = rig.stop_writing()
        behind = h.check(conn)
        detail = {
            "before": summary(before), "canceled": summary(canceled), "flag": flag(conn), "written_to_the_index_afterwards": idle,
            "index": behind.summary(), "events": events(canceled, 3),
        }  # fmt: skip
        h.record(
            "s9.cancel.live",
            detail["flag"] is False
            and bool(token(canceled))
            and token(canceled) >= token(before)
            and all_done(canceled)
            and bool(canceled.get("release_at"))
            and idle == 0
            and not behind.ok
            and job(conn)["status"] == "canceled",
            applied_while_canceled=applied, **detail,
        )  # fmt: skip

        set_streaming(conn, True)
        resumed = streaming(conn)
        ok, diff = converged(conn, "turned on again")
        h.record(
            "s9.cancel.on_again",
            ok
            and resumed["generation"] == canceled["generation"] + 1
            and resumed["write_epoch"] > canceled["write_epoch"]
            and resumed.get("release_at") is None
            and snapshot_ids(resumed) == snapshot_ids(canceled)
            and full_syncs(conn) == fulls
            and one_document(conn),
            resumed=summary(resumed), oracle=diff, full_syncs=full_syncs(conn) - fulls,
        )  # fmt: skip
    finally:
        rig.close()


def dead():
    rounds = count(2)
    rig = Rig("dead").start()
    conn = rig.conn
    try:
        rig.write()
        fulls = full_syncs(conn)
        passed = 0
        for i in range(rounds):
            # In odd rounds no service runs until the lease has ended.
            late = i % 2 == 1
            before = streaming(conn)
            time.sleep(3)
            rig.service.kill()
            before = job(conn)
            lease_left = seconds_until(before["lease_expires_at"])
            conn.cancel(conn.streaming_job_id)
            canceling = job(conn)
            if late:
                time.sleep(max(lease_left, 0) + 5)
                still = job(conn)
            else:
                still = canceling
            rig.service.start()
            statuses = []

            def ended(statuses=statuses, before=before):
                doc = job(conn)
                statuses.append((round(seconds_until(before["lease_expires_at"]), 1), doc["status"]))  # fmt: skip
                return doc if doc["status"] == "canceled" else None

            canceled = h.wait_for("the job to be canceled", ended, TAKEOVER + 90, 0.3)
            # Negative while the lease of the dead worker still ran.
            early = [
                left for left, status in statuses if status == "canceled" and left > 0.5
            ]
            detail = {
                "round": i, "service_started": "after the lease ended" if late else "at once", "lease_left_at_cancel": round(lease_left, 1),
                "status_after_cancel": canceling["status"], "status_before_the_service_started": still["status"],
                "canceling_samples": sum(1 for _, s in statuses if s == "canceling"), "canceled_before_the_lease_ended": early,
                "flag": flag(conn), "canceled": summary(canceled), "events": events(canceled, 2),
                "logged": rig.service.log_count("Ended a canceled streaming sync without a worker"),
            }  # fmt: skip
            ok = (
                canceling["status"] == "canceling"
                and still["status"] == "canceling"
                and not early
                and detail["flag"] is False
                and bool(canceled.get("release_at"))
                and bool(token(canceled))
                and token(canceled) == token(before)
                and all_done(canceled)
                and canceled["write_epoch"] > before["write_epoch"]
                # A service that looks before the lease ended only clears the flag, the scheduler then ends the job.
                and events(canceled)[-1][:2] == ("canceling", "canceled")
                and any(
                    reason in events(canceled)[-1][2]
                    for reason in ("its worker was gone", "streaming was turned off")
                )
            )
            h.record("s9.dead.canceled", ok, **detail)
            time.sleep(8)
            stays = job(conn)["status"]
            set_streaming(conn, True)
            resumed = streaming(conn)
            ok2 = (
                stays == "canceled"
                and resumed["generation"] == canceled["generation"] + 1
                and resumed["write_epoch"] > canceled["write_epoch"]
                and snapshot_ids(resumed) == snapshot_ids(before)
            )
            passed += ok and ok2
            h.record(
                "s9.dead.on_again", ok2, round=i, status_before=stays, resumed=summary(resumed)
            )  # fmt: skip
        applied = rig.stop_writing()
        ok, diff = converged(conn, "after the cancels of a dead worker")
        h.record(
            "s9.dead",
            ok and passed == rounds and full_syncs(conn) == fulls and one_document(conn),
            rounds=rounds, rounds_ok=passed, applied=applied, oracle=diff, full_syncs=full_syncs(conn) - fulls,
        )  # fmt: skip
    finally:
        rig.close()


# ---------------------------------------------------------------- deleted


def deleted():
    rig = Rig("deleted").start()
    conn = rig.conn
    try:
        for running in (True, False):
            name = "while_streaming" if running else "while_the_service_is_down"
            before = streaming(conn)
            rig.write()
            time.sleep(6)
            before = streaming(conn)
            fulls = full_syncs(conn)
            if not running:
                rig.service.stop()
                before = job_is(conn, "suspended")
            conn.delete_streaming_job()
            if not running:
                writes = content_writes(conn)
                rig.service.start()
            created = job_when(
                conn, "the job document to exist again", lambda d: True, 90
            )
            if running:
                # The worker of the deleted document finds out at its next report.
                time.sleep(TAKEOVER)
                writes = content_writes(conn)
            time.sleep(15)
            waiting = job(conn)
            written = content_writes(conn) - writes
            applied = rig.stop_writing()
            behind = h.check(conn)
            version = highest_version(conn)
            detail = {
                "before": summary(before), "created": summary(created), "waiting": summary(waiting), "written_to_the_index": written,
                "index": behind.summary(), "highest_version": version, "highest_epoch_in_the_index": version >> EPOCH_SHIFT,
                "events": events(waiting, 3), "full_syncs": full_syncs(conn) - fulls,
                "lost_logged": rig.service.log_count("does not exist anymore"),
            }  # fmt: skip
            h.record(
                f"s9.deleted.{name}.created_again",
                created.get("position") is None
                and none_done(created)
                and waiting["status"] in ("pending", "suspended")
                and waiting.get("position") is None
                and none_done(waiting)
                and failures(waiting) == 0
                and written == 0
                and not behind.ok
                and detail["full_syncs"] == 0
                and one_document(conn),
                applied=applied, **detail,
            )  # fmt: skip

            full = conn.full_sync(expect=("completed", "error"))
            if full["status"] != "completed":
                h.log(f"the first full sync failed: {full.get('error')}")
                conn.full_sync()
            again = streaming(conn)
            # Changes to documents the lost epochs wrote: a version below theirs would be rejected or lose.
            ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(600)]
            conn.coll.update_many({"_id": {"$in": ids[:300]}}, {"$set": {"name": f"after {name}"}, "$inc": {"v": 1}})  # fmt: skip
            conn.coll.delete_many({"_id": {"$in": ids[300:400]}})
            for doc_id in ids[400:500]:
                conn.coll.replace_one({"_id": doc_id}, {"name": f"replaced after {name}", "v": -2})  # fmt: skip
            h.seed(conn.coll, 100)
            ok, diff = converged(conn, f"deleted {name}: after the full sync")
            after = highest_version(conn)
            detail = {
                "first_full_sync": full["status"], "first_full_sync_error": (full.get("error") or "")[:200], "job": summary(again),
                "highest_epoch_before": version >> EPOCH_SHIFT, "highest_epoch_after": after >> EPOCH_SHIFT, "oracle": diff,
                "stale_writes_logged": rig.service.log_count("because a later claim of the connector wrote it"),
            }  # fmt: skip
            h.record(
                f"s9.deleted.{name}.full_sync_recovers",
                ok
                and full["status"] == "completed"
                and again["write_epoch"] > version >> EPOCH_SHIFT
                and after >> EPOCH_SHIFT == again["write_epoch"]
                and failures(again) == 0
                and all_done(again)
                and one_document(conn),
                **detail,
            )  # fmt: skip
    finally:
        rig.close()


# ---------------------------------------------------------------- changes


def put_configuration(conn, **values):
    h.api("PUT", f"/_connector/{conn.id}/_configuration", {"values": values})


def kept(before, after):
    return (
        bool(token(before))
        and bool(token(after))
        and token(after) >= token(before)
        and all_done(after)
        and snapshot_ids(after) == snapshot_ids(before)
    )


def write_for(rig, seconds):
    rig.write()
    time.sleep(seconds)
    return rig.stop_writing()


def changes():
    from r4_security import start_auth

    topology = start_auth(f"{h.PREFIX}-mongo-s9", PORT)
    rig = Rig("changes", select=True, topology=topology, user="root", password="rootpw").start()  # fmt: skip
    conn = rig.conn
    admin = topology.client.admin
    stream = conn.stream
    try:
        fulls = full_syncs(conn)

        # A field the source lists as safe for the position.
        before = streaming(conn)
        rig.write()
        admin.command("updateUser", "root", pwd="rootpw2")
        put_configuration(conn, password="rootpw2")
        after = next_generation(conn, before)
        time.sleep(5)
        applied = rig.stop_writing()
        ok, diff = converged(conn, "password changed")
        h.record(
            "s9.changes.safe_field",
            ok
            and kept(before, after)
            and after["write_epoch"] > before["write_epoch"]
            and after["connector"]["configuration"]["password"]["value"] == "rootpw2"
            and failures(after) == failures(before)
            and full_syncs(conn) == fulls,
            before=summary(before), after=summary(after), applied=applied, oracle=diff, events=events(after, 3),
        )  # fmt: skip

        # Sync rules.
        rule = {"id": "r1", "policy": "exclude", "field": "name", "rule": "starts_with", "value": "rep", "order": 0,
                "created_at": "2024-01-01T00:00:00Z", "updated_at": "2024-01-01T00:00:00Z"}  # fmt: skip
        query = {"name": {"$not": {"$regex": "^rep"}}}
        before = streaming(conn)
        rig.write()
        conn.set_filtering(rules=[rule])
        after = next_generation(conn, before)
        time.sleep(5)
        applied = rig.stop_writing()
        stored = [r["id"] for r in after["connector"]["filtering"]["rules"]]
        # Documents written before the change keep their form until a full sync.
        conn.full_sync()
        with_rule = streaming(conn)
        applied += write_for(rig, 8)
        ok, diff = converged(conn, "with a basic rule", query=query)
        excluded = conn.coll.count_documents({"name": {"$regex": "^rep"}})
        h.record(
            "s9.changes.sync_rules",
            ok and kept(before, after) and "r1" in stored and excluded > 0 and failures(with_rule) == 0,
            before=summary(before), after=summary(after), rules_on_the_job=stored, applied=applied, excluded_documents=excluded, oracle=diff,
            events=events(after, 3),
        )  # fmt: skip
        before = streaming(conn)
        conn.set_filtering()
        after = next_generation(conn, before)
        conn.full_sync()
        streaming(conn)
        applied = write_for(rig, 5)
        ok, diff = converged(conn, "rule removed")
        h.record(
            "s9.changes.sync_rules_removed",
            ok and kept(before, after),
            before=summary(before), after=summary(after), applied=applied, oracle=diff,
        )  # fmt: skip

        # The pipeline.
        pipeline = f"{h.PREFIX}-s9-pipeline"
        h.es.ingest.put_pipeline(
            id=pipeline, processors=[{"set": {"field": "piped", "value": "yes"}}]
        )
        before = streaming(conn)
        # A connector without pipeline settings uses the defaults. The copy of a job that Elasticsearch created has no pipeline either.
        original = (
            raw(conn).get("pipeline")
            or before["connector"].get("pipeline")
            or dict(PIPELINE_DEFAULT)
        )
        h.es.update(index=CONNECTORS, id=conn.id, doc={"pipeline": {**original, "name": pipeline}}, refresh=True)  # fmt: skip
        after = next_generation(conn, before)
        ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(50)]
        conn.coll.update_many({"_id": {"$in": ids}}, {"$inc": {"v": 1}})

        def piped():
            h.es.indices.refresh(index=conn.index)
            return h.es.count(index=conn.index, query={"term": {"piped": "yes"}})["count"]  # fmt: skip

        try:
            h.wait_for("the changed documents to pass the pipeline", lambda: piped() == 50, 60)  # fmt: skip
        except TimeoutError:
            pass
        through = piped()
        back = streaming(conn)
        h.es.update(index=CONNECTORS, id=conn.id, doc={"pipeline": original}, refresh=True)  # fmt: skip
        restored = next_generation(conn, back)
        conn.full_sync()
        streaming(conn)
        applied = write_for(rig, 5)
        ok, diff = converged(conn, "pipeline changed and restored")
        h.record(
            "s9.changes.pipeline",
            ok
            and kept(before, after)
            and kept(back, restored)
            and after["connector"]["pipeline"]["name"] == pipeline
            and restored["connector"]["pipeline"]["name"] == original["name"]
            and through == 50,
            before=summary(before), after=summary(after), restored=summary(restored), documents_through_the_pipeline=through,
            applied=applied, oracle=diff, events=events(restored, 4),
        )  # fmt: skip

        # A field that points at other data.
        other = topology.client["s9"]["c1"]
        other.drop()
        other.insert_many([{"_id": f"other-{i}", "name": "other"} for i in range(50)])
        before = streaming(conn)
        fulls = full_syncs(conn)
        rig.write()
        put_configuration(conn, collection="c1")
        cleared = job_when(
            conn,
            "the position to be cleared",
            lambda d: d.get("position") is None and none_done(d) and d["connector"]["configuration"]["collection"]["value"] == "c1",
            120,
        )  # fmt: skip
        other.insert_one({"_id": "other-new", "name": "other"})
        idle = written_during(conn, 10)
        elsewhere = job(conn)
        put_configuration(conn, collection="c0")
        back = job_when(
            conn,
            "the job to have the first collection again",
            lambda d: d["connector"]["configuration"]["collection"]["value"] == "c0",
            120,
        )
        idle += written_during(conn, 10)
        back = job(conn)
        applied = rig.stop_writing()
        behind = h.check(conn)
        detail = {
            "before": summary(before), "cleared": summary(cleared), "with_the_other_collection": summary(elsewhere), "back": summary(back),
            "written_to_the_index": idle, "index": behind.summary(), "events": events(back, 5), "full_syncs": full_syncs(conn) - fulls,
        }  # fmt: skip
        h.record(
            "s9.changes.unsafe_field",
            cleared["generation"] > before["generation"]
            and all(d["status"] in ("pending", "suspended") for d in (cleared, elsewhere, back))
            and all(d.get("position") is None and none_done(d) for d in (elsewhere, back))
            and failures(back) == failures(before)
            and idle == 0
            and not behind.ok
            and detail["full_syncs"] == 0,
            applied=applied, **detail,
        )  # fmt: skip
        conn.wait_connected()
        conn.full_sync()
        again = streaming(conn)
        applied = write_for(rig, 6)
        ok, diff = converged(conn, "after the full sync for the collection")
        h.record(
            "s9.changes.unsafe_field.full_sync_recovers",
            ok and all_done(again),
            job=summary(again), applied=applied, oracle=diff,
        )  # fmt: skip

        # The stream is selected with the sync mode `full`: no stream is left to stream.
        before = streaming(conn)
        fulls = full_syncs(conn)
        rig.write()
        conn.select("full")
        off = job_when(conn, "the job to be canceled without the stream", lambda d: d["status"] == "canceled" and stream not in d["streams"], 120)  # fmt: skip
        released = job_when(conn, "the position to be released", lambda d: d.get("position") is None, 120)  # fmt: skip
        idle = written_during(conn, 10)
        applied = rig.stop_writing()
        behind = h.check(conn)
        conn.full_sync()
        ok, diff = converged(conn, "full sync with the sync mode full")
        time.sleep(5)
        still = job(conn)
        h.record(
            "s9.changes.selected_as_full",
            ok
            and idle == 0
            and not behind.ok
            and still["status"] == "canceled"
            and stream not in still["streams"]
            and still.get("position") is None
            and flag(conn) is True,
            before=summary(before), off=summary(off), released=summary(released), after_the_full_sync=summary(still),
            written_to_the_index=idle, index_before_the_full_sync=behind.summary(), applied=applied, oracle=diff, events=events(still, 4),
        )  # fmt: skip

        # Selected for streaming again: it waits for the next full sync.
        rig.write()
        conn.select("streaming")
        entry = job_when(conn, "the stream to get its entry", lambda d: stream in d["streams"] and d["status"] != "canceled", 120)  # fmt: skip
        idle = written_during(conn, 12)
        waiting = job(conn)
        applied = rig.stop_writing()
        behind = h.check(conn)
        detail = {
            "entry": summary(entry), "waiting": summary(waiting), "written_to_the_index": idle, "index": behind.summary(),
            "full_syncs": full_syncs(conn) - fulls, "events": events(waiting, 4),
        }  # fmt: skip
        waits = (
            waiting["status"] in ("pending", "suspended")
            and snapshots(waiting) == {stream: "pending"}
            and waiting.get("position") is None
            and idle == 0
            and not behind.ok
        )
        started = None
        if not waits:
            # The job had released everything, so it takes the position the last full sync stored and repeats the changes since.
            ok, diff = converged(conn, "streamed without a new full sync", timeout=90)
            start = job(conn)["streams"][stream].get("start_position") or {}
            started = {"converged": ok, "start_position": start, "oracle": diff}
            waits = ok and bool(
                {"cluster_time", "resume_token"} & set(start.get("state") or {})
            )
        h.record(
            "s9.changes.selected_for_streaming_waits_or_repeats",
            waits
            and waiting["generation"] > still["generation"]
            and failures(waiting) == failures(still)
            and detail["full_syncs"] == 1,
            applied=applied, started_from_the_last_full_sync=started, **detail,
        )  # fmt: skip
        conn.full_sync()
        again = streaming(conn)
        applied = write_for(rig, 6)
        ok, diff = converged(conn, "selected for streaming again")
        h.record(
            "s9.changes.selected_for_streaming.full_sync_starts_it",
            ok and all_done(again),
            job=summary(again), applied=applied, oracle=diff,
        )  # fmt: skip

        # The stream is removed from the selection.
        before = streaming(conn)
        rig.write()
        h.es.update(index=CONNECTORS, id=conn.id, doc={"selected_streams": []}, refresh=True)  # fmt: skip
        off = job_when(
            conn,
            "the job to be canceled without the stream",
            lambda d: d["status"] == "canceled" and stream not in d["streams"] and d.get("position") is None,
            120,
        )  # fmt: skip
        idle = written_during(conn, 10)
        applied = rig.stop_writing()
        behind = h.check(conn)
        conn.select("streaming")
        job_when(conn, "the stream to get its entry", lambda d: stream in d["streams"] and d["status"] != "canceled", 120)  # fmt: skip
        conn.full_sync()
        again = streaming(conn)
        applied += write_for(rig, 6)
        ok, diff = converged(conn, "removed and selected again")
        h.record(
            "s9.changes.removed_from_the_selection",
            ok and idle == 0 and not behind.ok and all_done(again) and one_document(conn),
            before=summary(before), off=summary(off), written_to_the_index=idle, index_while_removed=behind.summary(),
            again=summary(again), applied=applied, oracle=diff, events=events(again, 6),
        )  # fmt: skip
    finally:
        rig.close()


# ---------------------------------------------------------------- destination


def destination():
    variants = positional() or [
        "name_live", "name_down", "deleted_live", "deleted_down", "recreated_live", "recreated_down",
    ]  # fmt: skip
    topology = h.start_single(f"{h.PREFIX}-mongo-s9", PORT)
    try:
        for variant in variants:
            # A connector per variant: every failure in a row doubles the delay before the next attempt.
            rig = Rig(f"dst-{variant.replace('_', '-')}", topology=topology).start()
            try:
                destination_variant(rig, variant)
            finally:
                rig.close(remove=False)
    finally:
        if "--keep" not in sys.argv:
            topology.remove()


def destination_variant(rig, variant):
    conn = rig.conn
    change, _, when = variant.partition("_")
    live = when == "live"
    label = f"s9.destination.{variant}"
    before = streaming(conn)
    rig.write()
    time.sleep(4)
    before = streaming(conn)
    fulls = full_syncs(conn)
    old_index = conn.index
    if not live:
        rig.service.stop()
        before = job_is(conn, "suspended")

    if change == "name":
        conn.index = f"{h.INDEX_PREFIX}{conn.id}-new"
        h.api("PUT", f"/_connector/{conn.id}/_index_name", {"index_name": conn.index})  # fmt: skip
    else:
        h.es.indices.delete(index=conn.index)
        if change == "recreated":
            h.es.indices.create(index=conn.index)
    changed_at = time.monotonic()

    by_the_running_job = None
    if live and change != "name":
        # A running job does not look at its index again, the next claim does.
        time.sleep(8)
        by_the_running_job = {"documents": index_docs(conn), "writes": content_writes(conn)}  # fmt: skip
        rig.service.stop()
        h.es.indices.delete(index=conn.index, ignore_unavailable=True)
        if change == "recreated":
            h.es.indices.create(index=conn.index)
    if not rig.service.alive():
        rig.service.start()

    failed = job_when(conn, "the claim to fail", lambda d, before=before: failures(d) > failures(before), 120)  # fmt: skip
    at_failure = {"documents": index_docs(conn), "writes": content_writes(conn)}
    time.sleep(15)
    waiting = job(conn)
    later = {"documents": index_docs(conn), "writes": content_writes(conn)}
    applied = rig.stop_writing()
    detail = {
        "index": conn.index, "was": old_index, "before": summary(before), "failed": summary(failed), "error": last_error(failed)[:300],
        "seconds_until_failed": round(time.monotonic() - changed_at - 15, 1), "waiting": summary(waiting),
        "index_at_the_failure": at_failure, "index_15_seconds_later": later, "written_by_the_running_job": by_the_running_job,
        "full_syncs": full_syncs(conn) - fulls, "events": events(waiting, 4),
    }  # fmt: skip
    untouched = at_failure == later and not later["documents"] and later["writes"] == 0
    h.record(
        f"{label}.claim_fails",
        "Run a full sync" in last_error(failed)
        and "is not the one the last full sync wrote to" in last_error(failed)
        and waiting["status"] == "error"
        and failures(waiting) == failures(before) + 1
        and waiting.get("position") is None
        and none_done(waiting)
        and waiting["connector"]["index_name"] == conn.index
        and untouched
        and detail["full_syncs"] == 0,
        applied=applied, **detail,
    )  # fmt: skip
    if by_the_running_job is not None:
        # A job that runs does not notice that its index was replaced, the next claim does.
        h.log(
            f"{label}: the running job wrote {by_the_running_job} before the next claim"
        )

    conn.full_sync()
    again = streaming(conn)
    applied = write_for(rig, 6)
    ok, diff = converged(conn, f"{variant}: after the full sync")
    destinations = {
        name: (s.get("start_position") or {}).get("destination")
        for name, s in again["streams"].items()
    }
    h.record(
        f"{label}.full_sync_recovers",
        ok
        and all_done(again)
        and all(str(d).startswith(f"{conn.index}/") for d in destinations.values())
        and one_document(conn),
        job=summary(again), destinations=destinations, applied=applied, oracle=diff,
    )  # fmt: skip


if __name__ == "__main__":
    {
        "ladder": ladder,
        "two": two,
        "pause": pause,
        "pause_lost": pause_lost,
        "cancel": cancel,
        "dead": dead,
        "deleted": deleted,
        "changes": changes,
        "destination": destination,
    }[sys.argv[1]]()
