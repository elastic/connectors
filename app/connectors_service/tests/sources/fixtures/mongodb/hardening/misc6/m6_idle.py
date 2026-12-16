#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Cursor idle timeout and logical session expiry on the server while a read is paused.

    python m6_idle.py [full_es] [full_stop] [tail_es] [tail_stop] [stream_es] [stream_kill] [--pause N]

mongod runs with cursorTimeoutMillis=10 s and a logical session timeout of 2 minutes (TTL monitor every 5 s).
*_es: Elasticsearch hangs behind a proxy for --pause seconds (default 300).  *_stop: the service is frozen with SIGSTOP.
full = stream not selected, tail = stream selected with the sync mode streaming.
"""

import json
import os
import subprocess
import sys
import time

import harness as h

PORT, PROXY = h.port(97), h.port(68)
CONTROL = os.path.join(h.WORK, "run", "esproxy.json")


def faults(**v):
    with open(CONTROL + ".tmp", "w") as f:
        json.dump(v, f)
    os.replace(CONTROL + ".tmp", CONTROL)


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def since(service, offset):
    with open(service.log_path, errors="replace") as f:
        f.seek(offset)
        return f.read()


def sessions(client):
    try:
        return client["config"]["system.sessions"].count_documents({})
    except Exception as e:
        return str(e)[:60]


def cursors(client):
    return [
        (
            c["cursor"].get("originatingCommand", {}).get("aggregate")
            or c["cursor"].get("originatingCommand", {}).get("find"),
            c["cursor"].get("awaitData"),
        )
        for c in client.admin.aggregate(
            [
                {"$currentOp": {"allUsers": True, "idleCursors": True}},
                {"$match": {"type": "idleCursor", "ns": {"$regex": "^idle6"}}},
            ]
        )
    ]


def count(conn):
    try:
        return (
            h.es.count(index=conn.index)["count"]
            if h.es.indices.exists(index=conn.index)
            else 0
        )
    except Exception:
        return 0


def main():
    steps = [a for a in sys.argv[1:] if not a.startswith("--") and not a.isdigit()] or [
        "full_es",
        "full_stop",
        "tail_es",
        "tail_stop",
        "stream_es",
        "stream_kill",
    ]
    pause = arg("--pause", 300)
    faults()
    proxy = subprocess.Popen(
        [
            sys.executable,
            os.path.join(h.HERE, "esproxy.py"),
            str(PROXY),
            h.ES_URL.split("//")[1],
            CONTROL,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    topology = h.start_single(
        f"{h.PREFIX}-m6-idle",
        PORT,
        args=(
            "--setParameter",
            "cursorTimeoutMillis=10000",
            "--setParameter",
            "localLogicalSessionTimeoutMinutes=2",
            "--setParameter",
            "logicalSessionRefreshMillis=10000",
            "--setParameter",
            "ttlMonitorSleepSecs=5",
        ),
    )
    client = topology.client
    conn = h.Conn(f"{h.PREFIX}-m6-idle", topology, "idle6", "c0")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 60000, payload=300)
    service = h.Service(
        "idle6",
        [conn.id],
        checkpoint_interval=2,
        service={"idle_job_timeout": 1800, "streaming_takeover_timeout": 1200},
        es_url=f"http://localhost:{PROXY}",
    ).start(truncate_log=True)
    try:
        conn.configure()
        for step in [s for s in steps if s.startswith(("full", "tail"))]:
            kind, how = step.split("_")
            conn.reset()
            conn.configure()
            if kind == "tail":
                conn.select("streaming")
            writer = h.Writer(conn.coll, rate=80, seed=len(step))
            writer.ids = [
                d["_id"]
                for d in conn.coll.find(
                    {"_id": {"$type": "objectId"}}, {"_id": 1}
                ).limit(8000)
            ]
            writer.start()
            offset = os.path.getsize(service.log_path)
            job_id = conn.create_job("full")
            h.wait_for("some documents", lambda: count(conn) > 8000, 180, 0.2)
            before = (sessions(client), cursors(client))
            if how == "es":
                faults(hang=True)
            else:
                service.pause()
            h.log(
                f"{step}: paused for {pause}s, sessions {before[0]}, idle cursors {before[1]}"
            )
            time.sleep(pause)
            during = (sessions(client), cursors(client))
            h.es.indices.refresh(index=conn.index)
            count_during = h.es.count(index=conn.index)["count"]
            if how == "es":
                faults()
            else:
                service.resume()
            h.log(
                f"{step}: resumed, sessions {during[0]}, idle cursors {during[1]}, job {conn.job(job_id)['status']}"
            )
            job = conn.wait_job(job_id, ("completed", "error", "canceled"), 900)
            text = since(service, offset)
            notes = [
                line[:300]
                for line in text.splitlines()
                if any(
                    n in line
                    for n in (
                        "continuing after the last",
                        "opening it again",
                        "Traceback",
                        "CursorNotFound",
                        "session",
                        "Holding back",
                    )
                )
            ][:6]
            h.log(
                f"{step}: job {job['status']} {(job.get('error') or '')[:300]}; notes {notes}"
            )
            deleted_by_failed = None
            if job["status"] != "completed":
                h.es.indices.refresh(index=conn.index)
                deleted_by_failed = count_during - h.es.count(index=conn.index)["count"]
                job2 = conn.full_sync(expect=("completed", "error"), timeout=900)
                h.log(
                    f"{step}: next full sync {job2['status']}, resumes {text.count('Continuing the full sync')}"
                )
            applied = writer.stop()
            if kind == "tail":
                conn.set_keep_alive(True)
                h.wait_for(
                    "streaming",
                    lambda: [
                        j
                        for j in conn.jobs("streaming")
                        if j["status"] == "in_progress"
                    ],
                    300,
                )
                diff = h.wait_converged(conn, 300, label=step)
                conn.set_keep_alive(False)
                for j in conn.jobs("streaming"):
                    if j["status"] in ("in_progress", "pending", "suspended"):
                        conn.cancel(j["id"])
                time.sleep(6)
            else:
                conn.full_sync(timeout=900)
                diff = h.wait_converged(conn, 60, label=step)
            h.record(
                f"m6.idle.{step}",
                bool(diff and diff.ok) and job["status"] == "completed",
                pause=pause,
                job=job["status"],
                error=(job.get("error") or "")[:300],
                sessions=(before[0], during[0]),
                cursors=(before[1], during[1]),
                notes=notes,
                deleted_by_failed_job=deleted_by_failed,
                retries=text.count("continuing after the last document read"),
                reopened=text.count("opening it again"),
                oracle=diff and diff.summary(),
                applied=applied,
            )

        if "stream_es" in steps or "stream_kill" in steps:
            conn.reset()
            conn.configure()
            conn.select("streaming")
            conn.full_sync()
            conn.set_keep_alive(True)
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                180,
            )
        if "stream_es" in steps:
            offset = os.path.getsize(service.log_path)
            writer = h.Writer(conn.coll, rate=150, seed=9)
            writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(8000)]
            writer.start()
            time.sleep(5)
            before = (sessions(client), cursors(client))
            faults(hang=True)
            h.log(
                f"stream_es: Elasticsearch hangs for {pause}s, idle cursors {before[1]}"
            )
            time.sleep(pause)
            during = (sessions(client), cursors(client))
            faults()
            time.sleep(10)
            applied = writer.stop()
            diff = h.wait_converged(conn, 600, label="stream_es")
            text = since(service, offset)
            jobs = [
                (j["status"], (j.get("error") or "")[:200])
                for j in conn.jobs("streaming")
            ]
            notes = [
                line[:300]
                for line in text.splitlines()
                if any(
                    n in line
                    for n in (
                        "opening it again",
                        "Traceback",
                        "CursorNotFound",
                        "took the sync job",
                        "no longer runs",
                        "Holding back",
                    )
                )
            ][:6]
            h.record(
                "m6.idle.stream_es",
                bool(diff and diff.ok) and not [j for j in jobs if j[0] == "error"],
                pause=pause,
                cursors=(before[1], during[1]),
                sessions=(before[0], during[0]),
                jobs=jobs,
                notes=notes,
                reopened=text.count("opening it again"),
                oracle=diff and diff.summary(),
                applied=applied,
            )
        if "stream_kill" in steps:
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                300,
            )
            results = []
            for kill in ("killAllSessions", "killCursors", "killAllSessions"):
                offset = os.path.getsize(service.log_path)
                writer = h.Writer(conn.coll, rate=150, seed=len(results) + 20)
                writer.ids = [
                    d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(8000)
                ]
                writer.start()
                time.sleep(4)
                if kill == "killAllSessions":
                    out = client.admin.command("killAllSessions", [])
                else:
                    ids = [
                        c["cursor"]["cursorId"]
                        for c in client.admin.aggregate(
                            [
                                {"$currentOp": {"allUsers": True, "idleCursors": True}},
                                {"$match": {"type": "idleCursor", "ns": "idle6.c0"}},
                            ]
                        )
                    ]
                    active = [
                        c.get("cursor", {}).get("cursorId")
                        for c in client.admin.aggregate(
                            [
                                {"$currentOp": {"allUsers": True}},
                                {"$match": {"ns": "idle6.c0", "op": "getmore"}},
                            ]
                        )
                    ]
                    ids = [i for i in ids + active if i]
                    out = (
                        client["idle6"].command("killCursors", "c0", cursors=ids)
                        if ids
                        else {"none": True}
                    )
                time.sleep(6)
                applied = writer.stop()
                diff = h.wait_converged(conn, 200, label=f"stream_kill {kill}")
                text = since(service, offset)
                results.append(
                    {
                        "kill": kill,
                        "answer": str(out)[:160],
                        "ok": bool(diff and diff.ok),
                        "reopened": text.count("opening it again"),
                        "errors": [
                            (j["status"], (j.get("error") or "")[:160])
                            for j in conn.jobs("streaming")
                            if j["status"] == "error"
                        ],
                    }
                )
            h.record(
                "m6.idle.stream_kill",
                all(r["ok"] and not r["errors"] for r in results),
                runs=results,
            )
    finally:
        faults()
        service.resume() if service.alive() else None
        service.stop()
        proxy.kill()
        if "--keep" not in sys.argv:
            topology.remove()


main()
