#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A TCP proxy between the service and MongoDB stops forwarding without closing.

    python m6_blackhole.py [stream] [full] [fulltail] [--hold N ...]

stream    streaming job under writes, proxy blackholed for each --hold seconds (default 45 and 150)
full      full sync (stream not selected) blackholed in the middle of its read
fulltail  the same with the stream selected for streaming
The oracle and the writer reach MongoDB directly.
"""

import json
import os
import subprocess
import sys
import time

import harness as h

MONGO = int(os.environ.get("BH_PORT", h.port(90)))
PROXY = MONGO + 1
TAG = os.environ.get("BH_TAG", "bh")
HOLD_MODE = (
    sys.argv[sys.argv.index("--mode") + 1] if "--mode" in sys.argv else "blackhole"
)
CONTROL = os.path.join(
    h.WORK, "run", f"tcp-mongo-{os.environ.get('BH_TAG', 'bh')}.json"
)


def mode(m, **kw):
    with open(CONTROL + ".tmp", "w") as f:
        json.dump({"mode": m, **kw}, f)
    os.replace(CONTROL + ".tmp", CONTROL)


def args(name, default):
    return [
        int(sys.argv[i + 1]) for i, a in enumerate(sys.argv) if a == name
    ] or default


def since(service, offset):
    with open(service.log_path, errors="replace") as f:
        f.seek(offset)
        return f.read()


def first_line(text, needles):
    for line in text.splitlines():
        if any(n in line for n in needles):
            return line[:330]
    return None


def clock(line):
    # [FMWK][HH:MM:SS]
    try:
        hh, mm, ss = line.split("][")[1].split(":")
        return int(hh) * 3600 + int(mm) * 60 + int(ss[:2])
    except Exception:
        return None


def now_clock():
    t = time.gmtime()
    return t.tm_hour * 3600 + t.tm_min * 60 + t.tm_sec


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
    steps = [
        a for a in sys.argv[1:] if a in ("stream", "full", "fulltail", "variants")
    ] or ["stream", "full", "fulltail"]
    mode("forward")
    proxy = subprocess.Popen(
        [
            sys.executable,
            os.path.join(h.HERE, "tcpproxy.py"),
            str(PROXY),
            f"localhost:{MONGO}",
            CONTROL,
        ]
    )
    direct = h.start_single(f"{h.PREFIX}-m6-{TAG}", MONGO)
    topology = h.Topology(
        f"{h.PREFIX}-m6-{TAG}",
        f"mongodb://localhost:{PROXY}/?directConnection=true",
        [f"{h.PREFIX}-m6-{TAG}"],
        direct=True,
    )
    topology.client = direct.client
    conn = h.Conn(f"{h.PREFIX}-m6-{TAG}", topology, "bh", "c0")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 60000, payload=300)
    service = h.Service(
        TAG, [conn.id], checkpoint_interval=2, service={"idle_job_timeout": 900}
    ).start(truncate_log=True)
    try:
        conn.configure()
        if "stream" in steps:
            conn.full_sync()
            conn.set_keep_alive(True)
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                120,
            )
            for hold in args("--hold", [45, 150, 400]):
                writer = h.Writer(conn.coll, rate=150, seed=hold)
                writer.ids = [
                    d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(5000)
                ]
                writer.start()
                time.sleep(6)
                offset = os.path.getsize(service.log_path)
                mode(HOLD_MODE)
                c0 = now_clock()
                h.log(f"stream: blackhole for {hold}s")
                time.sleep(hold)
                text = since(service, offset)
                noticed = first_line(text, ("The change stream", "stalled", "lagging"))
                jobs = [
                    (j["status"], (j.get("error") or "")[:200])
                    for j in conn.jobs("streaming")
                ]
                mode("forward")
                time.sleep(10)
                applied = writer.stop()
                diff = h.wait_converged(conn, 400, label=f"stream hold {hold}")
                text = since(service, offset)
                reopened = text.count("opening it again")
                errors = [
                    (j["status"], (j.get("error") or "")[:200])
                    for j in conn.jobs("streaming")
                    if j["status"] == "error"
                ]
                h.record(
                    "m6.blackhole.stream",
                    bool(diff and diff.ok),
                    hold=hold,
                    mode=HOLD_MODE,
                    detected_after=(clock(noticed) - c0) % 86400
                    if noticed and clock(noticed) is not None
                    else None,
                    first_notice=noticed,
                    reopened=reopened,
                    jobs_during=jobs,
                    errors=errors,
                    oracle=diff and diff.summary(),
                    applied=applied,
                )
                if errors or not [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ]:
                    conn.full_sync(expect=("completed", "error"))
                    h.wait_for(
                        "streaming",
                        lambda: [
                            j
                            for j in conn.jobs("streaming")
                            if j["status"] == "in_progress"
                        ],
                        300,
                    )
            conn.set_keep_alive(False)
            for j in conn.jobs("streaming"):
                if j["status"] in ("in_progress", "pending", "suspended"):
                    conn.cancel(j["id"])
            time.sleep(8)
        if "variants" in steps:
            # one direction held, and a slow link: 0.3 s per chunk in each direction
            conn.select("streaming")
            conn.full_sync()
            conn.set_keep_alive(True)
            h.wait_for(
                "streaming",
                lambda: [
                    j for j in conn.jobs("streaming") if j["status"] == "in_progress"
                ],
                120,
            )
            for variant, kw, hold in (
                ("c2s", {}, 100),
                ("s2c", {}, 100),
                ("forward", {"delay": 0.3}, 60),
            ):
                writer = h.Writer(conn.coll, rate=100, seed=hold + len(variant))
                writer.ids = [
                    d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(5000)
                ]
                writer.start()
                time.sleep(5)
                offset = os.path.getsize(service.log_path)
                mode(variant, **kw)
                c0 = now_clock()
                h.log(f"variants: {variant} {kw} for {hold}s")
                time.sleep(hold)
                text = since(service, offset)
                noticed = first_line(text, ("The change stream",))
                lag = [
                    line.split("health: ")[1][:60]
                    for line in text.splitlines()
                    if "Streaming sync health" in line
                ][-1:]
                mode("forward")
                time.sleep(8)
                applied = writer.stop()
                diff = h.wait_converged(conn, 400, label=f"variant {variant}")
                errors = [
                    (j["status"], (j.get("error") or "")[:200])
                    for j in conn.jobs("streaming")
                    if j["status"] == "error"
                ]
                h.record(
                    "m6.blackhole.variant",
                    bool(diff and diff.ok) and not errors,
                    variant=variant,
                    options=kw,
                    hold=hold,
                    stream_failed_after=(clock(noticed) - c0) % 86400
                    if noticed and clock(noticed) is not None
                    else None,
                    health_during=lag,
                    reopened=since(service, offset).count("opening it again"),
                    errors=errors,
                    oracle=diff and diff.summary(),
                    applied=applied,
                )
            # a full sync that reads the change stream over the slow link
            mode("forward", delay=0.05)
            started = time.monotonic()
            job = conn.full_sync(expect=("completed", "error"), timeout=1800)
            mode("forward")
            diff = h.wait_converged(conn, 300, label="variant slow full sync")
            h.record(
                "m6.blackhole.variant",
                bool(diff and diff.ok) and job["status"] == "completed",
                variant="slow full sync with change stream",
                options={"delay": 0.05},
                seconds=round(time.monotonic() - started),
                job=job["status"],
                error=(job.get("error") or "")[:200],
                oracle=diff and diff.summary(),
            )
            conn.set_keep_alive(False)
            for j in conn.jobs("streaming"):
                if j["status"] in ("in_progress", "pending", "suspended"):
                    conn.cancel(j["id"])
            time.sleep(8)
        for step in [s for s in steps if s not in ("stream", "variants")]:
            for hold in args("--hold", [45, 400]):
                conn.reset()
                conn.configure()
                if step == "fulltail":
                    conn.select("streaming")
                # documents in the index that the collection no longer has: a wrong sweep would show
                h.es.indices.refresh(index=conn.index, ignore_unavailable=True)
                writer = h.Writer(conn.coll, rate=100, seed=hold + 1)
                writer.ids = [
                    d["_id"]
                    for d in conn.coll.find(
                        {"_id": {"$type": "objectId"}}, {"_id": 1}
                    ).limit(5000)
                ]
                writer.start()
                offset = os.path.getsize(service.log_path)
                job_id = conn.create_job("full")
                conn.wait_job(job_id, ("in_progress",), 120)
                h.wait_for("some documents", lambda: count(conn) > 8000, 120, 0.2)
                mode(HOLD_MODE)
                c0 = now_clock()
                h.log(f"{step}: blackhole for {hold}s")
                time.sleep(hold)
                text = since(service, offset)
                noticed = first_line(text, ("Reading '", "The change stream"))
                status_during = conn.job(job_id)["status"]
                h.es.indices.refresh(index=conn.index)
                count_during = h.es.count(index=conn.index)["count"]
                mode("forward")
                job = conn.wait_job(job_id, ("completed", "error", "canceled"), 900)
                h.log(
                    f"{step}: job {job['status']} {(job.get('error') or '')[:300]} deleted {job.get('deleted_document_count')}"
                )
                deleted_wrongly = None
                if job["status"] != "completed":
                    h.es.indices.refresh(index=conn.index)
                    deleted_wrongly = (
                        count_during - h.es.count(index=conn.index)["count"]
                    )
                    job2 = conn.full_sync(expect=("completed", "error"), timeout=900)
                    h.log(
                        f"{step}: next full sync {job2['status']} {(job2.get('error') or '')[:200]}"
                    )
                applied = writer.stop()
                if step == "fulltail":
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
                    diff = h.wait_converged(conn, 300, label=f"{step} hold {hold}")
                    conn.set_keep_alive(False)
                    for j in conn.jobs("streaming"):
                        if j["status"] in ("in_progress", "pending", "suspended"):
                            conn.cancel(j["id"])
                    time.sleep(6)
                else:
                    conn.full_sync(timeout=900)
                    diff = h.wait_converged(conn, 60, label=f"{step} hold {hold}")
                text = since(service, offset)
                h.record(
                    f"m6.blackhole.{step}",
                    bool(diff and diff.ok) and not (deleted_wrongly or 0) > 0,
                    hold=hold,
                    mode=HOLD_MODE,
                    detected_after=(clock(noticed) - c0) % 86400
                    if noticed and clock(noticed) is not None
                    else None,
                    first_notice=noticed,
                    status_during=status_during,
                    job=job["status"],
                    error=(job.get("error") or "")[:300],
                    deleted_by_failed_job=job.get("deleted_document_count")
                    if job["status"] != "completed"
                    else None,
                    retries=text.count("continuing after the last document read"),
                    reopened=text.count("opening it again"),
                    oracle=diff and diff.summary(),
                    applied=applied,
                )
    finally:
        mode("forward")
        service.stop()
        proxy.kill()
        if "--keep" not in sys.argv:
            direct.remove()


main()
