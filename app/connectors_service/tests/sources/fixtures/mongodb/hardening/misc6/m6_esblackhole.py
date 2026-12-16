#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Elasticsearch side: the TCP path from one service to Elasticsearch stops forwarding without closing,
for longer than the takeover timeout, while a second service runs. When forwarding resumes the held requests arrive.

    python m6_esblackhole.py <iterations> [--takeover N] [--hold N]
"""

import json
import os
import random
import subprocess
import sys
import time

import harness as h

MONGO, PROXY = h.port(93), h.port(99)
CONTROL = os.path.join(h.WORK, "run", "tcp-es.json")
STOPPED = (
    "no longer runs the sync job",
    "Another worker took over",
    "took the sync job over",
    "no longer owned",
)


def mode(m, **kw):
    with open(CONTROL + ".tmp", "w") as f:
        json.dump({"mode": m, **kw}, f)
    os.replace(CONTROL + ".tmp", CONTROL)


def arg(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def size(s):
    return os.path.getsize(s.log_path)


def since(s, offset):
    with open(s.log_path, errors="replace") as f:
        f.seek(offset)
        return f.read()


def main():
    iterations = int(sys.argv[1])
    takeover = arg("--takeover", 10)
    hold = arg("--hold", 0)
    rng = random.Random(arg("--seed", 4))
    mode("forward", delay=0.1)
    proxy = subprocess.Popen(
        [
            sys.executable,
            os.path.join(h.HERE, "tcpproxy.py"),
            str(PROXY),
            h.ES_URL.split("//")[1],
            CONTROL,
        ]
    )
    topology = h.start_single(f"{h.PREFIX}-m6-esbh", MONGO)
    conn = h.Conn(f"{h.PREFIX}-m6-esbh", topology, "esbh", "c0")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 2000)
    service = {
        "streaming_takeover_timeout": takeover,
        "max_concurrent_content_syncs": 2,
    }
    bulk = {"chunk_size": 50, "max_concurrency": 2}
    a = h.Service(
        "esbh-a",
        [conn.id],
        idling=2,
        checkpoint_interval=1,
        service=service,
        bulk=bulk,
        es_url=f"http://localhost:{PROXY}",
    ).start(truncate_log=True)
    b = h.Service(
        "esbh-b", [conn.id], idling=2, checkpoint_interval=1, service=service, bulk=bulk
    )
    open(b.log_path, "w").close()
    passed = 0
    try:
        conn.configure()
        conn.full_sync()
        conn.set_keep_alive(True)
        h.wait_for(
            "streaming",
            lambda: [j for j in conn.jobs("streaming") if j["status"] == "in_progress"],
            120,
        )
        b.start()
        for i in range(iterations):
            ao, bo = size(a), size(b)
            writer = h.Writer(
                conn.coll, rate=400, seed=500 + i, mix=(2, 6, 1, 2), keep=2500
            )
            writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1})]
            writer.start()
            time.sleep(rng.uniform(4, 9))
            mode("blackhole")
            t0 = time.monotonic()
            h.log(f"#{i} the path of A to Elasticsearch is a black hole")
            h.wait_for(
                "B to take the job over",
                lambda bo=bo: since(b, bo).count("Executing streaming sync") > 0,
                takeover + 120,
            )
            took = round(time.monotonic() - t0, 1)
            time.sleep(rng.uniform(3, 8))
            applied = writer.stop()
            before = h.wait_converged(conn, 180, label=f"#{i} before A returns")
            if hold:
                time.sleep(hold)
            held = round(time.monotonic() - t0, 1)
            mode("forward", delay=0.1)
            returned = time.monotonic()
            noticed = True
            try:
                h.wait_for(
                    "A to notice",
                    lambda ao=ao: any(s in since(a, ao) for s in STOPPED),
                    90,
                )
            except TimeoutError:
                noticed = False
            after_s = round(time.monotonic() - returned, 1)
            time.sleep(6)
            after = h.check(conn)
            alog = since(a, ao)
            ok = bool(before and before.ok) and after.ok
            passed += ok
            h.record(
                "m6.es_blackhole",
                ok,
                iteration=i,
                takeover=takeover,
                taken_over_after=took,
                blackhole_seconds=held,
                a_noticed=noticed,
                a_noticed_after=after_s,
                held_back=alog.count("Holding back writes"),
                rejected_by_version=alog.count(
                    "because a later claim of the connector wrote it"
                ),
                a_errors=[line[:200] for line in alog.splitlines() if "ERROR" in line][
                    :3
                ],
                after=after.summary(),
                applied=sum(v for k, v in applied.items() if k != "errors"),
                samples={
                    k: getattr(after, k)[:2]
                    for k in ("missing", "resurrected", "stale")
                    if getattr(after, k)
                },
            )
            b.stop()
            if not ok:
                conn.full_sync(expect=("completed", "error"))
            h.wait_for(
                "A to run the job again",
                lambda ao=ao: (
                    since(a, ao).count("Executing streaming sync") > 0
                    and [
                        j
                        for j in conn.jobs("streaming")
                        if j["status"] == "in_progress"
                    ]
                ),
                300,
            )
            b.start()
        h.log(f"SUMMARY: {passed} of {iterations}")
    finally:
        mode("forward")
        a.stop()
        b.stop()
        proxy.kill()
        if "--keep" not in sys.argv:
            topology.remove()


main()
