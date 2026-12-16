#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A full sync that reads the change stream, with reads from secondaries of which one is 4 seconds behind.

    python r8_secondary.py [--broken] [--docs N] [--rate N]

The chunks of the collection and the change stream are read from whichever secondary the driver picks. A chunk read
from the delayed member is older than changes the stream already returned, unless the read waits for them. The writer
updates documents all over the collection while the full sync runs and stops with it. Streaming then applies what
came after the token of the full sync. A copy that a chunk wrote over a newer change stays stale for good.

--broken opens the change stream outside the session of the read and does not advance the session, to show that the
oracle catches the difference.
"""

import sys
import time

import harness as h
from pymongo import MongoClient


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


BROKEN = (
    "import connectors.sources.mongo.datasource as d; "
    "d.MongoDataSource._advance_session = staticmethod(lambda session, cluster_time: None); "
    "_init = d.ChangeTail.__init__; "
    "d.ChangeTail.__init__ = lambda self, source, collection, session, start: _init(self, source, collection, None, start)"
)


def main():
    broken = "--broken" in sys.argv
    docs = arg("--docs", 40000)
    topology = h.start_rs3(
        prefix=f"{h.PREFIX}-r8",
        ports=(h.port(47), h.port(48), h.port(49)),
        args=("--setParameter", "enableTestCommands=1"),
        read_preference="secondary",
    )
    client = MongoClient(topology.write_url)
    # One secondary stops applying the oplog for two of every three seconds. It still answers reads, with what it had.
    import threading

    primary = h.primary_of(topology)
    lagging = [
        (name, port) for name, port in topology.members.items() if name != primary[0]
    ][0]
    lagger = MongoClient(f"mongodb://localhost:{lagging[1]}/?directConnection=true")
    stop_lag = threading.Event()
    served = {}

    def lag():
        while not stop_lag.is_set():
            lagger.admin.command(
                "configureFailPoint", "rsSyncApplyStop", mode="alwaysOn"
            )
            stop_lag.wait(arg("--delay", 2))
            lagger.admin.command("configureFailPoint", "rsSyncApplyStop", mode="off")
            stop_lag.wait(1)

    def finds(port):
        return MongoClient(
            f"mongodb://localhost:{port}/?directConnection=true"
        ).admin.command("serverStatus")["metrics"]["commands"]["find"]["total"]

    conn = h.Conn(f"{h.PREFIX}-r8", topology, "r8", "c0")
    conn.reset()
    coll = client["r8"]["c0"]
    coll.drop()
    h.seed(coll, docs, 200)
    time.sleep(8)
    # A slow Elasticsearch holds the chunks back in the queue, which is the time in which the stream gets ahead of the next read.
    import json
    import os
    import subprocess

    proxy_port = h.port(29)
    control = os.path.join(h.WORK, "run", f"esproxy-{proxy_port}.json")
    with open(control, "w") as f:
        json.dump({"bulk_delay": arg("--bulk-delay", 0.6, float)}, f)
    proxy = subprocess.Popen(
        [
            sys.executable,
            os.path.join(h.HERE, "esproxy.py"),
            str(proxy_port),
            h.ES_URL.split("//")[1],
            control,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    service = h.Service(
        "r8",
        [conn.id],
        checkpoint_interval=3,
        patch=BROKEN if broken else None,
        es_url=f"http://localhost:{proxy_port}",
    ).start(truncate_log=True)
    try:
        conn.configure()
        conn.select("streaming")
        from pymongo import WriteConcern

        # With the default write concern the journal of the test machine limits the writer to tens of writes per second.
        writer = h.Writer(
            coll.with_options(write_concern=WriteConcern(w=1)),
            rate=arg("--rate", 400),
            seed=arg("--seed", 9),
            mix=(1, 8, 2, 1),
            payload=200,
            keep=docs,
        )
        writer.ids = [d["_id"] for d in coll.find({}, {"_id": 1})]
        writer.start()
        time.sleep(3)
        threading.Thread(target=lag, daemon=True).start()
        before = {name: finds(port) for name, port in topology.members.items()}
        started = time.monotonic()
        job = conn.full_sync(timeout=3600, expect=("completed", "error"))
        seconds = time.monotonic() - started
        applied = writer.stop()
        stop_lag.set()
        time.sleep(3)
        lagger.admin.command("configureFailPoint", "rsSyncApplyStop", mode="off")
        served = {
            name
            + (
                "(lagging)"
                if name == lagging[0]
                else "(primary)"
                if name == primary[0]
                else ""
            ): finds(port) - before[name]
            for name, port in topology.members.items()
        }
        with open(control, "w") as f:
            json.dump({}, f)
        position = (conn.position() or [{}])[0].get("state")
        h.log(f"full sync {job['status']} in {seconds:.0f}s, {job.get('error') or ''}")
        conn.set_keep_alive(True)
        h.wait_for(
            "streaming",
            lambda: [j for j in conn.jobs("streaming") if j["status"] == "in_progress"],
            300,
        )
        coll.insert_one({"_id": "after"})
        conn_primary = h.Conn(f"{h.PREFIX}-r8", topology, "r8", "c0")
        topology.client = client
        diff = h.wait_converged(conn_primary, 90, label="after streaming caught up")
        h.record(f"r8.secondary{'.broken' if broken else ''}", (not diff.ok) if broken else (diff.ok and job["status"] == "completed" and bool(position and position.get("resume_token"))),
                 full=job["status"], seconds=round(seconds), applied=applied, finds=served, oracle=diff.summary(), samples={k: getattr(diff, k)[:3] for k in ("missing", "resurrected", "stale") if getattr(diff, k)})  # fmt: skip
    finally:
        stop_lag.set()
        service.stop()
        proxy.terminate()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
