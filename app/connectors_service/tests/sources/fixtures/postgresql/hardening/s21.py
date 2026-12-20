#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 21: nodes of an Elasticsearch cluster fail under a stream.

Two services on one connector, each on a node of its own, and three writers. After every step: a row written at the
fault gets its document, no full sync ran, the slot never had two readers, every change of worker came with a higher
write epoch, and the index equals PostgreSQL.

python s21.py [service-node] [master] [primary] [other] [rolling] [pause]    default: all

service-node   SIGKILL of the node the service that streams talks to
master         SIGKILL of the elected master
primary        SIGKILL of the node with the primary of the sync jobs index
other          SIGKILL of every node no service talks to
rolling        every node is stopped and started again, one after the other
pause          SIGSTOP of a node for longer than the lease (PGH_ES_NODE_PAUSE seconds, 30 by default): the node of the
               service that streams, then the node of the primary

PGH_ES and PGH_ES_NODES: the URLs of the nodes, in the order of their numbers. PGH_ES_NODE_PID: the pid file of
node `{n}`. PGH_ES_NODE_START: the command that starts node `{n}`.
"""

import asyncio
import os
import signal
import subprocess
import sys
import time

from f import Rig
from h import Service, Table, check, log, run, section, wait_for

TAKEOVER = 10
SETTINGS = f"  streaming_takeover_timeout: {TAKEOVER}\n"
NODES = os.environ["PGH_ES_NODES"].split(",")
PID = os.environ["PGH_ES_NODE_PID"]
START = os.environ["PGH_ES_NODE_START"]
# Elasticsearch takes a node that does not answer out of the cluster after about 30 seconds, a shorter stop only delays writes.
PAUSE = int(os.environ.get("PGH_ES_NODE_PAUSE", 3 * TAKEOVER))
STEPS = sys.argv[1:] or [
    "service-node",
    "master",
    "primary",
    "other",
    "rolling",
    "pause",
]
ITEMS = Table("items", ["k"])


async def job(rig):
    return await rig.connector.streaming_job()


async def job_is(rig, *statuses, timeout=120):
    async def _is():
        try:
            doc = await asyncio.wait_for(job(rig), 5)
        except Exception:
            return None
        return doc if doc is not None and doc["status"] in statuses else None

    return await wait_for(f"the streaming job to be {statuses}", _is, timeout)


async def walsenders(rig):
    return await rig.admin.fetchval(
        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'walsender' AND datname = $1",
        rig.db,
    )


def pid(n):
    with open(PID.format(n=n)) as f:
        return int(f.read())


def alive(process):
    try:
        os.kill(process, 0)
    except ProcessLookupError:
        return False
    return True


def start_node(n):
    subprocess.run(START.format(n=n), shell=True, check=True)
    log(f"node {n} started")


class Cluster:
    def __init__(self, rig):
        self.rig = rig
        self.es = rig.connector.es
        self.names = {}

    async def get(self, path):
        return (
            await self.es.perform_request(
                "GET", path, headers={"accept": "application/json"}
            )
        ).body

    async def load(self):
        for node in (await self.get("/_nodes/http"))["nodes"].values():
            port = node["http"]["publish_address"].rsplit(":", 1)[1]
            (number,) = [n for n, url in enumerate(NODES, 1) if url.endswith(port)]
            self.names[node["name"]] = number

    async def master(self):
        return self.names[(await self.get("/_cat/master?format=json"))[0]["node"]]

    async def primary(self):
        shards = await self.get(
            "/_cat/shards/.elastic-connectors-sync-jobs?format=json&h=prirep,node,state"
        )
        return self.names[next(s["node"] for s in shards if s["prirep"] == "p")]

    async def green(self, timeout=300):
        async def _green():
            try:
                health = await self.get("/_cluster/health")
            except Exception:
                return False
            return health["status"] == "green" and health["number_of_nodes"] == len(
                NODES
            )

        started = time.monotonic()
        await wait_for("a green cluster with every node", _green, timeout)
        return time.monotonic() - started


class Watch:
    """Samples the readers of the slot and the worker of the job."""

    def __init__(self, rig):
        self.rig = rig
        self.readers = []
        self.owners = []
        self.running = True

    async def run(self):
        while self.running:
            try:
                self.readers.append(await walsenders(self.rig))
            except Exception:
                pass
            try:
                doc = await asyncio.wait_for(job(self.rig), 5)
                owner = (doc.get("worker_id"), doc.get("write_epoch"))
                if doc and (not self.owners or self.owners[-1] != owner):
                    self.owners.append(owner)
            except Exception:
                pass
            await asyncio.sleep(0.3)


async def probe(rig, label, timeout=600):
    """Seconds until a row written now has its document."""
    started = time.monotonic()
    key = await rig.owner.fetchval(
        "INSERT INTO items (v) VALUES ($1) RETURNING k", f"probe {label}"
    )
    doc_id = rig.connector.doc_id(ITEMS, [key])
    errors = []

    async def _indexed():
        try:
            # A request to a node that is stopped is answered when the node continues.
            return await asyncio.wait_for(
                rig.connector.es.exists(index=rig.connector.index, id=doc_id), 3
            )
        except Exception as e:
            if time.monotonic() - started > 60 and not errors:
                log(f"the harness can't ask for {doc_id}: {str(e)[:200]}")
                errors.append(e)
            return False

    await wait_for(f"the document of the row written at {label}", _indexed, timeout)
    return time.monotonic() - started


async def full_syncs(rig):
    return len(await rig.connector.jobs("full"))


def owner_of(doc, services):
    for service in services:
        if service.alive() and service.grep(doc["worker_id"]):
            return service
    # The claim is only logged at debug level, the service that streams says so.
    return max(
        services,
        key=lambda s: len(s.grep("Streaming the changes")) if s.alive() else -1,
    )


def node_of(service):
    (number,) = [n for n, url in enumerate(NODES, 1) if url == service.es_url]
    return number


async def step(rig, cluster, watch, label, inject, recover, hold=None):
    """`hold`: seconds from the fault to its end. Without it the fault ends once the stream continued."""
    section(label)
    before = await job_is(rig, "in_progress", timeout=300)
    fulls = await full_syncs(rig)
    owners = len(watch.owners)
    log(
        f"before: worker {before['worker_id'][:8]}, epoch {before['write_epoch']}, a row has its document after {await probe(rig, 'before ' + label):.1f} s"
    )
    stop = rig.writers(3, pause=0.05)
    await asyncio.sleep(5)
    await inject()
    probing = asyncio.create_task(probe(rig, label))
    if hold is None:
        await asyncio.wait([probing], timeout=180)
    else:
        await asyncio.sleep(hold)
    await asyncio.to_thread(recover)
    took = await probing
    check(
        took < (hold or 0) + 120,
        f"{label}: a row written at the fault had its document after {took:.1f} s",
    )
    log(f"{label}: the cluster was green again after {await cluster.green():.1f} s")
    await asyncio.sleep(2 * TAKEOVER)
    await stop()
    after = await job_is(rig, "in_progress", timeout=300)
    changes = watch.owners[owners - 1 :]
    log(
        f"{label}: workers and write epochs seen: {[(w and w[:8], e) for w, e in changes]}"
    )
    epochs = [epoch for _, epoch in changes if epoch is not None]
    check(
        epochs == sorted(set(epochs)),
        f"{label}: every change of worker came with a higher write epoch ({epochs})",
    )
    check(
        await full_syncs(rig) == fulls and after["generation"] == before["generation"],
        f"{label}: no full sync and no new generation (generation {after['generation']})",
    )
    check(
        all(
            stream.get("snapshot") == "done"
            for stream in (after.get("streams") or {}).values()
        ),
        f"{label}: no stream takes a new snapshot",
    )
    check(
        max(watch.readers) <= 1,
        f"{label}: never more than one process read the slot ({len(watch.readers)} samples, max {max(watch.readers)})",
    )
    check(
        (await job(rig)).get("_lease_expired") is False,
        f"{label}: the worker holds a lease that has not ended",
    )
    await rig.clean(label, timeout=300)
    await rig.connector.one_streaming_job(label)


def kill(n):
    async def _kill():
        os.kill(pid(n), signal.SIGKILL)
        log(f"node {n} killed with SIGKILL")

    return _kill


def send(n, signal_):
    async def _send():
        os.kill(pid(n), signal_)
        log(f"node {n} got {signal_.name}")

    return _send


async def main():
    rig = Rig("nodes", service_extra=SETTINGS)
    await rig.start()
    first = rig.service
    second = Service(f"{first.name}-b", [rig.cid], service_extra=SETTINGS)
    services = (first, second)
    cluster = Cluster(rig)
    watch = Watch(rig)
    try:
        await cluster.load()
        await rig.first_sync()
        second.start()
        watcher = asyncio.create_task(watch.run())
        await asyncio.sleep(15)

        async def streaming_node():
            doc = await job_is(rig, "in_progress", timeout=300)
            return node_of(owner_of(doc, services))

        if "service-node" in STEPS:
            n = await streaming_node()
            await step(
                rig,
                cluster,
                watch,
                f"SIGKILL of node {n}, the node of the service that streams",
                kill(n),
                lambda: start_node(n),
            )
        if "master" in STEPS:
            n = await cluster.master()
            await step(
                rig,
                cluster,
                watch,
                f"SIGKILL of node {n}, the elected master (the service that streams is on node {await streaming_node()})",
                kill(n),
                lambda: start_node(n),
            )
        if "primary" in STEPS:
            n = await cluster.primary()
            await step(
                rig,
                cluster,
                watch,
                f"SIGKILL of node {n}, which has the primary of the sync jobs index (the service that streams is on node {await streaming_node()})",
                kill(n),
                lambda: start_node(n),
            )
        if "other" in STEPS:
            used = {node_of(service) for service in services}
            for n in [n for n in range(1, len(NODES) + 1) if n not in used]:
                await step(
                    rig,
                    cluster,
                    watch,
                    f"SIGKILL of node {n}, which no service talks to (the master is node {await cluster.master()})",
                    kill(n),
                    lambda n=n: start_node(n),
                )
        if "rolling" in STEPS:
            for n in range(1, len(NODES) + 1):

                async def stop_node(n=n):
                    process = pid(n)
                    os.kill(process, signal.SIGTERM)
                    while alive(process):
                        await asyncio.sleep(0.2)
                    log(f"node {n} stopped")

                await step(
                    rig,
                    cluster,
                    watch,
                    f"restart of node {n} (the service that streams is on node {await streaming_node()}, the primary of the sync jobs index on node {await cluster.primary()})",
                    stop_node,
                    lambda n=n: start_node(n),
                    hold=0,
                )
        if "pause" in STEPS:
            for role, find in (
                ("the node of the service that streams", streaming_node),
                ("the node with the primary of the sync jobs index", cluster.primary),
            ):
                n = await find()
                await step(
                    rig,
                    cluster,
                    watch,
                    f"SIGSTOP of node {n} for {PAUSE} s, {role}",
                    send(n, signal.SIGSTOP),
                    lambda n=n: os.kill(pid(n), signal.SIGCONT),
                    hold=PAUSE,
                )
        watch.running = False
        await watcher
        slots = await rig.admin.fetchval(
            "SELECT count(*) FROM pg_replication_slots WHERE database = $1", rig.db
        )
        check(slots == 1, f"the connector has one replication slot ({slots})")
        rig.check_monitor("node faults")
    finally:
        watch.running = False
        second.kill()
        await rig.stop()


asyncio.run(run(main))
