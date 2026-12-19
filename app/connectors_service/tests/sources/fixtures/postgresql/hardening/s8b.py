#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 8b: packets between the service and PostgreSQL are dropped, on Linux.

The service runs in the container PGH_SVC_CONTAINER (with NET_ADMIN and iptables, the service installed, and
PGH_SVC_DIR of the host mounted at /cfg), PostgreSQL in PGH_FAULT_CONTAINER on the same network. The statement
timeout is far above the network timeout, so what ends a connection is TCP keepalive and TCP_USER_TIMEOUT.

python s8b.py [iterations]
"""

import asyncio
import os
import shutil
import subprocess
import sys
import time

from f import CONTAINER, Rig, docker
from h import Service, check, log, run, section

N = int(sys.argv[1]) if len(sys.argv) > 1 else 2
SVC = os.environ.get("PGH_SVC_CONTAINER", "pgr-svc")
SVC_DIR = os.environ["PGH_SVC_DIR"]
ES_FROM_CONTAINER = os.environ.get(
    "PGH_ES_FROM_CONTAINER", "http://host.docker.internal:19650"
)
# What the service in the container gets from the environment of the scenario.
PASSED_ON = [
    part
    for name in ("ALLOW_ES_VERSION_MISMATCH",)
    if name in os.environ
    for part in ("-e", f"{name}={os.environ[name]}")
]
NETWORK_TIMEOUT = 8
QUERY_TIMEOUT = 600


class ContainerService(Service):
    def __init__(self, name, connector_ids, es_url=None, **options):
        super().__init__(name, connector_ids, es_url=ES_FROM_CONTAINER, **options)

    def start(self):
        shutil.copy(self.config, os.path.join(SVC_DIR, "config.yml"))
        self.log_file = open(self.log_path, "a")
        self.process = subprocess.Popen(
            [
                "docker",
                "exec",
                *PASSED_ON,
                SVC,
                "sh",
                "-c",
                "echo $$ > /tmp/service.pid; exec elastic-ingest -c /cfg/config.yml",
            ],
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
        )
        log(f"service {self.name} started in container {SVC}")
        return self

    def stop(self, timeout=60):
        docker(
            "exec", SVC, "sh", "-c", "kill -INT $(cat /tmp/service.pid)", check_=False
        )
        try:
            self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.kill()

    def kill(self):
        docker(
            "exec", SVC, "sh", "-c", "kill -KILL $(cat /tmp/service.pid)", check_=False
        )
        self.process.wait()


def drop(address):
    for chain, flag in (("OUTPUT", "-d"), ("INPUT", "-s")):
        docker("exec", SVC, "iptables", "-A", chain, flag, address, "-j", "DROP")


def restore():
    docker("exec", SVC, "iptables", "-F")


async def seen(service, text, since, timeout):
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        if service.grep(text, since):
            return time.monotonic() - started
        await asyncio.sleep(0.5)
    return None


async def main():
    address = docker(
        "inspect",
        "-f",
        "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
        CONTAINER,
    )
    restore()
    rig = Rig(
        "drop",
        connector_port=5432,
        config={
            "host": CONTAINER,
            "query_timeout": QUERY_TIMEOUT,
            "network_timeout": NETWORK_TIMEOUT,
            "retry_count": 2,
        },
        service_class=ContainerService,
    )
    await rig.start()
    connector, service = rig.connector, rig.service
    try:
        await rig.first_sync()
        for i in range(1, N + 1):
            section(f"Round {i}: packets are dropped while streaming")
            stop = rig.writers()
            await asyncio.sleep(5)
            job = (await connector.jobs("streaming", ("in_progress",)))[0]["id"]
            since = service.log_size()
            started = time.monotonic()
            drop(address)
            noticed = await seen(service, "Lost the replication connection", since, 45)
            failed = await seen(service, "did not answer", since, 1)
            check(
                noticed is not None or failed is not None,
                f"round {i}: the dead connections are noticed (replication connection after {noticed and round(noticed, 1)} s, a statement failed: {failed is not None})",
            )
            doc = await connector.wait_job(job, timeout=600)
            took = time.monotonic() - started
            log(
                f"round {i}: streaming job {doc['status']} after {took:.0f} s: {str(doc.get('error'))[:200]}"
            )
            check(
                doc["status"] == "error" and took <= 240,
                f"round {i}: the streaming job fails within 240 s (after {took:.0f} s)",
            )
            restore()
            await rig.streaming_recovers(f"round {i}: after the packets flow again")
            await stop()
            await rig.clean(f"round {i}: after the dropped packets", timeout=180)

            section(f"Round {i}: packets are dropped during a full sync")
            stop = rig.writers()
            job = await connector.create_job("full")
            await connector.wait_job(job, ("in_progress",), 120)
            await asyncio.sleep(2)
            started = time.monotonic()
            drop(address)
            doc = await connector.wait_job(job, timeout=900)
            took = time.monotonic() - started
            check(
                doc["status"] == "error" and took <= 240,
                f"round {i}: the full sync fails within 240 s, far below the statement timeout of {QUERY_TIMEOUT} s ({doc['status']} after {took:.0f} s: {str(doc.get('error'))[:200]})",
            )
            restore()
            await stop()
            await rig.streaming_recovers(f"round {i}: after the failed full sync")
            await rig.verify_all(f"round {i}: after the dropped packets")
            rig.check_monitor(f"round {i}")
    finally:
        restore()
        await rig.stop()


asyncio.run(run(main))
