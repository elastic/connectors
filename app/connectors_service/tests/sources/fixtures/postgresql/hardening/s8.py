#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 8: connections that stay open and deliver nothing, on the query, snapshot and replication connections.

The connector reaches PostgreSQL through `netproxy.Proxy`, which stops forwarding without closing.
Every stall has to be noticed within a bound, nothing may be deleted, and the index has to converge afterwards.

python s8.py [iterations]
"""

import asyncio
import os
import sys
import time

from f import PORT, Rig
from h import check, log, run, section
from netproxy import Proxy

N = int(sys.argv[1]) if len(sys.argv) > 1 else 2
PROXY_PORT = int(os.environ.get("PGH_PROXY_PORT", "19691"))
QUERY_TIMEOUT = 8
NETWORK_TIMEOUT = 8
WAL_SENDER_TIMEOUT = 10
SLOT_TIMEOUT = 45


def replication(link):
    return link.replication


def queries(link):
    return not link.replication


async def job_end(connector, job_id, timeout):
    started = time.monotonic()
    doc = await connector.wait_job(job_id, timeout=timeout)
    return doc, time.monotonic() - started


async def seen(service, text, since, timeout):
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        if service.grep(text, since):
            return time.monotonic() - started
        await asyncio.sleep(0.5)
    return None


async def main():
    proxy = await Proxy(PROXY_PORT, "127.0.0.1", PORT).start()
    rig = Rig(
        "net",
        connector_port=PROXY_PORT,
        config={
            "query_timeout": QUERY_TIMEOUT,
            "network_timeout": NETWORK_TIMEOUT,
            # A stall while the slot is created ends after this time: the request has no reply to ask for.
            "slot_creation_timeout": SLOT_TIMEOUT,
            "retry_count": 2,
        },
    )
    await rig.start()
    connector, service = rig.connector, rig.service
    await rig.admin.execute(
        f"ALTER ROLE pghc IN DATABASE {rig.db} SET wal_sender_timeout = '{WAL_SENDER_TIMEOUT}s'"
    )
    try:
        await rig.first_sync()
        for i in range(1, N + 1):
            section(
                f"Round {i}: the replication connection of the stream stalls, new connections work"
            )
            stop = rig.writers()
            await asyncio.sleep(5)
            job = (await connector.jobs("streaming", ("in_progress",)))[0]["id"]
            since = service.log_size()
            proxy.stall(replication, new=False)
            noticed = await seen(service, "Lost the replication connection", since, 90)
            check(
                noticed is not None and noticed <= WAL_SENDER_TIMEOUT + 15,
                f"round {i}: a silent replication connection is noticed within {WAL_SENDER_TIMEOUT + 15} s (after {noticed and round(noticed, 1)} s)",
            )
            await asyncio.sleep(20)
            await stop()
            await rig.clean(
                f"round {i}: after the stalled replication connection", timeout=180
            )
            running = await connector.jobs("streaming", ("in_progress",))
            check(
                bool(running) and running[0]["id"] == job,
                f"round {i}: the same streaming job continued on a new connection",
            )
            proxy.reset()
            proxy.resume()
            await rig.streaming_recovers(f"round {i}: after the reset")

            section(f"Round {i}: every connection stalls while streaming")
            stop = rig.writers()
            await asyncio.sleep(5)
            job = (await connector.jobs("streaming", ("in_progress",)))[0]["id"]
            proxy.stall()
            doc, took = await job_end(connector, job, 400)
            log(
                f"round {i}: streaming job {doc['status']} after {took:.0f} s: {str(doc.get('error'))[:200]}"
            )
            check(
                doc["status"] == "error" and took <= 240,
                f"round {i}: with every connection silent the streaming job fails within 240 s (after {took:.0f} s)",
            )
            lsn = await connector.saved_lsn()
            check(
                lsn is not None,
                f"round {i}: the positions are kept while the server is unreachable",
            )
            proxy.reset()
            proxy.resume()
            await rig.streaming_recovers(f"round {i}: after everything stalled")
            await stop()
            await rig.clean(f"round {i}: after everything stalled", timeout=180)

            section(
                f"Round {i}: the query connections stall while streaming, the replication connection works"
            )
            stop = rig.writers()
            await asyncio.sleep(5)
            job = (await connector.jobs("streaming", ("in_progress",)))[0]["id"]
            proxy.stall(queries)
            doc, took = await job_end(connector, job, 400)
            log(
                f"round {i}: streaming job {doc['status']} after {took:.0f} s: {str(doc.get('error'))[:200]}"
            )
            check(
                doc["status"] == "error" and took <= 240,
                f"round {i}: with silent query connections the streaming job fails within 240 s (after {took:.0f} s)",
            )
            proxy.reset()
            proxy.resume()
            await rig.streaming_recovers(
                f"round {i}: after the query connections stalled"
            )
            await stop()
            await rig.clean(
                f"round {i}: after the query connections stalled", timeout=180
            )

            section(
                f"Round {i}: the snapshot connection of a full sync stalls, the pages are read on others"
            )
            stop = rig.writers()
            since = service.log_size()
            job = await connector.create_job("full")
            await seen(service, "Reading the tables in the snapshot", since, 180)
            proxy.stall(replication, new=False)
            doc, took = await job_end(connector, job, 600)
            check(
                doc["status"] == "completed",
                f"round {i}: the full sync completes with a silent snapshot connection ({doc['status']} after {took:.0f} s: {str(doc.get('error'))[:200]})",
            )
            proxy.reset()
            proxy.resume()
            await stop()
            await connector.wait_streaming(180)
            # The other tables changed while the full sync read them.
            await rig.clean(f"round {i}: after that full sync", timeout=180)

            section(f"Round {i}: every connection stalls during a full sync")
            stop = rig.writers()
            job = await connector.create_job("full")
            await connector.wait_job(job, ("in_progress",), 120)
            await asyncio.sleep(2)
            proxy.stall()
            doc, took = await job_end(connector, job, 600)
            check(
                doc["status"] == "error" and took <= 240,
                f"round {i}: with every connection silent the full sync fails within 240 s ({doc['status']} after {took:.0f} s: {str(doc.get('error'))[:200]})",
            )
            proxy.reset()
            proxy.resume()

            section(f"Round {i}: every connection stalls before an incremental sync")
            proxy.stall()
            job = await connector.create_job("incremental")
            doc, took = await job_end(connector, job, 600)
            check(
                doc["status"] == "error" and took <= 240,
                f"round {i}: with every connection silent the incremental sync fails within 240 s ({doc['status']} after {took:.0f} s: {str(doc.get('error'))[:200]})",
            )
            proxy.reset()
            proxy.resume()
            await stop()
            await rig.streaming_recovers(f"round {i}: after the failed syncs")
            await rig.verify_all(f"round {i}: after the stalls")
            rig.check_monitor(f"round {i}")
    finally:
        await rig.stop()
        await proxy.stop()


asyncio.run(run(main))
