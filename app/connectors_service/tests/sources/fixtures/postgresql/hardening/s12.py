#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 12: the slot falls more than max_slot_wal_keep_size behind and PostgreSQL invalidates it, under load.

The server of the fault scenarios has to run with a small limit, such as max_slot_wal_keep_size=64MB.

python s12.py [iterations]
"""

import asyncio
import signal
import sys

from f import FULL, INCREMENTAL, STREAMED, Rig
from h import check, log, run, section

N = int(sys.argv[1]) if len(sys.argv) > 1 else 2
EVERYTHING = list(STREAMED | INCREMENTAL | FULL)


async def wal(rig, megabytes):
    """Writes WAL in a table that is not synced."""
    for _ in range(megabytes // 8):
        await rig.admin.execute(
            "INSERT INTO filler SELECT g, repeat(md5(random()::text), 250) FROM generate_series(1, 1000) g; TRUNCATE filler"
        )
    await rig.admin.execute("CHECKPOINT")


async def slots(rig):
    return [
        dict(r)
        for r in await rig.admin.fetch(
            "SELECT slot_name, wal_status, active FROM pg_replication_slots WHERE database = current_database()"
        )
    ]


seen_errors = {}


async def resync_errors(connector):
    """The times the streaming job failed because its slot was invalidated. It starts again by itself, so its status does not say."""
    job = await connector.streaming_job() or {}
    restart = job.get("restart") or {}
    if "invalidated" in str(restart.get("last_error")):
        seen_errors[restart.get("last_error_at")] = {"error": restart["last_error"]}
    return list(seen_errors.values())


async def main():
    rig = Rig("lost", items=150000)
    await rig.start()
    connector, service = rig.connector, rig.service
    limit = await rig.admin.fetchval("SHOW max_slot_wal_keep_size")
    log(f"max_slot_wal_keep_size = {limit}")
    await rig.admin.execute(
        "CREATE UNLOGGED TABLE IF NOT EXISTS unused (x integer); CREATE TABLE filler (k integer, pad text); ALTER TABLE filler ALTER COLUMN pad SET STORAGE EXTERNAL"
    )
    try:
        await rig.first_sync()
        for i in range(1, N + 1):
            section(
                f"Round {i}: the stream stands still while the server writes more WAL than it keeps"
            )
            stop = rig.writers()
            await asyncio.sleep(5)
            before = len(await resync_errors(connector))
            service.process.send_signal(signal.SIGSTOP)
            await wal(rig, 400)
            await asyncio.sleep(2)
            state = await slots(rig)
            log(f"round {i}: slots while the service is frozen: {state}")
            check(
                any(s["wal_status"] == "lost" for s in state),
                f"round {i}: PostgreSQL invalidated the slot",
            )
            service.process.send_signal(signal.SIGCONT)
            for _ in range(180):
                if len(await resync_errors(connector)) > before:
                    break
                await asyncio.sleep(1)
            errors = await resync_errors(connector)
            check(
                len(errors) == before + 1,
                f"round {i}: one streaming job asks for a full sync: {str(errors[0].get('error'))[:300] if errors else None}",
            )
            await stop()
            rig.check_monitor(f"round {i}: invalidated slot")
            # The next attempt of the job creates a new slot and reads the tables again in place.
            await connector.wait_streaming(180)
            await rig.clean(
                f"round {i}: after the streaming job read the tables again",
                timeout=600,
            )
            check(
                len(await resync_errors(connector)) == before + 1,
                f"round {i}: the job failed once and recovered without a full sync",
            )
            await connector.sync("full")
            await connector.wait_streaming(180)
            await rig.clean(f"round {i}: after the full sync", EVERYTHING, timeout=180)

            section(
                f"Round {i}: more WAL than the server keeps is written during a full sync"
            )
            stop = rig.writers()
            before = len(await resync_errors(connector))
            job = await connector.create_job("full")
            await connector.wait_job(job, ("in_progress",), 120)
            await asyncio.sleep(3)
            await wal(rig, 400)
            doc = await connector.wait_job(job, timeout=900)
            state = await slots(rig)
            log(f"round {i}: full sync {doc['status']}, slots: {state}")
            # A full sync that is still reading at its next look at the slot stops there.
            stopped = doc["status"] == "error" and "was invalidated" in str(
                doc.get("error")
            )
            check(
                doc["status"] == "completed" or stopped,
                f"round {i}: the full sync completes, or stops because its slot was invalidated ({str(doc.get('error'))[:200]})",
            )
            if not stopped:
                for _ in range(240):
                    if len(await resync_errors(connector)) > before:
                        break
                    await asyncio.sleep(1)
                errors = await resync_errors(connector)
                check(
                    len(errors) == before + 1,
                    f"round {i}: the streaming job after it asks for a full sync: {str(errors[0].get('error'))[:300] if errors else None}",
                )
            await stop()
            rig.check_monitor(f"round {i}: slot invalidated during a full sync")
            await connector.sync("full")
            await connector.wait_streaming(180)
            await rig.clean(
                f"round {i}: after a full sync without the extra WAL",
                EVERYTHING,
                timeout=180,
            )
            state = await slots(rig)
            check(len(state) == 1, f"round {i}: one slot is left ({state})")
    finally:
        if service.alive():
            service.process.send_signal(signal.SIGCONT)
        await rig.stop()


asyncio.run(run(main))
