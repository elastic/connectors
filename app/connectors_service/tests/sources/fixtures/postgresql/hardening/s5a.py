#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 5a: SIGKILL of the service at random points, repeated.

python s5a.py [iterations] [step ...]     steps: snapshot handoff stream slot incremental
"""

import asyncio
import random
import sys
import time

from f import INCREMENTAL, Rig
from h import check, log, run, section, wait_for

N = int(sys.argv[1]) if len(sys.argv) > 1 else 3
ONLY = sys.argv[2:]
rng = random.Random(11)


async def main():
    rig = Rig("kill")
    await rig.start()
    connector, service = rig.connector, rig.service
    try:
        await rig.first_sync()

        async def restart_full(label):
            """A new full sync after the killed one, as the job cleanup would allow after five minutes."""
            await rig.abandon_content_jobs()
            service.start()
            since = service.log_size()
            doc = await connector.sync("full")
            return since, doc

        if not ONLY or "snapshot" in ONLY:
            section(f"SIGKILL during the snapshot of a full sync, {N} times")
            for i in range(1, N + 1):
                stop = rig.writers()
                job_id = await connector.create_job("full")
                await connector.wait_job(job_id, ("in_progress",), 120)
                delay = rng.uniform(0.2, 9)
                await asyncio.sleep(delay)
                status = (await connector.job(job_id))["status"]
                service.kill()
                deleted = (await connector.job(job_id))["deleted_document_count"]
                check(
                    not deleted,
                    f"kill {i}: the killed full sync deleted nothing ({deleted})",
                )
                # Elasticsearch can still apply a save the service sent right before it was killed.
                await asyncio.sleep(1 + rng.uniform(0, 3))
                snapshot = (
                    ((await connector.doc()).get("sync_cursor") or {})
                    .get("checkpoint", {})
                    .get("snapshot")
                )
                log(
                    f"kill {i}: {delay:.1f}s into the full sync (job was {status}), unfinished snapshot saved: {bool(snapshot)}, streams with a checkpoint: {len((snapshot or {}).get('streams', []))}"
                )
                since, doc = await restart_full(f"kill {i}")
                resumed = bool(service.grep("Resuming the unfinished full sync", since))
                kept = bool(service.grep("Continuing with replication slot", since))
                log(
                    f"kill {i}: the next full sync {'resumed the snapshot' if resumed else 'started a new snapshot'}{', kept the slot' if kept else ''}"
                )
                check(
                    resumed == bool(snapshot),
                    f"kill {i}: a saved snapshot is resumed, and only then",
                )
                await stop()
                await rig.streaming_recovers(f"kill {i}")
                await rig.clean(
                    f"kill {i}: after the resumed full sync and streaming",
                    None,
                    timeout=180,
                )
            rig.check_monitor("kills during the snapshot")

        if not ONLY or "handoff" in ONLY:
            section(
                f"SIGKILL around the end of the full sync and the start of streaming, {N} times"
            )
            for i in range(1, N + 1):
                stop = rig.writers()
                job_id = await connector.create_job("full")
                doc = await connector.wait_job(job_id, ("completed", "error"), 300)
                # Somewhere between the completion of the full sync and the first saved position of the streaming job.
                await asyncio.sleep(rng.uniform(0, 6))
                streaming = await connector.jobs(
                    "streaming", ("in_progress", "pending")
                )
                service.kill()
                log(
                    f"kill {i}: full sync {doc['status']}, streaming jobs at the kill: {[j['status'] for j in streaming]}"
                )
                await asyncio.sleep(rng.uniform(0, 3))
                service.start()
                await stop()
                await rig.streaming_recovers(f"handoff kill {i}", timeout=200)
                await rig.clean(f"handoff kill {i}", timeout=240)
            rig.check_monitor("kills at the handoff")

        if not ONLY or "stream" in ONLY:
            section(f"SIGKILL mid-stream under load, {N} times")
            for i in range(1, N + 1):
                stop = rig.writers(3, pause=0.05)
                await asyncio.sleep(rng.uniform(1, 8))
                await connector.saved_lsn()
                slot = await connector.slot_row(rig.admin)
                service.kill()
                after = await connector.slot_row(rig.admin)
                check(
                    h_lsn(after["confirmed"]) <= h_lsn(await connector.saved_lsn()),
                    f"stream kill {i}: the slot ({after['confirmed']}) is not ahead of the saved position ({await connector.saved_lsn()})",
                )
                await asyncio.sleep(rng.uniform(0, 4))
                await stop()
                service.start()
                started = time.monotonic()
                await rig.clean(f"stream kill {i}", timeout=300)
                log(
                    f"stream kill {i}: converged {time.monotonic() - started:.0f}s after the restart (takeover needs 60s without a report)"
                )
                jobs = await connector.jobs("streaming")
                errors = [
                    str(j.get("error"))[:150] for j in jobs if j["status"] == "error"
                ]
                check(
                    not errors,
                    f"stream kill {i}: no streaming job failed ({errors[:2]})",
                )
            rig.check_monitor("kills mid-stream")

        if not ONLY or "slot" in ONLY:
            section(
                f"SIGKILL while the full sync waits for its replication slot, {N} times"
            )
            for i in range(1, N + 1):
                blocker = await rig.owner.acquire()
                transaction = blocker.transaction()
                await transaction.start()
                await blocker.execute(
                    "UPDATE items SET v = 'open transaction' WHERE k = (SELECT min(k) FROM items)"
                )
                job_id = await connector.create_job("full")
                await connector.wait_job(job_id, ("in_progress",), 120)

                async def _creating():
                    return service.grep("Creating replication slot")[
                        -1:
                    ] and await rig.admin.fetchval(
                        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'walsender' AND datname = $1",
                        rig.db,
                    )

                await wait_for("slot creation to wait", _creating, 60)
                await asyncio.sleep(rng.uniform(0.5, 3))
                slot = await connector.slot_row(rig.admin)
                service.kill()
                log(
                    f"kill {i}: while CREATE_REPLICATION_SLOT waited for an open transaction; slot row at the kill: {slot}"
                )
                await transaction.commit()
                await rig.owner.release(blocker)
                await asyncio.sleep(1)
                log(
                    f"kill {i}: slot after the kill: {await connector.slot_row(rig.admin)}"
                )
                since, doc = await restart_full(f"slot kill {i}")
                await rig.streaming_recovers(f"slot kill {i}")
                await rig.clean(f"slot kill {i}", None, timeout=180)
            rig.check_monitor("kills during slot creation")

        if not ONLY or "incremental" in ONLY:
            section(f"SIGKILL during an incremental sync, {N} times")
            await rig.owner.execute(
                "INSERT INTO inc (v) SELECT 'bulk ' || g FROM generate_series(1, 60000) g"
            )
            for i in range(1, N + 1):
                await rig.owner.execute(
                    "UPDATE inc SET v = 'round ' || $1, u = clock_timestamp()", str(i)
                )
                job_id = await connector.create_job("incremental")
                await connector.wait_job(job_id, ("in_progress",), 120)
                await asyncio.sleep(rng.uniform(1, 6))
                service.kill()
                state = (
                    (await connector.positions())
                    .get("table:public.inc", {})
                    .get("state")
                )
                log(f"kill {i}: saved cursor of inc: {state}")
                await rig.abandon_content_jobs()
                service.start()
                doc = await connector.sync("incremental")
                check(
                    doc["deleted_document_count"] == 0,
                    f"incremental kill {i}: nothing deleted",
                )
                await rig.clean(f"incremental kill {i}", list(INCREMENTAL))
                await rig.streaming_recovers(f"incremental kill {i}")
            rig.check_monitor("kills during incremental syncs")

        await rig.verify_all("at the end")
        rig.check_monitor("whole run")
    finally:
        await rig.stop()


def h_lsn(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) | int(low, 16)


asyncio.run(run(main))
