#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 7: a full sync that fails must not end a healthy stream.

python s7.py [iterations]
"""

import asyncio
import random
import sys
import time

from f import STREAMED, Rig
from h import check, log, run, section

N = int(sys.argv[1]) if len(sys.argv) > 1 else 3
rng = random.Random(5)


async def main():
    rig = Rig("failfull")
    await rig.start()
    connector, service = rig.connector, rig.service
    try:
        await rig.first_sync()
        section(
            f"A full sync is killed after it replaced the slot, and no other full sync follows, {N} times"
        )
        for i in range(1, N + 1):
            stop = rig.writers()
            await asyncio.sleep(3)
            await connector.positions()
            job_id = await connector.create_job("full")
            await connector.wait_job(job_id, ("in_progress",), 120)
            await asyncio.sleep(rng.uniform(3, 9))
            service.kill()
            slots = [
                dict(r)
                for r in await rig.admin.fetch(
                    "SELECT slot_name, active, confirmed_flush_lsn::text FROM pg_replication_slots"
                )
            ]
            log(
                f"round {i}: full sync killed; slots {slots}; stored position {await connector.saved_lsn()}"
            )
            await rig.abandon_content_jobs()
            service.start()
            await asyncio.sleep(15)
            await stop()
            started = time.monotonic()
            clean = False
            while time.monotonic() - started < 150 and not clean:
                clean, _ = await connector.oracle(
                    rig.admin,
                    list(__import__("f").tables(list(STREAMED))),
                    allow=("orphans",),
                    quiet=True,
                )
                await asyncio.sleep(2)
            jobs = await connector.jobs("streaming")
            positions = await connector.positions()
            lost = [
                s
                for s, c in positions.items()
                if s.removeprefix("table:public.") in STREAMED and c["state"] is None
            ]
            log(
                f"round {i}: streaming jobs {[(j['status'], str(j.get('error'))[:150]) for j in jobs[:2]]}; positions removed: {lost}"
            )
            check(
                clean and not lost,
                f"round {i}: the stream continued after the failed full sync and the index converged without another full sync"
                + (
                    ""
                    if clean and not lost
                    else " (streaming is off until the next full sync completes)"
                ),
            )
            if not clean or lost:
                await connector.sync("full")
                await rig.streaming_recovers("repair")
                await rig.clean("after the repairing full sync", timeout=180)
        rig.check_monitor("failed full syncs")
        await rig.verify_all("at the end")
    finally:
        await rig.stop()


asyncio.run(run(main))
