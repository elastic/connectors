#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 10: SIGKILL of the service at named points (killpoint.py), many times each.

python s10.py <iterations> <point> [point ...]     no point: all of them
"""

import asyncio
import sys
import time

from f import FULL, INCREMENTAL, STREAMED, Rig
from h import check, log, run, section

N = int(sys.argv[1]) if len(sys.argv) > 1 else 3
# Point -> the job that reaches it, and whether a full sync has to complete first.
POINTS = {
    "slot_created": ("full", False),
    "tables_read": ("full", False),
    "before_save_full:2": ("full", False),
    "full_done": ("full", False),
    "before_save_streaming:3": ("streaming", False),
    "before_confirm": ("streaming", False),
    "after_confirm": ("streaming", False),
    "before_swap": ("streaming", True),
    "after_swap": ("streaming", True),
}
SELECTED = sys.argv[2:] or list(POINTS)
EVERYTHING = list(STREAMED | INCREMENTAL | FULL)


async def died(service, timeout):
    started = time.monotonic()
    while service.alive() and time.monotonic() - started < timeout:
        await asyncio.sleep(0.2)
    return not service.alive()


async def main():
    rig = Rig("kp-" + "-".join(SELECTED)[:24].replace(":", ""), items=20000)
    await rig.start()
    connector, service = rig.connector, rig.service
    try:
        await rig.first_sync()
        for point in SELECTED:
            job_type, after_full = POINTS[point]
            section(f"Kill at {point}, in a {job_type} job, {N} times")
            for i in range(1, N + 1):
                label = f"{point} {i}"
                stop = rig.writers()
                await asyncio.sleep(2)
                service.stop()
                if after_full:
                    # The streaming job that follows this full sync drops the slot of the one before.
                    service.env = None
                    service.start()
                    await connector.sync("full")
                    service.stop()
                since = service.log_size()
                service.env = {"PGH_KILL": point}
                service.start()
                if job_type == "full":
                    await connector.create_job("full")
                hit = await died(service, 240)
                check(
                    hit and bool(service.grep("KILLPOINT", since)),
                    f"{label}: the service was killed at the point",
                )
                if service.alive():
                    service.stop()
                positions = await connector.positions()
                slots = [
                    dict(r)
                    for r in await rig.admin.fetch(
                        "SELECT slot_name, active, confirmed_flush_lsn::text AS confirmed FROM pg_replication_slots WHERE database = current_database()"
                    )
                ]
                log(
                    f"{label}: stored position {await connector.saved_lsn()} on {await connector.slot_name()}, slots {slots}"
                )
                await rig.abandon_content_jobs()
                service.env = None
                service.start()
                await asyncio.sleep(5)
                await stop()
                await rig.streaming_recovers(f"{label}: streaming after the restart")
                await rig.clean(f"{label}: the stream converged", timeout=240)
                lost = [
                    s
                    for s, c in (await connector.positions()).items()
                    if s.removeprefix("table:public.") in STREAMED
                    and c["state"] is None
                ]
                check(not lost, f"{label}: no position was lost ({lost})")
                if job_type == "full":
                    await connector.sync("full")
                    await connector.wait_streaming(180)
                    await rig.clean(
                        f"{label}: every table after the next full sync",
                        EVERYTHING,
                        timeout=180,
                    )
                # A streaming job is in progress before it has dropped the slot of the full sync before the last.
                for _ in range(60):
                    slots = await rig.admin.fetch(
                        "SELECT slot_name FROM pg_replication_slots WHERE database = current_database()"
                    )
                    if len(slots) == 1:
                        break
                    await asyncio.sleep(1)
                check(
                    len(slots) == 1,
                    f"{label}: one slot is left ({[r['slot_name'] for r in slots]})",
                )
                rig.check_monitor(label)
                del positions
    finally:
        await rig.stop()


asyncio.run(run(main))
