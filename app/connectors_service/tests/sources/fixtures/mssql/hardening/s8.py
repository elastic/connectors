#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 8: `sync_health` of a SQL Server stream. Idle, written to, the server frozen, the capture job stopped,
and a user without VIEW DATABASE STATE.

python s8.py [step ...]     steps: common capture blind
"""

import asyncio
import sys

from h import be, sqlh, sqlscn
from sqlh import USER, Rig, check, section

ONLY = sys.argv[1:]
SERVICE = "  streaming_lag_warning_threshold: 15\n"


async def main():
    rig = Rig(be, "health", service_extra=SERVICE)
    await rig.start()
    connector, db = rig.connector, rig.db
    try:
        await rig.first_sync()
        if not ONLY or "common" in ONLY:
            await sqlscn.health_common(be, rig)

        async def stopped_capture(label, expect_seen):
            await asyncio.sleep(15)
            await be.stop_capture(db)
            stop = rig.writers()
            stopped = await sqlscn.sample_health(connector, 70, 2)
            await stop()
            if expect_seen:
                check(
                    not stopped["caught_up_last"]
                    and (stopped["lag_max"] or 0) > 30
                    and bool(stopped["issues"]),
                    f"{label}: not caught up, the lag grows and an issue is reported ({stopped})",
                )
            else:
                check(True, f"{label}: the health of the job was {stopped}")
            await be.start_capture(db)
            await rig.clean(
                f"{label}: the changes arrive once the capture job runs again",
                timeout=420,
            )
            await asyncio.sleep(25)
            after = await sqlscn.sample_health(connector, 15)
            check(
                after["caught_up_last"] and not after["issues"],
                f"{label}: caught up again once the capture job runs ({after})",
            )

        if not ONLY or "capture" in ONLY:
            section("The capture job is stopped for 70 seconds while rows are written")
            await stopped_capture("capture job stopped", True)

        if not ONLY or "blind" in ONLY:
            section(
                "The same for a user without VIEW DATABASE STATE, who cannot see the capture job"
            )
            await db.execute(f"REVOKE VIEW DATABASE STATE FROM {USER}")
            rig.service.stop()
            rig.service.start()
            await rig.streaming_recovers("restart without the permission")
            check(
                bool(rig.service.grep("has no VIEW DATABASE STATE permission")),
                "the service logs that a stopped capture job can't be reported",
            )
            await stopped_capture("without VIEW DATABASE STATE", False)

        rig.check_monitor("health")
        check(await connector.full_syncs() == 1, "no second full sync ran")
    finally:
        try:
            await be.start_capture(db)
            await db.execute(f"GRANT VIEW DATABASE STATE TO {USER}")
        except Exception:
            pass
        await rig.stop()


asyncio.run(sqlh.run(main, "mssql.s8"))
