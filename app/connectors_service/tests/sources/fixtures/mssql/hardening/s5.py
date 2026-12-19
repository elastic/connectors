#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 5: failures of the server. Restarts, a frozen server, killed sessions, permissions that are taken away,
SQL Server Agent stopped.

python s5.py [step ...]     steps: restart freeze cut select cdc agent
"""

import asyncio
import sys

from h import be, sqlh, sqlscn
from sqlh import USER, Rig, check, log, section

ONLY = sys.argv[1:]


async def main():
    rig = Rig(be, "src")
    await rig.start()
    connector, db = rig.connector, rig.db
    admin = sqlh.Db(be)
    full_syncs = 1

    async def no_resync(label):
        pending = await connector.pending_streams()
        check(not pending, f"{label}: no stream lost its snapshot ({pending})")

    async def fails_and_continues(label, text, break_it, repair):
        before = await connector.position()
        await break_it()
        await rig.write(rounds=5)
        error = await connector.wait_streaming_error(text, 300)
        job = await connector.streaming_job()
        check(
            error is not None,
            f"{label}: the job fails with '{text}' in its error ({str(error or await connector.streaming_error())[:400]})",
        )
        check(
            job.get("position") is not None and not await connector.pending_streams(),
            f"{label}: the position is kept and no stream waits for a full sync (before {str(before)[:80]}, now {str(job.get('position'))[:80]})",
        )
        await repair()
        await rig.write(rounds=5)
        await rig.streaming_recovers(label, timeout=1000)
        await rig.clean(label, timeout=420)

    try:
        await rig.first_sync()

        if not ONLY or "restart" in ONLY:
            for i, hard in enumerate((False, True), 1):
                section(
                    f"SQL Server is {'killed' if hard else 'stopped'} and started mid-stream under load"
                )
                stop = rig.writers()
                await asyncio.sleep(10)
                await be.restart(db, hard=hard)
                await asyncio.sleep(15)
                await stop()
                await rig.streaming_recovers(f"restart {i}", timeout=1000)
                await rig.clean(f"SQL Server restart {i}", timeout=600)
                await no_resync(f"restart {i}")

        if not ONLY or "freeze" in ONLY:
            section("SQL Server is frozen for 90 seconds")
            stop = rig.writers()
            await asyncio.sleep(5)
            sqlh.docker("pause", be.container)
            await asyncio.sleep(90)
            sqlh.docker("unpause", be.container)
            await asyncio.sleep(10)
            await stop()
            await rig.streaming_recovers("freeze", timeout=1000)
            await rig.clean("SQL Server frozen for 90 seconds", timeout=600)
            await no_resync("freeze")

        if not ONLY or "cut" in ONLY:
            section(
                "Every session of the connector is killed on the server, 6 times under load"
            )
            stop = rig.writers()
            killed = 0
            for _ in range(6):
                await asyncio.sleep(8)
                for row in await admin.fetch(
                    f"SELECT session_id FROM sys.dm_exec_sessions WHERE login_name = '{USER}'"
                ):
                    try:
                        await admin.execute(f"KILL {row['session_id']}")
                        killed += 1
                    except Exception as e:
                        log(f"KILL {row['session_id']}: {e}")
            await stop()
            check(killed >= 5, f"sessions of the connector were killed {killed} times")
            await rig.streaming_recovers("killed sessions", timeout=1000)
            await rig.clean("killed sessions", timeout=600)
            await no_resync("killed sessions")

        if not ONLY or "select" in ONLY:
            section("SELECT on a streamed table is denied while the job streams")

            async def deny():
                await db.execute(f"DENY SELECT ON dbo.orders TO {USER}")

            async def allow():
                await db.execute(f"REVOKE SELECT ON dbo.orders FROM {USER}")

            try:
                await fails_and_continues(
                    "SELECT denied", "may not read table", deny, allow
                )
            finally:
                await allow()

        if not ONLY or "cdc" in ONLY:
            section("SELECT on the cdc schema is denied while the job streams")

            async def deny_cdc():
                await db.execute(f"DENY SELECT ON SCHEMA::cdc TO {USER}")

            async def allow_cdc():
                await db.execute(f"REVOKE SELECT ON SCHEMA::cdc FROM {USER}")

            try:
                await fails_and_continues(
                    "cdc schema denied",
                    "GRANT SELECT ON SCHEMA::cdc",
                    deny_cdc,
                    allow_cdc,
                )
            finally:
                await allow_cdc()

        if not ONLY or "agent" in ONLY:
            section("SQL Server Agent is stopped for 80 seconds while rows are written")
            await asyncio.sleep(15)
            sqlh.docker(
                "exec",
                be.container,
                "/opt/mssql/bin/mssql-conf",
                "set",
                "sqlagent.enabled",
                "false",
                check_=False,
            )
            sqlh.docker(
                "exec",
                "-u",
                "root",
                be.container,
                "pkill",
                "-f",
                "sqlagent",
                check_=False,
            )
            running = await admin.fetch(
                "SELECT status_desc FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent%'"
            )
            agent = await admin.fetchval(
                "SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE program_name LIKE 'SQLAgent%'"
            )
            log(f"agent service: {running}, agent sessions: {agent}")
            if agent:
                log(
                    "the agent could not be stopped inside the running container, its jobs are stopped instead"
                )
                await be.stop_capture(db)
            stop = rig.writers()
            stopped = await sqlscn.sample_health(connector, 80, 2)
            await stop()
            job = await connector.streaming_job()
            check(
                job["status"] == "in_progress",
                "the streaming job does not fail while nothing is captured",
            )
            check(
                not stopped["caught_up_last"] and (stopped["lag_max"] or 0) > 30,
                f"nothing is captured: the stream is not caught up and its lag is not zero ({stopped})",
            )
            await be.start_capture(db)
            await rig.clean(
                "the changes arrive once the capture job runs again", timeout=600
            )
            await no_resync("agent")

        rig.check_monitor("server failures")
        await connector.one_streaming_job("server failures")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the scenario did not ask for ({found} of {full_syncs})",
        )
    finally:
        for statement in (
            f"REVOKE SELECT ON dbo.orders FROM {USER}",
            f"REVOKE SELECT ON SCHEMA::cdc FROM {USER}",
            "EXEC sys.sp_cdc_start_job @job_type = N'capture'",
        ):
            try:
                await db.execute(statement)
            except Exception:
                pass
        admin.close()
        await rig.stop()


asyncio.run(sqlh.run(main, "mssql.s5"))
