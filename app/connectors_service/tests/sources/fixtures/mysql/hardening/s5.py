#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 5: failures of the server. Restarts, a cut connection, new binary log files, purged binary logs,
server settings a stream refuses, a session that overrides them, privileges that are taken away.

python s5.py [step ...]     steps: restart cut rotate settings session privilege select purge
python s5.py mariadb        against a MariaDB server (MSH_MYSQL_PORT, MSH_MYSQL_CONTAINER): a full sync works, streaming is refused
"""

import asyncio
import sys

from h import be, sqlh
from sqlh import USER, Rig, check, log, section

ONLY = sys.argv[1:]


async def mariadb():
    section(
        "MariaDB: full syncs work, streaming is refused with an error that says why"
    )
    admin = sqlh.Db(be)
    await admin.wait(180)
    version = await admin.fetchval("SELECT VERSION()")
    log(f"server version {version}")
    await admin.execute("DROP DATABASE IF EXISTS h_maria")
    await admin.execute("CREATE DATABASE h_maria")
    await admin.execute(
        f"CREATE USER IF NOT EXISTS '{USER}'@'%' IDENTIFIED BY '{sqlh.USER_PASSWORD}'"
    )
    await admin.execute(f"GRANT SELECT ON h_maria.* TO '{USER}'@'%'")
    await admin.execute(
        f"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{USER}'@'%'"
    )
    db = sqlh.Db(be, "h_maria")
    await db.execute(
        "CREATE TABLE items (k int NOT NULL PRIMARY KEY, rid bigint NOT NULL, v varchar(200))"
    )
    await db.execute(
        "INSERT INTO items VALUES "
        + ", ".join(f"({i}, {i}, 'item {i}')" for i in range(1, 501))
    )
    connector = sqlh.Connector(be, "msh-mysql-maria", "h_maria")
    await connector.create()
    service = sqlh.Service(be, "maria", ["msh-mysql-maria"]).start()
    items = sqlh.tables(be, ["items"])
    try:
        await connector.configure(timeout=300)
        await connector.select({"items": "streaming"})
        await connector.sync("full")
        await connector.expect_clean(db, items, "full sync of MariaDB")
        await connector.set_streaming(True)
        await db.execute("UPDATE items SET v = 'changed' WHERE k < 10")
        error = await connector.wait_streaming_error("MariaDB", 180)
        job = await connector.streaming_job()
        log(
            f"streaming job: {job and job['status']}, error: {error or await connector.streaming_error()}"
        )
        check(
            error is not None and "full sync" not in error.lower(),
            f"the streaming job fails with an error that names MariaDB and does not ask for a full sync ({str(error or await connector.streaming_error())[:300]})",
        )
        logged = service.grep("streaming syncs do not support MariaDB")
        check(
            bool(logged),
            "the full sync logged that it stores no position for a MariaDB server",
        )
        clean, diffs = await connector.oracle(db, items, allow=("stale",), quiet=True)
        check(
            clean and len(diffs[0].stale) == 9,
            f"the index keeps what the full sync wrote ({diffs[0]})",
        )
    finally:
        service.stop()
        db.close()
        admin.close()


async def main():
    if ONLY == ["mariadb"]:
        return await mariadb()
    rig = Rig(be, "src")
    await rig.start()
    connector, db = rig.connector, rig.db
    admin = sqlh.Db(be)
    full_syncs = 1
    gtid = (await db.fetchval("SELECT @@global.gtid_mode")) == "ON"

    async def no_resync(label):
        pending = await connector.pending_streams()
        check(not pending, f"{label}: no stream lost its snapshot ({pending})")

    async def dump_threads():
        return [
            row["ID"]
            for row in await admin.fetch(
                f"SELECT ID FROM information_schema.PROCESSLIST WHERE USER = '{USER}' AND COMMAND LIKE 'Binlog Dump%'"
            )
        ]

    async def fails_and_continues(label, text, break_it, repair, cut=True):
        """Something the job fails on with `text` in its error and its position kept, and after the repair it continues without a full sync."""
        before = await connector.position()
        await break_it()
        if cut:
            for thread in await dump_threads():
                await admin.execute(f"KILL {thread}")
        await rig.write(rounds=5)
        error = await connector.wait_streaming_error(text, 240)
        job = await connector.streaming_job()
        check(
            error is not None,
            f"{label}: the job fails with '{text}' in its error ({str(error or await connector.streaming_error())[:400]})",
        )
        check(
            # A job that has not passed the position of its full sync has no position of its own yet.
            (before is None or job.get("position") is not None)
            and not await connector.pending_streams(),
            f"{label}: the position is kept and no stream waits for a full sync (position before {str(before)[:60]}, now {str(job.get('position'))[:60]})",
        )
        await repair()
        await rig.write(rounds=5)
        await rig.streaming_recovers(label, timeout=1000)
        await rig.clean(label, timeout=300)

    try:
        await rig.first_sync()

        if not ONLY or "restart" in ONLY:
            for i, hard in enumerate((False, True, False), 1):
                section(
                    f"MySQL is {'killed' if hard else 'stopped'} and started mid-stream under load"
                )
                stop = rig.writers()
                await asyncio.sleep(8)
                await be.restart(db, hard=hard)
                await asyncio.sleep(10)
                await stop()
                await rig.streaming_recovers(f"restart {i}", timeout=1000)
                await rig.clean(f"MySQL restart {i}", timeout=300)
                await no_resync(f"restart {i}")
            section(
                "MySQL is frozen for 90 seconds, longer than the reader waits for data"
            )
            stop = rig.writers()
            await asyncio.sleep(5)
            sqlh.docker("pause", be.container)
            await asyncio.sleep(90)
            sqlh.docker("unpause", be.container)
            await asyncio.sleep(10)
            await stop()
            await rig.streaming_recovers("freeze", timeout=1000)
            await rig.clean("MySQL frozen for 90 seconds", timeout=300)
            await no_resync("freeze")

        if not ONLY or "cut" in ONLY:
            section("The binlog connection is killed on the server, 6 times under load")
            stop = rig.writers()
            killed = 0
            for _ in range(6):
                await asyncio.sleep(6)
                for thread in await dump_threads():
                    await admin.execute(f"KILL {thread}")
                    killed += 1
            await asyncio.sleep(5)
            await stop()
            check(killed >= 5, f"the binlog connection was killed {killed} times")
            await rig.streaming_recovers("cut connections")
            await rig.clean("killed binlog connections", timeout=300)
            reconnects = len(rig.service.grep("Lost the binary log connection"))
            log(f"the reader connected again {reconnects} times")
            await no_resync("cut connections")
            section("Every connection of the connector is killed, 3 times under load")
            stop = rig.writers()
            for _ in range(3):
                await asyncio.sleep(6)
                for row in await admin.fetch(
                    f"SELECT ID FROM information_schema.PROCESSLIST WHERE USER = '{USER}'"
                ):
                    await admin.execute(f"KILL {row['ID']}")
            await stop()
            await rig.streaming_recovers("all connections killed")
            await rig.clean("all connections killed", timeout=300)

        if not ONLY or "rotate" in ONLY:
            section(
                "New binary log files under load, and files the stream has read are purged"
            )
            stop = rig.writers()
            for _ in range(8):
                await asyncio.sleep(3)
                await admin.execute("FLUSH BINARY LOGS")
            await asyncio.sleep(5)
            await stop()
            await rig.clean("8 new binary log files", timeout=300)
            await asyncio.sleep(5)
            position = await connector.position()
            logs = [row["Log_name"] for row in await admin.fetch("SHOW BINARY LOGS")]
            # Files before the one the stream is in are behind every position.
            await admin.execute(f"PURGE BINARY LOGS TO '{logs[-2]}'")
            await rig.write(rounds=5)
            rig.service.stop()
            rig.service.start()
            await rig.streaming_recovers("purge of read files")
            await rig.write(rounds=5)
            await rig.clean(
                "purge of files the stream has read, and a restart", timeout=300
            )
            log(f"position at the purge: {position}")
            await no_resync("purge of read files")

        if not ONLY or "settings" in ONLY:
            section(
                "binlog_format and binlog_row_image the stream can't read: refused when the job starts"
            )

            async def break_it():
                await admin.execute("SET GLOBAL binlog_format = 'STATEMENT'")
                await admin.execute("SET GLOBAL binlog_row_image = 'MINIMAL'")
                rig.service.stop()
                rig.service.start()

            async def repair():
                await admin.execute("SET GLOBAL binlog_format = 'ROW'")
                await admin.execute("SET GLOBAL binlog_row_image = 'FULL'")

            try:
                rig.db.close()
                before = rig.write

                async def nothing(rounds=0):
                    return None

                # New sessions would write in the format the stream refuses.
                rig.write = nothing
                await fails_and_continues(
                    "refused settings",
                    "binlog_format is STATEMENT, set it to ROW; binlog_row_image is MINIMAL, set it to FULL",
                    break_it,
                    repair,
                    cut=False,
                )
            finally:
                rig.write = before
                await repair()
            await rig.write(rounds=5)
            await rig.clean("after the settings were put back", timeout=300)

        if not ONLY or "session" in ONLY:
            section("A session overrides binlog_row_image and changes a followed table")
            await db.script(
                [
                    "SET SESSION binlog_row_image = 'MINIMAL'",
                    "UPDATE tags SET v = 'minimal image' WHERE code LIKE 'tag-%' LIMIT 5",
                ]
            )
            error = await connector.wait_streaming_error("full sync", 180)
            pending = await connector.pending_streams()
            check(
                error is not None and pending == [be.stream("tags")],
                f"the job asks for a full sync of that table (waiting: {pending}, error: {str(error)[:300]})",
            )
            if await db.fetchval("SELECT @@GLOBAL.gtid_mode") != "ON":
                # With file positions the stream reads the last transactions before a full sync again, and fails on this one until the binary log moved on.
                await db.execute("FLUSH BINARY LOGS")
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers("after the full sync", timeout=1000)
            await rig.write(rounds=5)
            await rig.clean(
                "after a row without all columns and a full sync", timeout=300
            )

        if not ONLY or "privilege" in ONLY:
            section(
                "REPLICATION SLAVE is revoked while the job streams, and its connection ends"
            )

            async def revoke():
                await admin.execute(
                    f"REVOKE REPLICATION SLAVE ON *.* FROM '{USER}'@'%'"
                )

            async def grant():
                await admin.execute(f"GRANT REPLICATION SLAVE ON *.* TO '{USER}'@'%'")

            try:
                await fails_and_continues(
                    "REPLICATION SLAVE revoked", "REPLICATION SLAVE", revoke, grant
                )
            finally:
                await grant()
            if not gtid:
                section("REPLICATION CLIENT is revoked, which file positions need")

                async def revoke_client():
                    await admin.execute(
                        f"REVOKE REPLICATION CLIENT ON *.* FROM '{USER}'@'%'"
                    )
                    rig.service.stop()
                    rig.service.start()

                async def grant_client():
                    await admin.execute(
                        f"GRANT REPLICATION CLIENT ON *.* TO '{USER}'@'%'"
                    )

                try:
                    await fails_and_continues(
                        "REPLICATION CLIENT revoked",
                        "REPLICATION CLIENT",
                        revoke_client,
                        grant_client,
                        cut=False,
                    )
                finally:
                    await grant_client()

        if not ONLY or "select" in ONLY:
            section(
                "SELECT on the database is replaced by SELECT on some tables: a streamed table is hidden"
            )
            metadata = await admin.fetchval("SELECT @@global.binlog_row_metadata")

            async def hide():
                await admin.execute(
                    f"REVOKE SELECT ON {rig.database}.* FROM '{USER}'@'%'"
                )
                for name in ("items", "orders", "blobs", "fixed"):
                    await admin.execute(
                        f"GRANT SELECT ON {rig.database}.{name} TO '{USER}'@'%'"
                    )
                rig.service.stop()
                rig.service.start()
                if metadata == "FULL":
                    # The changes carry their column names, so the reader has nothing to ask about the table until a statement names it.
                    await rig.write(rounds=5)
                    await rig.clean(
                        "the hidden table is followed from the binary log alone",
                        timeout=240,
                    )
                    job = await connector.streaming_job()
                    check(
                        job["status"] == "in_progress",
                        f"the job streams while it needs nothing but the binary log ({job['status']})",
                    )
                    await admin.execute(
                        f"ALTER TABLE {rig.database}.tags ADD COLUMN probe int"
                    )

            async def show():
                await admin.execute(f"GRANT SELECT ON {rig.database}.* TO '{USER}'@'%'")

            try:
                await fails_and_continues(
                    "SELECT revoked", "can't see table", hide, show, cut=False
                )
            finally:
                await show()

        if not ONLY or "purge" in ONLY:
            section("The server purges binary logs the stream has not read")
            rig.service.stop()
            await rig.write(rounds=10)
            await admin.execute("FLUSH BINARY LOGS")
            await rig.write(rounds=10)
            await admin.execute("FLUSH BINARY LOGS")
            last = (await admin.fetch("SHOW BINARY LOGS"))[-1]["Log_name"]
            await admin.execute(f"PURGE BINARY LOGS TO '{last}'")
            rig.service.start()
            error = await connector.wait_streaming_error("purged", 240)
            pending = await connector.pending_streams()
            job = await connector.streaming_job()
            check(
                error is not None
                and len(pending) == len(sqlh.EVERY)
                and job.get("position") is None,
                f"the job asks for a full sync of every table and gives its position up (waiting: {len(pending)}, position {job.get('position')}, error: {str(error or await connector.streaming_error())[:300]})",
            )
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers(
                "after the purge and a full sync", timeout=1000
            )
            await rig.write(rounds=5)
            await rig.clean("after purged binary logs and a full sync", timeout=300)

        rig.check_monitor("server failures")
        await connector.one_streaming_job("server failures")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the scenario did not ask for ({found} of {full_syncs})",
        )
    finally:
        for statement in (
            "SET GLOBAL binlog_format = 'ROW'",
            "SET GLOBAL binlog_row_image = 'FULL'",
            f"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{USER}'@'%'",
        ):
            try:
                await admin.execute(statement)
            except Exception as e:
                log(f"cleanup: {statement} failed: {e}")
        admin.close()
        await rig.stop()


asyncio.run(sqlh.run(main, "mysql.s5"))
