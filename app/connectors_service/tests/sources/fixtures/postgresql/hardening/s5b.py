#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 5b: PostgreSQL-side failures and interference, repeated.

PGH_FAULT_PORT=19519 PGH_FAULT_CONTAINER=pgh-pgf2 python s5b.py [iterations] [step ...]
"""

import asyncio
import random
import sys
import time

import asyncpg
import f
from f import CONTAINER, STREAMED, Rig, docker
from h import CONN_PASSWORD, CONN_USER, check, log, run, section, wait_for

N = int(sys.argv[1]) if len(sys.argv) > 1 else 3
ONLY = sys.argv[2:]
rng = random.Random(23)


async def main():
    rig = Rig("pg")
    await rig.start()
    connector, service = rig.connector, rig.service
    steps = {}

    def step(function):
        steps[function.__name__] = function
        return function

    async def errors_since(count):
        jobs = await connector.jobs("streaming")
        failed = [str(j.get("error"))[:160] for j in jobs if j["status"] == "error"]
        return failed[: len(failed) - count], len(failed)

    async def backends(kind):
        return [
            r["pid"]
            for r in await rig.admin.fetch(
                "SELECT pid FROM pg_stat_activity WHERE usename = $1 AND datname = $2 AND backend_type = $3 AND pid <> pg_backend_pid()",
                CONN_USER,
                rig.db,
                kind,
            )
        ]

    @step
    async def walsender():
        section(f"pg_terminate_backend of the walsender mid-stream, {N * 3} times")
        _, before = await errors_since(0)
        stop = rig.writers()
        for _i in range(N * 3):
            await asyncio.sleep(rng.uniform(0.5, 4))
            for pid in await backends("walsender"):
                await rig.admin.execute("SELECT pg_terminate_backend($1)", pid)
        await stop()
        await rig.clean("after the walsender was terminated repeatedly", timeout=180)
        new, _ = await errors_since(before)
        check(not new, f"the streaming job survived every termination ({new[:2]})")
        log(
            f"reconnects logged: {len(service.grep('Lost the replication connection'))}"
        )

    @step
    async def snapshot_connections():
        section(f"Connections of a running full sync terminated, {N} times each")
        for kind in ("walsender", "client backend"):
            for i in range(1, N + 1):
                stop = rig.writers()
                since = service.log_size()
                job_id = await connector.create_job("full")
                await connector.wait_job(job_id, ("in_progress",), 120)
                killed = 0
                deadline = time.monotonic() + 60
                while (await connector.job(job_id))[
                    "status"
                ] == "in_progress" and time.monotonic() < deadline:
                    await asyncio.sleep(rng.uniform(0.3, 2))
                    for pid in await backends(kind):
                        await rig.admin.execute("SELECT pg_terminate_backend($1)", pid)
                        killed += 1
                    if kind == "walsender" and killed:
                        break
                doc = await connector.wait_job(job_id, timeout=300)
                lost = bool(
                    service.grep("The snapshot of the replication slot is gone", since)
                )
                log(
                    f"{kind} {i}: terminated {killed} backends, full sync {doc['status']}, deleted {doc['deleted_document_count']}, snapshot lost: {lost}, error: {str(doc.get('error'))[:200]}"
                )
                if doc["status"] != "completed":
                    check(
                        doc["deleted_document_count"] == 0,
                        f"{kind} {i}: the failed full sync deleted nothing",
                    )
                    await connector.sync("full")
                await stop()
                await rig.streaming_recovers(f"{kind} {i}")
                await rig.clean(
                    f"{kind} {i}: after the full sync and streaming", None, timeout=180
                )
        rig.check_monitor("terminated connections")

    async def restart(mode):
        if mode == "immediate":
            docker("kill", "-s", "QUIT", CONTAINER)
            await asyncio.sleep(1)
            docker("start", CONTAINER)
        else:
            docker("restart", "-t", "60", CONTAINER)
        await rig.reconnect()

    @step
    async def restarts():
        section(f"PostgreSQL restarted mid-stream: fast and immediate, {N} times each")
        for mode in ("fast", "immediate"):
            for i in range(1, N + 1):
                _, before = await errors_since(0)
                stop = rig.writers()
                await asyncio.sleep(rng.uniform(1, 5))
                await restart(mode)
                await asyncio.sleep(rng.uniform(1, 5))
                await stop()
                await rig.streaming_recovers(f"{mode} restart {i}", timeout=200)
                await rig.clean(f"{mode} restart {i}", timeout=240)
                new, _ = await errors_since(before)
                log(
                    f"{mode} restart {i}: streaming jobs that failed: {new[:2] or 'none'}"
                )
        rig.check_monitor("restarts mid-stream")

    @step
    async def restart_during_full():
        section(f"PostgreSQL restarted during a full sync, {N} times")
        for i in range(1, N + 1):
            mode = ("fast", "immediate")[i % 2]
            stop = rig.writers()
            job_id = await connector.create_job("full")
            await connector.wait_job(job_id, ("in_progress",), 120)
            await asyncio.sleep(rng.uniform(1, 6))
            await restart(mode)
            doc = await connector.wait_job(job_id, timeout=400)
            log(
                f"{mode} restart {i} during the full sync: {doc['status']}, deleted {doc['deleted_document_count']}, error: {str(doc.get('error'))[:200]}"
            )
            if doc["status"] != "completed":
                check(
                    doc["deleted_document_count"] == 0,
                    f"restart {i}: the failed full sync deleted nothing",
                )
                doc = await connector.sync("full")
            await stop()
            await rig.streaming_recovers(f"restart during full {i}")
            await rig.clean(f"restart during full {i}", None, timeout=240)
        rig.check_monitor("restarts during full syncs")

    @step
    async def pauses():
        section(
            "PostgreSQL paused (docker pause): 20 s and 80 s mid-stream, 30 s during a full sync"
        )
        for seconds in (20, 80):
            _, before = await errors_since(0)
            stop = rig.writers()
            await asyncio.sleep(2)
            docker("pause", CONTAINER)
            await asyncio.sleep(seconds)
            docker("unpause", CONTAINER)
            await asyncio.sleep(3)
            await stop()
            await rig.streaming_recovers(f"pause {seconds}s", timeout=200)
            await rig.clean(f"paused {seconds}s mid-stream", timeout=240)
            new, _ = await errors_since(before)
            log(f"pause {seconds}s: streaming jobs that failed: {new[:2] or 'none'}")
        job_id = await connector.create_job("full")
        await connector.wait_job(job_id, ("in_progress",), 120)
        await asyncio.sleep(3)
        docker("pause", CONTAINER)
        await asyncio.sleep(30)
        docker("unpause", CONTAINER)
        doc = await connector.wait_job(job_id, timeout=400)
        log(
            f"paused 30s during the full sync: {doc['status']}, error: {str(doc.get('error'))[:200]}"
        )
        if doc["status"] != "completed":
            check(
                doc["deleted_document_count"] == 0,
                "the failed full sync deleted nothing",
            )
            await connector.sync("full")
        await rig.streaming_recovers("pause during full")
        await rig.clean("paused during a full sync", None, timeout=180)
        rig.check_monitor("pauses")

    async def role_setting(setting, label, during_full=True, heal=True):
        await rig.admin.execute(f"ALTER ROLE {CONN_USER} SET {setting}")
        try:
            # New sessions get the setting.
            for pid in await backends("walsender") + await backends("client backend"):
                await rig.admin.execute("SELECT pg_terminate_backend($1)", pid)
            stop = rig.writers()
            await asyncio.sleep(15)
            await stop()
            jobs = await connector.jobs("streaming")
            log(
                f"{label}: streaming jobs {[(j['status'], str(j.get('error'))[:140]) for j in jobs[:3]]}"
            )
            if during_full:
                doc = await connector.sync("full", expect=None)
                log(
                    f"{label}: full sync {doc['status']}, deleted {doc['deleted_document_count']}, error: {str(doc.get('error'))[:240]}"
                )
                if doc["status"] != "completed":
                    check(
                        doc["deleted_document_count"] == 0,
                        f"{label}: the failed full sync deleted nothing",
                    )
        finally:
            await rig.admin.execute(
                f"ALTER ROLE {CONN_USER} RESET {setting.split('=')[0].strip()}"
            )
            for pid in await backends("walsender") + await backends("client backend"):
                await rig.admin.execute("SELECT pg_terminate_backend($1)", pid)
        await asyncio.sleep(2)
        await rig.streaming_recovers(label, timeout=200, full_sync_allowed=True)
        await rig.clean(f"{label}: after the setting was removed", timeout=240)

    @step
    async def timeouts():
        section("Low timeouts on the role of the connector")
        await role_setting("statement_timeout = '30ms'", "statement_timeout 30ms")
        await role_setting(
            "idle_in_transaction_session_timeout = '1s'",
            "idle_in_transaction_session_timeout 1s",
        )
        if await rig.admin.fetchval("SHOW server_version_num") >= "140000":
            await role_setting("idle_session_timeout = '1s'", "idle_session_timeout 1s")
        # A lock held on a streamed table while the connector reads it.
        await rig.admin.execute(f"ALTER ROLE {CONN_USER} SET lock_timeout = '200ms'")
        locker = await rig.admin.acquire()
        transaction = locker.transaction()
        await transaction.start()
        await locker.execute("LOCK TABLE orders IN ACCESS EXCLUSIVE MODE")
        await rig.owner.execute(
            "UPDATE items SET v = 'while orders is locked' WHERE k = (SELECT max(k) FROM items)"
        )
        asyncio.create_task(rig.admin.execute("SELECT 1"))
        other = await asyncpg.connect(f.dsn(rig.db, port=f.PORT))
        await asyncio.sleep(12)
        jobs = await connector.jobs("streaming")
        log(
            f"lock_timeout 200ms with orders locked: streaming jobs {[(j['status'], str(j.get('error'))[:140]) for j in jobs[:3]]}"
        )
        await transaction.rollback()
        await rig.admin.release(locker)
        await other.close()
        await rig.admin.execute(f"ALTER ROLE {CONN_USER} RESET lock_timeout")
        await rig.owner.execute(
            "UPDATE orders SET v = 'after the lock' WHERE seq % 100 = 0"
        )
        await rig.streaming_recovers(
            "lock_timeout", timeout=200, full_sync_allowed=True
        )
        await rig.clean("after the lock was released", timeout=240)
        rig.check_monitor("timeouts")

    @step
    async def connection_limit():
        section("No free connection for the connector")
        await role_setting("statement_timeout = 0", "baseline", during_full=False)
        await rig.admin.execute(f"ALTER ROLE {CONN_USER} CONNECTION LIMIT 0")
        try:
            for pid in await backends("walsender") + await backends("client backend"):
                await rig.admin.execute("SELECT pg_terminate_backend($1)", pid)
            await rig.admin.execute(
                "UPDATE items SET v = 'while the connector is locked out' WHERE k = (SELECT max(k) FROM items)"
            )
            await asyncio.sleep(20)
            jobs = await connector.jobs("streaming")
            log(
                f"connection limit 0: {len(jobs)} streaming jobs, latest {[(j['status'], str(j.get('error'))[:160]) for j in jobs[:2]]}"
            )
            doc = await connector.sync("full", expect=None, timeout=200)
            log(
                f"connection limit 0: full sync {doc['status']}, deleted {doc['deleted_document_count']}, error: {str(doc.get('error'))[:200]}"
            )
            check(
                doc["status"] == "error" and doc["deleted_document_count"] == 0,
                "a full sync that can't connect fails and deletes nothing",
            )
        finally:
            await rig.admin.execute(f"ALTER ROLE {CONN_USER} CONNECTION LIMIT -1")
        await rig.streaming_recovers(
            "connection limit", timeout=240, full_sync_allowed=True
        )
        await rig.clean("after connections are allowed again", timeout=240)
        rig.check_monitor("connection limit")

    @step
    async def password():
        section("Password rotated mid-stream")
        _, before = await errors_since(0)
        await rig.admin.execute(f"ALTER ROLE {CONN_USER} PASSWORD 'rotated-pässword'")
        for pid in await backends("walsender") + await backends("client backend"):
            await rig.admin.execute("SELECT pg_terminate_backend($1)", pid)
        await rig.admin.execute(
            "UPDATE items SET v = 'while the password is wrong' WHERE k = (SELECT max(k) FROM items)"
        )
        await asyncio.sleep(25)
        jobs = await connector.jobs("streaming")
        log(
            f"wrong password: {len(jobs)} streaming jobs, latest {[(j['status'], str(j.get('error'))[:160]) for j in jobs[:2]]}"
        )
        doc = await connector.raw()
        log(f"connector status {doc['status']}, error {str(doc.get('error'))[:160]}")
        positions = await connector.positions()
        check(
            all(positions[f"table:public.{name}"]["state"] for name in STREAMED),
            "the positions are kept while the password is wrong",
        )
        await connector.reconfigure(password="rotated-pässword")
        await rig.streaming_recovers("password", timeout=240)
        await rig.clean("after the new password was configured", timeout=240)
        await rig.admin.execute(f"ALTER ROLE {CONN_USER} PASSWORD '{CONN_PASSWORD}'")
        await connector.reconfigure(password=CONN_PASSWORD)
        for pid in await backends("walsender") + await backends("client backend"):
            await rig.admin.execute("SELECT pg_terminate_backend($1)", pid)
        await rig.streaming_recovers("password back", timeout=240)
        rig.check_monitor("password rotation")

    @step
    async def interference():
        section(
            "Someone drops the slot, the publication, a table from the publication, or revokes SELECT"
        )
        # Slot dropped.
        stop = rig.writers()
        await asyncio.sleep(3)
        for pid in await backends("walsender"):
            await rig.admin.execute("SELECT pg_terminate_backend($1)", pid)
        for _ in range(20):
            try:
                await rig.admin.execute(
                    "SELECT pg_drop_replication_slot($1)", await connector.slot_name()
                )
                break
            except asyncpg.PostgresError:
                await asyncio.sleep(0.1)
        await asyncio.sleep(5)
        await stop()

        async def _resync(text):
            jobs = await connector.jobs("streaming", ("error",))
            return [j for j in jobs if text in str(j.get("error"))]

        failed = await wait_for(
            "resync error after the slot was dropped",
            lambda: _resync("does not exist"),
            120,
        )
        log(f"slot dropped: {failed[0]['error'][:200]}")
        await asyncio.sleep(12)
        jobs = await connector.jobs("streaming")
        check(
            len(
                [
                    j
                    for j in jobs
                    if j["status"] == "error"
                    and "does not exist" in str(j.get("error"))
                ]
            )
            == 1,
            "one failed job after the slot was dropped, no restart loop",
        )
        await connector.sync("full")
        await rig.streaming_recovers("slot dropped")
        await rig.clean(
            "after the full sync that replaced the dropped slot", timeout=180
        )

        # Publication dropped.
        stop = rig.writers()
        await asyncio.sleep(3)
        await rig.admin.execute(f'DROP PUBLICATION "{connector.slot}"')
        await asyncio.sleep(10)
        await stop()
        jobs = await connector.jobs("streaming")
        log(
            f"publication dropped: {[(j['status'], str(j.get('error'))[:200]) for j in jobs[:2]]}"
        )
        failed = await wait_for(
            "resync error after the publication was dropped",
            lambda: _resync("publication"),
            400,
        )
        check(
            True,
            f"a dropped publication ends in a resync error: {failed[0]['error'][:160]}",
        )
        await connector.sync("full")
        await rig.streaming_recovers("publication dropped", timeout=240)
        await rig.clean(
            "after the full sync that created the publication again", timeout=180
        )

        # A table taken out of the publication while the job runs.
        jobs_before = len(await connector.jobs("streaming"))
        await rig.admin.execute(
            f'ALTER PUBLICATION "{connector.slot}" DROP TABLE orders'
        )
        await rig.owner.execute(
            "UPDATE orders SET v = 'not published' WHERE seq % 50 = 0; UPDATE items SET v = 'published' WHERE k = (SELECT max(k) FROM items)"
        )
        # The job checks its tables against the catalog once a minute.
        await asyncio.sleep(80)
        clean, diffs = await connector.oracle(
            rig.admin, f.tables(["orders"]), allow=("orphans",), quiet=True
        )
        jobs = await connector.jobs("streaming")
        noticed = len(jobs) > jobs_before or any(
            j["status"] == "error" for j in jobs[:1]
        )
        log(
            f"table removed from the publication: index {'equal' if clean else 'stale: ' + str(len(diffs[0].stale)) + ' rows'}, the running job {'noticed' if noticed else 'did not notice'}"
        )
        check(
            clean or noticed,
            "a table removed from the publication while the job runs is noticed (changes are silently missed until the next start)",
        )
        await rig.streaming_recovers(
            "table removed from publication", timeout=30, full_sync_allowed=True
        ) if noticed else None
        await connector.sync("full")
        await rig.streaming_recovers("after publication repair")
        await rig.clean(
            "after the full sync that restored the publication", timeout=180
        )

        # SELECT revoked on a streamed table (the tables belong to the connector role here, so the owner is changed).
        await rig.admin.execute("ALTER TABLE orders OWNER TO postgres")
        await rig.owner.execute(
            "UPDATE items SET v = 'orders revoked' WHERE k = (SELECT max(k) FROM items)"
        )
        await rig.admin.execute("UPDATE orders SET v = 'unreadable' WHERE seq % 50 = 0")
        await asyncio.sleep(20)
        jobs = await connector.jobs("streaming")
        log(
            f"SELECT revoked on orders: {[(j['status'], str(j.get('error'))[:200]) for j in jobs[:3]]}"
        )
        doc = await connector.sync("full", expect=None)
        log(
            f"full sync without SELECT on orders: {doc['status']}, deleted {doc['deleted_document_count']}, error: {str(doc.get('error'))[:200]}"
        )
        count = (
            await connector.es.count(
                index=connector.index,
                query={"term": {"_sync_stream": "table:public.orders"}},
            )
        )["count"]
        rows = await rig.admin.fetchval("SELECT count(*) FROM orders")
        check(
            count >= rows - 50,
            f"the documents of the table the user may not read anymore are kept ({count} documents, {rows} rows)",
        )
        await rig.admin.execute(f"ALTER TABLE orders OWNER TO {CONN_USER}")
        await connector.sync("full")
        await rig.streaming_recovers("after SELECT was granted again")
        await rig.clean("after SELECT was granted again", timeout=180)
        rig.check_monitor("interference")

    try:
        await rig.first_sync()
        for name, function in steps.items():
            if not ONLY or name in ONLY:
                await function()
        await rig.verify_all("at the end")
        rig.check_monitor("whole run")
    finally:
        docker("unpause", CONTAINER, check_=False)
        await rig.stop()


asyncio.run(run(main))
