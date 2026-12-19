#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Failover: the connector streams from the primary, the primary dies, the standby is promoted and the connector reaches it.

    python t1_failover.py <major> <primary port> <standby port> [failover-slot] [held-back] [no-standby] [manual-slot] [lagging-standby] [write-past] [repoint]

The connector connects to an address that stays (a proxy on PGH_T_VIP, by default the primary port plus 200) and that
leads to the new primary after the failover, as a virtual address or a DNS name does. With `repoint` the port in the
configuration of the connector is changed, which clears the position of the streaming job whatever the server has.

With `failover-slot` (PostgreSQL 17) the slot of the connector is altered to FAILOVER after the full sync,
and the standby synchronizes it (sync_replication_slots), to see what a failover slot would give.
With `held-back` the pair was made with synchronized_standby_slots: only then, and with `failover-slot`, the stream
has to continue after the failover. The promoted server keeps the setting, which is what the connector reads, and gets a
reader of the slot it names (pg_receivewal), as a new standby would be. With `no-standby` that reader only comes after the
stream said that the server holds changes back. Every other failover has to end in a resync error.
With `manual-slot` (PostgreSQL 16) a slot of the same name is created on the standby, as a tool that copies slots would.
With `lagging-standby` the standby stops replaying before the primary dies, so the connector is ahead of it.
With `write-past` the new primary then writes until its log reaches past the stored position.
"""

import asyncio
import os
import sys

import asyncpg

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from h import (
    Connector,
    Service,
    check,
    dsn,
    fresh_database,
    log,
    lsn_int,
    run,
    section,
    wait_for,
)
from netproxy import Proxy
from tcommon import (
    TABLES,
    churn,
    churn_once,
    doc_count,
    owner_pool,
    psql,
    setup_tables,
    sh,
)

VER, PPORT, SPORT = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
FAILOVER_SLOT = "failover-slot" in sys.argv[4:]
# The pair was made with synchronized_standby_slots, so the primary sends nothing its standby lacks.
HELD_BACK = "held-back" in sys.argv[4:]
MANUAL_SLOT = "manual-slot" in sys.argv[4:]
LAGGING = "lagging-standby" in sys.argv[4:]
WRITE_PAST = "write-past" in sys.argv[4:]
REPOINT = "repoint" in sys.argv[4:]
# With held-back: the promoted server has no reader of the slot it waits for at first.
NO_STANDBY = "no-standby" in sys.argv[4:]
VIP = int(os.environ.get("PGH_T_VIP", PPORT + 200))
PREFIX = os.environ.get("PGH_T_PREFIX", "pgh-t-")
A, B = f"{PREFIX}pg{VER}a", f"{PREFIX}pg{VER}b"
DB = "t_fo"


async def main():
    admin = await fresh_database(DB, port=PPORT)
    owner = await owner_pool(DB, PPORT)
    await setup_tables(owner)
    cid = f"pgh-t-fo{VER}{'f' if FAILOVER_SLOT else ''}"
    proxy = None if REPOINT else await Proxy(VIP, "127.0.0.1", PPORT).start()
    connector = Connector(cid, DB, port=PPORT if REPOINT else VIP)
    await connector.create()
    service = Service(cid.removeprefix("pgh-t-"), [cid]).start()
    standby = None
    try:
        await connector.configure()

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        await wait_for("catalog", _catalog, 400)
        await connector.select({"a": "streaming", "b": "streaming"})
        await connector.sync("full")
        if FAILOVER_SLOT:
            section(
                "Altering the slot of the connector to a failover slot, which the connector does not do"
            )
            row = await admin.fetchrow(
                "SELECT failover, synced FROM pg_replication_slots WHERE slot_name = $1",
                connector.slot,
            )
            check(
                row["failover"] is False,
                "the connector creates its slot without the failover option",
            )
            out = sh(
                "docker",
                "exec",
                "-e",
                "PGPASSWORD=changeme",
                A,
                "psql",
                f"dbname={DB} user=postgres host=127.0.0.1 replication=database",
                "-c",
                f'ALTER_REPLICATION_SLOT "{connector.slot}" ( FAILOVER true )',
            )
            log(f"ALTER_REPLICATION_SLOT: {out}")

            async def _synced():
                c = await asyncpg.connect(dsn(DB, port=SPORT))
                try:
                    return await c.fetchrow(
                        "SELECT slot_name, synced, failover, confirmed_flush_lsn::text AS confirmed FROM pg_replication_slots WHERE slot_name = $1",
                        connector.slot,
                    )
                finally:
                    await c.close()

            await churn_once(owner)
            synced = await wait_for(
                "the slot to be synchronized to the standby", _synced, 120, 2
            )
            log(f"slot on the standby: {dict(synced)}")
        if MANUAL_SLOT:
            await churn_once(owner)
            await asyncio.sleep(3)
            slot = await connector.slot_name()
            created = psql(
                B,
                f"SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput')",
                DB,
            )
            log(f"slot '{slot}' created on the standby: {created}")
        await connector.start_streaming()
        section(f"PostgreSQL {VER}: streaming from the primary under load")
        stop = asyncio.Event()
        task = asyncio.create_task(churn(owner, stop))
        await asyncio.sleep(20)
        saved_before = await connector.saved_lsn()
        log(f"saved position before the failover: {saved_before}")
        if FAILOVER_SLOT:

            async def _persisted():
                row = await _synced()
                return row if row and row["confirmed"] else None

            log(
                f"slot on the standby before the failover: {dict(await wait_for('the synchronized slot to be persisted on the standby', _persisted, 180, 2))}"
            )
            saved_before = await connector.saved_lsn()

        if LAGGING:
            section(
                "The standby stops receiving WAL while the connector keeps streaming from the primary"
            )
            sh("docker", "pause", B)
            await asyncio.sleep(20)
            log(
                f"saved position of the connector: {await connector.saved_lsn()}, primary at {await admin.fetchval('SELECT pg_current_wal_lsn()::text')}, standby had confirmed {saved_before}"
            )
        section("The primary dies under load, the standby is promoted")
        sh("docker", "kill", A)
        if LAGGING:
            sh("docker", "unpause", B)
            await asyncio.sleep(3)
        stop.set()
        await task
        replayed = psql(B, "SELECT pg_last_wal_replay_lsn()")
        log(psql(B, "SELECT pg_promote(true, 60)"))
        if HELD_BACK and not NO_STANDBY:
            # The new primary has no standby yet, and its WAL sender waits for the slot the setting names. A reader of that slot stands in for the new standby.
            psql(B, "SELECT pg_create_physical_replication_slot('standby_slot')")
            sh(
                "docker", "exec", "-d", B, "bash", "-c",
                "mkdir -p /tmp/standby && pg_receivewal -h 127.0.0.1 -U postgres -D /tmp/standby -S standby_slot -s 1 --synchronous",
            )  # fmt: skip
        elif FAILOVER_SLOT and "keep-standby-slots" not in sys.argv:
            # Without a standby the WAL sender of the new primary would wait for the missing slot and the stream would stall without an error.
            psql(B, "ALTER SYSTEM SET synchronized_standby_slots = ''")
            psql(B, "SELECT pg_reload_conf()")
        standby = await asyncpg.create_pool(dsn(DB, port=SPORT), min_size=1, max_size=4)
        new_owner = await owner_pool(DB, SPORT)
        slots = await standby.fetch(
            "SELECT slot_name, slot_type, wal_status, confirmed_flush_lsn::text AS confirmed, to_jsonb(s) ->> 'synced' AS synced FROM pg_replication_slots s"
        )
        log(f"slots on the new primary: {[dict(s) for s in slots]}")
        # The job writes what it read before the primary died.
        await asyncio.sleep(10)
        docs_before = await doc_count(connector)
        saved = await connector.saved_lsn()
        log(
            f"saved position on the connector: {saved}, new primary is at {await standby.fetchval('SELECT pg_current_wal_lsn()::text')}"
        )
        ahead = lsn_int(saved) > lsn_int(replayed)
        log(
            f"the standby had replayed up to {replayed}: the connector is {'ahead of' if ahead else 'not ahead of'} the new primary"
        )
        if LAGGING:
            check(ahead, "the connector read changes the new primary never had")
        if WRITE_PAST:
            while lsn_int(
                await standby.fetchval("SELECT pg_current_wal_lsn()::text")
            ) <= lsn_int(saved):
                for _ in range(10):
                    await churn_once(new_owner, 200)
            log(
                f"the new primary wrote past the stored position: now at {await standby.fetchval('SELECT pg_current_wal_lsn()::text')}"
            )
        # While the connector still points at the dead primary.
        await asyncio.sleep(30)
        jobs = await connector.jobs("streaming")
        log(
            f"streaming jobs while the configuration points at the dead primary: {len(jobs)}: {[(j['status'], str(j.get('error'))[:140]) for j in jobs[:4]]}"
        )
        log(
            f"connector status: {(await connector.doc())['status']}, error: {str((await connector.doc()).get('error'))[:200]}"
        )
        docs_now = await doc_count(connector)
        check(
            docs_now >= docs_before,
            f"nothing was deleted while the primary was unreachable ({docs_before} documents, then {docs_now})",
        )
        positions = await connector.positions()
        check(
            all(
                isinstance(p["state"], dict) and p["state"].get("lsn")
                for p in positions.values()
            ),
            "the positions are kept while the primary is unreachable",
        )

        section(
            "The connector is pointed at the new primary"
            if REPOINT
            else "The address of the connector leads to the new primary"
        )
        failed_jobs_before = len(
            [j for j in await connector.jobs("streaming") if j["status"] == "error"]
        )
        if REPOINT:
            await connector.reconfigure(port=SPORT)
        else:
            proxy.port = SPORT
            proxy.reset()
        for _ in range(4):
            await churn_once(new_owner)
        if REPOINT:

            async def _cleared():
                job = await connector.streaming_job() or {}
                reasons = [
                    event["reason"]
                    for event in job.get("events") or []
                    if "port changed" in event["reason"]
                ]
                pending = all(
                    stream.get("snapshot") == "pending"
                    for stream in (job.get("streams") or {}).values()
                )
                if reasons and job.get("position") is None and pending:
                    return job["status"], reasons[-1]
                return None

            status, reason = await wait_for(
                "the streaming job to give up its position", _cleared, 180, 2
            )
            check(
                status != "in_progress",
                f"the streaming job gave up its position and waits for a full sync as {status}: {reason[:200]}",
            )
            await asyncio.sleep(15)
            check(
                not await connector.jobs("streaming", ("in_progress",)),
                "no streaming job runs without a position",
            )
            docs_now = await doc_count(connector)
            check(
                docs_now >= docs_before,
                f"nothing was deleted after the configuration changed ({docs_before} documents, then {docs_now})",
            )
            await connector.sync("full")
            await connector.expect_clean(
                standby, TABLES, "full sync on the new primary"
            )
            await connector.wait_streaming(180)
            stop = asyncio.Event()
            task = asyncio.create_task(churn(new_owner, stop))
            await asyncio.sleep(15)
            stop.set()
            await task
            await connector.expect_clean(
                standby, TABLES, "streaming from the new primary", timeout=90
            )
        elif FAILOVER_SLOT and HELD_BACK and not ahead:
            await connector.wait_streaming(180)
            if NO_STANDBY:
                section("The new primary waits for a standby slot it does not have")

                async def _behind():
                    health = await connector.health()
                    waits = service.grep("waits for the server")
                    if waits and not health.get("caught_up"):
                        return health, waits[-1]
                    return None

                try:
                    health, warning = await wait_for(
                        "the stream to say that the server holds changes back",
                        _behind,
                        120,
                        2,
                    )
                except Exception as e:
                    health, warning = await connector.health(), repr(e)
                check(
                    "synchronized_standby_slots" in warning
                    and not health.get("caught_up"),
                    f"the stream is not caught up and names synchronized_standby_slots while the server sends nothing ({health}, {warning[-300:]})",
                )
                await asyncio.sleep(45)
                health = await connector.health()
                check(
                    (health.get("lag_seconds") or 0) >= 30,
                    f"the lag grows while the server sends nothing ({health})",
                )
                psql(B, "SELECT pg_create_physical_replication_slot('standby_slot')")
                sh(
                    "docker", "exec", "-d", B, "bash", "-c",
                    "mkdir -p /tmp/standby && pg_receivewal -h 127.0.0.1 -U postgres -D /tmp/standby -S standby_slot -s 1 --synchronous",
                )  # fmt: skip
            await asyncio.sleep(5)
            jobs = await connector.jobs("streaming")
            log(
                f"streaming jobs: {[(j['status'], str(j.get('error'))[:200]) for j in jobs[:4]]}"
            )
            slot = await standby.fetchrow(
                "SELECT confirmed_flush_lsn::text AS confirmed, wal_status, active FROM pg_replication_slots WHERE slot_name = $1",
                connector.slot,
            )
            log(
                f"synchronized slot on the new primary: {dict(slot) if slot else None}, stored position {await connector.saved_lsn()}"
            )
            clean, _ = await connector.expect_clean(
                standby,
                TABLES,
                "streaming continued on the synchronized failover slot without a full sync",
                timeout=90,
            )
            if not clean:
                await connector.sync("full")
                await connector.expect_clean(
                    standby, TABLES, "full sync on the new primary", timeout=60
                )
        else:

            async def _resync():
                jobs = await connector.jobs("streaming")
                return [
                    j
                    for j in jobs
                    if j["status"] == "error"
                    and "Run a full sync" in str(j.get("error"))
                ]

            resync = await wait_for(
                "a resync error on the new primary", _resync, 180, 2
            )
            log(f"streaming job on the new primary: {resync[0]['error'][:400]}")
            if FAILOVER_SLOT or MANUAL_SLOT:
                # Without more writes the promotion alone can move the log of the new primary past the stored position.
                expected = ["left timeline"] + (
                    [] if WRITE_PAST else ["after the end of the log"]
                )
                check(
                    any(text in resync[0]["error"] for text in expected),
                    f"the resync error says the new primary lacks changes ({' or '.join(expected)})",
                )
            await asyncio.sleep(15)
            jobs = await connector.jobs("streaming")
            log(
                f"{len(jobs)} streaming jobs in total, {failed_jobs_before} failed before the configuration changed: {[(j['status'], str(j.get('error'))[:80]) for j in jobs[:6]]}"
            )
            check(len(await _resync()) == 1, "one resync error, no restart loop")
            check(
                not await connector.jobs("streaming", ("pending", "in_progress")),
                "no streaming job runs without a position",
            )
            docs_now = await doc_count(connector)
            check(
                docs_now >= docs_before,
                f"nothing was deleted by the failed streaming jobs ({docs_before} documents, then {docs_now})",
            )
            await connector.oracle(
                standby,
                TABLES,
                label="before the full sync on the new primary (differences expected)",
            )
            await connector.sync("full")
            await connector.expect_clean(
                standby, TABLES, "full sync on the new primary"
            )
            await connector.wait_streaming(180)
            stop = asyncio.Event()
            task = asyncio.create_task(churn(new_owner, stop))
            await asyncio.sleep(15)
            stop.set()
            await task
            await connector.expect_clean(
                standby, TABLES, "streaming from the new primary", timeout=90
            )
        await connector.stop_streaming()
        await new_owner.close()
    finally:
        service.stop()
        if proxy is not None:
            await proxy.stop()
        for pool in (owner, admin, standby):
            if pool is not None:
                try:
                    await asyncio.wait_for(pool.close(), 5)
                except Exception:
                    pool.terminate()


asyncio.run(run(main))
