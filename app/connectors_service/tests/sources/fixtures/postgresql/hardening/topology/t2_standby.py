#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Logical decoding on a standby: the connector is configured against the standby of pgh-t-pg<ver>a.

python t2_standby.py <major> <primary port> <standby port>
"""

import asyncio
import os
import sys
import time

import asyncpg
from h import (
    Connector,
    Service,
    check,
    dsn,
    fresh_database,
    log,
    q,
    run,
    section,
    wait_for,
)
from tcommon import TABLES, churn, churn_once, doc_count, owner_pool, psql, setup_tables

VER, PPORT, SPORT = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
PREFIX = os.environ.get("PGH_T_PREFIX", "pgh-t-")
A, B = f"{PREFIX}pg{VER}a", f"{PREFIX}pg{VER}b"
DB = "t_sb"


async def caught_up(standby_admin, primary_admin):
    lsn = await primary_admin.fetchval("SELECT pg_current_wal_lsn()::text")
    await wait_for(
        "standby to replay",
        lambda: standby_admin.fetchval(
            "SELECT pg_last_wal_replay_lsn() >= CAST($1::text AS pg_lsn)", lsn
        ),
        60,
    )


async def main():
    admin = await fresh_database(DB, port=PPORT)
    owner = await owner_pool(DB, PPORT)
    await setup_tables(owner)
    await asyncio.sleep(2)
    standby = await asyncpg.create_pool(dsn(DB, port=SPORT), min_size=1, max_size=4)
    await caught_up(standby, admin)
    cid = f"pgh-t-sb{VER}"
    connector = Connector(cid, DB, port=SPORT)
    await connector.create()
    service = Service(f"sb{VER}", [cid]).start()
    try:
        await connector.configure()
        section(f"PostgreSQL {VER}: full sync against the standby, no streaming")
        await connector.sync("full")
        await connector.expect_clean(standby, TABLES, "full sync from a standby")

        section("Streaming selected, no publication on the primary")

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        catalog = await wait_for("catalog", _catalog, 400)
        modes = {s["name"]: s["supported_sync_modes"] for s in catalog}
        log(f"catalog on the standby: {modes}")
        check(
            all("streaming" in m for m in modes.values()),
            "streaming is offered on a standby of PostgreSQL 16+",
        )
        await connector.select({"a": "streaming", "b": "streaming"})
        doc = await connector.sync("full", expect="error")
        log(f"error without publication: {doc.get('error')}")
        check(
            "CREATE PUBLICATION" in str(doc.get("error"))
            and "primary" in str(doc.get("error")).lower(),
            "the error says to create the publication on the primary",
        )
        check(
            await standby.fetchval(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1",
                connector.slot,
            )
            == 0,
            "no slot was left on the standby",
        )
        await connector.expect_clean(
            standby, TABLES, "the failed full sync deleted nothing"
        )

        section("Publication created on the primary, idle primary")
        await admin.execute(f"CREATE PUBLICATION {q(connector.slot)} FOR TABLE a, b")
        await caught_up(standby, admin)
        start = time.monotonic()
        job_id = await connector.create_job("full")
        helper_used = False
        while True:
            doc = await connector.job(job_id)
            if doc["status"] in ("completed", "error", "canceled"):
                break
            if time.monotonic() - start > 60 and not helper_used:
                log(
                    "full sync still waiting after 60 s on an idle primary, calling pg_log_standby_snapshot() on the primary"
                )
                await admin.execute("SELECT pg_log_standby_snapshot()")
                helper_used = True
            await asyncio.sleep(1)
        log(
            f"full sync on the standby {doc['status']} after {time.monotonic() - start:.1f}s, helper used: {helper_used}, error: {doc.get('error')}"
        )
        check(
            doc["status"] == "completed",
            "full sync creates the slot and reads in its snapshot on a standby",
        )
        check(
            not helper_used,
            "slot creation on a standby of an idle primary finishes within 60 s without pg_log_standby_snapshot()",
        )
        slot = await connector.slot_row(standby)
        log(f"slot on the standby: {slot}")
        await connector.expect_clean(
            standby, TABLES, "full sync that prepares streaming on the standby"
        )

        if "quick" not in sys.argv:
            section("Streaming from the standby under load on the primary")
            await connector.start_streaming()
            stop = asyncio.Event()
            task = asyncio.create_task(churn(owner, stop))
            await asyncio.sleep(40)
            stop.set()
            log(f"{await task} load transactions")
            await caught_up(standby, admin)
            await connector.expect_clean(
                standby, TABLES, "streaming from the standby after load", timeout=60
            )
            # Vacuum on the primary while the stream reads rows on the standby.
            stop = asyncio.Event()
            task = asyncio.create_task(churn(owner, stop))
            for _ in range(5):
                for t in ("a", "b", "pg_class"):
                    await admin.execute(f"VACUUM {t}")
                await asyncio.sleep(3)
            stop.set()
            await task
            await caught_up(standby, admin)
            await connector.expect_clean(
                standby,
                TABLES,
                "streaming from the standby with vacuum on the primary",
                timeout=60,
            )
            jobs = await connector.jobs("streaming")
            check(
                len(jobs) == 1 and jobs[0]["status"] == "in_progress",
                f"one streaming job ran throughout ({[(j['status'], str(j.get('error'))[:200]) for j in jobs]})",
            )
            log(f"slot: {await connector.slot_row(standby)}")

            section("Full sync next to load, reading the snapshot on the standby")
            stop = asyncio.Event()
            task = asyncio.create_task(churn(owner, stop))
            await connector.sync("full")
            stop.set()
            await task
            await caught_up(standby, admin)
            await connector.wait_streaming()
            await connector.expect_clean(
                standby,
                TABLES,
                "full sync under load and the streaming after it",
                timeout=90,
            )

        section(
            "Slot invalidated on the standby: hot_standby_feedback off, catalog rows removed on the primary"
        )
        psql(B, "ALTER SYSTEM SET hot_standby_feedback = off; SELECT pg_reload_conf()")
        if "quick" in sys.argv:
            await connector.start_streaming()
        await connector.stop_streaming()
        await asyncio.sleep(25)
        for i in range(30):
            await admin.execute(f"CREATE TABLE junk_{i} (x int); DROP TABLE junk_{i}")
        for t in ("pg_class", "pg_attribute", "pg_type", "pg_depend"):
            await admin.execute(f"VACUUM {t}")
        await churn_once(owner)
        await caught_up(standby, admin)
        await asyncio.sleep(3)
        row = await standby.fetchrow(
            "SELECT to_jsonb(s) AS j FROM pg_replication_slots s WHERE slot_name = $1",
            connector.slot,
        )
        log(f"slot after catalog vacuum: {row['j'] if row else None}")
        invalidated = bool(row) and (
            '"conflicting": true' in row["j"] or "rows_removed" in row["j"]
        )
        log(f"slot invalidated by recovery conflict: {invalidated}")
        before = await doc_count(connector)
        await connector.set_streaming(True)

        async def _ended():
            jobs = await connector.jobs("streaming")
            return (
                jobs[0]
                if jobs
                and jobs[0]["status"] in ("error", "in_progress")
                and jobs[0]["id"] != (await connector.jobs("streaming"))[-1]["id"]
                else None
            )

        await asyncio.sleep(25)
        jobs = await connector.jobs("streaming")
        log(
            f"streaming jobs: {[(j['status'], str(j.get('error'))[:260]) for j in jobs[:3]]}"
        )
        if invalidated:
            check(
                any(
                    j["status"] == "error" and "Run a full sync" in str(j.get("error"))
                    for j in jobs
                ),
                "an invalidated slot on the standby ends streaming with a resync error",
            )
            check(
                len([j for j in jobs if j["status"] == "error"]) == 1,
                "no restart loop after the resync error",
            )
            check(
                await doc_count(connector) == before, "the resync error deleted nothing"
            )
            psql(
                B, "ALTER SYSTEM SET hot_standby_feedback = on; SELECT pg_reload_conf()"
            )
            await connector.sync("full")
            await connector.wait_streaming()
            await churn_once(owner)
            await caught_up(standby, admin)
            await connector.expect_clean(
                standby,
                TABLES,
                "full sync and streaming after the invalidated slot",
                timeout=60,
            )
        await connector.stop_streaming()
    finally:
        psql(B, "ALTER SYSTEM SET hot_standby_feedback = on; SELECT pg_reload_conf()")
        service.stop()
        for pool in (owner, standby, admin):
            await pool.close()


asyncio.run(run(main))
