#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A slot on a standby is invalidated by a recovery conflict: the primary removes catalog rows the slot still needs.

    python t7_conflict.py <major> <primary port> <standby port>

The standby has to run with hot_standby_feedback = off, set where ALTER SYSTEM can change it
(PGH_T_FEEDBACK= mkpair.sh <major> <ports>), otherwise the primary keeps what the slot needs.
"""

import asyncio
import sys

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
from tcommon import TABLES, churn, doc_count, owner_pool, setup_tables

VER, PPORT, SPORT = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
DB = "t_conflict"


async def full_sync_on_standby(connector, admin):
    """An idle primary logs its running transactions rarely, and the standby needs that record to build the slot."""
    job_id = await connector.create_job("full")
    while True:
        doc = await connector.job(job_id)
        if doc["status"] in ("completed", "error", "canceled"):
            return doc
        await admin.execute("SELECT pg_log_standby_snapshot()")
        await asyncio.sleep(2)


async def slot_state(standby, connector):
    row = await standby.fetchrow(
        "SELECT CAST(to_jsonb(s) AS text) AS slot FROM pg_replication_slots s WHERE slot_name = $1",
        await connector.slot_name(),
    )
    return row["slot"] if row else None


async def main():
    admin = await fresh_database(DB, port=PPORT)
    owner = await owner_pool(DB, PPORT)
    await setup_tables(owner)
    # The standby has the database once it replayed its creation.
    await asyncio.sleep(5)
    standby = await asyncpg.create_pool(dsn(DB, port=SPORT), min_size=1, max_size=4)
    feedback = await standby.fetchval("SHOW hot_standby_feedback")
    check(feedback == "off", f"the standby runs with hot_standby_feedback = {feedback}")
    cid = f"pgh-t-conflict{VER}"
    connector = Connector(cid, DB, port=SPORT)
    await connector.create()
    service = Service(f"conflict{VER}", [cid]).start()
    try:
        await connector.configure()

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        await wait_for("catalog", _catalog, 400)
        await connector.select({"a": "streaming", "b": "streaming"})
        await admin.execute(f"CREATE PUBLICATION {q(connector.slot)} FOR TABLE a, b")
        doc = await full_sync_on_standby(connector, admin)
        check(
            doc["status"] == "completed",
            f"full sync on the standby ({doc.get('error')})",
        )
        await connector.start_streaming()
        stop = asyncio.Event()
        load = asyncio.create_task(churn(owner, stop))
        await asyncio.sleep(15)
        await connector.expect_clean(
            standby,
            TABLES,
            "streaming from the standby",
            allow=("missing", "stale", "resurrected", "duplicate", "wrong_id"),
        )
        docs_before = None

        section("The primary removes catalog rows the slot on the standby still needs")
        invalidated = None
        for attempt in range(1, 31):
            for n in range(150):
                await admin.execute(
                    f"CREATE TABLE junk_{n} (x integer); DROP TABLE junk_{n}"
                )
            for table in ("pg_class", "pg_attribute", "pg_type", "pg_depend"):
                await admin.execute(f"VACUUM {table}")
            await admin.execute("CHECKPOINT")
            await asyncio.sleep(8)
            state = await slot_state(standby, connector)
            log(f"attempt {attempt}: slot on the standby: {state}")
            if state and (
                '"conflicting": true' in state
                or "rows_removed" in state
                or '"wal_status": "lost"' in state
            ):
                invalidated = state
                break
        stop.set()
        await load
        check(
            invalidated is not None,
            "the slot on the standby was invalidated by a recovery conflict",
        )
        if invalidated is None:
            return

        async def _resync():
            return [
                j
                for j in await connector.jobs("streaming")
                if j["status"] == "error" and "Run a full sync" in str(j.get("error"))
            ]

        resync = await wait_for("a resync error", _resync, 240, 2)
        log(f"streaming job: {resync[0]['error'][:400]}")
        check(
            "invalidated" in resync[0]["error"],
            "the error says the slot was invalidated",
        )
        docs_before = await doc_count(connector)
        await asyncio.sleep(20)
        check(len(await _resync()) == 1, "one resync error, no restart loop")
        check(await doc_count(connector) == docs_before, "nothing was deleted")
        # Without feedback the next slot is invalidated the same way.
        await standby.execute("ALTER SYSTEM SET hot_standby_feedback = on")
        await standby.execute("SELECT pg_reload_conf()")
        await asyncio.sleep(15)
        check(
            await standby.fetchval("SHOW hot_standby_feedback") == "on",
            "hot_standby_feedback is on for the repair",
        )
        doc = await full_sync_on_standby(connector, admin)
        check(
            doc["status"] == "completed",
            f"the next full sync replaces the slot ({doc.get('error')})",
        )
        await connector.wait_streaming(180)
        stop = asyncio.Event()
        load = asyncio.create_task(churn(owner, stop))
        await asyncio.sleep(10)
        stop.set()
        await load
        await asyncio.sleep(3)
        await connector.expect_clean(
            standby,
            TABLES,
            "streaming from the standby after the full sync",
            timeout=120,
        )
        await connector.stop_streaming()
    finally:
        service.stop()
        for pool in (owner, admin, standby):
            try:
                await asyncio.wait_for(pool.close(), 5)
            except Exception:
                pool.terminate()


asyncio.run(run(main))
