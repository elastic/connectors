#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""pgbouncer in transaction mode between the connector and PostgreSQL 17 (pgh-t-pg17s on 19529, pgbouncer on 19526).

PGH_PG_PORT=19529 python t3_pgbouncer.py
"""

import asyncio
import os

from h import (
    PG_PORT,
    Connector,
    Service,
    check,
    fresh_database,
    log,
    run,
    section,
    wait_for,
)
from tcommon import TABLES, churn, churn_once, doc_count, owner_pool, setup_tables

BOUNCER = int(os.environ.get("T3_BOUNCER", "19526"))
SUFFIX = os.environ.get("T3_ID", "")
DB = "t_pb" + SUFFIX


async def main():
    admin = await fresh_database(DB)
    owner = await owner_pool(DB, PG_PORT)
    await setup_tables(owner, rows=6000)
    cid = "pgh-t-pb" + SUFFIX
    connector = Connector(cid, DB, port=PG_PORT, fetch_size=200)
    await connector.create()
    service = Service("pb" + SUFFIX, [cid]).start()
    try:
        await connector.configure()
        section("Directly, to fill the index")
        await connector.sync("full")
        await connector.expect_clean(admin, TABLES, "full sync without pgbouncer")
        docs = await doc_count(connector)

        section("Through pgbouncer in transaction mode")
        await connector.reconfigure(port=BOUNCER)
        await asyncio.sleep(6)
        log(
            f"connector status through pgbouncer: {(await connector.doc())['status']}, error: {str((await connector.doc()).get('error'))[:300]}"
        )
        results = {}
        failed = False
        for round_ in range(1, 4):
            for _ in range(3):
                await churn_once(owner)
            doc = await connector.sync("full", expect=None)
            results[f"full {round_}"] = doc["status"]
            if doc["status"] == "completed":
                # A full sync that continues a failed one does not read again what that one read.
                await connector.expect_clean(
                    admin,
                    TABLES,
                    f"full sync {round_} through pgbouncer",
                    allow=("missing", "stale", "resurrected", "duplicate", "wrong_id")
                    if failed
                    else (),
                )
                failed = False
            else:
                check(
                    await doc_count(connector) >= docs,
                    f"the failed full sync {round_} deleted nothing",
                )
                failed = True
                clean, _ = await connector.oracle(
                    admin,
                    TABLES,
                    allow=("missing", "stale", "resurrected", "duplicate"),
                    label="after the failed sync",
                    quiet=True,
                )

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        await wait_for("catalog", _catalog, 400)
        await connector.select({"a": ("incremental", "u"), "b": ("incremental", "u")})
        doc = await connector.sync("full", expect=None)
        results["full with incremental selection"] = doc["status"]
        for round_ in range(1, 4):
            for _ in range(3):
                await churn_once(owner)
            doc = await connector.sync("incremental", expect=None)
            results[f"incremental {round_}"] = doc["status"]
            if doc["status"] == "completed":
                await connector.expect_clean(
                    admin,
                    TABLES,
                    f"incremental sync {round_} through pgbouncer",
                    allow=("resurrected", "duplicate"),
                )

        section("Streaming through pgbouncer")
        await connector.select({"a": "streaming", "b": "streaming"})
        doc = await connector.sync("full", expect=None)
        results["full with streaming selection"] = (
            f"{doc['status']}: {str(doc.get('error'))[:400]}"
        )
        log(
            f"full sync that creates the slot through pgbouncer: {results['full with streaming selection']}"
        )
        if doc["status"] == "completed":
            await connector.start_streaming()
            stop = asyncio.Event()
            task = asyncio.create_task(churn(owner, stop))
            await asyncio.sleep(20)
            stop.set()
            await task
            clean, _ = await connector.expect_clean(
                admin, TABLES, "streaming through pgbouncer", timeout=60
            )
            jobs = await connector.jobs("streaming")
            log(
                f"streaming jobs: {[(j['status'], str(j.get('error'))[:300]) for j in jobs[:3]]}"
            )
            await connector.stop_streaming()
        else:
            check(
                "pgbouncer" in str(doc.get("error")).lower()
                or "replication" in str(doc.get("error")).lower(),
                "the error of the full sync names the cause",
            )
            check(
                await admin.fetchval(
                    "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1",
                    connector.slot,
                )
                == 0,
                "no slot was left behind",
            )
        log(f"results through pgbouncer: {results}")
        section("Back to a direct connection")
        await connector.reconfigure(port=PG_PORT)
        await asyncio.sleep(4)
        await connector.select({"a": "full", "b": "full"})
        await connector.sync("full")
        await connector.expect_clean(admin, TABLES, "full sync without pgbouncer again")
    finally:
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
