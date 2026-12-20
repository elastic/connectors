#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Stock Elasticsearch without the prototype endpoints: full, resumed full, incremental and streaming.

PGH_ES=http://localhost:<port> PGH_PG_PORT=19529 python t4_stock.py <label>
"""

import asyncio
import os
import sys
import time

from h import (
    ES_URL,
    PG_PORT,
    Connector,
    Service,
    check,
    es,
    fresh_database,
    log,
    run,
    section,
    wait_for,
)
from tcommon import TABLES, churn, churn_once, doc_count, owner_pool, setup_tables

LABEL = sys.argv[1]
DB = f"t_stock_{LABEL}"


async def main():
    log(f"Elasticsearch {(await es.info())['version']['number']} at {ES_URL}")
    admin = await fresh_database(DB)
    owner = await owner_pool(DB, PG_PORT)
    await setup_tables(owner, rows=60000)
    cid = f"pgh-t-stock-{LABEL}"
    connector = Connector(cid, DB, fetch_size=500)
    await connector.create()
    service = Service(f"stock-{LABEL}", [cid]).start()
    try:
        await connector.configure()
        section("Full sync")
        await connector.sync("full")
        await connector.expect_clean(admin, TABLES, "full sync")
        for _ in range(5):
            await churn_once(owner)
        await connector.sync("full")
        await connector.expect_clean(admin, TABLES, "full sync after changes")

        section("Full sync killed and resumed")
        for iteration in range(1, 1 if os.environ.get("T4_SKIP_RESUME") else 4):
            for _ in range(3):
                await churn_once(owner)
            job_id = await connector.create_job("full")

            async def _checkpointed():
                cursor = (await connector.doc()).get("sync_cursor") or {}
                return ((cursor.get("checkpoint") or {}).get("snapshot") or {}).get(
                    "streams"
                )

            await wait_for(
                "a saved checkpoint of the running full sync", _checkpointed, 120, 0.2
            )
            before = await doc_count(connector)
            service.kill()
            for _ in range(3):
                await churn_once(owner)
            mark = service.log_size()
            service.start()
            start = time.monotonic()
            await connector.sync("full", timeout=600)
            resumed = service.grep("Resuming the unfinished full sync", mark)
            check(
                bool(resumed),
                f"iteration {iteration}: the next full sync resumed the killed one (took {time.monotonic() - start:.0f}s)",
            )
            skipped = service.grep("Skipping table", mark)
            log(
                f"docs before kill {before}, old job: {(await connector.job(job_id))['status']}, {len(skipped)} tables skipped as complete"
            )
            await connector.expect_clean(
                admin,
                TABLES,
                f"iteration {iteration}: resumed full sync (rows read before the kill and changed or deleted since stay as they were until the next sync)",
                allow=("resurrected", "duplicate", "stale"),
            )
            await connector.sync("full")
            await connector.expect_clean(
                admin, TABLES, f"iteration {iteration}: full sync after the resumed one"
            )

        section("Incremental sync")

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        await wait_for("catalog", _catalog, 400)
        await connector.select({"a": ("incremental", "u"), "b": ("incremental", "u")})
        await connector.sync("full")
        for round_ in range(1, 4):
            for _ in range(3):
                await churn_once(owner)
            await connector.sync("incremental")
            await connector.expect_clean(
                admin,
                TABLES,
                f"incremental sync {round_} (deletes and key moves are left to the full sync)",
                allow=("resurrected", "duplicate"),
            )
        await connector.sync("full")
        await connector.expect_clean(
            admin, TABLES, "full sync after the incremental syncs"
        )

        section("Streaming")
        await connector.select({"a": "streaming", "b": "streaming"})
        await connector.sync("full")
        try:
            created = await connector.api(
                "POST",
                "/_connector/_sync_job",
                {"id": cid, "job_type": "streaming", "trigger_method": "on_demand"},
            )
            log(f"POST _sync_job streaming accepted: {created}")
        except Exception as e:
            log(
                f"POST _sync_job with job_type streaming: {type(e).__name__}: {str(e)[:200]}"
            )
        job = await connector.start_streaming(timeout=180)
        log(
            f"streaming job {job['id']} in progress, trigger {job.get('trigger_method')}"
        )
        stop = asyncio.Event()
        task = asyncio.create_task(churn(owner, stop))
        await asyncio.sleep(30)
        stop.set()
        log(f"{await task} load transactions")
        await connector.expect_clean(admin, TABLES, "streaming after load", timeout=90)
        service.kill()
        for _ in range(5):
            await churn_once(owner)
        service.start()
        await connector.expect_clean(
            admin,
            TABLES,
            "streaming after the service was killed and started again",
            timeout=180,
        )
        stop = asyncio.Event()
        task = asyncio.create_task(churn(owner, stop))
        await connector.sync("full")
        stop.set()
        await task
        await connector.wait_streaming(180)
        await connector.expect_clean(
            admin, TABLES, "full sync next to streaming under load", timeout=120
        )
        jobs = await connector.jobs("streaming")
        log(
            f"streaming jobs: {[(j['status'], str(j.get('error'))[:160]) for j in jobs]}"
        )
        check(
            not [j for j in jobs if j["status"] == "error"], "no streaming job failed"
        )
        await connector.stop_streaming()
        errors = [
            line
            for line in service.grep("[ERROR]")
            if "operation index failed" not in line
        ]
        log(f"{len(errors)} error lines in the service log")
        for line in errors[:8]:
            print("      ", line[:300])
    finally:
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
