#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scale 2: SIGKILL the service three times during the full sync of 10M + 2M rows, resume each time."""

import asyncio
import re
import sys
import time

import asyncpg
from h import (
    CONN_PASSWORD,
    CONN_USER,
    Connector,
    Service,
    check,
    dsn,
    log,
    run,
    section,
)
from xs import expect_agg, rnd

TABLES = [("big", ["id"]), ("ckey", ["tenant", "code"])]
KILLS = [float(x) for x in sys.argv[1:]] or [
    rnd.uniform(120, 420),
    rnd.uniform(120, 420),
    rnd.uniform(120, 420),
]


async def writer(stop):
    c = await asyncpg.connect(
        dsn("x_big", CONN_USER, CONN_PASSWORD),
        server_settings={"application_name": "writer"},
    )
    next_id = 90_000_000 + int(time.time()) % 1_000_000 * 10
    try:
        while not stop.is_set():
            await c.execute(
                "UPDATE big SET ver = ver + 1, u = now() WHERE id = ANY($1)",
                [rnd.randint(1, 10_000_000) for _ in range(5)],
            )
            await c.execute(
                "INSERT INTO big (id, ver, body) VALUES ($1, 1, 'new')", next_id
            )
            next_id += 1
            await c.execute("DELETE FROM big WHERE id = $1", rnd.randint(1, 10_000_000))
            await asyncio.sleep(0.05)
    finally:
        await c.close()


def extracted(service, since):
    lines = service.grep("Sync progress -- extracted:", since)
    return int(re.search(r"extracted: (\d+)", lines[-1]).group(1)) if lines else 0


async def main():
    admin = await asyncpg.create_pool(dsn("x_big"), min_size=1, max_size=4)
    connector = Connector("pgh-x-big", "x_big", fetch_size=1000)
    await connector.stop_streaming() if await connector.jobs(
        "streaming", ("pending", "in_progress", "suspended")
    ) else None
    await connector.set_streaming(False)
    docs_before = (await connector.es.count(index=connector.index))["count"]
    rows = await admin.fetchval(
        "SELECT (SELECT count(*) FROM big) + (SELECT count(*) FROM ckey)"
    )
    log(f"index has {docs_before} documents, tables have {rows} rows")
    stop = asyncio.Event()
    w = asyncio.create_task(writer(stop))
    total_extracted = 0
    service = None
    try:
        for attempt, after in enumerate(KILLS, 1):
            section(
                f"Attempt {attempt}: SIGKILL {after:.0f}s after the job was created"
            )
            service = Service(f"x2-{attempt}", ["pgh-x-big"]).start()
            job_id = await connector.create_job("full")
            t0 = time.monotonic()
            await connector.wait_job(job_id, ("in_progress",), timeout=900)
            log(
                f"job {job_id} in progress {time.monotonic() - t0:.0f}s after it was created"
            )
            await asyncio.sleep(after)
            resumed = service.grep("Resuming the unfinished full sync")
            n = extracted(service, 0)
            service.kill()
            total_extracted += n
            cursor = ((await connector.doc()).get("sync_cursor") or {}).get(
                "checkpoint"
            ) or {}
            snapshot = cursor.get("snapshot") or {}
            saved = {
                s["stream"]: (s["state"] or {}).get("pk")
                for s in snapshot.get("streams") or []
            }
            docs = (await connector.es.count(index=connector.index))["count"]
            log(
                f"killed: this run extracted {n}, resumed an earlier snapshot: {bool(resumed)}, saved positions {saved}, index has {docs} documents"
            )
            if attempt > 1:
                check(
                    bool(resumed), f"attempt {attempt} resumed the unfinished full sync"
                )
            check(
                docs >= docs_before,
                f"no document was deleted by the interrupted sync ({docs} >= {docs_before})",
            )
            slot = await connector.slot_row(admin)
            log(f"slot: {slot}")
        section("Final attempt: runs to the end")
        service = Service("x2-final", ["pgh-x-big"]).start()
        t0 = time.monotonic()
        doc = await connector.sync("full", timeout=4 * 3600)
        final = extracted(service, 0)
        check(
            bool(service.grep("Resuming the unfinished full sync")),
            "the final attempt resumed the unfinished full sync",
        )
        total_extracted += final
        rows_now = await admin.fetchval(
            "SELECT (SELECT count(*) FROM big) + (SELECT count(*) FROM ckey)"
        )
        log(
            f"final run: {time.monotonic() - t0:.0f}s, extracted {final}; all runs extracted {total_extracted} for {rows_now} rows: {total_extracted - rows_now} rows read twice ({(total_extracted - rows_now) / rows_now:.2%})"
        )
        log(
            f"job: indexed {doc['indexed_document_count']}, deleted {doc['deleted_document_count']}"
        )
        stop.set()
        await w
        await connector.start_streaming(timeout=300)
        await expect_agg(
            connector,
            admin,
            TABLES,
            "after the resumed full sync and streaming caught up",
            timeout=1800,
        )
        await connector.stop_streaming()
    finally:
        stop.set()
        if service:
            service.stop()
        await admin.close()


asyncio.run(run(main))
