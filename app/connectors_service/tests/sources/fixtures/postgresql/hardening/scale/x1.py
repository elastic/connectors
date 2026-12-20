#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scale 1: full sync of 10M + 2M rows selected for streaming under a moderate write load, then streaming catch-up."""

import asyncio
import time

import asyncpg
from h import (
    CONN_PASSWORD,
    CONN_USER,
    Connector,
    Service,
    dsn,
    log,
    run,
    section,
)
from xs import Sampler, expect_agg, rnd, statements

TABLES = [("big", ["id"]), ("ckey", ["tenant", "code"])]
counts = {"upd": 0, "ins": 0, "del": 0}


async def writer(stop, n):
    c = await asyncpg.connect(
        dsn("x_big", CONN_USER, CONN_PASSWORD),
        server_settings={"application_name": f"writer{n}"},
    )
    next_id = 20_000_000 + n * 10_000_000
    try:
        while not stop.is_set():
            ids = [rnd.randint(1, 10_000_000) for _ in range(5)]
            await c.execute(
                "UPDATE big SET ver = ver + 1, u = now() WHERE id = ANY($1)", ids
            )
            counts["upd"] += 5
            await c.execute(
                "INSERT INTO big (id, ver, body) VALUES ($1, 1, 'new')", next_id
            )
            next_id += 1
            counts["ins"] += 1
            if rnd.random() < 0.5:
                await c.execute(
                    "DELETE FROM big WHERE id = $1", rnd.randint(1, 10_000_000)
                )
                counts["del"] += 1
            t = rnd.randint(0, 996)
            f"Tenant_{t}" + (" é" if t % 3 == 0 and False else "")
            await c.execute(
                "UPDATE ckey SET ver = ver + 1 WHERE (tenant, code) IN (SELECT tenant, code FROM ckey WHERE tenant LIKE $1 AND code > $2 ORDER BY tenant, code LIMIT 3)",
                f"Tenant_{t}%",
                "c%" + "%x" % rnd.randint(0, 15),
            )
            if rnd.random() < 0.2:
                await c.execute(
                    "DELETE FROM ckey WHERE (tenant, code) IN (SELECT tenant, code FROM ckey WHERE tenant = $1 ORDER BY code DESC LIMIT 1)",
                    f"Tenant_{t}",
                )
            await c.execute(
                "INSERT INTO ckey (tenant, code, body) VALUES ($1, $2, 'new') ON CONFLICT DO NOTHING",
                f"Tenant_{t}",
                "n_%" + str(next_id),
            )
            await asyncio.sleep(0.02)
    finally:
        await c.close()


async def main():
    admin = await asyncpg.create_pool(dsn("x_big"), min_size=1, max_size=4)
    await admin.execute("SELECT pg_stat_statements_reset()")
    connector = Connector("pgh-x-big", "x_big", fetch_size=1000)
    await connector.create()
    service = Service("x1", ["pgh-x-big"]).start()
    sampler = Sampler("x1", service, connector, admin, ["big", "ckey"])
    stop = asyncio.Event()
    try:
        await connector.configure()
        await connector.select({"big": "streaming", "ckey": "streaming"})
        sampler.start()
        writers = [asyncio.create_task(writer(stop, n)) for n in range(2)]
        section("Full sync of big (10M) and ckey (2M) with writers running")
        sampler.mark("full sync start")
        t0 = time.monotonic()
        doc = await connector.sync("full", timeout=4 * 3600)
        took = time.monotonic() - t0
        sampler.mark("full sync end")
        log(
            f"full sync: {took:.0f}s, {doc['indexed_document_count']} docs, {doc['indexed_document_count'] / took:.0f} docs/s; changes meanwhile {counts}"
        )
        log(
            f"peaks during full sync: rss {sampler.peak('rss_mb')} MB, retained WAL {sampler.peak('retained_mb')} MB, backend_xmin age {sampler.peak('backend_xmin_age')} xids, slot catalog_xmin age {sampler.peak('catalog_xmin_age')}, dead tuples {sampler.peak('dead')}"
        )
        slot = await connector.slot_row(admin)
        log(f"slot after full sync: {slot}")
        await asyncio.sleep(20)
        stop.set()
        await asyncio.gather(*writers)
        log(f"writers stopped, total changes {counts}")
        section("Streaming catch-up")
        sampler.mark("streaming start")
        t0 = time.monotonic()
        await connector.start_streaming(timeout=300)
        await expect_agg(
            connector, admin, TABLES, "after streaming caught up", timeout=1800
        )
        log(f"streaming caught up {time.monotonic() - t0:.0f}s after it was enabled")
        sampler.mark("caught up")
        log(f"slot: {await connector.slot_row(admin)}")
        log(
            f"peaks overall: rss {sampler.peak('rss_mb')} MB, retained WAL {sampler.peak('retained_mb')} MB, dead {sampler.peak('dead')}, connector connections {sampler.peak('conns')}"
        )
        section("Statements of the connector role")
        await statements(admin)
        await connector.stop_streaming()
    finally:
        stop.set()
        await sampler.stop()
        service.stop()
        await admin.close()


asyncio.run(run(main))
