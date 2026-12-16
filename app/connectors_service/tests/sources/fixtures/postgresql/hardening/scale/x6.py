#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scale 6: a full sync that overlaps key updates and deletes, without a snapshot (mode full) and with one (mode streaming)."""

import asyncio
import sys
import time

import asyncpg
from h import (
    CONN_PASSWORD,
    CONN_USER,
    Connector,
    Service,
    Table,
    dsn,
    fresh_database,
    log,
    run,
    section,
)
from xs import Sampler, rnd

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 300_000
bounds = {0: (-1, 10_000_000), 1: (-2, 10_000_001)}
counts = {"back": 0, "forward": 0, "delete": 0, "insert": 0, "update": 0}


async def writer(stop, n):
    c = await asyncpg.connect(
        dsn("x_race", CONN_USER, CONN_PASSWORD),
        server_settings={"application_name": f"writer{n}"},
    )
    low, high = bounds[n]
    try:
        while not stop.is_set():
            # A row from the upper half moves in front of every other row, one from the lower half moves to the end.
            if await c.fetchval(
                "WITH m AS (UPDATE r SET k = $1, v = 'moved back' WHERE k = (SELECT k FROM r WHERE k > $2 ORDER BY k LIMIT 1) RETURNING 1) SELECT count(*) FROM m",
                low,
                rnd.randint(ROWS // 2, ROWS),
            ):
                counts["back"] += 1
            low -= 2
            if await c.fetchval(
                "WITH m AS (UPDATE r SET k = $1, v = 'moved forward' WHERE k = (SELECT k FROM r WHERE k > $2 AND k < $3 ORDER BY k LIMIT 1) RETURNING 1) SELECT count(*) FROM m",
                high,
                rnd.randint(1, ROWS // 2),
                ROWS,
            ):
                counts["forward"] += 1
            high += 2
            counts["delete"] += int(
                (
                    await c.execute(
                        "DELETE FROM r WHERE k = (SELECT k FROM r WHERE k > $1 AND k < $2 ORDER BY k LIMIT 1)",
                        rnd.randint(1, ROWS),
                        ROWS,
                    )
                ).split()[-1]
            )
            await c.execute(
                "UPDATE r SET v = md5(random()::text) WHERE k = ANY($1)",
                [rnd.randint(1, ROWS) for _ in range(10)],
            )
            counts["update"] += 10
            await asyncio.sleep(0.01)
    finally:
        bounds[n] = (low, high)
        await c.close()


async def overlapped(connector, admin, service, mode, label):
    for key in counts:
        counts[key] = 0
    sampler = Sampler(
        f"x6-{mode}", service, connector, admin, ["r"], interval=2
    ).start()
    stop = asyncio.Event()
    writers = [asyncio.create_task(writer(stop, n)) for n in range(2)]
    await asyncio.sleep(1)
    t0 = time.monotonic()
    await connector.sync("full", timeout=3600)
    took = time.monotonic() - t0
    stop.set()
    await asyncio.gather(*writers)
    await sampler.stop()
    log(
        f"{label}: full sync {took:.0f}s under writes {counts}; peak dead tuples {sampler.peak('dead')}, peak backend_xmin age {sampler.peak('backend_xmin_age')} xids, autovacuum runs {sampler.peak('autovac')}"
    )
    return took


async def main():
    admin = await fresh_database("x_race")
    owner = await asyncpg.create_pool(
        dsn("x_race", CONN_USER, CONN_PASSWORD), min_size=1, max_size=3
    )
    await owner.execute(
        f"CREATE SEQUENCE rid_seq; CREATE TABLE r (k bigint PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text)); INSERT INTO r (k) SELECT g FROM generate_series(1, {ROWS}) g"
    )
    connector = Connector("pgh-x-race", "x_race", fetch_size=1000)
    await connector.create()
    service = Service("x6", ["pgh-x-race"]).start()
    table = [Table("r", ["k"])]
    try:
        await connector.configure()
        section("Mode full: pages read without a snapshot")
        await connector.select({"r": "full"})
        await connector.sync("full", timeout=3600)
        await connector.expect_clean(admin, table, "first full sync without writes")
        for iteration in range(1, 4):
            await overlapped(
                connector, admin, service, "full", f"iteration {iteration}"
            )
            clean, diffs = await connector.oracle(
                admin,
                table,
                label=f"mode full, iteration {iteration}, right after the sync that overlapped the writes",
            )
            d = diffs[0]
            log(
                f"mode full, iteration {iteration}: rows {d.rows} docs {d.docs}: missing {len(d.missing)}, resurrected {len(d.resurrected)}, duplicate {len(d.duplicate)}, stale {len(d.stale)}, wrong id {len(d.wrong_id)}"
            )
        await connector.sync("full", timeout=3600)
        await connector.expect_clean(
            admin,
            table,
            "mode full: the next full sync without writes repairs the index",
        )

        section(
            "Mode streaming: pages read in the snapshot of the slot, the slot replays the writes"
        )
        await connector.select({"r": "streaming"})
        for iteration in range(1, 4):
            await connector.stop_streaming()
            await overlapped(
                connector, admin, service, "streaming", f"iteration {iteration}"
            )
            clean, diffs = await connector.oracle(admin, table, quiet=True)
            d = diffs[0]
            log(
                f"mode streaming, iteration {iteration}, before the stream caught up: missing {len(d.missing)}, resurrected {len(d.resurrected)}, duplicate {len(d.duplicate)}, stale {len(d.stale)}"
            )
            await connector.start_streaming()
            await connector.expect_clean(
                admin,
                table,
                f"mode streaming, iteration {iteration}: exact after the stream caught up",
                timeout=600,
            )
        await connector.stop_streaming()
    finally:
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
