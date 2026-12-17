#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scale 8: the WAL the two slots of a connector retain while a full sync runs under write load."""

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

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 1_500_000
# Seconds a writer waits between two updates of 300 rows. Without a wait three writers produce what the server lets them:
# 70 MiB of WAL per second on an idle machine, which passes max_slot_wal_keep_size before the full sync has ended.
PAUSE = float(sys.argv[2]) if len(sys.argv) > 2 else 0.02
MB = 1024 * 1024
samples = []


async def writer(stop, n):
    c = await asyncpg.connect(dsn("x_slots", CONN_USER, CONN_PASSWORD))
    try:
        while not stop.is_set():
            await c.execute(
                "UPDATE big SET v = md5(random()::text) WHERE k IN (SELECT (random() * $1)::bigint FROM generate_series(1, 300))",
                ROWS,
            )
            await asyncio.sleep(PAUSE)
    finally:
        await c.close()


async def sampler(stop, admin, label):
    while not stop.is_set():
        slots = await admin.fetch(
            "SELECT slot_name, active, wal_status, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint AS retained FROM pg_replication_slots WHERE database = current_database() ORDER BY slot_name"
        )
        wal_dir = await admin.fetchval("SELECT sum(size)::bigint FROM pg_ls_waldir()")
        lsn = await admin.fetchval("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn")
        samples.append(
            (time.monotonic(), label[0], [dict(s) for s in slots], wal_dir, int(lsn))
        )
        await asyncio.sleep(1)


def report(label):
    rows = [s for s in samples if s[1] == label]
    if not rows:
        return
    written = rows[-1][4] - rows[0][4]
    names = sorted({slot["slot_name"] for row in rows for slot in row[2]})
    peaks = {
        name: max(
            (slot["retained"] or 0)
            for row in rows
            for slot in row[2]
            if slot["slot_name"] == name
        )
        for name in names
    }
    log(
        f"{label}: {rows[-1][0] - rows[0][0]:.0f} s, {written / MB:.0f} MiB of WAL written, WAL directory {min(r[3] for r in rows) / MB:.0f} to {max(r[3] for r in rows) / MB:.0f} MiB, "
        f"most slots at once {max(len(r[2]) for r in rows)}, peak retained per slot: { {name[-12:]: f'{peak / MB:.0f} MiB' for name, peak in peaks.items()} }"
    )


async def main():
    admin = await fresh_database("x_slots")
    owner = await asyncpg.create_pool(
        dsn("x_slots", CONN_USER, CONN_PASSWORD), min_size=1, max_size=3
    )
    await owner.execute(
        f"CREATE SEQUENCE rid_seq; CREATE TABLE big (k bigint PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), pad text DEFAULT repeat('p', 150)); INSERT INTO big (k) SELECT g FROM generate_series(1, {ROWS}) g"
    )
    connector = Connector("pgh-x-slots", "x_slots", fetch_size=1000)
    await connector.create()
    service = Service("x8", ["pgh-x-slots"]).start()
    table = [Table("big", ["k"])]
    label = ["setup"]
    stop_sampler = asyncio.Event()
    sampling = None
    try:
        await connector.configure()
        await connector.select({"big": "streaming"})
        await connector.sync("full", timeout=3600)
        await connector.start_streaming()
        sampling = asyncio.create_task(sampler(stop_sampler, admin, label))
        stop = asyncio.Event()
        writers = [asyncio.create_task(writer(stop, n)) for n in range(3)]

        section("Streaming alone under the write load")
        label[0] = "streaming only"
        await asyncio.sleep(90)

        section("A full sync under the same load")
        label[0] = "full sync"
        await connector.sync("full", timeout=3600)
        label[0] = "after the full sync"
        await connector.wait_streaming(300)
        started = time.monotonic()
        while (
            len(
                await admin.fetch(
                    "SELECT 1 FROM pg_replication_slots WHERE database = current_database()"
                )
            )
            > 1
        ):
            await asyncio.sleep(0.5)
        log(
            f"the slot of the previous full sync was dropped {time.monotonic() - started:.1f} s after the streaming job was in progress"
        )
        await asyncio.sleep(60)
        stop.set()
        await asyncio.gather(*writers)
        label[0] = "idle"
        await connector.expect_clean(
            admin, table, "exact after the stream caught up", timeout=900
        )
        await asyncio.sleep(40)
        stop_sampler.set()
        await sampling
        for name in ("streaming only", "full sync", "after the full sync", "idle"):
            report(name)
        await connector.stop_streaming()
    finally:
        stop_sampler.set()
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
