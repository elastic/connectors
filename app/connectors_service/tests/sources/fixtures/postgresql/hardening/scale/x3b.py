#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scale 3b: how often the position is saved and confirmed with 600 streamed tables, compared with 3."""

import asyncio
import json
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

NAMES = [f"t{i:03d}" for i in range(600)]


async def measure(connector, admin, owner, label, seconds=90):
    saves, confirms = [], []
    last_saved, last_confirmed = await connector.saved_lsn(), None
    t0 = time.monotonic()
    n = 0
    while time.monotonic() - t0 < seconds:
        await owner.execute(
            f"UPDATE {NAMES[n % 600]} SET v = md5(random()::text) WHERE k = (SELECT min(k) FROM {NAMES[n % 600]})"
        )
        n += 1
        if n % 10 == 0:
            saved = await connector.saved_lsn()
            if saved != last_saved:
                saves.append(time.monotonic() - t0)
                last_saved = saved
            slot = await connector.slot_row(admin)
            if slot and slot["confirmed"] != last_confirmed:
                confirms.append(time.monotonic() - t0)
                last_confirmed = slot["confirmed"]
        await asyncio.sleep(0.03)
    gaps = [b - a for a, b in zip(saves, saves[1:])]
    raw = await connector.raw()
    t1 = time.monotonic()
    await connector.es.update(
        index=".elastic-connectors",
        id=connector.cid,
        doc={"sync_cursor": raw["sync_cursor"]},
    )
    took = time.monotonic() - t1
    log(
        f"{label}: {n} changes in {seconds}s; position saved {len(saves)} times (interval setting 2s), longest gap {max(gaps, default=0):.1f}s; slot confirmed {len(confirms)} times; sync_cursor {len(json.dumps(raw['sync_cursor'])) / 1024:.0f} KiB, one update of it takes {took * 1000:.0f} ms; slot {slot}"
    )
    return len(saves), n


async def main():
    admin = await asyncpg.create_pool(dsn("x_many"), min_size=1, max_size=3)
    owner = await asyncpg.create_pool(
        dsn("x_many", CONN_USER, CONN_PASSWORD), min_size=1, max_size=2
    )
    connector = Connector("pgh-x-many", "x_many", fetch_size=1000)
    service = Service("x3b", ["pgh-x-many"]).start()
    try:
        await connector.set_streaming(False)
        for label, streamed in (
            ("3 of 600 tables streamed", 3),
            ("600 tables streamed", 600),
        ):
            section(label)
            await connector.stop_streaming()
            await connector.select(
                {
                    name: ("streaming" if i < streamed else "full")
                    for i, name in enumerate(NAMES)
                }
            )
            time.monotonic()
            await connector.sync("full", timeout=3600)
            await connector.start_streaming(timeout=300)
            await asyncio.sleep(15)
            saves, changes = await measure(connector, admin, owner, label)
            if streamed == 600:
                check(
                    saves >= 15,
                    f"{label}: the position is saved about every 2 to 5 seconds ({saves} saves in 90s)",
                )
            else:
                # The writer goes through all tables in turn, and the position moves with a change of a streamed one.
                rounds = changes // 600
                check(
                    saves >= rounds,
                    f"{label}: the position is saved whenever a streamed table changed ({saves} saves for {rounds} rounds through the tables)",
                )
            log(
                f"service rss {service.rss_mb():.0f} MB, cpu {__import__('subprocess').run(['ps', '-o', '%cpu=', '-p', str(service.process.pid)], capture_output=True, text=True).stdout.strip()}%"
            )
        await connector.stop_streaming()
    finally:
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
