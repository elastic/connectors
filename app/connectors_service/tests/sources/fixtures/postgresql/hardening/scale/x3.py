#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scale 3: 600 tables in one connector, all streamed, then 3 of 600 streamed."""

import asyncio
import json
import sys
import time

import asyncpg
from h import (
    CONN_PASSWORD,
    CONN_USER,
    Connector,
    Service,
    Table,
    check,
    dsn,
    fresh_database,
    log,
    run,
    section,
    wait_for,
)
from xs import Sampler, rnd, statements

N = int(sys.argv[1]) if len(sys.argv) > 1 else 600
ROWS = 200
NAMES = [f"t{i:03d}" for i in range(N)]


async def touch_all(owner, label, connector, admin, tables, per_table=1):
    t0 = time.monotonic()
    for name in NAMES:
        await owner.execute(
            f"UPDATE {name} SET v = md5(random()::text) WHERE k = ANY($1)",
            [rnd.randint(1, ROWS) for _ in range(per_table)],
        )
    wrote = time.monotonic() - t0
    await connector.expect_clean(admin, tables, label, allow=("orphans",), timeout=300)
    log(
        f"{label}: {N} single-row transactions written in {wrote:.1f}s, index equal {time.monotonic() - t0:.1f}s after the first write"
    )


async def main():
    admin = await fresh_database("x_many")
    await admin.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    owner = await asyncpg.create_pool(
        dsn("x_many", CONN_USER, CONN_PASSWORD), min_size=1, max_size=4
    )
    await owner.execute("CREATE SEQUENCE rid_seq")
    for name in NAMES:
        await owner.execute(
            f"CREATE TABLE {name} (k integer PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), u timestamptz NOT NULL DEFAULT clock_timestamp()); INSERT INTO {name} (k) SELECT g FROM generate_series(1, {ROWS}) g"
        )
    tables = [Table(name, ["k"]) for name in NAMES]
    await admin.execute("SELECT pg_stat_statements_reset()")
    connector = Connector("pgh-x-many", "x_many", fetch_size=1000)
    await connector.create()
    # One field per table column: 600 tables x 4 columns is above the default limit of 1000 fields.
    await connector.es.indices.create(
        index=connector.index, settings={"index.mapping.total_fields.limit": 20000}
    )
    service = Service("x3", ["pgh-x-many"]).start()
    sampler = Sampler("x3", service, connector, admin, NAMES[:3], interval=10)
    try:
        t0 = time.monotonic()
        await connector.configure()

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        catalog = await wait_for("catalog", _catalog, 900)
        log(
            f"catalog with {len(catalog)} streams {time.monotonic() - t0:.1f}s after the service started, {len(json.dumps(catalog)) / 1024:.0f} KiB; streaming offered for {sum('streaming' in s['supported_sync_modes'] for s in catalog)}"
        )
        section("Discovery statements")
        await statements(admin, limit=6)
        await admin.execute("SELECT pg_stat_statements_reset()")
        sampler.start()

        section(f"All {N} tables selected for streaming")
        await connector.select(dict.fromkeys(NAMES, "streaming"))
        t0 = time.monotonic()
        await connector.sync("full", timeout=3600)
        log(f"full sync of {N} tables x {ROWS} rows: {time.monotonic() - t0:.1f}s")
        pub = await admin.fetchval(
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = $1",
            connector.slot,
        )
        check(pub == N, f"publication holds {pub} tables")
        await connector.expect_clean(admin, tables, "after the full sync")
        raw = await connector.raw()
        log(
            f"connector document: {len(json.dumps(raw)) / 1024:.0f} KiB, sync_cursor {len(json.dumps(raw.get('sync_cursor'))) / 1024:.0f} KiB, catalog {len(json.dumps(raw.get('catalog'))) / 1024:.0f} KiB"
        )
        section("Full sync statements (calls per table)")
        await statements(admin, limit=10)
        await admin.execute("SELECT pg_stat_statements_reset()")

        await connector.start_streaming(timeout=300)
        await touch_all(
            owner,
            "first change of every table (PostgreSQL describes each table once)",
            connector,
            admin,
            tables,
        )
        await touch_all(owner, "second change of every table", connector, admin, tables)
        section("Streaming statements after two rounds")
        await statements(admin, limit=8)
        # how long one save of the positions takes
        t0 = time.monotonic()
        await connector.update(
            {"sync_cursor": raw.get("sync_cursor")}
        ) if False else None
        lsn0 = await connector.saved_lsn()
        t0 = time.monotonic()
        moves = 0
        while time.monotonic() - t0 < 30:
            await asyncio.sleep(0.5)
            lsn = await connector.saved_lsn()
            if lsn != lsn0:
                moves += 1
                lsn0 = lsn
        log(f"idle: saved position moved {moves} times in 30s (checkpoint interval 2s)")

        section("Round-robin writes over all tables for 120s")
        t0 = time.monotonic()
        n = 0
        while time.monotonic() - t0 < 120:
            name = NAMES[n % N]
            await owner.execute(
                f"UPDATE {name} SET v = md5(random()::text) WHERE k = (SELECT max(k) FROM {name})"
            )
            if n % 50 == 0:
                await owner.execute(
                    f"INSERT INTO {name} (k) SELECT max(k) + 1 FROM {name}; DELETE FROM {name} WHERE k = (SELECT min(k) FROM {name})"
                )
            n += 1
        log(f"{n} transactions in 120s ({n / 120:.0f}/s)")
        await connector.expect_clean(
            admin, tables, "after round-robin writes", allow=("orphans",), timeout=300
        )
        jobs = await connector.jobs("streaming")
        check(
            len(jobs) == 1 and jobs[0]["status"] == "in_progress",
            f"one streaming job ran throughout ({[(j['status'], str(j.get('error'))[:200]) for j in jobs]})",
        )
        log(
            f"service rss {service.rss_mb():.0f} MB; slot {await connector.slot_row(admin)}"
        )

        section(f"3 of {N} tables selected for streaming, the others as full")
        await connector.stop_streaming()
        await connector.select(
            {name: ("streaming" if i < 3 else "full") for i, name in enumerate(NAMES)}
        )
        t0 = time.monotonic()
        await connector.sync("full", timeout=3600)
        log(f"full sync: {time.monotonic() - t0:.1f}s")
        pub = await admin.fetchval(
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = $1",
            connector.slot,
        )
        check(pub == 3, f"publication holds {pub} tables")
        await connector.start_streaming(timeout=300)
        for name in NAMES:
            await owner.execute(
                f"UPDATE {name} SET v = md5(random()::text) WHERE k = (SELECT max(k) FROM {name})"
            )
        await connector.expect_clean(
            admin,
            tables[:3],
            "streamed 3 tables after changes in all 600",
            allow=("orphans",),
            timeout=120,
        )
        clean, diffs = await connector.oracle(admin, tables[3:], quiet=True)
        check(
            sum(len(d.stale) for d in diffs) == N - 3
            and not any(d.missing or d.resurrected for d in diffs),
            f"the other {N - 3} tables are untouched by streaming, one stale row each (stale {sum(len(d.stale) for d in diffs)}, "
            f"missing {sum(len(d.missing) for d in diffs)}, resurrected {sum(len(d.resurrected) for d in diffs)})",
        )
        await connector.stop_streaming()
        await connector.sync("full", timeout=3600)
        await connector.expect_clean(admin, tables, "full sync at the end")
        log(
            f"service rss {service.rss_mb():.0f} MB, peak {sampler.peak('rss_mb')} MB, peak connections {sampler.peak('conns')}"
        )
    finally:
        await sampler.stop()
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
