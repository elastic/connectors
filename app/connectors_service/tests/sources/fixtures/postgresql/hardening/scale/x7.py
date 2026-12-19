#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scale 7: soak. A mixed workload on 20 streamed tables, an oracle check every 5 minutes, a full sync in the middle.

python x7.py [minutes]
"""

import asyncio
import os
import subprocess
import sys
import time

import asyncpg
from h import (
    CONN_PASSWORD,
    CONN_USER,
    LOGS,
    Connector,
    Service,
    Table,
    check,
    dsn,
    fresh_database,
    log,
    run,
    section,
)
from xs import rnd

MINUTES = float(sys.argv[1]) if len(sys.argv) > 1 else 75
NAMES = [f"s{i:02d}" for i in range(20)]
ROWS = 5000
ops = {"insert": 0, "update": 0, "delete": 0, "key": 0, "truncate": 0, "big_tx": 0}
paused = asyncio.Event()
running = asyncio.Event()


async def writer(n, stop):
    c = await asyncpg.connect(
        dsn("x_soak", CONN_USER, CONN_PASSWORD),
        server_settings={"application_name": f"writer{n}"},
    )
    try:
        while not stop.is_set():
            if paused.is_set():
                running.clear() if False else None
                await asyncio.sleep(0.2)
                continue
            t = rnd.choice(NAMES)
            roll = rnd.random()
            k = rnd.randint(1, ROWS * 2)
            if roll < 0.55:
                await c.execute(
                    f"UPDATE {t} SET v = md5(random()::text), n = n + 1 WHERE k = (SELECT k FROM {t} WHERE k >= $1 ORDER BY k LIMIT 1)",
                    k,
                )
                ops["update"] += 1
            elif roll < 0.75:
                await c.execute(f"INSERT INTO {t} (k) VALUES (nextval('kseq'))")
                ops["insert"] += 1
            elif roll < 0.9:
                await c.execute(
                    f"DELETE FROM {t} WHERE k = (SELECT k FROM {t} WHERE k >= $1 ORDER BY k LIMIT 1)",
                    k,
                )
                ops["delete"] += 1
            else:
                await c.execute(
                    f"UPDATE {t} SET k = nextval('kseq'), v = 'moved' WHERE k = (SELECT k FROM {t} WHERE k >= $1 ORDER BY k LIMIT 1)",
                    k,
                )
                ops["key"] += 1
            await asyncio.sleep(0.01)
    finally:
        await c.close()


async def events(stop):
    c = await asyncpg.connect(
        dsn("x_soak", CONN_USER, CONN_PASSWORD),
        server_settings={"application_name": "writer-events"},
    )
    try:
        i = 0
        while not stop.is_set():
            await asyncio.sleep(45)
            if paused.is_set():
                continue
            i += 1
            if i % 2:
                async with c.transaction():
                    await c.execute("TRUNCATE small")
                    if i % 4 == 1:
                        await c.execute(
                            "INSERT INTO small (k) SELECT nextval('kseq') FROM generate_series(1, 50)"
                        )
                if i % 4 == 3:
                    await c.execute(
                        "INSERT INTO small (k) SELECT nextval('kseq') FROM generate_series(1, 50)"
                    )
                ops["truncate"] += 1
            else:
                t = rnd.choice(NAMES)
                async with c.transaction():
                    await c.execute(
                        f"INSERT INTO {t} (k) SELECT nextval('kseq') FROM generate_series(1, 15000)"
                    )
                    await c.execute(f"UPDATE {t} SET n = n + 1 WHERE k % 3 = 0")
                    await c.execute(
                        f"DELETE FROM {t} WHERE k IN (SELECT k FROM {t} ORDER BY k DESC LIMIT 14000)"
                    )
                ops["big_tx"] += 1
    finally:
        await c.close()


async def main():
    admin = await fresh_database("x_soak")
    owner = await asyncpg.create_pool(
        dsn("x_soak", CONN_USER, CONN_PASSWORD), min_size=1, max_size=3
    )
    await owner.execute("CREATE SEQUENCE rid_seq; CREATE SEQUENCE kseq START 1000000")
    for name in [*NAMES, "small"]:
        await owner.execute(
            f"CREATE TABLE {name} (k bigint PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), n integer NOT NULL DEFAULT 0, pad text DEFAULT repeat('p', 200))"
        )
        await owner.execute(
            f"INSERT INTO {name} (k) SELECT g FROM generate_series(1, {ROWS if name != 'small' else 50}) g"
        )
    tables = [Table(name, ["k"]) for name in [*NAMES, "small"]]
    connector = Connector("pgh-x-soak", "x_soak", fetch_size=1000)
    await connector.create()
    service = Service("x7", ["pgh-x-soak"], checkpoint_interval=30).start()
    stop = asyncio.Event()
    series = open(os.path.join(LOGS, "x7-series.csv"), "w")
    series.write(
        "minute,rss_mb,fds,connections,retained_mb,slot_lag_mb,wal_status,streaming_jobs,ops\n"
    )
    tasks = []
    try:
        await connector.configure()
        await connector.select({t.name: "streaming" for t in tables})
        await connector.sync("full")
        await connector.start_streaming()
        tasks = [asyncio.create_task(writer(n, stop)) for n in range(3)] + [
            asyncio.create_task(events(stop))
        ]
        t0 = time.monotonic()
        minute, checks, full_done = 0, 0, False
        while time.monotonic() - t0 < MINUTES * 60:
            await asyncio.sleep(max(0, t0 + (minute + 1) * 60 - time.monotonic()))
            minute += 1
            pid = service.process.pid
            fds = subprocess.run(
                f"lsof -p {pid} | wc -l", shell=True, capture_output=True, text=True
            ).stdout.strip()
            conns = await admin.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE usename = 'pghc' AND datname = 'x_soak' AND application_name NOT LIKE 'writer%'"
            )
            slot = await admin.fetchrow(
                "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::float8 AS retained, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::float8 AS lag, wal_status FROM pg_replication_slots WHERE slot_name = $1",
                connector.slot,
            )
            jobs = await connector.jobs("streaming")
            series.write(
                f"{minute},{service.rss_mb():.0f},{fds},{conns},{(slot['retained'] or 0) / 1e6 if slot else -1:.0f},{(slot['lag'] or 0) / 1e6 if slot else -1:.1f},{slot['wal_status'] if slot else None},{len(jobs)},{sum(ops.values())}\n"
            )
            series.flush()
            if minute % 5 == 0:
                paused.set()
                await asyncio.sleep(1.5)
                checks += 1
                clean, _ = await connector.expect_clean(
                    admin,
                    tables,
                    f"minute {minute}, check {checks}, after {sum(ops.values())} operations {dict(ops)}",
                    timeout=90,
                )
                log(
                    f"minute {minute}: rss {service.rss_mb():.0f} MB, fds {fds}, connections {conns}, streaming jobs {[(j['status']) for j in jobs]}"
                )
                paused.clear()
            if not full_done and minute >= MINUTES / 2:
                full_done = True
                section(f"Minute {minute}: a full sync while the writers continue")
                job_id = await connector.create_job("full")
                doc = await connector.wait_job(job_id, timeout=1800)
                check(
                    doc["status"] == "completed",
                    f"full sync in the middle completed ({doc['status']}: {str(doc.get('error'))[:200]})",
                )
                log(
                    f"full sync: indexed {doc['indexed_document_count']}, deleted {doc['deleted_document_count']}"
                )
                await connector.wait_streaming(300)
        stop.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await connector.expect_clean(
            admin,
            tables,
            f"final check after {sum(ops.values())} operations {dict(ops)}",
            timeout=120,
        )
        jobs = await connector.jobs("streaming")
        log(
            f"streaming jobs over the soak: {[(j['status'], str(j.get('error'))[:120]) for j in jobs]}"
        )
        check(
            all(j["status"] in ("in_progress", "suspended") for j in jobs),
            "no streaming job failed",
        )
        await connector.stop_streaming()
    finally:
        stop.set()
        series.close()
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
