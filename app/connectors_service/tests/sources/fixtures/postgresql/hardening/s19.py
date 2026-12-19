#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 19: a full sync of a streamed table that takes longer than the WAL the server keeps.

Another database of the same server writes WAL the whole time. The full sync has to warn at its
start, warn when its slot runs out of WAL, and fail within about a minute of the slot being lost.

The server has to run with a small limit, such as max_slot_wal_keep_size=64MB and checkpoint_timeout=30s.

python s19.py [rows] [megabytes of WAL per second]
"""

import asyncio
import sys
import time

from f import PORT
from h import Connector, Service, Table, check, fresh_database, log, run, section

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 2000000
RATE = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
TABLE = Table("big", ["k"])
# A sink this slow keeps the full sync reading for minutes.
SLOW_SINK = "    chunk_size: 200\n    max_concurrency: 1\n"


async def write_wal(pool, stop, written):
    """Writes about `RATE` megabytes of WAL a second in a table nobody syncs."""
    rounds = 0
    start = await pool.fetchval("SELECT pg_current_wal_lsn()")
    while not stop.is_set():
        began = time.monotonic()
        await pool.execute(
            "INSERT INTO filler SELECT g, repeat(md5(random()::text), 30) FROM generate_series(1, 1000) g"
        )
        rounds += 1
        if rounds % 50 == 0:
            await pool.execute("TRUNCATE filler")
        written[0] = await pool.fetchval(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1)::bigint", start
        )
        await asyncio.sleep(max(1 / RATE - (time.monotonic() - began), 0))


async def slot_states(pg):
    return {
        row["slot_name"]: (row["wal_status"], row["safe_wal_size"])
        for row in await pg.fetch(
            "SELECT slot_name, wal_status, safe_wal_size FROM pg_replication_slots WHERE database = current_database()"
        )
    }


async def main():
    pg = await fresh_database("s19", port=PORT)
    other = await fresh_database("s19_wal", port=PORT)
    limit = await pg.fetchval("SHOW max_slot_wal_keep_size")
    log(f"max_slot_wal_keep_size = {limit}, {ROWS} rows, {RATE} MB of WAL a second")
    await pg.execute(
        "CREATE SEQUENCE rid_seq; CREATE TABLE big (k bigserial PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text))"
    )
    await pg.execute(
        f"INSERT INTO big (v) SELECT 'row ' || g FROM generate_series(1, {ROWS}) g"
    )
    await pg.execute("ALTER TABLE big OWNER TO pghc; ANALYZE big")
    await other.execute("CREATE TABLE filler (k integer, pad text)")

    connector = Connector("pgh-s19", "s19", port=PORT)
    await connector.create()
    service = Service("s19", ["pgh-s19"], extra=SLOW_SINK).start()
    stop = asyncio.Event()
    written = [0]
    writer = asyncio.create_task(write_wal(other, stop, written))
    try:
        await connector.configure()
        await connector.select({"big": "streaming"})
        await asyncio.sleep(5)

        section("A full sync while the server writes more WAL than it keeps")
        started = time.monotonic()
        job = await connector.create_job("full")
        lost_at = failed_at = at_risk_at = None
        doc = {}
        while time.monotonic() - started < 900:
            doc = await connector.job(job)
            now = time.monotonic() - started
            issues = (doc.get("sync_health") or {}).get("issues") or []
            if at_risk_at is None and "replication_slot_at_risk" in issues:
                at_risk_at = now
                log(f"sync_health names replication_slot_at_risk after {now:.0f} s")
            states = await slot_states(pg)
            if lost_at is None and any(s[0] == "lost" for s in states.values()):
                lost_at = now
                log(
                    f"PostgreSQL invalidated the slot after {now:.0f} s and {written[0] / 1048576:.0f} MB of WAL: {states}"
                )
            if doc["status"] in ("completed", "error", "canceled"):
                failed_at = now
                break
            await asyncio.sleep(1)
        error = str(doc.get("error"))
        log(
            f"full sync {doc.get('status')} after {failed_at or 0:.0f} s, indexed {doc.get('indexed_document_count')}: {error}"
        )
        check(lost_at is not None, "PostgreSQL invalidated the slot of the full sync")
        check(
            doc.get("status") == "error" and "was invalidated" in error,
            "the full sync fails and says its slot was invalidated",
        )
        if lost_at is not None and failed_at is not None:
            check(
                failed_at - lost_at <= 75,
                f"the full sync fails within 75 s of the slot being lost ({failed_at - lost_at:.0f} s)",
            )
        check(
            "max_slot_wal_keep_size" in error and "64.0 MB" in error,
            "the error names max_slot_wal_keep_size and its value",
        )
        check(
            "rows in" in error and "Raise max_slot_wal_keep_size" in error,
            "the error says how much was read and what to change",
        )
        check(
            (doc.get("indexed_document_count") or 0) < ROWS,
            f"the full sync stopped before it read every row ({doc.get('indexed_document_count')} of {ROWS})",
        )
        for text, label in (
            ("The handover of this full sync to streaming is at risk", "at the start"),
            ("of WAL left before PostgreSQL invalidates it", "before the slot is lost"),
        ):
            lines = service.grep(text)
            check(
                bool(lines), f"a warning {label}: {lines[0][-420:] if lines else None}"
            )
        check(
            at_risk_at is not None and (lost_at is None or at_risk_at <= failed_at),
            "the health of the job named replication_slot_at_risk before it failed",
        )
        streaming = await connector.streaming_job()
        check(
            streaming is None or not (streaming.get("streams") or {}),
            "no streaming job starts from the failed full sync",
        )

        section("The full sync after the write load stopped")
        stop.set()
        await writer
        await connector.sync("full", timeout=1800)
        await connector.start_streaming()
        await pg.execute(
            "UPDATE big SET v = 'changed' WHERE k % 1000 = 0; DELETE FROM big WHERE k % 1000 = 1"
        )
        await connector.expect_clean(
            pg, [TABLE], "after the second full sync", timeout=180
        )
        states = await slot_states(pg)
        check(
            all(status != "lost" for status, _ in states.values()),
            f"no slot is lost ({states})",
        )
    finally:
        stop.set()
        await asyncio.gather(writer, return_exceptions=True)
        service.stop()
        await pg.close()
        await other.close()


asyncio.run(run(main))
