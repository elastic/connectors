#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 20: the streaming job takes the snapshot of a table itself, between the changes it applies.

No scenario runs a full sync to start streaming, unless it says so.

python s20.py wal [rows] [MB of WAL a second] [vacuum]  a snapshot of minutes on a server that keeps 64 MB of WAL (PGH_FAULT_PORT), under WAL from another table and database
python s20.py churn [rows]                     inserts, updates, deletes and key changes on the table while it is read
python s20.py kill [kills] [rows]              SIGKILL of the service at random moments of the snapshot
python s20.py add [rows]                       a second table is selected while the first one streams
python s20.py existing                         streaming is turned on for a table a full sync read before
python s20.py quiet [rows]                     nobody writes to the server
python s20.py blocked                          a transaction is open when a snapshot starts
"""

import asyncio
import random
import sys
import time

import asyncpg
from f import PORT as FAULT_PORT
from h import (
    PG_PORT,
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

TAKEOVER = 10
SETTINGS = f"  streaming_takeover_timeout: {TAKEOVER}\n"
COLS = "rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), pad text DEFAULT repeat('p', 100)"
BIG = Table("big", ["k"])
SMALL = Table("small", ["k"])


def arg(position, default, kind=int):
    return kind(sys.argv[position]) if len(sys.argv) > position else default


async def database(name, port, rows, small=0, vacuum=False):
    pg = await fresh_database(f"s20_{name}", port=port)
    await pg.execute(
        f"CREATE SEQUENCE rid_seq; CREATE TABLE big (k bigserial PRIMARY KEY, {COLS}); "
        f"CREATE TABLE small (k bigserial PRIMARY KEY, {COLS}); CREATE TABLE noise (k bigserial, pad text)"
    )
    await pg.execute(
        f"INSERT INTO big (v) SELECT 'row ' || g FROM generate_series(1, {rows}) g"
    )
    await pg.execute(
        f"INSERT INTO small (v) SELECT 'row ' || g FROM generate_series(1, {small}) g"
    )
    await pg.execute(
        "ALTER TABLE big OWNER TO pghc; ALTER TABLE small OWNER TO pghc; ALTER SEQUENCE rid_seq OWNER TO pghc"
    )
    if vacuum:
        # With data checksums, the default from PostgreSQL 18, the first read of rows that were just loaded writes their pages to the WAL.
        await pg.execute("VACUUM big")
    await pg.execute("ANALYZE")
    return pg


async def start(name, port, **config):
    connector = Connector(f"pgh-s20-{name}", f"s20_{name}", port=port, **config)
    await connector.create()
    service = Service(
        f"s20-{name}", [f"pgh-s20-{name}"], service_extra=SETTINGS
    ).start()
    try:
        await connector.configure()
    except BaseException:
        service.stop()
        raise
    return connector, service


async def entry(connector, table):
    job = await connector.streaming_job() or {}
    return (job.get("streams") or {}).get(table.stream) or {}


async def own(connector, table):
    return ((await entry(connector, table)).get("start_position") or {}).get(
        "own_snapshot"
    )


async def snapshot_done(connector, tables, timeout=1800, sample=None):
    """Waits until the streaming job has the snapshots, and returns the seconds it took."""
    began = time.monotonic()
    errors = set()
    while time.monotonic() - began < timeout:
        entries = [await entry(connector, table) for table in tables]
        if all(e.get("snapshot") == "done" for e in entries):
            return time.monotonic() - began
        job = await connector.streaming_job() or {}
        if job.get("status") == "error" and job.get("error") not in errors:
            errors.add(job.get("error"))
            log(f"streaming job in error: {str(job.get('error'))[:400]}")
        if sample is not None:
            await sample()
        await asyncio.sleep(1)
    check(
        False, f"the snapshot of {[t.name for t in tables]} is done within {timeout} s"
    )
    return time.monotonic() - began


async def full_syncs(connector):
    return await connector.jobs("full")


async def write_wal(pool, stop, megabytes_a_second, written, table="filler"):
    start = await pool.fetchval("SELECT pg_current_wal_lsn()")
    rounds = 0
    while not stop.is_set():
        began = time.monotonic()
        await pool.execute(
            f"INSERT INTO {table} (pad) SELECT repeat(md5(random()::text), 30) FROM generate_series(1, 1000) g"
        )
        rounds += 1
        if rounds % 50 == 0:
            await pool.execute(f"TRUNCATE {table}")
        written[0] = await pool.fetchval(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1)::bigint", start
        )
        await asyncio.sleep(max(1 / megabytes_a_second - (time.monotonic() - began), 0))


async def slots(pg):
    return [
        dict(row)
        for row in await pg.fetch(
            "SELECT slot_name, wal_status, active, safe_wal_size, "
            "pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint AS retained "
            "FROM pg_replication_slots WHERE database = current_database()"
        )
    ]


async def wal():
    rows = arg(2, 2000000)
    rate = arg(3, 1.0, float)
    pg = await database("wal", FAULT_PORT, rows, vacuum=len(sys.argv) > 4)
    other = await fresh_database("s20_wal_other", port=FAULT_PORT)
    await other.execute("CREATE TABLE filler (k bigserial, pad text)")
    limit = await pg.fetchval("SHOW max_slot_wal_keep_size")
    log(f"max_slot_wal_keep_size = {limit}, {rows} rows, {rate} MB of WAL a second")
    connector, service = await start("wal", FAULT_PORT)
    stop = asyncio.Event()
    written, written_here = [0], [0]
    writers = [
        asyncio.create_task(write_wal(other, stop, rate * 0.75, written)),
        asyncio.create_task(write_wal(pg, stop, rate * 0.25, written_here, "noise")),
    ]
    retained, statuses = [], set()

    async def sample():
        for slot in await slots(pg):
            retained.append(slot["retained"] or 0)
            statuses.add(slot["wal_status"])

    try:
        await asyncio.sleep(5)
        section("First snapshot by the streaming job while the server writes WAL")
        await connector.select({"big": "streaming"})
        await connector.set_streaming(True)
        took = await snapshot_done(connector, [BIG], sample=sample)
        total = (written[0] + written_here[0]) / 1048576
        log(
            f"snapshot done after {took:.0f} s, {total:.0f} MB of WAL written meanwhile, "
            f"the slot retained at most {max(retained) / 1048576:.1f} MB, wal_status seen: {sorted(statuses)}"
        )
        check(took >= 120, f"the snapshot took minutes ({took:.0f} s)")
        check(
            total > 2 * 64,
            f"the server wrote more WAL than it keeps for a slot ({total:.0f} MB)",
        )
        check("lost" not in statuses, f"the slot was never lost ({sorted(statuses)})")
        check(
            max(retained) < 64 * 1048576,
            f"the slot never retained more than the server keeps ({max(retained) / 1048576:.1f} MB)",
        )
        check(not await full_syncs(connector), "no full sync ran")
        stop.set()
        await asyncio.gather(*writers)
        await connector.expect_clean(pg, [BIG], "after the snapshot", timeout=120)
        await pg.execute(
            "UPDATE big SET v = 'changed' WHERE k % 1000 = 0; DELETE FROM big WHERE k % 1000 = 1; "
            "INSERT INTO big (v) SELECT 'new ' || g FROM generate_series(1, 500) g"
        )
        await connector.expect_clean(pg, [BIG], "streaming continues", timeout=120)
        job = await connector.streaming_job()
        check(
            job["status"] == "in_progress" and not job.get("error"),
            f"the streaming job is in progress ({job['status']}, {job.get('error')})",
        )
        check(
            not service.grep("Run a full sync"),
            "the job never asked for a full sync",
        )
    finally:
        stop.set()
        await asyncio.gather(*writers, return_exceptions=True)
        service.stop()
        await pg.close()
        await other.close()


async def churn_writer(pool, stop, counts, seed):
    """Inserts, updates, deletes and key changes all over the table, also into the part that was read."""
    r = random.Random(seed)
    while not stop.is_set():
        try:
            async with pool.acquire() as c, c.transaction():
                low, high = await c.fetchrow("SELECT min(k), max(k) FROM big")
                if low is None:
                    continue
                at = r.randint(low, high)
                keys = [
                    row["k"]
                    for row in await c.fetch(
                        "SELECT k FROM big WHERE k >= $1 ORDER BY k LIMIT 30", at
                    )
                ]
                await c.execute(
                    "INSERT INTO big (v) SELECT 'new ' || g FROM generate_series(1, 10) g"
                )
                await c.execute(
                    "UPDATE big SET v = md5(random()::text) WHERE k = ANY($1)",
                    keys[:15],
                )
                await c.execute("DELETE FROM big WHERE k = ANY($1)", keys[15:20])
                # To the end of the table, and to its start: negative keys sort before every key that was read.
                await c.execute(
                    "UPDATE big SET k = nextval('big_k_seq'), v = 'moved up' WHERE k = ANY($1)",
                    keys[20:23],
                )
                await c.execute(
                    "UPDATE big SET k = -nextval('big_k_seq'), v = 'moved down' WHERE k = ANY($1)",
                    keys[23:26],
                )
                counts["transactions"] += 1
        except (asyncpg.PostgresError, OSError, asyncpg.InterfaceError):
            await asyncio.sleep(0.2)
        await asyncio.sleep(0.02)


def churning(pool, writers=3):
    stop = asyncio.Event()
    counts = {"transactions": 0}
    tasks = [
        asyncio.create_task(churn_writer(pool, stop, counts, seed))
        for seed in range(writers)
    ]

    async def _stop():
        stop.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        return counts["transactions"]

    return _stop


async def churn():
    rows = arg(2, 400000)
    pg = await database("churn", PG_PORT, rows)
    owner = await asyncpg.create_pool(
        dsn("s20_churn", port=PG_PORT), min_size=1, max_size=6
    )
    connector, service = await start("churn", PG_PORT)
    stop = churning(owner)
    try:
        section("Snapshot of a table that changes everywhere while it is read")
        await connector.select({"big": "streaming"})
        await connector.set_streaming(True)
        took = await snapshot_done(connector, [BIG])
        await asyncio.sleep(10)
        transactions = await stop()
        log(f"snapshot done after {took:.0f} s, {transactions} transactions meanwhile")
        check(
            transactions > 200,
            f"the table changed while it was read ({transactions} transactions)",
        )
        clean, diffs = await connector.expect_clean(
            pg, [BIG], "after the snapshot under writes", timeout=180
        )
        (diff,) = diffs
        log(
            f"missing {len(diff.missing)}, stale {len(diff.stale)}, resurrected {len(diff.resurrected)}, "
            f"duplicate {len(diff.duplicate)}, wrong id {len(diff.wrong_id)} of {diff.rows} rows"
        )
        check(not await full_syncs(connector), "no full sync ran")
    finally:
        await stop()
        service.stop()
        await owner.close()
        await pg.close()


async def kill():
    kills = arg(2, 8)
    rows = arg(3, 600000)
    pg = await database("kill", PG_PORT, rows)
    owner = await asyncpg.create_pool(
        dsn("s20_kill", port=PG_PORT), min_size=1, max_size=6
    )
    connector, service = await start("kill", PG_PORT)
    stop = churning(owner, writers=1)
    r = random.Random(20)
    try:
        section(f"{kills} SIGKILLs during the snapshot")
        await connector.select({"big": "streaming"})
        await connector.set_streaming(True)
        began = time.monotonic()
        markers, keys, done_early = set(), [], False
        for number in range(1, kills + 1):
            await asyncio.sleep(r.uniform(3, 12))
            progress = await own(connector, BIG)
            if progress is None:
                done_early = (await entry(connector, BIG)).get("snapshot") == "done"
                if done_early:
                    log(f"the snapshot was done before kill {number}")
                    break
                continue
            markers.add(progress["marker"])
            key = int(((progress.get("state") or {}).get("pk") or ["0"])[0])
            keys.append(key)
            service.kill()
            log(f"kill {number}: saved key {key}, marker {progress['marker'][:8]}")
            await asyncio.sleep(r.uniform(0, 3))
            service.start()

            async def reading_again(key=key):
                now = await own(connector, BIG)
                if now is None:
                    return (await entry(connector, BIG)).get("snapshot") == "done"
                return int(((now.get("state") or {}).get("pk") or ["0"])[0]) > key

            try:
                await asyncio.wait_for(_until(reading_again), TAKEOVER + 90)
            except asyncio.TimeoutError:
                check(False, f"kill {number}: the snapshot moves past key {key} again")
        await snapshot_done(connector, [BIG])
        took = time.monotonic() - began
        transactions = await stop()
        log(
            f"snapshot done after {took:.0f} s and {len(keys)} kills, {transactions} transactions meanwhile"
        )
        check(
            len(keys) >= min(kills, 3),
            f"the service was killed during the snapshot ({len(keys)} times)",
        )
        check(
            len(markers) == 1,
            f"one snapshot from the first chunk to the last ({len(markers)} markers)",
        )
        check(
            keys == sorted(keys) and (len(keys) < 2 or keys[-1] > keys[0]),
            f"the saved key only moved forward: {keys}",
        )
        created = service.grep("Creating replication slot")
        check(len(created) == 1, f"the slot was created once ({len(created)} times)")
        await connector.expect_clean(pg, [BIG], "after the kills", timeout=240)
        await connector.one_streaming_job(f"after {len(keys)} kills")
        check(not await full_syncs(connector), "no full sync ran")
    finally:
        await stop()
        service.stop()
        await owner.close()
        await pg.close()


async def _until(condition, interval=0.5):
    while not await condition():
        await asyncio.sleep(interval)


async def add():
    rows = arg(2, 600000)
    pg = await database("add", PG_PORT, rows, small=20000)
    connector, service = await start("add", PG_PORT)
    stop = asyncio.Event()
    delays, lags = [], []

    async def tick():
        """Changes one row of the first table every half second with the time in it."""
        while not stop.is_set():
            await pg.execute("UPDATE small SET v = $1 WHERE k = 1", repr(time.time()))
            await pg.execute(
                "UPDATE small SET v = md5(random()::text) WHERE k IN (SELECT 2 + (random() * 19990)::int FROM generate_series(1, 20))"
            )
            await asyncio.sleep(0.5)

    async def sample():
        try:
            doc = await connector.es.get(
                index=connector.index, id=connector.doc_id(SMALL, [1])
            )
            value = doc["_source"].get(SMALL.field("v"))
            delays.append(time.time() - float(value))
        except Exception:
            pass
        lag = (await connector.health()).get("lag_seconds")
        if lag is not None:
            lags.append(lag)

    ticker = None
    try:
        section("The first table")
        await connector.select({"small": "streaming"})
        await connector.set_streaming(True)
        await snapshot_done(connector, [SMALL])
        ticker = asyncio.create_task(tick())
        await asyncio.sleep(10)
        for _ in range(10):
            await sample()
            await asyncio.sleep(1)
        before = max(delays)
        log(
            f"before: a change of the first table is in the index after at most {before:.1f} s"
        )
        delays.clear()
        lags.clear()

        section("A second table is selected while the first one streams")
        await connector.select({"small": "streaming", "big": "streaming"})
        # The job is claimed again with the new selection.
        await asyncio.wait_for(_until(lambda: own_started(connector)), TAKEOVER + 120)
        restart = max(delays, default=0)
        delays.clear()
        lags.clear()
        took = await snapshot_done(connector, [BIG], sample=sample)
        during = sorted(delays)
        log(
            f"snapshot of the second table done after {took:.0f} s. A change of the first table was in the index after "
            f"median {during[len(during) // 2]:.1f} s, at most {during[-1]:.1f} s (before: {before:.1f} s, around the restart of the job: {restart:.1f} s), "
            f"lag_seconds of the job at most {max(lags, default=0):.1f} s"
        )
        check(
            during[-1] < 15,
            f"the first stream was never more than 15 s behind during the snapshot ({during[-1]:.1f} s)",
        )
        stop.set()
        await ticker
        await connector.expect_clean(pg, [SMALL, BIG], "both tables", timeout=180)
        created = service.grep("Creating replication slot")
        check(len(created) == 1, f"one slot for both tables ({len(created)} created)")
        check(not await full_syncs(connector), "no full sync ran")
    finally:
        stop.set()
        if ticker is not None:
            await asyncio.gather(ticker, return_exceptions=True)
        service.stop()
        await pg.close()


async def own_started(connector):
    progress = await own(connector, BIG)
    return progress is not None and progress.get("state") is not None


async def existing():
    pg = await database("existing", PG_PORT, 100000)
    connector, service = await start("existing", PG_PORT)
    try:
        section("A full sync of the table, not selected for streaming")
        await connector.select({"big": "full"})
        await connector.sync("full")
        await connector.expect_clean(pg, [BIG], "after the full sync")
        await pg.execute(
            "DELETE FROM big WHERE k % 100 = 7; UPDATE big SET v = 'changed' WHERE k % 100 = 8; "
            "INSERT INTO big (v) SELECT 'new ' || g FROM generate_series(1, 300) g; "
            "UPDATE big SET k = k + 10000000 WHERE k % 100 = 9"
        )
        clean, _ = await connector.oracle(
            pg, [BIG], label="before streaming", quiet=True
        )
        check(not clean, "the index is behind the table before streaming is on")
        since = service.log_size()

        section("Streaming is turned on")
        await connector.select({"big": "streaming"})
        await connector.set_streaming(True)
        took = await snapshot_done(connector, [BIG])
        log(f"snapshot in place done after {took:.0f} s")
        await connector.expect_clean(
            pg, [BIG], "after the snapshot in place", timeout=60
        )
        swept = service.grep("documents from before it whose rows are gone", since)
        check(
            bool(swept),
            f"the end of the snapshot deleted documents: {swept[-1][-160:] if swept else None}",
        )
        full = await full_syncs(connector)
        check(len(full) == 1, f"only the first full sync ran ({len(full)})")
        job = await connector.streaming_job()
        check(
            not (job.get("restart") or {}).get("count"),
            f"the streaming job never failed (restart {job.get('restart')})",
        )
        await pg.execute(
            "DELETE FROM big WHERE k % 100 = 10; UPDATE big SET v = 'again' WHERE k % 100 = 11"
        )
        await connector.expect_clean(pg, [BIG], "streaming continues", timeout=60)
    finally:
        service.stop()
        await pg.close()


async def quiet():
    rows = arg(2, 300000)
    pg = await database("quiet", PG_PORT, rows)
    connector, service = await start("quiet", PG_PORT)
    try:
        section("Snapshot while nobody writes to the server")
        before = await pg.fetchval("SELECT pg_current_wal_lsn()")
        await connector.select({"big": "streaming"})
        await connector.set_streaming(True)
        took = await snapshot_done(connector, [BIG])
        log(
            f"snapshot of {rows} rows done after {took:.0f} s, {rows / took:.0f} rows a second"
        )
        await connector.expect_clean(pg, [BIG], "after the snapshot")
        check(
            took < 60 + rows / 2000,
            f"the snapshot did not wait for the stream ({took:.0f} s for {rows} rows)",
        )
        wal_bytes = await pg.fetchval(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1)::bigint", before
        )
        log(f"the server wrote {wal_bytes / 1024:.0f} kB of WAL meanwhile")
    finally:
        service.stop()
        await pg.close()


async def blocked():
    wait = 30
    pg = await database("blocked", PG_PORT, 20000, small=2000)
    connector, service = await start("blocked", PG_PORT, slot_creation_timeout=wait)
    try:
        section("A transaction is open when the first snapshot starts")
        held = await asyncpg.connect(
            dsn("s20_blocked", port=PG_PORT),
            server_settings={"application_name": "batch-job"},
        )
        transaction = held.transaction()
        await transaction.start()
        await held.execute("INSERT INTO noise (pad) VALUES ('held')")
        pid = await held.fetchval("SELECT pg_backend_pid()")
        began = time.monotonic()
        await connector.select({"small": "streaming"})
        await connector.set_streaming(True)

        async def failed():
            job = await connector.streaming_job() or {}
            return job if job.get("status") == "error" else None

        job = None
        try:
            job = await asyncio.wait_for(_poll(failed), wait + 90)
        except asyncio.TimeoutError:
            check(False, "the job fails while the transaction stays open")
        error = str((job or {}).get("error"))
        log(f"after {time.monotonic() - began:.0f} s: {error[:500]}")
        check(
            f"backend {pid}" in error, "the error names the backend that is in the way"
        )
        warnings = service.grep("has been waiting")
        check(
            any(
                f"backend {pid}" in line and "streaming job" in line
                for line in warnings
            ),
            f"a warning named it while the slot waited: {warnings[0][-260:] if warnings else None}",
        )
        check(
            not await pg.fetch(
                "SELECT 1 FROM pg_replication_slots WHERE database = current_database()"
            ),
            "no slot is left behind",
        )
        await transaction.commit()
        await snapshot_done(connector, [SMALL], timeout=240)
        await connector.expect_clean(pg, [SMALL], "after the transaction ended")

        section("A transaction is open when a table joins a stream that runs")
        transaction = held.transaction()
        await transaction.start()
        await held.execute("INSERT INTO big (v) VALUES ('held and unseen')")
        since = service.log_size()
        began = time.monotonic()
        await connector.select({"small": "streaming", "big": "streaming"})
        await asyncio.sleep(15)
        await pg.execute("UPDATE small SET v = 'while waiting' WHERE k <= 100")
        await connector.expect_clean(
            pg,
            [SMALL],
            "the first stream runs while the second table waits",
            timeout=30,
        )
        check(
            ((await own(connector, BIG)) or {}).get("state") is None,
            "no row of the second table is read while the transaction is open",
        )

        async def failed_again():
            job = await connector.streaming_job() or {}
            restart = job.get("restart") or {}
            return (
                restart
                if "could not start within" in str(restart.get("last_error"))
                else None
            )

        restart = None
        try:
            restart = await asyncio.wait_for(_poll(failed_again), wait + 90)
        except asyncio.TimeoutError:
            check(False, "the job fails while the transaction stays open")
        error = str((restart or {}).get("last_error"))
        log(f"after {time.monotonic() - began:.0f} s: {error[:500]}")
        check(
            f"backend {pid}" in error and "batch-job" in error,
            "the error names the backend and its application",
        )
        warnings = service.grep("has been waiting", since)
        check(
            any(f"backend {pid}" in line and "big" in line for line in warnings),
            f"a warning named the transaction before: {warnings[-1][-300:] if warnings else None}",
        )
        await transaction.commit()
        await held.close()
        await snapshot_done(connector, [BIG], timeout=300)
        await connector.expect_clean(
            pg, [SMALL, BIG], "after the transaction ended", timeout=60
        )
        check(
            await pg.fetchval("SELECT count(*) FROM big WHERE v = 'held and unseen'")
            == 1,
            "the row of the held transaction is in the table, and the oracle found its document",
        )
    finally:
        service.stop()
        await pg.close()


async def _poll(condition, interval=0.5):
    while True:
        value = await condition()
        if value:
            return value
        await asyncio.sleep(interval)


SCENARIOS = {
    "wal": wal,
    "churn": churn,
    "kill": kill,
    "add": add,
    "existing": existing,
    "quiet": quiet,
    "blocked": blocked,
}

asyncio.run(run(SCENARIOS[sys.argv[1]]))
