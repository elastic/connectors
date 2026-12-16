#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scale 4: wide rows (1 MB to 200 MB TOAST values, a 5 MB jsonb document) and jsonb keys that exhaust the field limit."""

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
    check,
    dsn,
    fresh_database,
    log,
    run,
    section,
)

MB = 1024 * 1024
SIZES = {1: 1, 2: 10, 3: 50, 4: 200}
PHASES = sys.argv[1:] or ["wide", "jkeys"]


class Rss:
    def __init__(self, service):
        self.service, self.peak, self.task = service, 0, None

    def start(self):
        self.task = asyncio.create_task(self._run())
        return self

    async def _run(self):
        while True:
            self.peak = max(self.peak, self.service.rss_mb())
            await asyncio.sleep(0.5)

    def take(self):
        peak, self.peak = self.peak, self.service.rss_mb()
        return round(peak)


async def marker(connector, admin, owner, label, rss, timeout=180):
    """Changes a small row and waits for it in the index: the stream is alive and past everything before."""
    t0 = time.monotonic()
    await owner.execute("UPDATE wide SET v = md5(random()::text) WHERE k = 100")
    clean, _ = await connector.expect_clean(
        admin,
        [Table("wide", ["k"], where="k = 100")],
        label,
        allow=("orphans", "resurrected"),
        timeout=timeout,
    )
    job = (await connector.jobs("streaming"))[0]
    log(
        f"{label}: marker visible after {time.monotonic() - t0:.1f}s, peak rss {rss.take()} MB, streaming job {job['status']}, saved lsn {await connector.saved_lsn()}, slot {await connector.slot_row(admin)}"
    )
    return clean


async def present(connector, ks):
    out = {}
    for k in ks:
        r = await connector.es.options(ignore_status=404).get(
            index=connector.index,
            id=f"x_wide_public_wide_{k}",
            source_includes=["public_wide_v", "public_wide_note"],
        )
        out[k] = r["_source"] if r.get("found") else None
    return out


async def wide():
    admin = await fresh_database("x_wide")
    owner = await asyncpg.create_pool(
        dsn("x_wide", CONN_USER, CONN_PASSWORD), min_size=1, max_size=3
    )
    await owner.execute("""
        CREATE SEQUENCE rid_seq;
        CREATE TABLE wide (k integer PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), note text, big text);
        ALTER TABLE wide ALTER COLUMN big SET STORAGE EXTERNAL;
        INSERT INTO wide (k, note) SELECT g, 'small' FROM generate_series(100, 119) g;
        CREATE TABLE jdoc (k integer PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), doc jsonb);
        INSERT INTO jdoc (k, doc) VALUES (1, '{"a": 1}');
        INSERT INTO jdoc (k, doc) SELECT 2, jsonb_build_object('nested', jsonb_agg(repeat('v', 95))) FROM generate_series(1, 50000) g;
    """)
    for k, mb in SIZES.items():
        await owner.execute(
            "INSERT INTO wide (k, note, big) VALUES ($1, 'big', repeat('0123456789abcdef', $2))",
            k,
            mb * MB // 16,
            timeout=600,
        )
    log(
        "seeded: "
        + str(
            [
                dict(r)
                for r in await admin.fetch(
                    "SELECT k, pg_size_pretty(octet_length(big)::bigint) AS size FROM wide WHERE big IS NOT NULL ORDER BY k"
                )
            ]
        )
        + f", jdoc 2: {await admin.fetchval('SELECT pg_size_pretty(pg_column_size(doc)::bigint) FROM jdoc WHERE k = 2')}"
    )
    connector = Connector("pgh-x-wide", "x_wide", fetch_size=50)
    await connector.create()
    service = Service("x4", ["pgh-x-wide"]).start()
    rss = Rss(service).start()
    small = Table("wide", ["k"])
    try:
        await connector.configure()
        await connector.select({"wide": "streaming", "jdoc": "streaming"})
        log(f"idle rss {rss.take()} MB")
        section("Full sync")
        t0 = time.monotonic()
        await connector.sync("full", timeout=1800)
        log(f"full sync {time.monotonic() - t0:.0f}s, peak rss {rss.take()} MB")
        log(
            f"dropped as too large: {len(service.grep('exceeds'))} documents; e.g. {[line[line.find('Dropping') :][:140] for line in service.grep('exceeds')[:6]]}"
        )
        await connector.expect_clean(
            admin,
            [small, Table("jdoc", ["k"], where="k = 1")],
            "every row is indexed, whatever the size of its values",
            allow=(),
        )
        log(f"documents of the big rows: {await present(connector, SIZES)}")
        cut = await connector.es.get(
            index=connector.index,
            id="x_wide_public_wide_4",
            source_includes=["public_wide_big"],
        )
        check(
            len(cut["_source"]["public_wide_big"]) == MB,
            "the 200 MB text is indexed up to the limit of 1 MiB",
        )
        document = await connector.es.get(
            index=connector.index, id="x_wide_public_jdoc_2"
        )
        check(
            document["_source"]["public_jdoc_doc"] is None,
            "the 5 MB jsonb value is indexed as null",
        )
        warnings = service.grep("above the limit")
        check(
            any(
                "'wide'" in line and "'k': 4" in line and "big" in line
                for line in warnings
            )
            and any("'jdoc'" in line and "'k': 2" in line for line in warnings),
            f"warnings name table, key and column of the values above the limit ({len(warnings)} warnings)",
        )

        section("Streaming")
        await connector.start_streaming()
        await marker(connector, admin, owner, "idle stream", rss)
        wal0 = await admin.fetchval("SELECT pg_current_wal_lsn()")
        await owner.execute(
            "UPDATE wide SET note = 'touched', v = 'touched' WHERE k = 4"
        )
        log(
            f"update of another column of the 200 MB row wrote {await admin.fetchval('SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1)', wal0)} bytes of WAL"
        )
        await marker(
            connector,
            admin,
            owner,
            "after an update of another column of the 200 MB row (TOAST unchanged)",
            rss,
        )
        wal0 = await admin.fetchval("SELECT pg_current_wal_lsn()")
        await owner.execute(
            "UPDATE wide SET big = repeat('fedcba9876543210', $1) WHERE k = 4",
            200 * MB // 16,
            timeout=600,
        )
        log(
            f"rewrite of the 200 MB value wrote {await admin.fetchval('SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1)', wal0) / MB:.0f} MiB of WAL"
        )
        await marker(
            connector,
            admin,
            owner,
            "after the 200 MB value was rewritten",
            rss,
            timeout=600,
        )
        await owner.execute(
            "INSERT INTO wide (k, note, big) VALUES (5, 'new 50MB', repeat('0123456789abcdef', $1))",
            50 * MB // 16,
            timeout=600,
        )
        await marker(
            connector, admin, owner, "after a 50 MB row was inserted", rss, timeout=600
        )
        async with owner.acquire() as c, c.transaction():
            for k in range(6, 11):
                await c.execute(
                    "INSERT INTO wide (k, note, big) VALUES ($1, 'tx 50MB', repeat('0123456789abcdef', $2))",
                    k,
                    50 * MB // 16,
                    timeout=600,
                )
        await marker(
            connector,
            admin,
            owner,
            "after one transaction inserted five 50 MB rows",
            rss,
            timeout=600,
        )
        # A row that shrinks below the limit appears, one that grows above it keeps its old document.
        await owner.execute(
            "UPDATE wide SET big = 'now small', v = 'shrunk' WHERE k = 2"
        )
        await owner.execute(
            "UPDATE wide SET big = repeat('0123456789abcdef', $1), v = 'grown' WHERE k = 1",
            10 * MB // 16,
        )
        await marker(
            connector, admin, owner, "after a row shrank and another grew", rss
        )
        docs = await present(connector, [1, 2])
        log(f"documents: {docs}")
        check(
            docs[2] is not None and docs[2]["public_wide_v"] == "shrunk",
            "the row that shrank below the limit is indexed",
        )
        check(
            docs[1] is not None and docs[1]["public_wide_v"] == "grown",
            f"the row that grew above the limit is indexed as it is now (has: {docs[1]})",
        )
        await owner.execute("DELETE FROM wide WHERE k = 1")
        await marker(connector, admin, owner, "after the grown row was deleted", rss)
        check(
            (await present(connector, [1]))[1] is None,
            "the deleted row has no document",
        )
        jobs = await connector.jobs("streaming")
        check(
            len(jobs) == 1 and jobs[0]["status"] == "in_progress",
            f"one streaming job ran throughout ({[(j['status'], str(j.get('error'))[:200]) for j in jobs]})",
        )
        log(f"rss at the end {rss.take()} MB")
        await connector.stop_streaming()
    finally:
        rss.task.cancel()
        service.stop()
        await owner.close()
        await admin.close()


async def jkeys():
    admin = await fresh_database("x_jkeys")
    owner = await asyncpg.create_pool(
        dsn("x_jkeys", CONN_USER, CONN_PASSWORD), min_size=1, max_size=3
    )
    await owner.execute("""
        CREATE SEQUENCE rid_seq;
        CREATE TABLE j (k integer PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), doc jsonb);
        INSERT INTO j (k, doc) SELECT g, jsonb_build_object('a', g) FROM generate_series(1, 50) g;
        CREATE TABLE other (k integer PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text));
        INSERT INTO other (k) SELECT g FROM generate_series(1, 50) g;
    """)
    connector = Connector("pgh-x-jkeys", "x_jkeys")
    await connector.create()
    service = Service("x4j", ["pgh-x-jkeys"]).start()
    tables = [Table("j", ["k"]), Table("other", ["k"])]
    try:
        await connector.configure()
        await connector.select({"j": "streaming", "other": "streaming"})
        await connector.sync("full")
        await connector.start_streaming()
        section(
            "A row whose jsonb keys exceed the field limit of the index arrives in the stream"
        )
        await owner.execute(
            "INSERT INTO j (k, doc) SELECT 1000, jsonb_object_agg('key_' || g, g) FROM generate_series(1, 1500) g"
        )
        await owner.execute("UPDATE other SET v = 'after the poison row' WHERE k = 1")
        time.monotonic()
        lsn0 = await connector.saved_lsn()
        await asyncio.sleep(90)
        jobs = await connector.jobs("streaming")
        by_status = {}
        for j in jobs:
            by_status[j["status"]] = by_status.get(j["status"], 0) + 1
        log(
            f"90s later: streaming jobs {by_status}, last error: {str(jobs[0].get('error') or (jobs[1].get('error') if len(jobs) > 1 else None))[:260]}"
        )
        log(
            f"saved lsn {lsn0} -> {await connector.saved_lsn()}, slot {await connector.slot_row(admin)}"
        )
        clean, _ = await connector.oracle(admin, [Table("other", ["k"])], quiet=True)
        # The framework stops a job at a document that exceeds the field limit, so the row blocks the stream until the limit is raised.
        log(f"changes of the other table after the poison row are indexed: {clean}")
        check(
            len(jobs) <= 3,
            f"the failing streaming job is not restarted in a tight loop ({len(jobs)} jobs in 90s)",
        )
        section("The same row in a full sync")
        await connector.stop_streaming()
        doc = await connector.sync("full", expect=None)
        log(f"full sync: {doc['status']}: {str(doc.get('error'))[:200]}")
        await connector.oracle(admin, tables, label="after the full sync")
    finally:
        service.stop()
        await owner.close()
        await admin.close()


async def main():
    if "wide" in PHASES:
        await wide()
    if "jkeys" in PHASES:
        await jkeys()


asyncio.run(run(main))
