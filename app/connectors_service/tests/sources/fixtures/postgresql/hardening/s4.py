#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 4, incremental syncs with a cursor column.

python s4.py [step ...]
"""

import asyncio
import sys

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

ONLY = sys.argv[1:]
COLS = (
    "rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text)"
)
DDL = f"""
CREATE SEQUENCE rid_seq;
CREATE SEQUENCE version_seq;
CREATE TABLE ties (k integer PRIMARY KEY, {COLS}, u timestamptz NOT NULL DEFAULT now());
CREATE TABLE ties_c (tenant text, seq integer, {COLS}, u timestamp NOT NULL DEFAULT localtimestamp, PRIMARY KEY (tenant, seq));
CREATE TABLE late (k integer PRIMARY KEY, {COLS}, u timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE TABLE versioned (k integer PRIMARY KEY, {COLS}, ver bigint NOT NULL DEFAULT nextval('version_seq'));
CREATE TABLE serial_cursor (k bigserial PRIMARY KEY, {COLS});
CREATE TABLE nulls (k integer PRIMARY KEY, {COLS}, u timestamptz);
CREATE TABLE text_cursor (k integer PRIMARY KEY, {COLS}, u text NOT NULL);
CREATE TABLE dates (k integer PRIMARY KEY, {COLS}, u date NOT NULL DEFAULT current_date);
CREATE TABLE future (k integer PRIMARY KEY, {COLS}, u timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE TABLE future_local (k integer PRIMARY KEY, {COLS}, u timestamp NOT NULL DEFAULT localtimestamp);
CREATE TABLE floats (k integer PRIMARY KEY, {COLS}, u double precision NOT NULL DEFAULT extract(epoch FROM clock_timestamp()));
INSERT INTO ties (k) SELECT g FROM generate_series(1, 3000) g;
INSERT INTO ties_c (tenant, seq) SELECT 't' || (g % 7), g FROM generate_series(1, 3000) g;
INSERT INTO late (k) SELECT g FROM generate_series(1, 100) g;
INSERT INTO versioned (k) SELECT g FROM generate_series(1, 500) g;
INSERT INTO serial_cursor (v) SELECT 'row ' || g FROM generate_series(1, 500) g;
INSERT INTO nulls (k, u) SELECT g, CASE WHEN g % 2 = 0 THEN clock_timestamp() END FROM generate_series(1, 100) g;
INSERT INTO text_cursor (k, u) SELECT g, to_char(g, 'FM000000') FROM generate_series(1, 300) g;
INSERT INTO dates (k) SELECT g FROM generate_series(1, 100) g;
INSERT INTO future (k) SELECT g FROM generate_series(1, 100) g;
INSERT INTO future_local (k) SELECT g FROM generate_series(1, 100) g;
INSERT INTO floats (k) SELECT g FROM generate_series(1, 100) g;
"""
T = {
    name: Table(name, key)
    for name, key in {
        "ties": ["k"],
        "ties_c": ["tenant", "seq"],
        "late": ["k"],
        "versioned": ["k"],
        "serial_cursor": ["k"],
        "nulls": ["k"],
        "text_cursor": ["k"],
        "dates": ["k"],
        "future": ["k"],
        "future_local": ["k"],
        "floats": ["k"],
    }.items()
}
CURSORS = {
    "ties": "u",
    "ties_c": "u",
    "late": "u",
    "versioned": "ver",
    "serial_cursor": "k",
    "nulls": "u",
    "text_cursor": "u",
    "dates": "u",
    "future": "u",
    "future_local": "u",
    "floats": "u",
}


async def main():
    admin = await fresh_database("inc")
    owner = await asyncpg.create_pool(
        dsn("inc", CONN_USER, CONN_PASSWORD), min_size=2, max_size=8
    )
    await owner.execute(DDL)
    cid = "pgh-s4"
    connector = Connector(cid, "inc", fetch_size=100, cursor_overlap=0)
    await connector.create()
    service = Service("s4", [cid]).start()
    steps = {}

    def step(function):
        steps[function.__name__] = function
        return function

    async def incremental(label, names, allow=(), expect_clean=True):
        await connector.sync("incremental")
        clean, diffs = await connector.oracle(
            admin,
            [T[n] for n in names],
            allow=allow + ("orphans",),
            label=label,
            quiet=True,
        )
        if expect_clean:
            if not clean:
                await connector.oracle(
                    admin,
                    [T[n] for n in names],
                    allow=allow + ("orphans",),
                    label=label,
                )
            check(clean, f"{label}: index equals PostgreSQL")
        return clean, diffs

    @step
    async def ties():
        section(
            "Rows that share a cursor value, pages of 100 rows, checkpoints every 1000"
        )
        await owner.execute("UPDATE ties SET v = 'tie 1', u = now() WHERE k <= 2500")
        await owner.execute(
            "UPDATE ties_c SET v = 'tie 1', u = localtimestamp WHERE seq <= 2500"
        )
        await incremental("2,500 rows with one cursor value", ["ties", "ties_c"])
        doc = await connector.sync("incremental")
        check(
            doc["indexed_document_count"] == 0,
            f"cursor_overlap 0: the next incremental sync reads nothing again ({doc['indexed_document_count']} documents)",
        )
        # More rows with the cursor value the last sync ended on, in the same transaction time.
        async with owner.acquire() as c, c.transaction():
            stamp = await c.fetchval("SELECT max(u) FROM ties")
            await c.execute(
                "UPDATE ties SET v = 'same value again', u = $1 WHERE k BETWEEN 2501 AND 2600",
                stamp,
            )
            await c.execute(
                "INSERT INTO ties (k, v, u) SELECT g, 'new with the same value', $1 FROM generate_series(5000, 5100) g",
                stamp,
            )
        clean, diffs = await incremental(
            "rows written later with the cursor value the last sync ended on",
            ["ties"],
            expect_clean=False,
        )
        log(
            f"rows that got the last synced cursor value afterwards: {'found' if clean else 'missed: ' + str(diffs[0])[:200]} (cursor_overlap 0 reads strictly after the last cursor value and key)"
        )
        await connector.reconfigure(cursor_overlap=300)
        await asyncio.sleep(3)
        await incremental("the same with cursor_overlap 300", ["ties"])
        await connector.reconfigure(cursor_overlap=0)
        await asyncio.sleep(3)

    @step
    async def late_commit():
        section("A transaction that commits a cursor value older than the synced one")
        c = await owner.acquire()
        try:
            await connector.reconfigure(cursor_overlap=300)
            await asyncio.sleep(3)
            t = c.transaction()
            await t.start()
            await c.execute(
                "UPDATE late SET v = 'late', u = clock_timestamp() WHERE k <= 10"
            )
            await asyncio.sleep(1)
            await owner.execute(
                "UPDATE late SET v = 'on time', u = clock_timestamp() WHERE k BETWEEN 50 AND 60"
            )
            await incremental("while the late transaction is open", ["late"])
            await t.commit()
            await incremental(
                "after the late commit, inside the overlap of 300 seconds", ["late"]
            )
            await connector.reconfigure(cursor_overlap=2)
            await asyncio.sleep(3)
            t = c.transaction()
            await t.start()
            await c.execute(
                "UPDATE late SET v = 'very late', u = clock_timestamp() WHERE k BETWEEN 20 AND 30"
            )
            await asyncio.sleep(5)
            await owner.execute(
                "UPDATE late SET v = 'on time 2', u = clock_timestamp() WHERE k BETWEEN 70 AND 80"
            )
            await incremental("while the very late transaction is open", ["late"])
            await t.commit()
            clean, diffs = await incremental(
                "late commit beyond the overlap", ["late"], expect_clean=False
            )
            check(
                not clean and len(diffs[0].stale) == 11,
                f"documented limit: a commit {5}s late with cursor_overlap 2 is missed by incremental syncs ({diffs[0]})",
            )
            await connector.sync("full")
            clean, _ = await connector.oracle(
                admin, [T["late"]], allow=("orphans",), label="full", quiet=True
            )
            check(clean, "the next full sync finds the rows of the late commit")
        finally:
            await owner.release(c)
            await connector.reconfigure(cursor_overlap=0)
            await asyncio.sleep(3)

    @step
    async def numeric_cursors():
        section("Numeric cursors: a version column, the key itself, a float")
        await owner.execute(
            "UPDATE versioned SET v = 'v2', ver = nextval('version_seq') WHERE k % 3 = 0; INSERT INTO versioned (k) SELECT g FROM generate_series(1000, 1200) g"
        )
        await owner.execute(
            "INSERT INTO serial_cursor (v) SELECT 'new ' || g FROM generate_series(1, 250) g"
        )
        await owner.execute(
            "UPDATE floats SET v = 'f2', u = extract(epoch FROM clock_timestamp()) WHERE k % 2 = 0; INSERT INTO floats (k) SELECT g FROM generate_series(1000, 1100) g"
        )
        await owner.execute(
            "UPDATE text_cursor SET v = 't2', u = to_char(k + 100000, 'FM000000') WHERE k % 4 = 0; INSERT INTO text_cursor (k, u) SELECT g, to_char(g + 200000, 'FM000000') FROM generate_series(1000, 1100) g"
        )
        await owner.execute(
            "UPDATE dates SET v = 'd2', u = current_date + 1 WHERE k % 2 = 0"
        )
        await incremental(
            "version, serial, float, text and date cursors",
            ["versioned", "serial_cursor", "floats", "text_cursor", "dates"],
        )
        await owner.execute("UPDATE versioned SET v = 'd3' WHERE k % 2 = 1 AND k < 100")
        clean, diffs = await incremental(
            "rows changed without a new cursor value", ["versioned"], expect_clean=False
        )
        check(
            not clean,
            f"documented limit: a row whose cursor column did not change is not seen ({len(diffs[0].stale)} stale)",
        )

    @step
    async def nulls_and_backwards():
        section("NULL cursor values and cursor values that go backwards")
        await owner.execute(
            "UPDATE nulls SET v = 'now has a value', u = clock_timestamp() WHERE k % 2 = 1 AND k < 20"
        )
        await incremental(
            "rows whose cursor went from NULL to a value", ["nulls"], allow=("stale",)
        )
        await owner.execute(
            "UPDATE nulls SET v = 'now NULL', u = NULL WHERE k % 2 = 0 AND k < 20"
        )
        clean, diffs = await incremental(
            "rows whose cursor became NULL", ["nulls"], expect_clean=False
        )
        check(
            len(diffs[0].stale) == 9 and not diffs[0].missing,
            f"documented limit: rows whose cursor column became NULL keep their old document ({len(diffs[0].stale)} stale, {len(diffs[0].missing)} missing)",
        )
        await owner.execute(
            "UPDATE nulls SET v = 'back in time', u = '2000-01-01' WHERE k BETWEEN 40 AND 50 AND k % 2 = 0"
        )
        clean, diffs = await incremental(
            "rows whose cursor went backwards", ["nulls"], expect_clean=False
        )
        check(
            not clean,
            f"documented limit: a cursor value below the synced one is not seen ({len(diffs[0].stale)} stale)",
        )
        await owner.execute("DELETE FROM nulls WHERE k > 90")
        clean, diffs = await incremental("deleted rows", ["nulls"], expect_clean=False)
        check(
            len(diffs[0].resurrected) == 10,
            f"documented limit: an incremental sync does not delete ({len(diffs[0].resurrected)} documents of deleted rows)",
        )
        await connector.sync("full")
        clean, _ = await connector.oracle(
            admin, [T["nulls"]], allow=("orphans",), label="full", quiet=True
        )
        check(clean, "the next full sync repairs NULL, backwards and deleted rows")

    @step
    async def future_values():
        section("Cursor values in the future, infinity and NaN")
        await owner.execute(
            "UPDATE dates SET v = 'tomorrow', u = current_date + 1 WHERE k = 1; UPDATE dates SET v = 'next year', u = current_date + 365 WHERE k = 2"
        )
        await incremental(
            "dates: rows with a date in the future", ["dates"], allow=("stale",)
        )
        await owner.execute(
            "UPDATE dates SET v = 'after the future rows', u = current_date WHERE k BETWEEN 10 AND 20"
        )
        # The saved date is at most the one 14 hours ahead of UTC, which is tomorrow from 10:00 UTC on.
        hidden = await admin.fetchval(
            "SELECT CAST((now() AT TIME ZONE 'UTC') + interval '14 hours' AS date) > current_date"
        )
        clean, diffs = await incremental(
            "dates: rows changed after a date in the future was synced",
            ["dates"],
            expect_clean=False,
        )
        check(
            clean != hidden,
            f"dates: rows changed after a date in the future was synced are {'hidden until the date has passed, the documented limit' if hidden else 'read'} ({len(diffs[0].stale)} stale)",
        )
        # Without a time zone only values more than 14 hours ahead of UTC are known to be in the future.
        for table, expression, label in (
            ("future", "clock_timestamp() + interval '2 hours'", "two hours"),
            ("future_local", "localtimestamp + interval '2 days'", "two days"),
        ):
            await owner.execute(
                f"UPDATE {table} SET v = 'from a fast clock', u = {expression} WHERE k = 1"
            )
            await incremental(f"{table}: one row {label} in the future", [table])
            await owner.execute(
                f"UPDATE {table} SET v = 'after the future row', u = DEFAULT WHERE k BETWEEN 10 AND 20"
            )
            clean, diffs = await incremental(
                f"{table}: rows changed after a future cursor value was synced",
                [table],
                expect_clean=False,
            )
            check(
                clean,
                f"{table}: rows that change after a row with a cursor value {label} in the future was synced are found"
                + ("" if clean else f" ({len(diffs[0].stale)} stale)"),
            )
        saved = (await connector.positions())["table:public.future_local"]["state"][
            "cursor"
        ]["value"]
        check(
            saved
            < str(
                await admin.fetchval(
                    "SELECT (now() AT TIME ZONE 'UTC') + interval '1 minute'"
                )
            ),
            f"future_local: the saved cursor ({saved}) is not the value two days in the future",
        )
        await owner.execute(
            "UPDATE future_local SET v = 'from a clock that could be right', u = localtimestamp + interval '2 hours' WHERE k = 2"
        )
        await incremental(
            "future_local: one row two hours in the future", ["future_local"]
        )
        await owner.execute(
            "UPDATE future_local SET v = 'after the row two hours ahead', u = DEFAULT WHERE k BETWEEN 21 AND 29"
        )
        clean, diffs = await incremental(
            "future_local: rows changed after a value two hours ahead was synced",
            ["future_local"],
            expect_clean=False,
        )
        saved = (await connector.positions())["table:public.future_local"]["state"][
            "cursor"
        ]["value"]
        check(
            not clean
            and saved
            < str(
                await admin.fetchval(
                    "SELECT (now() AT TIME ZONE 'UTC') + interval '14 hours 1 minute'"
                )
            ),
            f"documented limit: without a time zone the saved cursor ({saved}) is at most 14 hours ahead of UTC, rows that change until then are missed ({len(diffs[0].stale)} stale)",
        )
        await owner.execute(
            "UPDATE future SET v = 'forever', u = 'infinity' WHERE k = 2"
        )
        await incremental("one row with infinity", ["future"], allow=("stale",))
        await owner.execute(
            "UPDATE future SET v = 'after infinity', u = DEFAULT WHERE k BETWEEN 30 AND 40"
        )
        clean, diffs = await incremental(
            "rows changed after infinity was synced", ["future"], expect_clean=False
        )
        check(
            clean,
            "rows that change after a row with cursor value infinity was synced are found"
            + ("" if clean else f" ({len(diffs[0].stale)} stale)"),
        )
        await owner.execute(
            "UPDATE floats SET v = 'not a number', u = 'NaN' WHERE k = 1"
        )
        await incremental("one row with NaN", ["floats"], allow=("stale",))
        await owner.execute(
            "UPDATE floats SET v = 'after NaN', u = DEFAULT WHERE k BETWEEN 30 AND 40"
        )
        clean, diffs = await incremental(
            "rows changed after NaN was synced", ["floats"], expect_clean=False
        )
        check(
            clean,
            "rows that change after a row with cursor value NaN was synced are found"
            + ("" if clean else f" ({len(diffs[0].stale)} stale)"),
        )

    @step
    async def session_settings():
        section("Time zone and date style of the role change between syncs")
        await incremental("before", ["ties", "ties_c", "dates"], allow=("stale",))
        for timezone, datestyle in (
            ("Asia/Tokyo", "SQL, DMY"),
            ("America/Los_Angeles", "German, DMY"),
            ("UTC", "Postgres, MDY"),
            ("Europe/Amsterdam", "ISO, MDY"),
        ):
            await admin.execute(
                f"ALTER ROLE {CONN_USER} SET timezone = '{timezone}'; ALTER ROLE {CONN_USER} SET datestyle = '{datestyle}'"
            )
            await owner.execute(
                "UPDATE ties SET v = $1, u = clock_timestamp() WHERE k % 50 = 0",
                f"tz {timezone}",
            )
            await admin.execute(
                "UPDATE ties_c SET v = $1, u = (clock_timestamp() AT TIME ZONE 'Europe/Amsterdam') WHERE seq % 50 = 0",
                f"tz {timezone}",
            )
            doc = await connector.sync("incremental", expect=None)
            check(
                doc["status"] == "completed",
                f"incremental sync with timezone {timezone} and datestyle '{datestyle}' completes"
                + (
                    ""
                    if doc["status"] == "completed"
                    else f": {str(doc.get('error'))[:300]}"
                ),
            )
            clean, diffs = await connector.oracle(
                admin,
                [T["ties"], T["ties_c"]],
                allow=("orphans",),
                label=timezone,
                quiet=True,
            )
            check(
                clean,
                f"timezone {timezone}, datestyle '{datestyle}': index equals PostgreSQL"
                + (
                    ""
                    if clean
                    else f" ({[str(d)[:200] for d in diffs if not d.clean]})"
                ),
            )
        await admin.execute(
            f"ALTER ROLE {CONN_USER} RESET timezone; ALTER ROLE {CONN_USER} RESET datestyle"
        )

    @step
    async def cursor_changed():
        section("Another cursor column, then advanced rules")
        selection = {name: ("incremental", CURSORS[name]) for name in T}
        selection["versioned"] = ("incremental", "k")
        await connector.select(selection)
        await owner.execute(
            "UPDATE versioned SET v = 'changed before the cursor column changed' WHERE k = 5"
        )
        await incremental(
            "first incremental sync with the new cursor column reads the whole table",
            ["versioned"],
        )
        rule = [
            {"tables": ["versioned"], "query": "SELECT * FROM versioned WHERE k < 100"}
        ]
        await connector.set_rules(advanced={"value": rule} if False else rule)
        await asyncio.sleep(3)
        await owner.execute("UPDATE versioned SET v = 'rules' WHERE k = 6")
        doc = await connector.sync("incremental", expect=None)
        log(
            f"incremental sync with advanced rules: {doc['status']}, indexed {doc['indexed_document_count']}, error {str(doc.get('error'))[:200]}"
        )
        check(
            doc["status"] == "completed"
            and doc["indexed_document_count"] == 0
            and doc["deleted_document_count"] == 0,
            "documented: an incremental sync with advanced rules reads nothing and deletes nothing",
        )
        await connector.set_rules()

    try:
        await connector.configure()
        await connector.select({name: ("incremental", CURSORS[name]) for name in T})
        await connector.sync("full")
        await connector.expect_clean(admin, list(T.values()), "full sync")
        for name, function in steps.items():
            if not ONLY or name in ONLY:
                await function()
        await connector.sync("full")
        await connector.expect_clean(admin, list(T.values()), "full sync at the end")
    finally:
        await admin.execute(
            f"ALTER ROLE {CONN_USER} RESET timezone; ALTER ROLE {CONN_USER} RESET datestyle"
        )
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
