#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 4: schema changes while streaming. Columns added, dropped, renamed and retyped, also read late,
tables added to and removed from the selection, TRUNCATE, RENAME TABLE, DROP TABLE and a changed primary key.

python s4.py [step ...]     steps: columns late selection truncate rename drop key
"""

import asyncio
import sys

from elasticsearch import NotFoundError
from h import be, sqlh
from sqlh import Rig, check, es, log, section

ONLY = sys.argv[1:]
EXTRA = [
    f"CREATE TABLE {name} (k int NOT NULL PRIMARY KEY, {be.columns})"
    for name in ("trunc", "renamed", "dropped", "rekeyed")
] + [
    f"INSERT INTO {name} (k) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 200) SELECT n FROM s"
    for name in ("trunc", "renamed", "dropped", "rekeyed")
]
ODD = ["trunc", "renamed", "dropped", "rekeyed"]
# The table whose columns change. The writers leave its rows alone.
WIDE = [
    f"CREATE TABLE wide (k int NOT NULL PRIMARY KEY, {be.columns}, pad varchar(300) DEFAULT 'p')",
    "INSERT INTO wide (k) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 200) SELECT n FROM s",
]


async def main():
    rig = Rig(be, "ddl", extra_ddl=[*EXTRA, *WIDE], extra_tables=[*ODD, "wide"])
    await rig.start()
    connector, db = rig.connector, rig.db
    full_syncs = 1
    metadata = await db.fetchval("SELECT @@global.binlog_row_metadata")
    log(f"binlog_row_metadata is {metadata}")

    async def doc(table, key):
        try:
            return (await es.get(index=connector.index, id=f"{table}_{key}"))["_source"]
        except NotFoundError:
            return None

    async def fields(label, table, key, present=(), absent=(), values=None):
        await es.indices.refresh(index=connector.index)
        source = await doc(table, key) or {}
        ok = all(name in source for name in present) and not any(
            name in source for name in absent
        )
        ok = ok and all(
            source.get(name) == value for name, value in (values or {}).items()
        )
        check(
            ok,
            f"{label}: document {table}_{key} has {list(present)}, not {list(absent)}"
            + (f", with {values}" if values else "")
            + (
                ""
                if ok
                else f" (has {sorted(k for k in source if not k.startswith('_'))}, { ({n: source.get(n) for n in values or {}}) })"
            ),
        )

    async def resync(label, table, statement, repair=(), selection=None):
        """A statement the stream can't follow asks for a full sync of that table, and the others continue."""
        nonlocal full_syncs
        for one in [statement] if isinstance(statement, str) else statement:
            await db.execute(one)
        try:
            await sqlh.wait_for(
                f"the stream of '{table}' to wait for a full sync",
                lambda: _pending(connector, be.stream(table)),
                300,
            )
        except TimeoutError:
            pass
        error = await connector.streaming_error()
        pending = await connector.pending_streams()
        check(
            pending == [be.stream(table)],
            f"{label}: the stream of '{table}' alone waits for a full sync (waiting: {pending}, error: {str(error)[:300]})",
        )
        await rig.write(rounds=5)

        async def _running():
            job = await connector.streaming_job()
            return job["status"] == "in_progress"

        try:
            await sqlh.wait_for("the job to follow the other tables", _running, 120)
            await rig.clean(
                f"{label}: the other tables are followed meanwhile", timeout=240
            )
        except TimeoutError:
            check(False, f"{label}: the job follows the other tables after its restart")
        for statement in repair:
            await db.execute(statement)
        if selection is not None:
            await connector.select(dict.fromkeys(selection, "streaming"))
        full_syncs += 1
        await connector.sync("full", timeout=1800)
        await rig.streaming_recovers(f"{label}: after the full sync")

    async def clean(label):
        await rig.clean(label, [*sqlh.STREAMED, "wide"], timeout=240)

    try:
        await rig.first_sync()
        # With file positions the stream first reads the last transactions before the full sync again. A column change in that time is one that is read late.
        await rig.write(rounds=3)
        await clean("before the schema changes")
        await sqlh.wait_for(
            "the stream to pass the position of the full sync",
            connector.position,
            120,
        )

        if not ONLY or "columns" in ONLY:
            section(
                "Columns are added, dropped, renamed and retyped while the stream is up to date"
            )
            await db.execute(
                "ALTER TABLE wide ADD COLUMN extra int DEFAULT 7, ADD COLUMN first_note varchar(50) AFTER k"
            )
            await db.execute(
                "UPDATE wide SET v = 'after add', extra = 8, first_note = 'note' WHERE k = 10"
            )
            await db.execute(
                "INSERT INTO wide (k, v, extra) VALUES (900001, 'new after add', 9)"
            )
            await clean("columns added")
            await fields(
                "added",
                "wide",
                10,
                present=["extra", "first_note"],
                values={"extra": 8, "first_note": "note"},
            )
            await fields(
                "added", "wide", 900001, values={"extra": 9, "first_note": None}
            )
            await fields(
                "a row that did not change", "wide", 11, absent=["extra", "first_note"]
            )

            await db.execute("ALTER TABLE wide DROP COLUMN pad")
            await db.execute("UPDATE wide SET v = 'after drop' WHERE k = 12")
            await clean("column dropped")
            await fields("dropped", "wide", 12, present=["extra"], absent=["pad"])
            await fields("a row that did not change", "wide", 13, present=["pad"])

            await db.execute("ALTER TABLE wide RENAME COLUMN extra TO renamed_extra")
            await db.execute(
                "UPDATE wide SET v = 'after rename', renamed_extra = 11 WHERE k = 14"
            )
            await clean("column renamed")
            await fields(
                "renamed",
                "wide",
                14,
                present=["renamed_extra"],
                absent=["extra"],
                values={"renamed_extra": 11},
            )

            await db.execute(
                "ALTER TABLE wide MODIFY renamed_extra bigint, MODIFY v varchar(500)"
            )
            await db.execute(
                "UPDATE wide SET v = REPEAT('w', 400), renamed_extra = 5000000000 WHERE k = 15"
            )
            await clean("columns retyped")
            await fields("retyped", "wide", 15, values={"renamed_extra": 5000000000})
            await db.execute(
                "ALTER TABLE orders ADD COLUMN note varchar(20) DEFAULT 'n', ALGORITHM=INSTANT"
            )
            await db.execute("ALTER TABLE orders DROP COLUMN note, ALGORITHM=INSTANT")
            await db.execute(
                "ALTER TABLE orders ADD COLUMN amount decimal(10, 2) DEFAULT 1.5"
            )
            await rig.write(rounds=10)
            await clean("after the column changes, 10 transactions")
            job = await connector.streaming_job()
            check(
                job["status"] == "in_progress"
                and not await connector.pending_streams(),
                "the column changes needed no full sync",
            )

        if not ONLY or "late" in ONLY:
            section(
                "Column changes that are read late: made while the service is stopped, with changes before and after them"
            )
            rig.service.stop()
            await db.execute(
                "UPDATE wide SET v = 'before late change' WHERE k BETWEEN 20 AND 29"
            )
            await db.execute("ALTER TABLE wide ADD COLUMN late_one int DEFAULT 1")
            await db.execute(
                "UPDATE wide SET v = 'between', late_one = 2 WHERE k BETWEEN 25 AND 34"
            )
            await db.execute(
                "ALTER TABLE wide ADD COLUMN late_two varchar(20) DEFAULT 'x', DROP COLUMN late_one"
            )
            await db.execute(
                "UPDATE wide SET v = 'after late change', late_two = 'y' WHERE k BETWEEN 30 AND 39"
            )
            await rig.write(rounds=5)
            rig.service.start()
            if metadata == "FULL":
                await rig.streaming_recovers("column changes read late")
            else:
                # Without column names in the changes the types of the table as it is now do not line up with the older changes.
                try:
                    await sqlh.wait_for(
                        "the stream of 'wide' to wait for a full sync",
                        lambda: _pending(connector, be.stream("wide")),
                        180,
                    )
                except TimeoutError:
                    pass
                pending = await connector.pending_streams()
                check(
                    pending == [be.stream("wide")],
                    f"binlog_row_metadata={metadata}: the table whose columns changed asks for a full sync, the others are followed (waiting: {pending}, error: {str(await connector.streaming_error())[:300]})",
                )
                full_syncs += 1
                await connector.sync("full", timeout=1800)
                await rig.streaming_recovers(
                    "after the full sync of the late column changes"
                )
            await clean("column changes read late")
            await fields(
                "read late",
                "wide",
                35,
                present=["late_two"],
                absent=["late_one"],
                values={"late_two": "y"},
            )

        if not ONLY or "selection" in ONLY:
            section("A table is added to the selection, and another one is taken out")
            await db.execute(
                f"CREATE TABLE added (k int NOT NULL PRIMARY KEY, {be.columns})"
            )
            await db.execute("INSERT INTO added (k) VALUES (1), (2), (3)")
            streamed = [*sqlh.EVERY, *ODD, "wide"]
            await connector.select(dict.fromkeys([*streamed, "added"], "streaming"))

            async def _waits():
                return be.stream("added") in await connector.pending_streams()

            await sqlh.wait_for("the new table to wait for a snapshot", _waits, 120)
            await rig.write(rounds=5)
            await db.execute("INSERT INTO added (k) VALUES (4)")
            job = await sqlh.wait_for(
                "the job to run with the other tables",
                lambda: _in_progress(connector),
                180,
            )
            await rig.clean(
                "the other tables keep streaming while the new one waits", timeout=240
            )
            position = job.get("position")
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers("after the full sync for the new table")
            await db.execute("INSERT INTO added (k) VALUES (5)")
            await db.execute("UPDATE added SET v = 'streamed' WHERE k = 1")
            await rig.clean(
                "the new table is streamed after a full sync",
                [*sqlh.STREAMED, "added"],
                timeout=240,
            )
            log(f"position before the full sync: {position}")

            await connector.select(
                dict.fromkeys(
                    [name for name in [*streamed, "added"] if name != "tags"],
                    "streaming",
                )
            )

            async def _removed():
                job = await connector.streaming_job()
                return (
                    be.stream("tags") not in job["streams"]
                    and job["status"] == "in_progress"
                )

            await sqlh.wait_for("the entry of the removed table to go", _removed, 180)
            await db.execute(
                "UPDATE tags SET v = 'not streamed anymore' WHERE code LIKE 'tag-%'"
            )
            await rig.write(rounds=5)
            await rig.clean(
                "the other tables after one was taken out",
                ["items", "orders", "blobs", "added"],
                timeout=240,
            )
            await es.indices.refresh(index=connector.index)
            found = (
                await es.count(
                    index=connector.index,
                    query={"match_phrase": {"v": "not streamed anymore"}},
                )
            )["count"]
            check(
                found == 0,
                f"changes of the table that was taken out are not indexed ({found})",
            )
            await connector.select(dict.fromkeys([*streamed, "added"], "streaming"))
            await sqlh.wait_for(
                "the table to wait for a snapshot again",
                lambda: _pending(connector, be.stream("tags")),
                120,
            )
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers("after the table was selected again")
            await rig.clean("selected again and read by a full sync", timeout=240)

        if not ONLY or "truncate" in ONLY:
            section("TRUNCATE of a followed table")
            await resync(
                "TRUNCATE",
                "trunc",
                "TRUNCATE TABLE trunc",
                ["INSERT INTO trunc (k) VALUES (1), (2)"],
            )
            await db.execute("INSERT INTO trunc (k) VALUES (3)")
            await rig.clean(
                "after TRUNCATE and a full sync", [*sqlh.STREAMED, "trunc"], timeout=240
            )

        if not ONLY or "rename" in ONLY:
            section("RENAME TABLE of a followed table")
            await resync(
                "RENAME TABLE",
                "renamed",
                "RENAME TABLE renamed TO renamed_away",
                ["RENAME TABLE renamed_away TO renamed"],
            )
            await db.execute("UPDATE renamed SET v = 'back' WHERE k < 10")
            await rig.clean(
                "after RENAME TABLE and a full sync",
                [*sqlh.STREAMED, "renamed"],
                timeout=240,
            )

        if not ONLY or "key" in ONLY:
            section("The primary key of a followed table changes")
            await resync(
                "changed primary key",
                "rekeyed",
                [
                    "ALTER TABLE rekeyed DROP PRIMARY KEY, ADD PRIMARY KEY (k, rid)",
                    # The reader compares the key when a change of the table arrives.
                    "UPDATE rekeyed SET v = 'after the key change' WHERE k = 1",
                ],
            )
            await db.execute("UPDATE rekeyed SET v = 'rekeyed' WHERE k < 10")
            table = sqlh.tables(be, ["rekeyed"])[0]
            table.key = ["k", "rid"]
            await connector.expect_clean(
                db,
                [table],
                "after the key change and a full sync",
                allow=("orphans",),
                timeout=240,
            )

        if not ONLY or "drop" in ONLY:
            section("DROP TABLE of a followed table")
            # A table that is gone is taken out of the selection, or its stream waits for a snapshot forever.
            selected = [
                entry["name"].removeprefix("table:")
                for entry in (await connector.raw())["selected_streams"]
                if entry["name"] != be.stream("dropped")
            ]
            await resync(
                "DROP TABLE", "dropped", "DROP TABLE dropped", selection=selected
            )
            await es.indices.refresh(index=connector.index)
            found = (
                await es.count(
                    index=connector.index,
                    query={"term": {"_sync_stream": be.stream("dropped")}},
                )
            )["count"]
            check(
                found == 0,
                f"the full sync removed the documents of the dropped table ({found})",
            )
            await rig.write(rounds=5)
            await rig.clean("after DROP TABLE and a full sync", timeout=240)

        rig.check_monitor("schema changes")
        await connector.one_streaming_job("schema changes")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the scenario did not ask for ({found} of {full_syncs})",
        )
    finally:
        await rig.stop()


async def _in_progress(connector):
    job = await connector.streaming_job()
    return job if job and job["status"] == "in_progress" else None


async def _pending(connector, stream):
    return stream in await connector.pending_streams()


asyncio.run(sqlh.run(main, "mysql.s4"))
