#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 4: schema changes while streaming. A column added, dropped, renamed and retyped,
a table added to and removed from the selection, a table dropped.

python s4.py [step ...]     steps: add drop retype rename selection droptable
"""

import asyncio
import sys

from elasticsearch import NotFoundError
from h import be, sqlh
from sqlh import Rig, check, es, section

ONLY = sys.argv[1:]
EXTRA = [
    f"CREATE TABLE gone (k int NOT NULL PRIMARY KEY, {be.columns})",
    "INSERT INTO gone (k) SELECT TOP (200) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects",
    # The table whose columns change. The writers leave its rows alone.
    f"CREATE TABLE wide (k int NOT NULL PRIMARY KEY, {be.columns}, pad varchar(300) NULL, note nvarchar(40) NULL)",
    "INSERT INTO wide (k, pad) SELECT TOP (200) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 'p' FROM sys.all_objects",
]


async def main():
    rig = Rig(be, "ddl", extra_ddl=EXTRA, extra_tables=["gone", "wide"])
    await rig.start()
    connector, db = rig.connector, rig.db
    full_syncs = 1

    async def fields(label, table, key, present=(), absent=(), values=None):
        await es.indices.refresh(index=connector.index)
        try:
            source = (
                await es.get(
                    index=connector.index, id=f"{rig.database}_dbo_{table}_{key}"
                )
            )["_source"]
        except NotFoundError:
            source = {}
        name = lambda column: be.field(table, column)  # noqa: E731
        ok = all(name(c) in source for c in present) and not any(
            name(c) in source for c in absent
        )
        ok = ok and all(
            source.get(name(c)) == value for c, value in (values or {}).items()
        )
        check(
            ok,
            f"{label}: document of {table} {key} has {list(present)}, not {list(absent)}"
            + (f", with {values}" if values else "")
            + (
                ""
                if ok
                else f" (has {sorted(k for k in source if not k.startswith('_'))}, { ({c: source.get(name(c)) for c in values or {}}) })"
            ),
        )

    async def still_streams(label):
        job = await connector.streaming_job()
        check(
            job["status"] == "in_progress" and not await connector.pending_streams(),
            f"{label}: the stream continues without a full sync ({job['status']}, {str(await connector.streaming_error())[:200]})",
        )

    async def clean(label):
        await rig.clean(label, [*sqlh.STREAMED, "wide"], timeout=300)

    try:
        await rig.first_sync()

        if not ONLY or "add" in ONLY:
            section(
                "A column is added: indexed as null with a warning until a second capture instance exists"
            )
            await db.execute(
                "ALTER TABLE wide ADD extra int NULL DEFAULT 7 WITH VALUES"
            )
            await db.execute("UPDATE wide SET v = N'after add', extra = 8 WHERE k = 10")
            await rig.write(rounds=3)
            await clean("column added")
            await fields("added", "wide", 10, present=["extra"], values={"extra": None})
            await fields("a row that did not change", "wide", 11, absent=["extra"])
            check(
                bool(rig.service.grep("does not capture 'extra'")),
                "the service warns that the capture instance lacks the column",
            )
            await still_streams("column added")
            await be.enable_table(db, "wide", "dbo_wide_v2")
            await db.execute(
                "UPDATE wide SET v = N'second instance', extra = 9 WHERE k = 10"
            )
            await rig.write(rounds=3)
            await clean("second capture instance")
            await fields(
                "after the second capture instance", "wide", 10, values={"extra": 9}
            )
            check(
                bool(
                    rig.service.grep("is now read from capture instance 'dbo_wide_v2'")
                ),
                "the service logs the switch to the new capture instance",
            )
            await db.execute(
                "EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'wide', @capture_instance = N'dbo_wide'"
            )
            await db.execute(
                "UPDATE wide SET v = N'first instance dropped' WHERE k = 14"
            )
            await rig.write(rounds=3)
            await clean("first capture instance dropped")
            await still_streams("capture instance replaced")

        if not ONLY or "drop" in ONLY:
            section("A column is dropped: left out of the documents the stream writes")
            await db.execute("ALTER TABLE wide DROP COLUMN pad")
            await db.execute("UPDATE wide SET v = N'after drop' WHERE k = 12")
            await rig.write(rounds=3)
            await clean("column dropped")
            await fields("dropped", "wide", 12, absent=["pad"])
            await fields("a row that did not change", "wide", 13, present=["pad"])
            await still_streams("column dropped")

        if not ONLY or "retype" in ONLY:
            section("The type of a column changes")
            await db.execute("ALTER TABLE wide ALTER COLUMN note nvarchar(400) NULL")
            await db.execute(
                "UPDATE wide SET v = N'retyped', note = REPLICATE(N'w', 300) WHERE k = 15"
            )
            await rig.write(rounds=3)
            await clean("column retyped")
            await fields("retyped", "wide", 15, values={"note": "w" * 300})
            await still_streams("column retyped")

        if not ONLY or "rename" in ONLY:
            section(
                "A column is renamed, which SQL Server refuses while the table has a capture instance"
            )
            try:
                await db.execute("EXEC sp_rename 'dbo.wide.note', 'remark', 'COLUMN'")
                refused = None
            except Exception as e:
                refused = str(e)
            check(
                refused is not None and "REPLICATED" in refused,
                f"SQL Server refuses to rename a captured column ({str(refused)[:200]})",
            )
            await db.execute(
                "EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'wide', @capture_instance = N'all'"
            )
            await db.execute("EXEC sp_rename 'dbo.wide.note', 'remark', 'COLUMN'")
            await be.enable_table(db, "wide")
            await db.execute(
                "UPDATE wide SET v = N'after rename', remark = N'r' WHERE k = 16"
            )
            await rig.write(rounds=3)
            error = await connector.wait_streaming_error("table:dbo.wide", 300)
            pending = await connector.pending_streams()
            check(
                error is not None and pending == [be.stream("wide")],
                f"without its capture instances the table needs a full sync (waiting: {pending}, error: {str(error or await connector.streaming_error())[:300]})",
            )
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers("after the rename and a full sync")
            await db.execute(
                "UPDATE wide SET v = N'streamed again', remark = N's' WHERE k = 17"
            )
            await clean("after the rename and a full sync")
            await fields(
                "renamed",
                "wide",
                17,
                present=["remark"],
                absent=["note"],
                values={"remark": "s"},
            )

        if not ONLY or "selection" in ONLY:
            section("A table is added to the selection, and another one is taken out")
            await db.execute(
                f"CREATE TABLE added (k int NOT NULL PRIMARY KEY, {be.columns})"
            )
            await db.execute("INSERT INTO added (k) VALUES (1), (2), (3)")
            await be.enable_table(db, "added")
            streamed = [*sqlh.EVERY, "gone", "wide"]
            await connector.select(dict.fromkeys([*streamed, "added"], "streaming"))

            async def _waits():
                return be.stream("added") in await connector.pending_streams()

            await sqlh.wait_for("the new table to wait for a snapshot", _waits, 180)
            await rig.write(rounds=5)
            await db.execute("INSERT INTO added (k) VALUES (4)")

            async def _running():
                job = await connector.streaming_job()
                return job["status"] == "in_progress"

            await sqlh.wait_for("the job to run with the other tables", _running, 240)
            await rig.clean(
                "the other tables keep streaming while the new one waits", timeout=300
            )
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers("after the full sync for the new table")
            await db.execute("INSERT INTO added (k) VALUES (5)")
            await db.execute("UPDATE added SET v = N'streamed' WHERE k = 1")
            await rig.clean(
                "the new table is streamed after a full sync",
                [*sqlh.STREAMED, "added"],
                timeout=300,
            )

            await connector.select(
                dict.fromkeys(
                    [name for name in [*streamed, "added"] if name != "blobs"],
                    "streaming",
                )
            )

            async def _removed():
                job = await connector.streaming_job()
                return (
                    be.stream("blobs") not in job["streams"]
                    and job["status"] == "in_progress"
                )

            await sqlh.wait_for("the entry of the removed table to go", _removed, 240)
            await db.execute("UPDATE blobs SET v = N'not streamed anymore'")
            await rig.write(rounds=5)
            await rig.clean(
                "the other tables after one was taken out",
                ["items", "orders", "tags", "added"],
                timeout=300,
            )
            await es.indices.refresh(index=connector.index)
            found = (
                await es.count(
                    index=connector.index,
                    query={
                        "match_phrase": {be.field("blobs", "v"): "not streamed anymore"}
                    },
                )
            )["count"]
            check(
                found < 20,
                f"changes of the table that was taken out are not indexed, the writers' rows aside ({found})",
            )

        if not ONLY or "droptable" in ONLY:
            section("A streamed table is dropped")
            await db.execute(
                "EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'gone', @capture_instance = N'all'"
            )
            await db.execute("DROP TABLE gone")
            await rig.write(rounds=3)
            error = await connector.wait_streaming_error("full sync", 240)
            pending = await connector.pending_streams()
            check(
                error is not None and be.stream("gone") in pending,
                f"the job asks for a full sync of the dropped table (waiting: {pending}, error: {str(error or await connector.streaming_error())[:300]})",
            )
            selected = [
                name
                for name in [*sqlh.EVERY, "added", "wide"]
                if name != "blobs" or ONLY
            ]
            await connector.select(dict.fromkeys(selected, "streaming"))
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers("after the dropped table and a full sync")
            await es.indices.refresh(index=connector.index)
            found = (
                await es.count(
                    index=connector.index,
                    query={"term": {"_sync_stream": be.stream("gone")}},
                )
            )["count"]
            check(
                found == 0,
                f"the full sync removed the documents of the dropped table ({found})",
            )
            await rig.write(rounds=3)
            await rig.clean(
                "after the dropped table", ["items", "orders", "tags"], timeout=300
            )

        rig.check_monitor("schema changes")
        await connector.one_streaming_job("schema changes")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the scenario did not ask for ({found} of {full_syncs})",
        )
    finally:
        await rig.stop()


asyncio.run(sqlh.run(main, "mssql.s4"))
