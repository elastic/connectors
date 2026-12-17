#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 1, data shapes: every table shape through full, incremental and streaming syncs.

python s1.py <tier> [phase ...]     tiers: types names coll     phases: full inc stream
"""

import asyncio
import sys

import asyncpg
import shapes
from h import (
    CONN_PASSWORD,
    CONN_USER,
    SUFFIX,
    Connector,
    Service,
    check,
    dsn,
    fresh_database,
    log,
    run,
    section,
    wait_for,
)

TIER = sys.argv[1]
PHASES = sys.argv[2:] or ["full", "inc", "stream"]
TIERS = {
    "types": shapes.KEY_TYPES + shapes.COMPOSITE + shapes.IDENTITY + shapes.NO_KEY,
    "names": shapes.NAMES,
    "coll": shapes.COLLISION,
}


async def collision(connector, admin, tables):
    """Tables whose ids can collide are refused in every sync mode, and sync when they do not share an index."""
    section("Two tables whose document ids can collide")
    for job_type in ("full", "incremental"):
        doc = await connector.sync(job_type, expect="error")
        error = str(doc.get("error"))
        check(
            "DocumentIdCollisionError" in error
            and "'user'" in error
            and "'user_role'" in error,
            f"the {job_type} sync names both tables: {error[:160]}",
        )
    check(
        not await connector.index_docs([]),
        "nothing was indexed by the refused syncs",
    )
    await connector.select({"user": "streaming", "user_role": "streaming"})
    doc = await connector.sync("full", expect="error")
    check(
        not await admin.fetch(
            "SELECT 1 FROM pg_replication_slots WHERE database = current_database()"
        )
        and not await admin.fetch("SELECT 1 FROM pg_publication"),
        "the refused full sync of streamed tables created no slot and no publication",
    )
    by_name = {table.name: table for table in tables}
    await connector.select({"user": "streaming"})
    await connector.sync("full")
    await connector.expect_clean(
        admin, [by_name["user"]], "one of the two tables alone"
    )
    await connector.start_streaming()
    await connector.select({"user": "streaming", "user_role": "full"})
    doc = await connector.sync("full", expect="error")
    check(
        "DocumentIdCollisionError" in str(doc.get("error")),
        "the full sync of the selection whose ids can collide is refused while the first table is streamed",
    )
    await connector.expect_clean(
        admin, [by_name["user"]], "nothing was lost by the refused full sync"
    )
    # A streaming job reads the selection when it is claimed, and a changed setting makes it be claimed again.
    await connector.reconfigure(fetch_size=4)

    async def _failed():
        return [
            job
            for job in await connector.jobs("streaming", ("error",))
            if "DocumentIdCollisionError" in str(job.get("error"))
        ]

    failed = await wait_for(
        "the streaming job to refuse the second table", _failed, 180
    )
    check(bool(failed), "a streaming job refuses a selection whose ids can collide")
    await connector.stop_streaming()
    await connector.expect_clean(
        admin, [by_name["user"]], "nothing was lost when the selection was refused"
    )
    other = Connector(
        f"{connector.cid.removesuffix(SUFFIX)}-b", connector.database, fetch_size=3
    )
    await other.create()
    return other


async def main():
    db = f"shp_{TIER}"
    cid = f"pgh-s1-{TIER}"
    admin = await fresh_database(db)
    await admin.execute(
        "CREATE EXTENSION IF NOT EXISTS citext; CREATE EXTENSION IF NOT EXISTS hstore"
    )
    owner = await asyncpg.create_pool(
        dsn(db, CONN_USER, CONN_PASSWORD), min_size=1, max_size=4
    )
    await owner.execute(shapes.SETUP_TYPES)
    all_shapes = await shapes.create(owner, TIERS[TIER])
    tables = [s.table() for s in all_shapes]
    log(f"created {len(all_shapes)} tables in database {db}")

    connector = Connector(cid, db, fetch_size=3)
    await connector.create()
    service = Service(
        f"s1-{TIER}", [cid, f"{cid}-b"] if TIER == "coll" else [cid]
    ).start()
    try:
        await connector.configure()
        if TIER == "coll":
            other = await collision(connector, admin, tables)
            await other.configure()
            await connector.select({"user": "full"})
            await other.select({"user_role": "full"})
            await connector.sync("full")
            await other.sync("full")
            by_name = {table.name: table for table in tables}
            await connector.expect_clean(
                admin, [by_name["user"]], "table user in its own index"
            )
            await other.expect_clean(
                admin, [by_name["user_role"]], "table user_role in its own index"
            )
            return

        if "full" in PHASES:
            section("Full sync of every shape, pages of 3 rows")
            await connector.sync("full")
            await connector.expect_clean(admin, tables, "after the first full sync")
            await shapes.mutate(owner, all_shapes)
            await connector.sync("full")
            await connector.expect_clean(
                admin,
                tables,
                "full sync after updates, inserts, key updates and deletes",
            )
            await shapes.mutate(owner, all_shapes)
            await connector.sync("full")
            await connector.expect_clean(
                admin, tables, "full sync after the second round of changes"
            )

        if "inc" in PHASES:
            section("Incremental sync with cursor column u")
            await connector.reconfigure(cursor_column="u", cursor_overlap=0)
            await asyncio.sleep(3)
            await connector.sync("full")
            await connector.expect_clean(
                admin, tables, "full sync before the incremental syncs"
            )
            await shapes.mutate(
                owner, all_shapes, deletes=False, key_updates=False, special=False
            )
            await connector.sync("incremental")
            await connector.expect_clean(
                admin, tables, "incremental sync after updates and inserts"
            )
            await shapes.mutate(
                owner, all_shapes, deletes=False, key_updates=False, special=False
            )
            await connector.sync("incremental")
            await connector.expect_clean(admin, tables, "second incremental sync")
            await shapes.mutate(owner, all_shapes)
            await connector.sync("incremental")
            await connector.expect_clean(
                admin,
                tables,
                "incremental sync after deletes and key updates (old documents stay by design)",
                allow=("resurrected", "duplicate"),
            )
            await connector.sync("full")
            await connector.expect_clean(
                admin, tables, "full sync after the incremental syncs"
            )
            await connector.reconfigure(cursor_column="")

        if "stream" in PHASES:
            section("Streaming")

            async def _catalog():
                doc = await connector.raw()
                return (doc.get("catalog") or {}).get("streams")

            catalog = await wait_for("catalog", _catalog, 400)
            modes = {s["name"]: s["supported_sync_modes"] for s in catalog}
            streamed, selection = [], {}
            for shape in all_shapes:
                stream = shape.table().stream
                offered = "streaming" in modes.get(stream, [])
                if shape.synced:
                    check(stream in modes, f"catalog contains {stream}")
                else:
                    check(
                        stream not in modes,
                        f"catalog does not contain {stream}, a table without primary key",
                    )
                    continue
                check(
                    offered == shape.streamable,
                    f"{stream}: streaming {'offered' if shape.streamable else 'not offered'}",
                )
                if offered:
                    streamed.append(shape)
                    selection[shape.name] = "streaming"
                else:
                    selection[shape.name] = "full"
            await connector.select(selection)
            await connector.sync("full")
            await connector.expect_clean(
                admin, tables, "full sync that prepares streaming"
            )
            await connector.start_streaming()
            streamed_tables = [s.table() for s in streamed]
            for round_ in range(1, 5):
                await shapes.mutate(owner, streamed)
                await connector.expect_clean(
                    admin,
                    streamed_tables,
                    f"streaming, round {round_} of changes",
                    allow=("orphans",),
                    timeout=60,
                )
            jobs = await connector.jobs("streaming")
            check(
                len(jobs) == 1 and jobs[0]["status"] == "in_progress",
                f"one streaming job ran throughout ({[(j['status'], str(j.get('error'))[:200]) for j in jobs]})",
            )
            await connector.stop_streaming()
            await connector.sync("full")
            await connector.expect_clean(admin, tables, "full sync after streaming")
    finally:
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
