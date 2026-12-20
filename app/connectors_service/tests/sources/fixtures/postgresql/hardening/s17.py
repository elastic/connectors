#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 17: a streamed table the user may not read while the catalog is discovered again.

PGH_FAULT_PORT=19519 python s17.py [brief] [long]
"""

import asyncio
import re
import sys

from f import Rig
from h import CONN_USER, check, log, run, section, wait_for

ONLY = sys.argv[1:]
INTERVAL = 10
DISCOVERIES = 3
ORDERS = "table:public.orders"


async def main():
    rig = Rig(
        "catalog",
        service_extra=f"  catalog_discovery_interval: {INTERVAL}\n"
        f"  catalog_missing_stream_discoveries: {DISCOVERIES}\n",
    )
    await rig.start()
    connector = rig.connector

    async def catalog_entry():
        catalog = (await connector.raw()).get("catalog") or {}
        entries = [s for s in catalog.get("streams") or [] if s["name"] == ORDERS]
        return (entries[0] if entries else None), catalog.get("discovered_at")

    async def state():
        job = await connector.streaming_job() or {}
        stream = (job.get("streams") or {}).get(ORDERS) or {}
        return {
            "selected": (await connector.raw()).get("selected_streams"),
            "definition": stream.get("definition"),
            "snapshot": stream.get("snapshot"),
            "start_position": stream.get("start_position"),
        }

    async def discovered_after(moment):
        entry, discovered_at = await catalog_entry()
        return (entry, discovered_at) if discovered_at != moment else None

    async def unreadable(label, before, write):
        """Takes SELECT on orders away from the connector user (it owns the table) and writes to it meanwhile."""
        await rig.admin.execute("ALTER TABLE orders OWNER TO postgres")
        await rig.admin.execute(
            f"UPDATE orders SET v = '{write}' WHERE seq % 50 = 0; "
            "INSERT INTO orders (tenant, seq) SELECT 'catalog', max(seq) + 1 FROM orders"
        )
        _, moment = await catalog_entry()
        entry, _ = await wait_for(
            "a discovery without orders",
            lambda: discovered_after(moment),
            timeout=INTERVAL * 6,
        )
        check(
            entry is not None
            and (entry.get("unreadable") or {}).get("missed_discoveries", 0) >= 1
            and bool(entry["unreadable"].get("last_seen_at"))
            and bool(entry["unreadable"].get("reason")),
            f"{label}: orders stays in the catalog as unreadable ({(entry or {}).get('unreadable')})",
        )
        check(
            (entry or {}).get("primary_key") == ["tenant", "seq"],
            f"{label}: the unreadable entry keeps its primary key",
        )
        check(
            await state() == before,
            f"{label}: selection, definition and snapshot of orders are unchanged ({await state()})",
        )

    async def readable(label, before):
        await rig.admin.execute(f"ALTER TABLE orders OWNER TO {CONN_USER}")
        _, moment = await catalog_entry()

        async def _listed():
            found = await discovered_after(moment)
            return found if found and found[0] is not None else None

        entry, _ = await wait_for(
            "a discovery with orders", _listed, timeout=INTERVAL * 6
        )
        check(
            "unreadable" not in entry,
            f"{label}: orders is readable again in the catalog",
        )
        await rig.owner.execute(
            "UPDATE orders SET v = 'readable again' WHERE seq % 70 = 0"
        )
        await rig.streaming_recovers(label)
        await rig.clean(f"{label}: nothing was lost without a full sync", timeout=180)
        after = await state()
        check(
            after == before,
            f"{label}: selection, definition and snapshot of orders are unchanged ({after})",
        )
        job = await connector.streaming_job() or {}
        # The reader fails while it may not read the table and starts again, which keeps the position.
        events = [
            event["reason"]
            for event in job.get("events") or []
            if re.search(
                r"orders (changed|selected|no longer selected)", event["reason"]
            )
        ]
        check(
            not events, f"{label}: the job never took orders for changed ({events[:3]})"
        )
        check(
            job.get("position") is not None,
            f"{label}: the job has its position ({job.get('position')})",
        )

    try:
        await rig.first_sync()
        await connector.wait_streaming()
        await wait_for("a catalog with orders", lambda: _first(catalog_entry))
        before = await state()
        check(
            before["snapshot"] == "done" and bool(before["definition"]),
            f"orders is streamed ({before})",
        )
        full_syncs = len(await connector.jobs("full"))

        if not ONLY or "brief" in ONLY:
            section("SELECT revoked for one discovery")
            await unreadable("one discovery", before, "revoked briefly")
            await readable("one discovery", before)

        if not ONLY or "long" in ONLY:
            section(f"SELECT revoked for more than {DISCOVERIES} discoveries")
            await unreadable("many discoveries", before, "revoked for long")
            await wait_for(
                "orders to leave the catalog",
                lambda: _gone(catalog_entry),
                timeout=INTERVAL * (DISCOVERIES + 4),
            )
            log(f"orders left the catalog after {DISCOVERIES} discoveries without it")
            check(
                await state() == before,
                f"many discoveries: the stream keeps its selection and its position without a catalog entry ({await state()})",
            )
            await readable("many discoveries", before)

        check(
            len(await connector.jobs("full")) == full_syncs,
            "no full sync ran after the first one",
        )
        await connector.one_streaming_job("at the end")
        rig.check_monitor("whole run")
    finally:
        await rig.admin.execute(f"ALTER TABLE orders OWNER TO {CONN_USER}")
        await rig.stop()


async def _first(catalog_entry):
    return (await catalog_entry())[0]


async def _gone(catalog_entry):
    entry, discovered_at = await catalog_entry()
    return discovered_at is not None and entry is None


asyncio.run(run(main))
