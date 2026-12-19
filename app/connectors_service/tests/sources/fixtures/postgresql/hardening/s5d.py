#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 5d: two services on one connector, configuration and stream selection changed while jobs run.

python s5d.py [step ...]
"""

import asyncio
import sys
import time

from f import FULL, INCREMENTAL, STREAMED, Rig
from h import Service, check, log, run, section, wait_for

ONLY = sys.argv[1:]


async def main():
    rig = Rig("two")
    await rig.start()
    connector, service = rig.connector, rig.service
    second = Service("s5-two-b", [rig.cid])
    steps = {}

    def step(function):
        steps[function.__name__] = function
        return function

    def selection(
        streaming=tuple(STREAMED), full=tuple(FULL), incremental=tuple(INCREMENTAL)
    ):
        return (
            dict.fromkeys(streaming, "streaming")
            | dict.fromkeys(incremental, ("incremental", "u"))
            | dict.fromkeys(full, "full")
        )

    async def summary(label):
        jobs = await connector.jobs()
        by = {}
        for job in jobs:
            by.setdefault((job["job_type"], job["status"]), []).append(
                str(job.get("error"))[:140]
            )
        log(
            f"{label}: jobs {{{', '.join(f'{k[0]}/{k[1]}: {len(v)}' for k, v in sorted(by.items()))}}}"
        )
        return by

    @step
    async def two_services():
        section("A second service on the same connector")
        before = await summary("before")
        second.start()
        stop = rig.writers()
        await asyncio.sleep(40)
        await connector.sync("full")
        await asyncio.sleep(20)
        await connector.sync("incremental")
        await stop()
        await rig.streaming_recovers("two services", timeout=200)
        await rig.clean("two services: streamed tables", timeout=240)
        by = await summary("with two services")
        errors = {
            k: v
            for k, v in by.items()
            if k[1] == "error" and len(v) > len(before.get(k, []))
        }
        check(
            not errors,
            f"no job failed while two services served the connector ({ {k: v[:1] for k, v in errors.items()} })",
        )
        running = list(
            (
                await rig.admin.fetch(
                    "SELECT pid FROM pg_stat_activity WHERE backend_type = 'walsender' AND datname = $1",
                    rig.db,
                )
            )
        )
        check(
            len(running) == 1, f"one process reads the slot ({len(running)} walsenders)"
        )
        for name, s in (("first", service), ("second", second)):
            log(
                f"{name} service: streaming syncs started {len(s.grep('Executing streaming sync'))}, full {len(s.grep('Executing full sync'))}, 'replication slot is active' {len(s.grep('is active for PID'))}, taken over {len(s.grep('Taking over a streaming sync'))}"
            )

        section(
            "The service that runs the streaming job is killed, the other one takes over"
        )
        (
            service
            if service.grep("Executing streaming sync")
            and not second.grep("Executing streaming sync")[-1:]
            else None
        )
        len(service.grep("Executing streaming sync"))
        second_runs = len(second.grep("Executing streaming sync"))
        stop = rig.writers()
        await asyncio.sleep(5)
        await rig.admin.fetchval(
            "SELECT pid FROM pg_stat_activity WHERE backend_type = 'walsender' AND datname = $1",
            rig.db,
        )
        service.kill()
        second.kill() if False else None
        killed = time.monotonic()
        await asyncio.sleep(10)
        await stop()
        await rig.clean("after one of two services was killed", timeout=300)
        log(
            f"converged {time.monotonic() - killed:.0f}s after the kill; second service streaming syncs: {second_runs} -> {len(second.grep('Executing streaming sync'))}"
        )
        service.start()
        await asyncio.sleep(15)
        stop = rig.writers()
        await asyncio.sleep(15)
        await stop()
        await rig.clean("both services again", timeout=240)
        second.stop()
        await rig.streaming_recovers("back to one service", timeout=300)
        await rig.clean("back to one service", timeout=240)
        await summary("after two services")
        rig.check_monitor("two services")

    @step
    async def configuration():
        section("Configuration changed while jobs run")
        stop = rig.writers()
        started = len(service.grep("Executing streaming sync"))
        await connector.reconfigure(fetch_size=77)
        await asyncio.sleep(25)
        log(
            f"fetch_size changed mid-stream: streaming syncs started since: {len(service.grep('Executing streaming sync')) - started}"
        )
        job_id = await connector.create_job("full")
        await connector.wait_job(job_id, ("in_progress",), 120)
        await asyncio.sleep(3)
        await connector.reconfigure(fetch_size=500)
        doc = await connector.wait_job(job_id, timeout=600)
        log(
            f"fetch_size changed during a full sync: {doc['status']}, error {str(doc.get('error'))[:200]}"
        )
        check(
            doc["status"] == "completed",
            "a full sync completes with the configuration it started with",
        )
        # A host that does not answer.
        await connector.reconfigure(host="127.0.0.2", retry_count=1)
        await asyncio.sleep(30)
        await summary("host changed to one that does not answer")
        doc = await connector.raw()
        log(f"connector status {doc['status']}: {str(doc.get('error'))[:160]}")
        positions = await connector.positions()
        check(
            all(positions[f"table:public.{name}"]["state"] for name in STREAMED),
            "the positions survive a wrong host",
        )
        await connector.reconfigure(host="127.0.0.1", retry_count=3)
        await stop()
        await rig.streaming_recovers("configuration restored", timeout=300)
        await rig.clean("after the configuration was restored", timeout=240)
        rig.check_monitor("configuration changes")

    @step
    async def selection_changes():
        section("Stream selection changed while the streaming job runs")
        stop = rig.writers()
        await connector.select(
            selection(streaming=("items", "fixed"), full=tuple(FULL) + ("orders",))
        )
        await asyncio.sleep(20)
        jobs = await connector.jobs("streaming", ("in_progress",))
        check(len(jobs) == 1, "a streaming job runs with the reduced selection")
        await stop()
        await rig.clean(
            "orders is no longer streamed: the other tables converge",
            ["items", "fixed"],
            timeout=180,
        )
        await connector.sync("full")
        await rig.streaming_recovers("after full")
        await rig.clean(
            "orders selected as full", ["items", "fixed", "orders"], timeout=180
        )
        published = {
            r["tablename"]
            for r in await rig.admin.fetch(
                "SELECT tablename FROM pg_publication_tables"
            )
        }
        check(
            "orders" not in published,
            f"the full sync took orders out of the publication ({sorted(published)})",
        )

        # Deselected: its documents are deleted by the next full sync.
        await connector.select(
            selection(streaming=("items", "fixed"), full=tuple(FULL))
        )
        await asyncio.sleep(8)
        count = (
            await connector.es.count(
                index=connector.index,
                query={"term": {"_sync_stream": "table:public.orders"}},
            )
        )["count"]
        check(
            count > 0,
            f"deselecting a table deletes nothing before a full sync ran ({count} documents)",
        )
        await connector.sync("full")
        count = (
            await connector.es.count(
                index=connector.index,
                query={"term": {"_sync_stream": "table:public.orders"}},
            )
        )["count"]
        check(
            count == 0,
            f"the full sync deleted the documents of the deselected table ({count} left)",
        )
        rig.check_monitor("deselected table")

        # Selected for streaming again: the streaming job reads the table itself, next to the other two.
        await connector.select(selection())
        await rig.owner.execute(
            "UPDATE orders SET v = 'selected again' WHERE seq % 10 = 0"
        )
        await rig.clean("orders read by the streaming job", timeout=180)
        check(
            not service.grep("Not streaming table:public.orders yet"),
            "the streaming job does not wait for a full sync with orders",
        )
        await connector.sync("full")
        await rig.streaming_recovers("after full")
        await rig.owner.execute(
            "UPDATE orders SET v = 'streamed again' WHERE seq % 10 = 1"
        )
        await rig.clean("orders streamed again", timeout=180)

        # Streaming turned off: the slot and the publication are released.
        await connector.select(
            dict.fromkeys(list(STREAMED) + list(FULL), "full")
            | dict.fromkeys(INCREMENTAL, ("incremental", "u"))
        )

        async def _released():
            return not await rig.admin.fetchval(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE $1",
                connector.slot + "%",
            )

        started = time.monotonic()
        await wait_for("slot to be dropped", _released, 180)
        await asyncio.sleep(5)
        publications = await rig.admin.fetchval("SELECT count(*) FROM pg_publication")
        log(
            f"no table selected for streaming: slot dropped after {time.monotonic() - started:.0f}s, publications left: {publications}"
        )
        check(publications == 0, "the publication was dropped too")
        await rig.owner.execute(
            "UPDATE items SET v = 'not streamed anymore' WHERE k % 100 = 0"
        )
        await connector.sync("full")
        await rig.clean("as full tables", list(STREAMED))
        await connector.select(selection())
        await asyncio.sleep(8)
        await connector.sync("full")
        await rig.streaming_recovers("streaming on again", timeout=200)
        await rig.owner.execute(
            "UPDATE items SET v = 'streamed again' WHERE k % 100 = 1"
        )
        await rig.clean("streaming on again", timeout=180)
        rig.check_monitor("selection changes")

    try:
        await rig.first_sync()
        for name, function in steps.items():
            if not ONLY or name in ONLY:
                await function()
        await rig.verify_all("at the end")
        rig.check_monitor("whole run")
    finally:
        second.kill()
        await rig.stop()


asyncio.run(run(main))
