#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 5c: Elasticsearch-side failures: 429s, slow bulk requests, rejected documents, a frozen and a killed Elasticsearch.

    PGH_FAULT_PORT=19519 PGH_FAULT_CONTAINER=pgh-pgf2 python s5c.py [step ...]

Steps `freeze` and `kill_es` stop the Elasticsearch of the harness (PGH_ES, its pid in PGH_ES_PID, started again
with PGH_ES_START, or the container PGH_ES_CONTAINER): run them when nothing else uses it.
"""

import asyncio
import os
import random
import signal
import subprocess
import sys

import f
from aiohttp import ClientSession
from f import FULL, INCREMENTAL, STREAMED, Rig
from h import (
    ES_URL,
    HERE,
    LOGS,
    SERVICE_DIR,
    Table,
    check,
    log,
    run,
    section,
    wait_for,
)

ONLY = sys.argv[1:]
PROXY_PORT = int(os.environ.get("PGH_ES_PROXY_PORT", "19502"))
PROXY = f"http://127.0.0.1:{PROXY_PORT}"
ES_PID = os.environ.get("PGH_ES_PID", os.path.join(HERE, "es.pid"))
ES_START = os.environ.get("PGH_ES_START", os.path.join(HERE, "start_es.sh"))
ES_CONTAINER = os.environ.get("PGH_ES_CONTAINER")
rng = random.Random(31)


async def faults(**settings):
    async with (
        ClientSession() as session,
        session.post(f"{PROXY}/_pgh/faults", json=settings) as response,
    ):
        return (await response.json())["stats"]


async def proxy_stats():
    async with (
        ClientSession() as session,
        session.get(f"{PROXY}/_pgh/faults") as response,
    ):
        return (await response.json())["stats"]


async def main():
    proxy = subprocess.Popen(
        [
            os.path.join(SERVICE_DIR, ".venv/bin/python"),
            os.path.join(HERE, "esproxy.py"),
            str(PROXY_PORT),
            ES_URL,
        ],
        stdout=open(os.path.join(LOGS, "esproxy.log"), "w"),
        stderr=subprocess.STDOUT,
    )
    await asyncio.sleep(2)
    rig = Rig("es", es_url=PROXY)
    await rig.start()
    connector, service = rig.connector, rig.service
    steps = {}

    def step(function):
        steps[function.__name__] = function
        return function

    async def job_errors():
        return [
            (j["job_type"], str(j.get("error"))[:200])
            for j in await connector.jobs()
            if j["status"] == "error"
        ]

    async def under_fault(label, seconds, writers=2, **settings):
        before = len(await job_errors())
        stop = rig.writers(writers)
        await asyncio.sleep(2)
        await faults(**settings)
        await asyncio.sleep(seconds)
        stats = await proxy_stats()
        await faults()
        await asyncio.sleep(2)
        await stop()
        errors = (await job_errors())[: len(await job_errors()) - before]
        log(
            f"{label}: proxy {stats}, service RSS {service.rss_mb():.0f} MB, jobs failed during the fault: {errors[:2] or 'none'}"
        )
        await rig.streaming_recovers(label, timeout=200, full_sync_allowed=False)
        await rig.clean(label, timeout=240)
        return stats, errors

    @step
    async def request_429():
        section("Bulk requests answered with 429")
        await under_fault(
            "30% of the bulk requests rejected with 429 for 40s", 40, bulk_429=0.3
        )
        stats, errors = await under_fault(
            "every bulk request rejected with 429 for 45s", 45, bulk_429=1.0
        )
        rig.check_monitor("429 on bulk requests")

    @step
    async def item_429():
        section("Operations rejected with 429 inside a bulk response")
        await under_fault(
            "20% of the operations rejected with 429 for 40s", 40, item_429=0.2
        )
        stats, errors = await under_fault(
            "every operation rejected with 429 for 60s", 60, item_429=1.0
        )
        dropped = service.grep("Dropping ")
        log(
            f"'Dropping N document(s) after transient bulk item retries were exhausted' logged {len(dropped)} times"
        )
        rig.check_monitor("429 on operations")

    @step
    async def slow():
        section("Slow bulk requests")
        await under_fault(
            "every bulk request delayed by 4s for 60s, 4 writers",
            60,
            writers=4,
            delay=4,
        )
        rig.check_monitor("slow bulk")

    @step
    async def unavailable():
        section("503 for every request")
        stats, errors = await under_fault(
            "every request answered with 503 for 40s", 40, status=503, all=True
        )
        rig.check_monitor("503")

    @step
    async def full_sync_faults():
        section("Full and incremental syncs while Elasticsearch rejects and delays")
        stop = rig.writers()
        await faults(item_429=0.01, bulk_429=0.1, delay=0.3)
        # With part of every bulk request rejected a sync writes about a hundred documents per second, known from round one.
        job = await connector.create_job("full")
        await asyncio.sleep(300)
        doc = await connector.job(job)
        log(
            f"full sync under faults: {doc['status']} after 300 s, indexed {doc.get('indexed_document_count')}, deleted {doc.get('deleted_document_count')}"
        )
        check(
            doc["status"] in ("in_progress", "completed"),
            f"the full sync survives rejected and delayed bulk requests ({doc['status']}: {str(doc.get('error'))[:200]})",
        )
        await faults()
        doc = await connector.wait_job(job, timeout=2400)
        check(
            doc["status"] == "completed",
            f"the full sync completes once Elasticsearch accepts everything ({doc['status']}: {str(doc.get('error'))[:200]})",
        )
        await stop()
        await rig.streaming_recovers(
            "after faulty full sync", timeout=200, full_sync_allowed=True
        )
        await rig.verify_all("after syncs under faults")
        rig.check_monitor("full sync under faults")

    @step
    async def rejected():
        section("Documents Elasticsearch rejects: a mapping conflict")
        await rig.owner.execute(
            f"CREATE TABLE docs (k integer PRIMARY KEY, j jsonb, {f.COLS}); INSERT INTO docs (k, j) SELECT g, jsonb_build_object('a', g) FROM generate_series(1, 300) g"
        )
        selection = (
            dict.fromkeys(list(STREAMED) + ["docs"], "streaming")
            | dict.fromkeys(INCREMENTAL, ("incremental", "u"))
            | dict.fromkeys(FULL, "full")
        )
        await connector.select(selection)
        await asyncio.sleep(6)
        await connector.sync("full")
        await connector.wait_streaming(120)
        docs = Table("docs", ["k"])
        await connector.expect_clean(
            rig.admin,
            [docs],
            "docs after the full sync",
            allow=("orphans",),
            timeout=60,
        )

        # A few rejected documents between good ones.
        before = len(await job_errors())
        await rig.owner.execute(
            "UPDATE docs SET v = 'bad shape', j = '{\"a\": {\"nested\": true}}' WHERE k IN (10, 50, 90)"
        )
        await rig.owner.execute("UPDATE docs SET v = 'good' WHERE k IN (11, 51, 91)")
        clean, diffs = await connector.expect_clean(
            rig.admin,
            [docs],
            "three rejected documents: the rest is indexed",
            allow=("orphans", "stale"),
            timeout=60,
        )
        # The check above passes before the stream has read the changes, when all six rows are stale.
        for _ in range(60):
            if len(diffs[0].stale) <= 3:
                break
            await asyncio.sleep(1)
            _, diffs = await connector.oracle(
                rig.admin, [docs], allow=("orphans", "stale"), quiet=True
            )
        stale = sorted(rid for rid, *_ in diffs[0].stale)
        check(
            len(stale) == 3,
            f"the three rejected rows keep their old documents, the stream moved on ({len(stale)} stale)",
        )
        check(
            len(await job_errors()) == before,
            "the streaming job survived three rejected documents",
        )
        position = await connector.saved_lsn()

        # More consecutive rejections than the error monitor allows.
        await rig.owner.execute(
            "UPDATE docs SET v = 'bad shape', j = '{\"a\": {\"nested\": true}}' WHERE k BETWEEN 100 AND 160"
        )
        await rig.owner.execute(
            "UPDATE items SET v = 'after the bad batch' WHERE k = (SELECT max(k) FROM items)"
        )
        await asyncio.sleep(45)
        errors = await job_errors()
        new = errors[: len(errors) - before]
        slot = await connector.slot_row(rig.admin)
        log(
            f"61 consecutive rejected documents: {len(new)} failed streaming jobs in 45s, e.g. {new[:1]}; saved position {position} -> {await connector.saved_lsn()}, slot {slot}"
        )
        clean, _ = await connector.oracle(
            rig.admin, f.tables(["items"]), allow=("orphans",), quiet=True
        )
        log(
            f"the change of another table made after the bad batch is {'indexed' if clean else 'NOT indexed: the stream is stuck behind the rejected batch'}"
        )
        check(
            len(new) <= 4,
            f"a batch Elasticsearch rejects does not restart the streaming job in a tight loop ({len(new)} failed jobs in 45s)",
        )
        # The application repairs the rows: the stream reads rows as they are now.
        await rig.owner.execute(
            "UPDATE docs SET v = 'repaired', j = jsonb_build_object('a', k) WHERE k BETWEEN 100 AND 160 OR k IN (10, 50, 90)"
        )
        await rig.streaming_recovers("after the rows were repaired", timeout=400)
        await connector.expect_clean(
            rig.admin,
            [docs] + f.tables(list(STREAMED)),
            "after the rejected rows were repaired in the database",
            allow=("orphans",),
            timeout=240,
        )
        rig.check_monitor("rejected documents")

    def es_pid():
        return int(open(ES_PID).read().strip())

    def es_signal(sig):
        if ES_CONTAINER:
            command = {
                signal.SIGSTOP: ["pause"],
                signal.SIGCONT: ["unpause"],
                signal.SIGKILL: ["kill"],
            }[sig]
            f.docker(*command, ES_CONTAINER)
        else:
            os.kill(es_pid(), sig)

    def es_start():
        if ES_CONTAINER:
            f.docker("start", ES_CONTAINER)
            return
        subprocess.Popen(
            [ES_START],
            stdout=open(os.path.join(LOGS, "es-stdout.log"), "a"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    @step
    async def freeze():
        section("Elasticsearch frozen (SIGSTOP) for 40s and 100s mid-stream")
        for seconds in (40, 100):
            before = len(await job_errors())
            stop = rig.writers()
            await asyncio.sleep(3)
            es_signal(signal.SIGSTOP)
            await asyncio.sleep(seconds)
            es_signal(signal.SIGCONT)
            await asyncio.sleep(3)
            await stop()
            errors = (await job_errors())[: len(await job_errors()) - before]
            log(
                f"frozen {seconds}s: jobs failed: {errors[:2] or 'none'}, RSS {service.rss_mb():.0f} MB"
            )
            await rig.streaming_recovers(f"frozen {seconds}s", timeout=300)
            await rig.clean(f"Elasticsearch frozen for {seconds}s", timeout=300)
        rig.check_monitor("Elasticsearch frozen")

    @step
    async def kill_es():
        section(
            "Elasticsearch killed (SIGKILL) and started again, mid-stream and during a full sync"
        )
        for phase in ("stream", "full"):
            stop = rig.writers()
            if phase == "full":
                job_id = await connector.create_job("full")
                await connector.wait_job(job_id, ("in_progress",), 120)
            await asyncio.sleep(rng.uniform(2, 6))
            es_signal(signal.SIGKILL)
            await asyncio.sleep(10)
            es_start()

            async def _up():
                try:
                    return (
                        await connector.es.cluster.health(
                            wait_for_status="yellow", timeout="5s"
                        )
                    )["status"] in ("green", "yellow")
                except Exception:
                    return False

            await wait_for("Elasticsearch to be back", _up, 240, 2)
            await stop()
            log(
                f"Elasticsearch is back ({phase}); jobs: {[(j['job_type'], j['status'], str(j.get('error'))[:120]) for j in (await connector.jobs())[:3]]}"
            )
            if phase == "full":
                doc = await connector.wait_job(job_id, timeout=600)
                log(
                    f"full sync that lost Elasticsearch: {doc['status']}, deleted {doc['deleted_document_count']}, error {str(doc.get('error'))[:160]}"
                )
                if doc["status"] != "completed":
                    await connector.sync("full")
            await rig.streaming_recovers(
                f"Elasticsearch killed ({phase})", timeout=400, full_sync_allowed=True
            )
            await rig.clean(f"Elasticsearch killed ({phase})", None, timeout=300)
        rig.check_monitor("Elasticsearch killed")

    try:
        await rig.first_sync()
        for name, function in steps.items():
            if (not ONLY and name not in ("freeze", "kill_es")) or name in ONLY:
                await function()
        await rig.verify_all("at the end")
        rig.check_monitor("whole run")
    finally:
        try:
            es_signal(signal.SIGCONT)
        except Exception:
            pass
        await rig.stop()
        proxy.terminate()


asyncio.run(run(main))
