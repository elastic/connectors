#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The scenarios MySQL and SQL Server share. `mysql/hardening` and `mssql/hardening` call them with their backend."""

import asyncio
import decimal
import json
import os
import random
import subprocess
import time

import sqlh
from aiohttp import ClientSession
from elasticsearch.helpers import async_scan
from sqlh import Rig, check, es, log, section, wait_for


async def stream_docs(connector, stream):
    """Every document of a stream by its `_id`."""
    await es.indices.refresh(index=connector.index)
    return {
        hit["_id"]: hit["_source"]
        async for hit in async_scan(
            es,
            index=connector.index,
            query={"query": {"term": {"_sync_stream": stream}}},
            size=2000,
        )
    }


def same_value(document_value, source_text):
    """Whether a document value is the text the database prints for the column, or the same number."""
    if document_value is None or source_text is None:
        return document_value is None and source_text is None
    if isinstance(document_value, bool):
        return source_text in ("1", "0") and (source_text == "1") == document_value
    if str(document_value) == str(source_text):
        return True
    try:
        return decimal.Decimal(str(document_value)) == decimal.Decimal(str(source_text))
    except (decimal.InvalidOperation, ValueError):
        return False


async def types(be, spec):
    """Full sync and streaming of a table with every column type, and of the tables with the four key types.

    `spec` has `ddl`, `rows` and `more_rows` (statements), `changes` (statements that change values while streaming),
    `columns`, and `volatile` (columns the server changes on every update).
    """
    rig = Rig(be, "types", extra_ddl=[*spec.ddl, *spec.rows], extra_tables=["zoo"])
    await rig.start()
    connector = rig.connector
    zoo = sqlh.tables(be, ["zoo"])
    stream = be.stream("zoo")
    fields = {column: be.field("zoo", column) for column in spec.columns}
    rid_field = be.field("zoo", "rid")

    async def by_rid():
        return {
            source[rid_field]: source
            for source in (await stream_docs(connector, stream)).values()
        }

    def differences(left, right, columns, label):
        different = {}
        for column in columns:
            rids = [
                rid
                for rid in left
                if rid in right
                and left[rid].get(fields[column]) != right[rid].get(fields[column])
            ]
            if rids:
                rid = rids[0]
                different[column] = (
                    rid,
                    left[rid].get(fields[column]),
                    right[rid].get(fields[column]),
                )
        check(
            not different and set(left) == set(right),
            f"{label}: {len(columns)} columns of {len(left)} rows"
            + (
                f" (differs: {different}, rows only on one side: {sorted(set(left) ^ set(right))[:5]})"
                if different or set(left) != set(right)
                else ""
            ),
        )

    async def against_source(label, docs):
        """The document values next to the text the server prints for the column."""
        rows = await rig.db.fetch(
            "SELECT rid"
            + "".join(
                f", {spec.text.get(column) or be.text(column)} AS {be.q(column)}"
                for column in spec.columns
            )
            + " FROM zoo"
        )
        other_form, missing = {}, {}
        for row in rows:
            doc = docs.get(row["rid"])
            if doc is None:
                continue
            for column in spec.columns:
                value = doc.get(fields[column])
                if row[column] is not None and value is None:
                    missing.setdefault(column, row["rid"])
                elif not same_value(value, row[column]):
                    other_form.setdefault(column, (row[column], value))
        check(
            set(missing) <= set(spec.null_in_stream if "stream" in label else ()),
            f"{label}: every column with a value in {be.name} has one in the document ({len(spec.columns)} columns, {len(rows)} rows)"
            + (f" (without: {missing})" if missing else ""),
        )
        expected = set(spec.other_form)
        check(
            set(other_form) <= expected,
            f"{label}: the documents have the text {be.name} prints, or the same number, except for {len(expected)} listed columns"
            + (
                f" (not listed: { {c: other_form[c] for c in set(other_form) - expected} })"
                if set(other_form) - expected
                else ""
            ),
        )
        for column in sorted(other_form):
            log(
                f"  {column}: {be.name} prints {other_form[column][0]!r}, the document has {other_form[column][1]!r}"
            )

    try:
        section("Full sync of every column type and key type")
        await connector.sync("full", timeout=1800)
        await rig.clean("full sync", [*sqlh.EVERY, "zoo"])
        full = await by_rid()
        await against_source("full sync", full)
        rig.monitor_task = asyncio.create_task(rig.monitor())
        await connector.start_streaming()

        section("Streaming: every row of the type table is written again, unchanged")
        await rig.db.execute(f"UPDATE zoo SET v = {spec.concat('v', 'touched')}")
        await connector.expect_clean(
            rig.db, zoo, "rows touched", allow=("orphans",), timeout=180
        )
        stable = [
            c
            for c in spec.columns
            if c not in spec.volatile and c not in spec.null_in_stream
        ]
        differences(
            full,
            await by_rid(),
            stable,
            "a document written by the stream equals the one the full sync wrote",
        )

        section("Streaming: new rows, changed values and deletes of the type table")
        await rig.db.script([*spec.more_rows, *spec.changes])
        await connector.expect_clean(
            rig.db, zoo, "values changed", allow=("orphans",), timeout=180
        )
        streamed = await by_rid()
        await against_source("stream", streamed)

        section(
            "Streaming: inserts, updates, deletes and key changes on four key types"
        )
        await rig.write(rounds=40)
        await rig.clean("40 transactions", timeout=180)
        stop = rig.writers(3)
        await asyncio.sleep(45)
        await stop()
        await rig.clean(f"three writers, {rig.ops} transactions", timeout=300)
        await rig.clean("the unchanged table", ["fixed"])

        section("A full sync after the stream writes the same documents")
        before = await by_rid()
        await connector.sync("full", timeout=1800)
        differences(
            before,
            await by_rid(),
            [c for c in spec.columns if c not in spec.null_in_stream],
            "a document written by the full sync equals the one the stream wrote",
        )
        await rig.streaming_recovers("after the full sync")
        await rig.write(rounds=5)
        await rig.clean(
            "after the second full sync", [*sqlh.STREAMED, "zoo"], timeout=180
        )
        rig.check_monitor("types")
        await connector.one_streaming_job("types")
        error = await connector.streaming_error()
        check(not error, f"the streaming job never failed ({str(error)[:300]})")
    finally:
        await rig.stop()


FULL_POINTS = (
    "position_read",
    "table_read:3",
    "tables_read",
    "before_save_full:2",
    "full_done",
)
STREAM_POINTS = {
    "mysql": (
        "before_save_streaming:3",
        "before_confirm:3",
        "commit:25",
        "window_read",
    ),
    "mssql": (
        "before_save_streaming:3",
        "before_confirm:3",
        "page_read:2",
        "round_read:3",
    ),
}


async def kills(be, n, only):
    """SIGKILL and SIGINT of the service during a full sync, at the handover, mid-stream under load and at named points.

    Steps: snapshot sigint handoff stream points. After every one the index has to converge without a full sync the scenario did not ask for.
    """
    r = random.Random(11)
    rig = Rig(be, "kill")
    await rig.start()
    connector, service = rig.connector, rig.service
    full_syncs = 0

    async def full_sync(**options):
        nonlocal full_syncs
        full_syncs += 1
        return await connector.sync("full", timeout=1800, **options)

    async def converged(label, timeout=300):
        await rig.streaming_recovers(label)
        await rig.clean(label, timeout=timeout)

    try:
        full_syncs += 1
        await rig.first_sync()
        seconds = (await connector.jobs("full"))[0]
        log(
            f"the first full sync indexed {seconds['indexed_document_count']} documents"
        )

        if not only or "snapshot" in only:
            section(f"SIGKILL during a full sync, {n} times")
            for i in range(1, n + 1):
                stop = rig.writers()
                job_id = await connector.create_job("full")
                full_syncs += 1
                await connector.wait_job(job_id, ("in_progress",), 300)
                delay = r.uniform(0.2, 6 if be.kind == "mysql" else 15)
                await asyncio.sleep(delay)
                status = (await connector.job(job_id))["status"]
                service.kill()
                deleted = (await connector.job(job_id))["deleted_document_count"]
                log(f"kill {i}: {delay:.1f}s into the full sync (job was {status})")
                check(
                    not deleted,
                    f"kill {i}: the killed full sync deleted nothing ({deleted})",
                )
                await rig.abandon_content_jobs()
                await asyncio.sleep(r.uniform(0, 3))
                service.start()
                await full_sync()
                await stop()
                await converged(f"snapshot kill {i}")
            rig.check_monitor("kills during the full sync")

        if not only or "sigint" in only:
            section(f"SIGINT during a full sync, {n} times")
            for i in range(1, n + 1):
                stop = rig.writers()
                job_id = await connector.create_job("full")
                full_syncs += 1
                await connector.wait_job(job_id, ("in_progress",), 300)
                await asyncio.sleep(r.uniform(0.2, 6 if be.kind == "mysql" else 15))
                service.stop(timeout=120)
                status = (await connector.job(job_id))["status"]
                log(
                    f"interrupt {i}: the full sync is {status} after the service stopped"
                )
                service.start()
                doc = await connector.wait_job(job_id, timeout=1800)
                check(
                    doc["status"] == "completed",
                    f"interrupt {i}: the interrupted full sync completes after the restart ({doc['status']}: {str(doc.get('error'))[:200]})",
                )
                if doc["status"] != "completed":
                    await full_sync()
                await stop()
                await converged(f"snapshot interrupt {i}")
            rig.check_monitor("interrupts during the full sync")

        if not only or "handoff" in only:
            section(
                f"SIGKILL and SIGINT between the end of a full sync and the first saved position, {n} times each"
            )
            for i in range(1, 2 * n + 1):
                stop = rig.writers()
                job_id = await connector.create_job("full")
                full_syncs += 1
                doc = await connector.wait_job(job_id, timeout=1800)
                await asyncio.sleep(r.uniform(0, 6))
                job = await connector.streaming_job() or {}
                if i % 2:
                    service.kill()
                else:
                    service.stop(timeout=120)
                log(
                    f"handoff {i}: full sync {doc['status']}, streaming job {job.get('status')} with position {job.get('position') is not None} at the {'kill' if i % 2 else 'interrupt'}"
                )
                await asyncio.sleep(r.uniform(0, 3))
                service.start()
                await stop()
                await converged(f"handoff {i}")
            rig.check_monitor("kills at the handover")

        if not only or "stream" in only:
            section(f"SIGKILL and SIGINT mid-stream under load, {n} times each")
            for i in range(1, 2 * n + 1):
                stop = rig.writers(3)
                await asyncio.sleep(r.uniform(1, 8))
                before = await connector.position()
                if i % 2:
                    service.kill()
                else:
                    service.stop(timeout=120)
                await asyncio.sleep(r.uniform(0, 4))
                service.start()
                await asyncio.sleep(r.uniform(0, 5))
                await stop()
                started = time.monotonic()
                await converged(f"stream {'kill' if i % 2 else 'interrupt'} {i}")
                log(
                    f"stream {i}: converged {time.monotonic() - started:.0f}s after the writers stopped, position before {json.dumps(before)[:120]}"
                )
            rig.check_monitor("kills mid-stream")

        if not only or "points" in only:
            section(f"SIGKILL at named points, {n} times each")
            gtid = "gtid" in (await connector.position() or {})
            for point in [*FULL_POINTS, *STREAM_POINTS[be.kind]]:
                if point == "window_read" and gtid:
                    log(
                        "window_read: not run, the position is a GTID set and the reader reads no transaction again"
                    )
                    continue
                for i in range(1, n + 1):
                    label = f"{point} {i}"
                    service.stop(timeout=120)
                    service.env = {"PGH_KILL": point}
                    service.start()
                    stop = rig.writers()
                    in_full = point in FULL_POINTS or point == "window_read"
                    if in_full:
                        await connector.create_job("full")
                        full_syncs += 1
                    try:
                        await wait_for(
                            f"the service to die at {point}",
                            lambda: asyncio.sleep(0, not service.alive()),
                            300 if in_full else 90,
                        )
                        died = bool(
                            service.grep(f"KILLPOINT {point.partition(':')[0]}")
                        )
                    except TimeoutError:
                        died = False
                    sqlh.counts["kills"] += died
                    if point == "window_read" and not died:
                        log(f"{label}: not reached, the position is a GTID set")
                    else:
                        check(died, f"{label}: the service was killed at the point")
                    service.stop(timeout=120)
                    service.env = None
                    if await connector.jobs("full", ("in_progress", "pending")):
                        await rig.abandon_content_jobs()
                        service.start()
                        await full_sync()
                    else:
                        service.start()
                    await stop()
                    await converged(label)
            rig.check_monitor("kills at named points")

        await connector.one_streaming_job("kills")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the scenario did not ask for ({found} of {full_syncs})",
        )
        job = await connector.streaming_job()
        log(
            f"the streaming job: generation {job['generation']}, write epoch {job['write_epoch']}, restart {job.get('restart')}"
        )
    finally:
        await rig.stop()


TYPED = "CREATE TABLE typed (k int NOT NULL PRIMARY KEY, {columns}, n varchar(40))"


def typed_ddl(be):
    """A table whose column `n` the index maps as a number, so text in it is rejected with a 400."""
    numbers = (
        "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 400) SELECT i, i FROM s"
        if be.kind == "mysql"
        else "SELECT TOP (400) i, i FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects) s"
    )
    return [
        TYPED.format(columns=be.columns),
        f"INSERT INTO typed (k, n) {numbers}",
    ]


async def set_faults(proxy_url, **settings):
    async with (
        ClientSession() as session,
        session.post(f"{proxy_url}/_pgh/faults", json=settings) as response,
    ):
        return (await response.json())["stats"]


async def fault_stats(proxy_url):
    async with (
        ClientSession() as session,
        session.get(f"{proxy_url}/_pgh/faults") as response,
    ):
        return (await response.json())["stats"]


async def es_faults(be, only):
    """Elasticsearch restarted, rejecting with 429 and 503, slow, rejecting documents with 400 and failing operations with 500.

    Steps: restart throttle rejected item_error
    """
    port = int(
        os.environ.get("MSH_PROXY_PORT", "19720" if be.kind == "mysql" else "19721")
    )
    proxy_url = f"http://127.0.0.1:{port}"
    proxy = subprocess.Popen(
        [
            os.path.join(sqlh.SERVICE_DIR, ".venv/bin/python"),
            os.path.join(sqlh.PG_HARNESS, "esproxy.py"),
            str(port),
            sqlh.ES_URL,
        ],
        stdout=open(os.path.join(sqlh.LOGS, f"esproxy-{be.kind}.log"), "w"),
        stderr=subprocess.STDOUT,
    )
    await asyncio.sleep(2)
    rig = Rig(
        be, "es", es_url=proxy_url, extra_ddl=typed_ddl(be), extra_tables=["typed"]
    )
    typed = sqlh.tables(be, ["typed"])
    n_field = be.field("typed", "n")
    rig.mappings = {"properties": {n_field: {"type": "long"}}}
    await rig.start()
    connector = rig.connector
    full_syncs = 1

    async def job_runs(label):
        job = await connector.streaming_job() or {}
        check(
            job.get("status") == "in_progress",
            f"{label}: the streaming job runs ({job.get('status')}, restart {job.get('restart')})",
        )

    try:
        await rig.first_sync()
        await connector.expect_clean(
            rig.db, typed, "first full sync, typed", allow=("orphans",)
        )

        if not only or "throttle" in only:
            cases = [
                (
                    "30% of the bulk requests rejected with 429",
                    {"bulk_429": 0.3},
                    "bulk_429",
                ),
                ("every bulk request rejected with 429", {"bulk_429": 1.0}, "bulk_429"),
                (
                    "20% of the operations rejected with 429",
                    {"item_429": 0.2},
                    "item_429",
                ),
                ("every bulk request answered with 503", {"status": 503}, "status"),
                ("every bulk request delayed by 4 seconds", {"delay": 4}, "delayed"),
            ]
            for label, faults, counter in cases:
                section(f"{label}, 45 seconds under load")
                restarts = ((await connector.streaming_job()).get("restart") or {}).get(
                    "count"
                ) or 0
                stop = rig.writers()
                await asyncio.sleep(5)
                await set_faults(proxy_url, **faults)
                await asyncio.sleep(45)
                stats = await fault_stats(proxy_url)
                await set_faults(proxy_url)
                await asyncio.sleep(5)
                await stop()
                check(
                    stats[counter] > 0,
                    f"{label}: the proxy did it to {stats[counter]} of {stats['bulk']} bulk requests, RSS of the service {rig.service.rss_mb():.0f} MB",
                )
                await rig.streaming_recovers(label)
                await rig.clean(label, timeout=420)
                job = await connector.streaming_job()
                log(
                    f"{label}: restart count {restarts} -> {(job.get('restart') or {}).get('count')}, last error {str((job.get('restart') or {}).get('last_error'))[:200]}"
                )

        if not only or "restart" in only:
            container = os.environ.get("MSH_ES_CONTAINER")
            if container:
                for i in (1, 2):
                    section(f"Elasticsearch restarted mid-stream under load, {i}")
                    stop = rig.writers()
                    await asyncio.sleep(8)
                    sqlh.docker("restart", "-t", "20", container, check_=False)

                    async def _answers():
                        try:
                            health = await es.cluster.health(
                                wait_for_status="yellow", timeout="5s"
                            )
                            return not health["timed_out"]
                        except Exception:
                            return False

                    await wait_for("Elasticsearch to answer again", _answers, 300, 2)
                    await asyncio.sleep(10)
                    await stop()
                    await rig.streaming_recovers(f"restart {i}", timeout=1000)
                    await rig.clean(f"Elasticsearch restart {i}", timeout=420)
            else:
                log("MSH_ES_CONTAINER is not set, Elasticsearch is not restarted")

        if not only or "rejected" in only:
            section("61 rows get a value the mapping rejects with 400")
            before = await connector.position()
            await rig.db.execute(
                "UPDATE typed SET n = 'not a number', v = 'rejected' WHERE k <= 61"
            )
            await rig.db.execute("UPDATE typed SET v = 'accepted' WHERE k > 300")
            await rig.write(rounds=20)
            await rig.clean("the other tables keep streaming", timeout=240)

            async def _recorded():
                job = await connector.streaming_job()
                return (job.get("rejected_document_count") or 0) >= 61

            try:
                await wait_for(
                    "the job to record the rejected documents", _recorded, 180
                )
            except TimeoutError:
                pass
            _, [diff] = await connector.oracle(rig.db, typed, quiet=True)
            check(
                len(diff.stale) == 61 and not diff.missing and not diff.resurrected,
                f"the 61 rejected rows keep their old documents, the others are current (stale {len(diff.stale)}, missing {len(diff.missing)})",
            )
            job = await connector.streaming_job()
            await job_runs("rejected documents")
            check(
                (job.get("rejected_document_count") or 0) >= 61,
                f"the job counts the rejected documents ({job.get('rejected_document_count')})",
            )
            check(
                any(
                    r.get("stream") == typed[0].stream
                    for r in job.get("rejected_documents") or []
                ),
                f"the job names rejected documents and their stream ({(job.get('rejected_documents') or [None])[0]})",
            )
            health = await connector.health()
            check(
                "rejected_documents" in (health.get("issues") or []),
                f"sync_health reports rejected documents ({health.get('status')}, {health.get('issues')})",
            )
            await rig.write(rounds=3)
            await rig.clean("after the rejected rows", timeout=120)
            after = await connector.position()
            check(
                after != before,
                f"the position moved past the rejected rows ({json.dumps(before)[:80]} -> {json.dumps(after)[:80]})",
            )
            await rig.db.execute("UPDATE typed SET n = '7' WHERE k <= 61")
            await connector.expect_clean(
                rig.db,
                typed,
                "the stream indexes the repaired rows",
                allow=("orphans",),
                timeout=180,
            )

        if not only or "item_error" in only:
            section(
                "Every operation fails with a 500: the job fails after its retries and repeats the changes later"
            )
            job = await connector.streaming_job()
            restarts = (job.get("restart") or {}).get("count") or 0
            rejected = job.get("rejected_document_count") or 0
            await set_faults(
                proxy_url, item_429=1.0, item_status=500, item_error="injected_failure"
            )
            await rig.write(rounds=10)

            async def _failed():
                doc = await connector.streaming_job() or {}
                count = (doc.get("restart") or {}).get("count") or 0
                return doc if count > restarts else None

            try:
                failed = await wait_for("the streaming job to fail", _failed, 300)
            except TimeoutError:
                failed = None
            check(
                failed is not None,
                "the job failed while every operation got a 500"
                + (
                    f" ({str(failed['restart'].get('last_error'))[:300]})"
                    if failed
                    else ""
                ),
            )
            stats = await fault_stats(proxy_url)
            await set_faults(proxy_url)
            check(
                stats["item_429"] > 0,
                f"the proxy failed {stats['item_429']} operations with a 500",
            )
            job = await connector.streaming_job()
            check(
                (job.get("rejected_document_count") or 0) == rejected,
                f"operations that failed with a 500 are not recorded as rejected documents ({rejected} -> {job.get('rejected_document_count')})",
            )
            await rig.streaming_recovers("after the 500s", timeout=1000)
            await rig.clean("after the 500s", timeout=300)

        rig.check_monitor("Elasticsearch failures")
        await connector.one_streaming_job("Elasticsearch failures")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the scenario did not ask for ({found} of {full_syncs})",
        )
    finally:
        await rig.stop()
        proxy.terminate()


async def lifecycle(be, only):
    """The streaming job turned off and on, deleted, next to full syncs, and with two services.

    Steps: pause deleted full two
    """
    settings = "  streaming_takeover_timeout: 30\n"
    rig = Rig(be, "life", service_extra=settings)
    await rig.start()
    connector, service = rig.connector, rig.service
    full_syncs = 1

    async def job_is(*statuses, timeout=180):
        async def _is():
            doc = await connector.streaming_job()
            return doc if doc and doc["status"] in statuses else None

        return await wait_for(f"the streaming job to be {statuses}", _is, timeout)

    try:
        await rig.first_sync()

        if not only or "pause" in only:
            section(
                "Streaming is turned off, rows are written, and it is turned on again inside the retention"
            )
            stop = rig.writers()
            await asyncio.sleep(10)
            before = await job_is("in_progress")
            await connector.set_streaming(False, pause_retention=3600)
            doc = await job_is("canceled")
            check(
                doc.get("position") is not None and doc.get("release_at"),
                f"the canceled job keeps its position until {doc.get('release_at')}",
            )
            await asyncio.sleep(30)
            check(
                (await connector.streaming_job())["status"] == "canceled",
                "the job stays canceled while rows are written",
            )
            service.stop(timeout=120)
            service.start()
            await asyncio.sleep(15)
            check(
                (await connector.streaming_job())["status"] == "canceled",
                "the job stays canceled through a restart of the service",
            )
            await connector.set_streaming(True)
            doc = await job_is("in_progress")
            check(
                doc["generation"] > before["generation"]
                and doc.get("release_at") is None,
                f"turned on again: generation {before['generation']} -> {doc['generation']}, no deadline left",
            )
            check(
                all(s["snapshot"] == "done" for s in doc["streams"].values()),
                "every stream still has its snapshot",
            )
            await stop()
            await rig.clean("turned on again inside the retention", timeout=300)

            section("The same through the cancel endpoint of the job")
            stop = rig.writers()
            await connector.api(
                "PUT", f"/_connector/_sync_job/{connector.streaming_job_id}/_cancel"
            )
            await job_is("canceled")
            flag = (await connector.raw())["scheduling"]["streaming"]["enabled"]
            check(
                flag is False,
                "canceling the job turned scheduling.streaming.enabled off",
            )
            await asyncio.sleep(20)
            await connector.set_streaming(True)
            await job_is("in_progress")
            await stop()
            await rig.clean("canceled and turned on again", timeout=300)

        if not only or "full" in only:
            section("Full syncs are requested while the stream is under load")
            for i in (1, 2, 3):
                stop = rig.writers()
                await asyncio.sleep(5)
                job_id = await connector.create_job("full")
                full_syncs += 1
                overlap = 0
                while True:
                    full = await connector.job(job_id)
                    stream = await connector.streaming_job()
                    if (
                        full["status"] == "in_progress"
                        and stream["status"] == "in_progress"
                    ):
                        overlap += 1
                    if full["status"] in ("completed", "error", "canceled"):
                        break
                    await asyncio.sleep(0.3)
                check(
                    full["status"] == "completed",
                    f"full sync {i} completed next to the stream ({full['status']}: {str(full.get('error'))[:200]})",
                )
                check(
                    overlap <= 1,
                    f"full sync {i}: the streaming job was not in progress while the full sync was ({overlap} samples)",
                )
                await asyncio.sleep(be.kind == "mssql" and 10 or 3)
                await stop()
                await rig.streaming_recovers(f"full sync {i}")
                await rig.clean(
                    f"after full sync {i} and the changes made during it", timeout=300
                )

        if not only or "two" in only:
            section("A second service on the same connector")
            holder = await job_is("in_progress")
            second = rig.new_service("life-b", service_extra=settings)
            second.start()
            stop = rig.writers()
            await asyncio.sleep(40)
            doc = await connector.streaming_job()
            check(
                doc["worker_id"] == holder["worker_id"]
                and doc["write_epoch"] == holder["write_epoch"],
                f"the second service did not claim the job (worker {holder['worker_id'][:8]} -> {doc['worker_id'][:8]}, epoch {holder['write_epoch']} -> {doc['write_epoch']})",
            )
            reads = second.grep("Streaming the ")
            check(
                not reads,
                f"the second service did not read the source ({len(reads)} starts)",
            )
            await stop()
            await rig.clean("two services, one reader", timeout=300)
            services = [service, second]
            for i in (1, 2, 3, 4):
                owner, other = services
                stop = rig.writers()
                await asyncio.sleep(8)
                before = await connector.streaming_job()
                owner.kill()
                started = time.monotonic()

                async def _taken(before=before):
                    doc = await connector.streaming_job()
                    return (
                        doc
                        if doc["worker_id"] != before["worker_id"]
                        and doc["status"] == "in_progress"
                        else None
                    )

                try:
                    doc = await wait_for(
                        "the other service to take the job over", _taken, 180
                    )
                    check(
                        True,
                        f"takeover {i}: the other service took the job over {time.monotonic() - started:.0f}s after the kill (epoch {before['write_epoch']} -> {doc['write_epoch']})",
                    )
                except TimeoutError:
                    check(
                        False,
                        f"takeover {i}: the other service took the job over within 180s",
                    )
                await asyncio.sleep(5)
                await stop()
                await rig.clean(f"takeover {i}", timeout=300)
                owner.start()
                await asyncio.sleep(10)
                services = [other, owner]
            second.stop()
            if not service.alive():
                service.start()
            await rig.streaming_recovers("back to one service")

        if not only or "deleted" in only:
            section("The document of the streaming job is deleted while it streams")
            stop = rig.writers()
            await asyncio.sleep(8)
            await es.delete(
                index=".elastic-connectors-sync-jobs",
                id=connector.streaming_job_id,
                refresh=True,
            )

            async def _recreated():
                doc = await connector.streaming_job()
                return (
                    doc
                    if doc
                    and doc.get("position") is None
                    and await connector.pending_streams()
                    else None
                )

            try:
                doc = await wait_for("the job to be created again", _recreated, 180)
                check(
                    True,
                    f"the job was created again without a position, its streams wait for a full sync (status {doc['status']})",
                )
            except TimeoutError:
                doc = await connector.streaming_job()
                check(
                    False,
                    f"the job was created again without a position ({doc and doc.get('status')}, position {doc and doc.get('position')}, pending {await connector.pending_streams()})",
                )
            await asyncio.sleep(15)
            await stop()
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers("after the deleted job document")
            await rig.write(rounds=5)
            await rig.clean(
                "after the deleted job document and a full sync", timeout=300
            )

        rig.check_monitor("job lifecycle")
        await connector.one_streaming_job("job lifecycle")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the scenario did not ask for ({found} of {full_syncs})",
        )
    finally:
        try:
            second.stop()
        except NameError:
            pass
        await rig.stop()


async def sample_health(connector, seconds, every=1.0):
    """The lag and `caught_up` of the streaming job over a time."""
    samples = []
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        samples.append(await connector.health())
        await asyncio.sleep(every)
    lag = [s.get("lag_seconds") for s in samples if s.get("lag_seconds") is not None]
    return {
        "samples": len(samples),
        "lag_min": min(lag, default=None),
        "lag_max": max(lag, default=None),
        "lag_last": lag[-1] if lag else None,
        "caught_up": sum(1 for s in samples if s.get("caught_up")),
        "caught_up_last": bool(samples and samples[-1].get("caught_up")),
        "issues": sorted({issue for s in samples for issue in s.get("issues") or []}),
    }


async def health_common(be, rig):
    """`sync_health` of a stream that is idle, written to, behind a slow Elasticsearch and behind a frozen server."""
    connector = rig.connector
    section("Idle")
    await asyncio.sleep(20)
    idle = await sample_health(connector, 30)
    check(
        idle["lag_max"] is not None
        and idle["lag_max"] <= 5
        and idle["caught_up"] >= idle["samples"] - 2
        and not idle["issues"],
        f"idle: lag near 0 and caught up ({idle})",
    )

    section("Written to")
    stop = rig.writers()
    busy = await sample_health(connector, 40)
    await stop()
    check(
        busy["lag_max"] is not None
        and busy["lag_max"] < 20
        and "stalled" not in busy["issues"],
        f"under writes: the lag stays low ({busy})",
    )
    await rig.clean("after the writes", timeout=180)
    await asyncio.sleep(15)
    after = await sample_health(connector, 10)
    check(
        after["caught_up_last"] and (after["lag_last"] or 0) <= 5,
        f"idle again: caught up ({after})",
    )

    section(f"{be.name} is frozen for 50 seconds")
    sqlh.docker("pause", be.container)
    try:
        frozen = await sample_health(connector, 50, 2)
    finally:
        sqlh.docker("unpause", be.container)
    check(
        frozen["lag_max"] is not None
        and frozen["lag_max"] > 15
        and not frozen["caught_up_last"]
        and frozen["issues"],
        f"frozen server: the lag grows, the stream is not caught up and an issue is reported ({frozen})",
    )
    await rig.streaming_recovers("after the freeze", timeout=1000)
    await asyncio.sleep(30)
    thawed = await sample_health(connector, 15)
    check(
        thawed["caught_up_last"] and not (await connector.health()).get("issues"),
        f"after the freeze: caught up again, no issue ({thawed})",
    )
    await rig.write(rounds=5)
    await rig.clean("after the freeze", timeout=300)


async def soak(be, minutes, fault_every, extra_faults, ddl):
    """Minutes of mixed writes with a fault every few minutes, a schema change every four, a full sync every thirty,
    and the oracle every five.

    `extra_faults` are (name, coroutine function of the rig) of the database, `ddl` is a coroutine function of the rig and a number.
    """
    port = int(
        os.environ.get("MSH_PROXY_PORT", "19722" if be.kind == "mysql" else "19723")
    )
    proxy_url = f"http://127.0.0.1:{port}"
    proxy = subprocess.Popen(
        [
            os.path.join(sqlh.SERVICE_DIR, ".venv/bin/python"),
            os.path.join(sqlh.PG_HARNESS, "esproxy.py"),
            str(port),
            sqlh.ES_URL,
        ],
        stdout=open(os.path.join(sqlh.LOGS, f"esproxy-soak-{be.kind}.log"), "w"),
        stderr=subprocess.STDOUT,
    )
    await asyncio.sleep(2)
    rig = Rig(be, "soak", es_url=proxy_url, checkpoint_interval=30)
    await rig.start()
    connector, service = rig.connector, rig.service
    container = os.environ.get("MSH_ES_CONTAINER")
    tally = {}

    def count(name):
        tally[name] = tally.get(name, 0) + 1

    async def kill_service(rig):
        service.kill()
        await rig.abandon_content_jobs()
        await asyncio.sleep(3)
        service.start()

    async def interrupt_service(rig):
        service.stop(timeout=120)
        await asyncio.sleep(3)
        service.start()

    async def restart_database(rig):
        await be.restart(rig.db)

    async def kill_database(rig):
        await be.restart(rig.db, hard=True)

    async def pause_database(rig):
        sqlh.docker("pause", be.container)
        await asyncio.sleep(25)
        sqlh.docker("unpause", be.container)

    async def restart_elasticsearch(rig):
        sqlh.docker("restart", "-t", "20", container, check_=False)

        async def _answers():
            try:
                health = await es.cluster.health(wait_for_status="yellow", timeout="5s")
                return not health["timed_out"]
            except Exception:
                return False

        await wait_for("Elasticsearch to answer again", _answers, 300, 2)

    async def reject_bulk(rig):
        await set_faults(proxy_url, bulk_429=0.5, item_429=0.2)
        await asyncio.sleep(40)
        await set_faults(proxy_url)

    async def slow_bulk(rig):
        await set_faults(proxy_url, delay=5)
        await asyncio.sleep(40)
        await set_faults(proxy_url)

    faults = [
        ("service killed", kill_service),
        ("service interrupted", interrupt_service),
        ("database restarted", restart_database),
        ("database paused", pause_database),
        ("bulk requests and operations rejected with 429", reject_bulk),
        ("database killed", kill_database),
        ("bulk requests delayed", slow_bulk),
        ("service killed", kill_service),
        *extra_faults,
    ]
    if container:
        faults.insert(3, ("Elasticsearch restarted", restart_elasticsearch))
    order = random.Random(13)
    series = open(os.path.join(sqlh.LOGS, f"s9-series-{be.kind}.csv"), "w")
    series.write(
        "minute,rss_mb,streaming_status,restart_count,lag_seconds,operations\n"
    )
    stop_writers = None
    full_syncs = 1
    try:
        await rig.first_sync()
        stop_writers = rig.writers(3)
        started = time.monotonic()
        minute = checks = injected = changes = 0
        while time.monotonic() - started < minutes * 60:
            await asyncio.sleep(max(0, started + (minute + 1) * 60 - time.monotonic()))
            minute += 1
            try:
                job = await connector.streaming_job() or {}
                series.write(
                    f"{minute},{service.rss_mb():.0f},{job.get('status')},{(job.get('restart') or {}).get('count')},{(job.get('sync_health') or {}).get('lag_seconds')},{rig.ops}\n"
                )
                series.flush()
            except Exception as e:
                log(f"minute {minute}: no sample ({type(e).__name__}: {e})")

            if minute % 4 == 2:
                changes += 1
                try:
                    log(f"minute {minute}: {await ddl(rig, changes)}")
                    count("schema changes")
                except Exception as e:
                    log(f"minute {minute}: schema change failed: {e}")
            if minute % fault_every == fault_every // 2:
                injected += 1
                name, fault = order.choice(faults)
                log(f"minute {minute}: fault {injected}: {name}")
                count(name)
                try:
                    await fault(rig)
                except Exception as e:
                    log(f"minute {minute}: fault {name} raised {type(e).__name__}: {e}")
            if minute % 30 == 20:
                section(f"Minute {minute}: a full sync while the writers continue")
                doc = await connector.sync("full", expect=None, timeout=3600)
                full_syncs += 1
                count(f"full sync {doc['status']}")
            if minute % 5 == 0:
                checks += 1
                await stop_writers()
                stop_writers = None
                await rig.streaming_recovers(f"minute {minute}", timeout=1000)
                await rig.clean(
                    f"minute {minute}, check {checks}, {rig.ops} write transactions, {dict(tally)}",
                    timeout=900,
                )
                rig.check_monitor(f"minute {minute}")
                stop_writers = rig.writers(3)

        await stop_writers()
        stop_writers = None
        await rig.streaming_recovers("the end", timeout=1000)
        await rig.clean("the end of the soak: streamed tables", timeout=900)
        await rig.clean("the end of the soak: the unchanged table", ["fixed"])
        rig.check_monitor("the soak")
        await connector.one_streaming_job("the soak")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the soak did not ask for ({found} of {full_syncs})",
        )
        job = await connector.streaming_job()
        rows = sum([await connector.table_count(rig.db, t) for t in sqlh.tables(be)])
        log(
            f"the streaming job after the soak: generation {job['generation']}, write epoch {job['write_epoch']}, restart {job.get('restart')}, "
            f"rejected {job.get('rejected_document_count')}, events {[(e['from'], e['to'], e['reason'][:80]) for e in (job.get('events') or [])[-6:]]}"
        )
        log(
            f"totals: {minutes} minutes, {rig.ops} write transactions, {rows} rows at the end, {checks} oracle checks, {dict(tally)}, RSS {service.rss_mb():.0f} MB"
        )
    finally:
        if stop_writers is not None:
            await stop_writers()
        series.close()
        await rig.stop()
        proxy.terminate()
