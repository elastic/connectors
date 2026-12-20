#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 11: what the framework does around a PostgreSQL stream: a frozen worker that is taken over,
rejected documents, lag, and write epochs across job types.

python s11.py zombie [takeover seconds] [iterations] [no-wal-sender-timeout]
python s11.py rejected | lag | epochs
"""

import asyncio
import signal
import sys
import time

from elasticsearch import ApiError
from f import FULL, INCREMENTAL, PORT, STREAMED, Rig, docker
from h import JOB_API, SUFFIX, Service, Table, check, log, run, section, wait_for

PHASE = sys.argv[1]
EVERYTHING = list(STREAMED | INCREMENTAL | FULL)


async def seen(service, text, since, timeout):
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        if service.grep(text, since):
            return time.monotonic() - started
        await asyncio.sleep(0.5)
    return None


async def job_doc(connector, job_id):
    if JOB_API:
        return await connector.job(job_id)
    return (await connector.es.get(index=".elastic-connectors-sync-jobs", id=job_id))[
        "_source"
    ]


async def frozen_worker_is_refused(connector, held, i):
    """What the frozen worker would send when it wakes up: Elasticsearch has to refuse it, whatever the worker itself notices."""
    answers = []
    for body in (
        {"position": {"lsn": "0/0"}},
        {"lease_duration": "60000ms"},
        {"status": "suspended"},
    ):
        try:
            await connector.api(
                "PUT",
                f"/_connector/_sync_job/{connector.streaming_job_id}/_checkpoint",
                {"worker_id": held["worker_id"], "write_epoch": held["write_epoch"]}
                | body,
            )
            answers.append(200)
        except ApiError as e:
            answers.append((e.status_code, e.body["error"]["type"]))
    after = await connector.streaming_job()
    check(
        answers == [(409, "status_exception")] * 3
        and after["worker_id"] != held["worker_id"]
        and after["status"] == "in_progress"
        and (after.get("position") or {}).get("lsn") != "0/0",
        f"round {i}: Elasticsearch refuses a position, a heartbeat and a status from the frozen worker "
        f"({held['worker_id'][:8]} epoch {held['write_epoch']}, the job is held by {after['worker_id'][:8]} epoch {after['write_epoch']}): {answers}",
    )


async def zombie():
    takeover = int(sys.argv[2]) if len(sys.argv) > 2 else 60
    iterations = int(sys.argv[3]) if len(sys.argv) > 3 else 3
    no_timeout = "no-wal-sender-timeout" in sys.argv
    settings = f"  streaming_takeover_timeout: {takeover}\n"
    rig = Rig(f"zombie{takeover}{'n' if no_timeout else ''}", service_extra=settings)
    await rig.start()
    connector = rig.connector
    if no_timeout:
        await rig.admin.execute(
            f"ALTER ROLE pghc IN DATABASE {rig.db} SET wal_sender_timeout = 0"
        )
    first = rig.service
    second = Service(f"{first.name}-b", [rig.cid], service_extra=settings)
    try:
        await rig.first_sync()
        second.start()
        for i in range(1, iterations + 1):
            running, other = (first, second) if i % 2 else (second, first)
            section(
                f"Round {i}: the worker of the streaming job freezes for longer than the takeover time of {takeover} s"
            )
            # The job has to be with the service that is about to freeze.
            other.stop()
            await asyncio.sleep(3)
            if not running.alive():
                running.start()
            await rig.streaming_recovers(f"round {i}: before the freeze")
            other.start()
            await asyncio.sleep(10)
            stop = rig.writers(3, pause=0.05)
            await asyncio.sleep(8)
            since = other.log_size()
            held = await connector.streaming_job()
            frozen = time.monotonic()
            running.process.send_signal(signal.SIGSTOP)
            log(f"round {i}: service {running.name} frozen under load")
            took = await seen(other, "Streaming the changes", since, takeover + 400)
            check(
                took is not None,
                f"round {i}: the other service streams {took and round(took)} s after the freeze",
            )
            if JOB_API:
                await frozen_worker_is_refused(connector, held, i)
            busy = len(other.grep("is active for PID", since))
            log(
                f"round {i}: 'replication slot is active' was answered {busy} times to the new worker, slot: {await connector.slot_row(rig.admin)}"
            )
            await asyncio.sleep(15)
            await stop()
            await rig.clean(f"round {i}: the new worker caught up", timeout=300)
            # Rows the frozen worker still holds old versions of.
            await rig.owner.execute(
                "DELETE FROM items WHERE k IN (SELECT k FROM items ORDER BY k DESC LIMIT 300)"
            )
            await rig.owner.execute(
                "UPDATE items SET v = 'after the takeover' WHERE k IN (SELECT k FROM items ORDER BY k DESC LIMIT 600)"
            )
            await rig.clean(
                f"round {i}: the new worker applied later changes", timeout=120
            )
            since_frozen = running.log_size()
            running.process.send_signal(signal.SIGCONT)
            log(
                f"round {i}: service {running.name} continues after {time.monotonic() - frozen:.0f} s"
            )
            await asyncio.sleep(45)
            await rig.clean(
                f"round {i}: nothing stale or resurrected after the frozen worker woke up"
            )
            log(
                f"round {i}: the worker that woke up: {[line[-160:] for line in running.grep('took the sync job over', since_frozen)[:1] + running.grep('StaleW', since_frozen)[:1]]}"
            )
            active = await connector.jobs("streaming", ("in_progress",))
            check(len(active) == 1, f"round {i}: one streaming job is in progress")
            await connector.one_streaming_job(f"round {i}")
            await rig.owner.execute(
                "UPDATE items SET v = 'after the wake-up' WHERE k IN (SELECT k FROM items ORDER BY k LIMIT 500)"
            )
            await rig.clean(f"round {i}: the stream is alive afterwards", timeout=180)
            rig.check_monitor(f"round {i}")
    finally:
        for service in (first, second):
            if service.process is not None and service.alive():
                service.process.send_signal(signal.SIGCONT)
        second.stop()
        await rig.stop()


async def rejected():
    rig = Rig("rejected", items=5000)
    await rig.start()
    connector = rig.connector
    try:
        await rig.owner.execute(
            "CREATE TABLE typed (k integer PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), n integer); "
            "INSERT INTO typed (k, n) SELECT g, g FROM generate_series(1, 400) g"
        )
        # The catalog has to know the key of the new table before it streams: a later discovery would
        # find it, change the definition of the stream and start a new generation, which counts from zero.
        rig.service.stop()
        rig.service.start()

        async def _discovered():
            catalog = (await connector.raw()).get("catalog") or {}
            return any(
                str(stream.get("name")).endswith("typed") and stream.get("primary_key")
                for stream in catalog.get("streams") or []
            )

        await wait_for("the catalog to have the new table", _discovered, 400)
        selection = dict.fromkeys(STREAMED, "streaming") | {"typed": "streaming"}
        await connector.select(selection)
        typed = Table("typed", ["k"])
        await connector.sync("full")
        await connector.start_streaming()
        job = (await connector.jobs("streaming", ("in_progress",)))[0]["id"]

        section(
            "A column changes its type, 61 rows in one transaction get values the mapping rejects"
        )
        await rig.owner.execute("ALTER TABLE typed ALTER COLUMN n TYPE text")
        before = await connector.saved_lsn()
        await rig.owner.execute(
            "UPDATE typed SET n = 'not a number', v = 'rejected' WHERE k <= 61"
        )
        await rig.owner.execute("UPDATE typed SET v = 'accepted' WHERE k > 300")
        stop = rig.writers()
        await asyncio.sleep(40)
        await stop()
        await rig.clean("the other tables keep streaming", timeout=120)
        clean, diffs = await connector.oracle(rig.admin, [typed], quiet=True)
        check(
            len(diffs[0].stale) == 61 and not diffs[0].missing,
            f"the 61 rejected rows keep their old documents, the others are current (stale {len(diffs[0].stale)}, missing {len(diffs[0].missing)})",
        )
        doc = await job_doc(connector, job)
        log(
            f"job: status {doc['status']}, rejected_document_count {doc.get('rejected_document_count')}, first record {(doc.get('rejected_documents') or [None])[0]}"
        )
        check(doc["status"] == "in_progress", "the streaming job keeps running")
        check(
            (doc.get("rejected_document_count") or 0) >= 61,
            f"the job counts the rejected documents ({doc.get('rejected_document_count')})",
        )
        check(
            any(
                r.get("stream") == typed.stream and "typed_" in str(r.get("id"))
                for r in doc.get("rejected_documents") or []
            ),
            "the job names the rejected documents and their stream",
        )
        after = await connector.saved_lsn()
        check(
            after != before,
            f"the position moved past the rejected rows ({before} -> {after})",
        )
        health = await connector.health()
        check(
            "rejected_documents" in (health.get("issues") or []),
            f"sync_health of the streaming job reports rejected documents ({health.get('status')}, {health.get('issues')})",
        )

        section("The service is killed and started again")
        recorded = await job_doc(connector, job)
        rig.service.kill()
        rig.service.start()

        async def _claimed_again():
            current = await job_doc(connector, job)
            return (
                current
                if current["status"] == "in_progress"
                and current.get("worker_id") != recorded.get("worker_id")
                else None
            )

        await wait_for("a new worker of the streaming job", _claimed_again, 300)
        await asyncio.sleep(10)
        doc = await job_doc(connector, job)
        check(
            doc.get("rejected_document_count") == recorded["rejected_document_count"]
            and doc.get("rejected_documents") == recorded["rejected_documents"]
            and len(doc.get("rejected_documents") or []) >= 61,
            f"after the restart the job has the same count and record of rejected documents "
            f"({doc.get('rejected_document_count')}, {len(doc.get('rejected_documents') or [])} recorded)",
        )
        check(
            await connector.saved_lsn() is not None,
            "after the restart the job has its position",
        )

        section("The rows are repaired in the database")
        await rig.owner.execute("UPDATE typed SET n = '7' WHERE k <= 61")
        await connector.expect_clean(
            rig.admin,
            [typed],
            "the stream indexes the repaired rows",
            allow=("orphans",),
            timeout=120,
        )

        section("A full sync with rows the mapping rejects")
        await rig.owner.execute(
            "UPDATE typed SET n = 'again', v = 'rejected by the full sync' WHERE k <= 30"
        )
        await asyncio.sleep(10)
        doc = await connector.sync("full")
        full = await job_doc(connector, doc["id"]) if "id" in doc else doc
        clean, diffs = await connector.oracle(rig.admin, [typed], quiet=True)
        check(
            len(diffs[0].stale) == 30
            and not diffs[0].missing
            and not diffs[0].resurrected,
            f"the full sync keeps the old documents of the 30 rejected rows (stale {len(diffs[0].stale)}, missing {len(diffs[0].missing)})",
        )
        log(
            f"full sync job: rejected_document_count {full.get('rejected_document_count')}"
        )
        await connector.wait_streaming(180)
        await rig.clean("the stream continues after that full sync", timeout=120)
    finally:
        await rig.stop()


async def lag():
    rig = Rig(
        "lag", items=5000, service_extra="  streaming_lag_warning_threshold: 15\n"
    )
    await rig.start()
    connector = rig.connector

    async def health():
        return await connector.health()

    async def sample(seconds):
        values = []
        started = time.monotonic()
        while time.monotonic() - started < seconds:
            current = await health()
            values.append(
                (
                    current.get("lag_seconds"),
                    current.get("status"),
                    tuple(current.get("issues") or ()),
                )
            )
            await asyncio.sleep(2)
        return values

    try:
        await rig.first_sync()
        await asyncio.sleep(40)
        section("Idle")
        values = await sample(30)
        lags = [v[0] for v in values if v[0] is not None]
        log(
            f"idle: lag {min(lags):.1f} to {max(lags):.1f} s, status {sorted({v[1] for v in values})}"
        )
        check(
            lags and max(lags) < 40,
            "idle: the lag stays below the age of the last report",
        )

        section("Under load")
        stop = rig.writers(3, pause=0.05)
        values = await sample(40)
        await stop()
        lags = [v[0] for v in values if v[0] is not None]
        log(
            f"load: lag {min(lags):.1f} to {max(lags):.1f} s, status {sorted({v[1] for v in values})}"
        )
        check(max(lags) < 40, "load: the lag stays small while the stream keeps up")

        section("PostgreSQL frozen for 45 seconds")
        docker("pause", rig_container())
        try:
            values = await sample(45)
        finally:
            docker("unpause", rig_container())
        lags = [v[0] for v in values if v[0] is not None]
        log(
            f"frozen: lag up to {max(lags):.1f} s, issues {sorted({i for v in values for i in v[2]})}"
        )
        check(
            max(lags) >= 15,
            f"frozen: the lag grows with the outage (up to {max(lags):.1f} s)",
        )
        check(
            any("lagging" in v[2] or "stalled" in v[2] for v in values),
            "frozen: sync_health says lagging or stalled",
        )
        await rig.streaming_recovers("after the freeze")
        await asyncio.sleep(45)
        current = await health()
        check(
            current.get("status") == "healthy"
            and (current.get("lag_seconds") or 0) < 40,
            f"afterwards: healthy again ({current.get('status')}, lag {current.get('lag_seconds')})",
        )
    finally:
        await rig.stop()


def rig_container():
    from f import CONTAINER

    return CONTAINER


async def epochs():
    rig = Rig("epochs", items=3000)
    await rig.start()
    connector = rig.connector
    doc_id = f"{rig.db}_public_items_1"
    epochs_seen = []

    async def version(label):
        doc = await connector.es.get(index=connector.index, id=doc_id)
        connector_epoch = (await connector.raw()).get("write_epoch")
        streaming_epoch = ((await connector.streaming_job()) or {}).get("write_epoch")
        log(
            f"{label}: document version {doc['_version']} (epoch {doc['_version'] >> 38}), write epoch of the content syncs {connector_epoch}, of the streaming job {streaming_epoch}"
        )
        epochs_seen.append((connector_epoch or 0, streaming_epoch or 0))
        return doc["_version"]

    try:
        await connector.sync("full")
        versions = [await version("after the first full sync")]
        await connector.start_streaming()
        await rig.owner.execute("UPDATE items SET v = 'streamed' WHERE k = 1")
        await rig.clean("streaming after the full sync", timeout=120)
        versions.append(await version("after a streamed update"))
        await rig.owner.execute("UPDATE items SET v = 'for the full sync' WHERE k = 1")
        await connector.sync("full")
        await rig.clean("full sync after streaming", ["items"])
        versions.append(await version("after the second full sync"))
        await connector.wait_streaming(180)
        await rig.owner.execute("UPDATE items SET v = 'streamed again' WHERE k = 1")
        await rig.clean("streaming after the second full sync", timeout=120)
        versions.append(await version("after another streamed update"))
        doc = await connector.sync("incremental", expect=None)
        versions.append(await version("after an incremental sync"))
        check(
            versions == sorted(versions)
            and versions[0] < versions[1] < versions[2] < versions[3],
            f"the version of a document grows with every job that writes it ({versions})",
        )
        check(
            all(
                later[0] >= earlier[0] and later[1] >= earlier[1]
                for earlier, later in zip(epochs_seen, epochs_seen[1:], strict=False)
            )
            and all(content % 2 == 0 for content, _ in epochs_seen)
            and all(streaming % 2 == 1 for _, streaming in epochs_seen if streaming),
            f"the write epochs of the content syncs and of the streaming job only go up and never meet ({epochs_seen})",
        )
        await connector.one_streaming_job("after full, streaming and incremental syncs")
        section("Delete and insert of one key, truncate and reload under the same keys")
        for _ in range(20):
            await rig.owner.execute(
                "DELETE FROM fixed WHERE k = 5; INSERT INTO fixed (k) VALUES (5)"
            )
            await rig.owner.execute("DELETE FROM items WHERE k = 2")
            await rig.owner.execute("INSERT INTO items (k, v) VALUES (2, 'again')")
        await rig.owner.execute(
            "BEGIN; TRUNCATE orders; INSERT INTO orders (tenant, seq) SELECT 'a_b', g FROM generate_series(1, 2000) g; COMMIT"
        )
        await rig.owner.execute("TRUNCATE orders")
        await rig.owner.execute(
            "INSERT INTO orders (tenant, seq) SELECT 'a_b', g FROM generate_series(1, 2000) g"
        )
        await rig.clean(
            "deletes and inserts of the same keys, across full syncs and streams",
            timeout=180,
        )
        await connector.sync("full")
        await connector.wait_streaming(180)
        await rig.owner.execute("TRUNCATE orders")
        await rig.owner.execute(
            "INSERT INTO orders (tenant, seq) SELECT 'a_b', g FROM generate_series(1, 2000) g"
        )
        await rig.clean("truncate and reload after another full sync", timeout=180)
        del doc
    finally:
        await rig.stop()


async def main():
    await {"zombie": zombie, "rejected": rejected, "lag": lag, "epochs": epochs}[
        PHASE
    ]()


assert SUFFIX is not None and PORT
asyncio.run(run(main))
