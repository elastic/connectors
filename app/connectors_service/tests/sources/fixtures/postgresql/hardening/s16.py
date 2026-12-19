#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 16: the one streaming job of a connector.

python s16.py ladder [kills]      SIGKILL of the service at random moments under write load
python s16.py two [rounds]        two services: one reader at a time, takeover within the timeout
python s16.py changes             configuration and selection changes while streaming
python s16.py pause               cancel, resume before and after the deadline, changes while stopped
python s16.py deleted             the job document is deleted while it streams and while it is stopped
python s16.py dead [rounds]       the job is canceled while its worker is dead
python s16.py full                a streamed update right before a full sync is not overwritten
"""

import asyncio
import sys
import time

from f import FULL, INCREMENTAL, STREAMED, Rig
from h import Service, Table, check, log, rng, run, section, wait_for

PHASE = sys.argv[1]
TAKEOVER = 10
SETTINGS = f"  streaming_takeover_timeout: {TAKEOVER}\n"


def selection(streaming=tuple(STREAMED), full=tuple(FULL), extra=None):
    return (
        dict.fromkeys(streaming, "streaming")
        | dict.fromkeys(INCREMENTAL, ("incremental", "u"))
        | dict.fromkeys(full, "full")
        | (extra or {})
    )


async def slots(rig):
    return [
        dict(row)
        for row in await rig.admin.fetch(
            "SELECT slot_name, active, wal_status, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint AS retained "
            "FROM pg_replication_slots WHERE database = $1 ORDER BY slot_name",
            rig.db,
        )
    ]


async def publications(rig):
    return await rig.admin.fetchval("SELECT count(*) FROM pg_publication")


async def walsenders(rig):
    return await rig.admin.fetchval(
        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'walsender' AND datname = $1",
        rig.db,
    )


async def job(rig):
    return await rig.connector.streaming_job()


async def job_is(rig, *statuses, timeout=120):
    async def _is():
        doc = await job(rig)
        return doc if doc is not None and doc["status"] in statuses else None

    return await wait_for(f"the streaming job to be {statuses}", _is, timeout)


async def no_stranded_slot(rig, label, expected=1):
    """The connector holds at most the slot its stream reads."""

    async def _settled():
        return len(await slots(rig)) <= expected

    try:
        await wait_for("the slots to settle", _settled, 90)
    except TimeoutError:
        pass
    found = await slots(rig)
    check(
        len(found) <= expected,
        f"{label}: {len(found)} replication slots of the connector, at most {expected} expected ({[s['slot_name'] for s in found]})",
    )
    return found


def summary(doc):
    return {
        "status": doc["status"],
        "generation": doc.get("generation"),
        "write_epoch": doc.get("write_epoch"),
        "position": doc.get("position"),
        "restart": (doc.get("restart") or {}).get("count"),
        "streams": {
            name: stream.get("snapshot")
            for name, stream in (doc.get("streams") or {}).items()
        },
    }


async def ladder():
    kills = int(sys.argv[2]) if len(sys.argv) > 2 else 30
    rig = Rig("ladder", service_extra=SETTINGS)
    await rig.start()
    connector = rig.connector
    try:
        await rig.first_sync()
        started = await job_is(rig, "in_progress")
        epochs = [started["write_epoch"]]
        positions = []
        stop = rig.writers(3, pause=0.05)
        for number in range(1, kills + 1):
            await asyncio.sleep(rng.uniform(1, 14))
            before = await job(rig)
            rig.service.kill()
            await asyncio.sleep(rng.uniform(0, 3))
            rig.service.start()
            doc = await job_is(rig, "in_progress", timeout=TAKEOVER + 120)

            async def _claimed(previous=before):
                current = await job(rig)
                return (
                    current
                    if current["worker_id"] != previous.get("worker_id")
                    and current["status"] == "in_progress"
                    else None
                )

            doc = await wait_for("a new worker", _claimed, TAKEOVER + 120)
            epochs.append(doc["write_epoch"])
            positions.append((before.get("position") or {}).get("lsn"))
            log(
                f"kill {number}: was {before['status']} at {(before.get('position') or {}).get('lsn')}, "
                f"claimed again with epoch {doc['write_epoch']}, generation {doc['generation']}"
            )
            if number % 10 == 0:
                await connector.one_streaming_job(f"after {number} kills")
        await stop()
        await rig.clean(f"after {kills} kills under load", timeout=300)
        check(
            epochs == sorted(set(epochs)),
            f"every claim after a kill got a higher write epoch ({epochs[0]} .. {epochs[-1]}, {len(epochs)} claims)",
        )
        doc = await job(rig)
        check(
            doc["generation"] == started["generation"],
            f"a kill does not start a new generation (generation {doc['generation']})",
        )
        check(
            (doc.get("restart") or {}).get("count", 0) == 0,
            f"a takeover is not a failure (restart count {(doc.get('restart') or {}).get('count')})",
        )
        await connector.one_streaming_job(f"after {kills} kills")
        await no_stranded_slot(rig, f"after {kills} kills")
        rig.check_monitor("kill ladder")
        log(f"writes of the load: {rig.ops} transactions")
    finally:
        await rig.stop()


async def two():
    rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 6
    rig = Rig("pair", service_extra=SETTINGS)
    await rig.start()
    connector = rig.connector
    first = rig.service
    second = Service(f"{first.name}-b", [rig.cid], service_extra=SETTINGS)
    readers = []
    sampling = True

    async def sample():
        while sampling:
            try:
                readers.append(await walsenders(rig))
            except Exception:
                pass
            await asyncio.sleep(0.2)

    try:
        await rig.first_sync()
        second.start()
        sampler = asyncio.create_task(sample())
        stop = rig.writers(3, pause=0.05)
        await asyncio.sleep(20)
        for number in range(1, rounds + 1):
            doc = await job_is(rig, "in_progress", timeout=120)
            owner = (
                first
                if first.alive() and first.grep(doc["worker_id"])
                else second
                if second.alive() and second.grep(doc["worker_id"])
                else None
            )
            if owner is None:
                # The claim is only logged at debug level, the service that streams says so.
                owner = max(
                    (first, second),
                    key=lambda s: (
                        len(s.grep("Streaming the changes")) if s.alive() else -1
                    ),
                )
            other = second if owner is first else first
            since = other.log_size()
            killed = time.monotonic()
            owner.kill()

            async def _taken(previous=doc["worker_id"]):
                current = await job(rig)
                return (
                    current
                    if current["status"] == "in_progress"
                    and current["worker_id"] != previous
                    else None
                )

            taken = await wait_for("the other service to take over", _taken, 180)
            took = time.monotonic() - killed
            check(
                took <= TAKEOVER + 15,
                f"round {number}: the other service took the job over {took:.1f} s after the kill (timeout {TAKEOVER} s, poll 2 s)",
            )
            check(
                taken["write_epoch"] > doc["write_epoch"],
                f"round {number}: the takeover has a higher write epoch ({doc['write_epoch']} -> {taken['write_epoch']})",
            )
            log(
                f"round {number}: {other.name} took over, 'Taking over' logged {len(other.grep('Taking over a streaming sync', since))} times"
            )
            await asyncio.sleep(rng.uniform(3, 10))
            owner.start()
            await asyncio.sleep(rng.uniform(5, 12))
            await connector.one_streaming_job(f"round {number}")
        await stop()
        await rig.clean(f"after {rounds} takeovers between two services", timeout=300)
        sampling = False
        await sampler
        check(
            max(readers) <= 1,
            f"never more than one process read the slot ({len(readers)} samples, max {max(readers)}, with a reader in {sum(1 for r in readers if r)} of them)",
        )
        errors = [
            j
            for j in await connector.jobs()
            if j["status"] == "error" and j["job_type"] != "streaming"
        ]
        check(not errors, f"no content sync failed ({len(errors)})")
        await connector.one_streaming_job("two services")
        await no_stranded_slot(rig, "two services")
        rig.check_monitor("two services")
    finally:
        sampling = False
        second.kill()
        await rig.stop()


async def changes():
    rig = Rig("changes", service_extra=SETTINGS)
    await rig.start()
    connector = rig.connector
    try:
        await rig.first_sync()
        stop = rig.writers()

        section("A configuration field that keeps the position")

        async def _streaming():
            doc = await job(rig)
            return doc if doc["status"] == "in_progress" and doc["position"] else None

        before = await wait_for("a saved position", _streaming, 120)
        await connector.reconfigure(fetch_size=77)

        async def _next_generation(generation=before["generation"]):
            doc = await job(rig)
            return (
                doc
                if doc["generation"] > generation and doc["status"] == "in_progress"
                else None
            )

        doc = await wait_for("the reader to restart", _next_generation, 90)
        check(
            doc["position"] is not None
            and all(s["snapshot"] == "done" for s in doc["streams"].values()),
            f"fetch_size changed: generation {before['generation']} -> {doc['generation']}, position and snapshots kept ({summary(doc)})",
        )
        check(
            doc["connector"]["configuration"]["fetch_size"]["value"] == 77,
            "the job has the new configuration",
        )
        check(
            doc["write_epoch"] > before["write_epoch"],
            f"the new generation has a higher write epoch ({before['write_epoch']} -> {doc['write_epoch']})",
        )
        await stop()
        await rig.clean("after a harmless configuration change", timeout=180)
        stop = rig.writers()
        await no_stranded_slot(rig, "after a harmless configuration change")

        section("A configuration field that points at other data")
        slot_before = [s["slot_name"] for s in await slots(rig)]
        await rig.owner.execute(
            "CREATE TABLE extra (k integer PRIMARY KEY, rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text)); "
            "INSERT INTO extra (k) SELECT g FROM generate_series(1, 300) g"
        )
        dropped = rig.service.log_size()
        await connector.reconfigure(
            tables="items,orders,fixed,inc,inc_fixed,plain,plain_fixed,extra"
        )

        async def _invalidated():
            doc = await job(rig)
            return (
                doc
                if doc["position"] is None
                and all(s["snapshot"] == "pending" for s in doc["streams"].values())
                else None
            )

        doc = await wait_for("the position to be cleared", _invalidated, 120)
        check(
            True,
            f"tables changed: the position is cleared and every stream waits for a snapshot ({summary(doc)})",
        )
        check(
            doc["status"] in ("suspended", "pending"),
            f"the job waits for a full sync without failing ({doc['status']})",
        )

        async def _released():
            # The job creates the slot again at once for the snapshots it takes itself.
            return rig.service.grep("Dropped replication slot", dropped)

        await wait_for(
            "the slot of the old configuration to be released", _released, 120
        )
        check(
            True,
            f"the slot the old position belonged to was released ({slot_before} -> {[s['slot_name'] for s in await slots(rig)]})",
        )
        await connector.sync("full")
        await rig.streaming_recovers("after the configuration change")
        await stop()
        await rig.clean("after new snapshots", timeout=240)
        stop = rig.writers()
        await no_stranded_slot(rig, "after the configuration that needed new snapshots")

        section("A table is selected for streaming")

        async def _has_position():
            doc = await job(rig)
            return doc if doc["status"] == "in_progress" and doc["position"] else None

        before = await wait_for("a saved position", _has_position, 120)
        await connector.select(selection(extra={"extra": "streaming"}))

        async def _pending_extra():
            doc = await job(rig)
            entry = doc["streams"].get("table:public.extra")
            return doc if entry and doc["status"] == "in_progress" else None

        doc = await wait_for("the new stream to get its entry", _pending_extra, 90)
        entry = doc["streams"]["table:public.extra"]
        check(
            entry["snapshot"] == "pending"
            and all(
                doc["streams"][f"table:public.{name}"]["snapshot"] == "done"
                for name in STREAMED
            ),
            f"extra waits for its snapshot, the other streams stay done ({summary(doc)})",
        )
        check(
            doc["position"] is not None
            and doc["position"]["slot"] == before["position"]["slot"],
            f"the position stays in the same slot ({before['position']} -> {doc['position']})",
        )
        await rig.owner.execute(
            "UPDATE items SET v = 'while extra waits' WHERE k % 97 = 0"
        )
        await stop()
        await rig.clean(
            "the other streams keep streaming while extra waits", timeout=120
        )
        stop = rig.writers()
        await connector.sync("full")
        await rig.streaming_recovers("after the full sync for extra")
        await rig.owner.execute(
            "UPDATE extra SET v = 'streamed' WHERE k % 3 = 0; DELETE FROM extra WHERE k % 50 = 0"
        )
        extra = Table("extra", ["k"])
        await connector.expect_clean(
            rig.admin,
            [extra],
            "extra is streamed after the full sync",
            allow=("orphans",),
            timeout=120,
        )
        await no_stranded_slot(rig, "after a table was added")

        section("The key of a streamed table changes")
        before = await job_is(rig, "in_progress")
        await rig.owner.execute(
            "ALTER TABLE extra DROP CONSTRAINT extra_pkey; ALTER TABLE extra ADD PRIMARY KEY (k, rid)"
        )
        await rig.owner.execute(
            "UPDATE extra SET v = 'after the key change' WHERE k % 7 = 0"
        )

        async def _extra_pending():
            doc = await job(rig)
            entry = doc["streams"].get("table:public.extra") or {}
            return doc if entry.get("snapshot") == "pending" else None

        doc = await wait_for("extra to wait for a new snapshot", _extra_pending, 180)
        check(
            all(
                doc["streams"][f"table:public.{name}"]["snapshot"] == "done"
                for name in STREAMED
            ),
            f"only extra goes back to pending ({summary(doc)})",
        )
        await rig.streaming_recovers("after the key change", full_sync_allowed=True)
        doc = await job_is(rig, "in_progress", timeout=300)
        if doc["streams"]["table:public.extra"]["snapshot"] != "done":
            await connector.sync("full")
            await rig.streaming_recovers("after the full sync for the new key")
        await rig.owner.execute(
            "UPDATE extra SET v = 'streamed with the new key' WHERE k % 5 = 0"
        )
        extra = Table("extra", ["k", "rid"])
        await connector.expect_clean(
            rig.admin,
            [extra],
            "extra with its new key",
            allow=("orphans",),
            timeout=180,
        )
        await stop()
        await rig.clean("the other streams after the key change", timeout=120)
        stop = rig.writers()

        section("A table is no longer selected")
        await connector.select(selection())

        async def _removed():
            doc = await job(rig)
            return (
                doc
                if "table:public.extra" not in doc["streams"]
                and doc["status"] == "in_progress"
                else None
            )

        doc = await wait_for("the entry of extra to be removed", _removed, 90)
        check(
            doc["position"] is not None,
            f"the entry is gone and the position stays ({summary(doc)})",
        )
        await stop()
        await rig.clean("after a table was removed", timeout=180)
        await connector.sync("full")
        await rig.streaming_recovers("after the last full sync")
        count = (
            await connector.es.count(
                index=connector.index,
                query={"term": {"_sync_stream": "table:public.extra"}},
            )
        )["count"]
        check(
            count == 0,
            f"the full sync deleted the documents of the removed table ({count} left)",
        )
        await rig.verify_all("at the end")
        await connector.one_streaming_job("configuration and selection changes")
        await no_stranded_slot(rig, "at the end")
        rig.check_monitor("configuration and selection changes")
        log(
            f"events of the job: {[(e['from'], e['to'], e['reason'][:80]) for e in (await job(rig))['events'][-8:]]}"
        )
    finally:
        await rig.stop()


async def pause():
    rig = Rig("pause", service_extra=SETTINGS)
    await rig.start()
    connector = rig.connector
    try:
        await rig.first_sync()
        stop = rig.writers()
        await asyncio.sleep(10)

        section("Cancel, write for a while, resume before the deadline")

        async def _has_position():
            doc = await job(rig)
            return doc if doc["status"] == "in_progress" and doc["position"] else None

        before = await wait_for("a saved position", _has_position, 120)
        slot = before["position"]["slot"]
        await connector.api(
            "PUT", f"/_connector/_sync_job/{connector.streaming_job_id}/_cancel"
        )
        doc = await job_is(rig, "canceled")
        flag = (await connector.raw())["scheduling"]["streaming"]["enabled"]
        check(
            flag is False, "canceling the job turned scheduling.streaming.enabled off"
        )
        check(
            doc["position"] is not None and doc.get("release_at"),
            f"the canceled job keeps its position until {doc.get('release_at')} ({summary(doc)})",
        )
        await asyncio.sleep(30)
        held = await slots(rig)
        check(
            [s["slot_name"] for s in held] == [slot] and not held[0]["active"],
            f"the slot is kept and nobody reads it ({held})",
        )
        check(
            (await job(rig))["status"] == "canceled",
            "the job stays canceled while the writes go on",
        )
        full_before = len(rig.service.grep("Executing full sync"))
        await connector.set_streaming(True)
        doc = await job_is(rig, "in_progress")
        check(
            doc["generation"] == before["generation"] + 1 and doc["release_at"] is None,
            f"turned on again: generation {before['generation']} -> {doc['generation']}, no deadline left",
        )
        check(
            doc["position"]["slot"] == slot
            and all(s["snapshot"] == "done" for s in doc["streams"].values()),
            f"it continues in the same slot without a snapshot ({summary(doc)})",
        )
        await stop()
        await rig.clean("resumed before the deadline", timeout=240)
        check(
            len(rig.service.grep("Executing full sync")) == full_before,
            "no full sync ran for the resume",
        )
        await no_stranded_slot(rig, "resumed before the deadline")

        section(
            "Stopped: changes and a restart of the service do not resume the stream"
        )
        await connector.set_streaming(False, pause_retention=3600)
        await job_is(rig, "canceled")
        await connector.reconfigure(fetch_size=55)
        await connector.select(
            selection(streaming=("items", "fixed"), full=tuple(FULL) + ("orders",))
        )
        await asyncio.sleep(15)
        doc = await job(rig)
        check(
            doc["status"] == "canceled"
            and doc["connector"]["configuration"]["fetch_size"]["value"] == 55
            and "table:public.orders" not in doc["streams"],
            f"configuration and selection changed while stopped: the job has them and stays canceled ({summary(doc)})",
        )
        rig.service.stop()
        rig.service.start()
        await asyncio.sleep(20)
        doc = await job(rig)
        check(
            doc["status"] == "canceled",
            f"the service was restarted: the job is still canceled ({doc['status']})",
        )
        check(len(await slots(rig)) == 1, "the slot is still kept")
        await connector.select(selection())
        await asyncio.sleep(8)

        section("Stopped past the deadline")
        await connector.set_streaming(True)
        await job_is(rig, "pending", "suspended", "in_progress")
        await connector.sync("full")
        await rig.streaming_recovers("before the short pause")
        await rig.owner.execute(
            "UPDATE items SET v = 'before the short pause' WHERE k % 91 = 0"
        )
        await rig.clean("before the short pause", timeout=120)
        await connector.set_streaming(False, pause_retention=20)
        doc = await job_is(rig, "canceled")
        log(f"paused until {doc.get('release_at')}")
        await rig.owner.execute(
            "UPDATE items SET v = 'during the short pause' WHERE k % 89 = 0"
        )

        async def _released():
            current = await job(rig)
            return (
                current
                if current["position"] is None
                and current.get("release_at") is None
                and all(s["snapshot"] == "pending" for s in current["streams"].values())
                else None
            )

        doc = await wait_for("the paused job to be released", _released, 120)
        check(
            True,
            f"past the deadline: position cleared, every stream waits for a snapshot ({summary(doc)})",
        )
        check(
            any("not turned on again in time" in e["reason"] for e in doc["events"]),
            "the job records why",
        )
        check(not await slots(rig), f"the slot is gone ({await slots(rig)})")
        check(await publications(rig) == 0, "the publication is gone")
        retained = await rig.admin.fetchval(
            "SELECT count(*) FROM pg_replication_slots WHERE database = $1", rig.db
        )
        check(retained == 0, "no slot retains WAL for the connector")
        check(
            bool(rig.service.grep("was not turned on again in time")),
            "the service logged the release",
        )

        await connector.set_streaming(True)
        doc = await job_is(rig, "pending", "suspended")
        await asyncio.sleep(10)
        doc = await job(rig)
        check(
            doc["status"] == "in_progress",
            f"turned on after the deadline: the job reads its tables again itself ({summary(doc)})",
        )
        await connector.sync("full")
        await rig.streaming_recovers("after the deadline")
        await rig.owner.execute(
            "UPDATE items SET v = 'after the deadline' WHERE k % 83 = 0"
        )
        await rig.clean("resumed after the deadline with new snapshots", timeout=240)
        await connector.one_streaming_job("pause and resume")
        await no_stranded_slot(rig, "pause and resume")
        rig.check_monitor("pause and resume")
        log(
            f"events of the job: {[(e['from'], e['to'], e['reason'][:70]) for e in (await job(rig))['events'][-10:]]}"
        )
    finally:
        await rig.stop()


async def deleted():
    rig = Rig("deleted", service_extra=SETTINGS)
    await rig.start()
    connector = rig.connector

    async def delete():
        await connector.delete_streaming_job()

    async def recreated():
        async def _again():
            doc = await job(rig)
            return doc if doc is not None else None

        return await wait_for("the job document to exist again", _again, 60)

    try:
        await rig.first_sync()
        for round_, running in enumerate((True, False), start=1):
            section(
                f"The job document is deleted while the job is {'in progress' if running else 'suspended by a stopped service'}"
            )
            stop = rig.writers()
            await asyncio.sleep(10)
            before = await job_is(rig, "in_progress")
            if not running:
                rig.service.stop()
                await job_is(rig, "suspended")
            since = rig.service.log_size()
            await delete()
            if not running:
                rig.service.start()
            doc = await recreated()
            check(
                doc["position"] is None
                and all(s["snapshot"] == "pending" for s in doc["streams"].values()),
                f"round {round_}: created again without a position and without snapshots ({summary(doc)})",
            )

            async def _released(since=since):
                # The job creates the slot again at once for the snapshots it takes itself.
                return rig.service.grep("Dropped replication slot", since)

            await wait_for("the slots to be released", _released, 120)
            check(
                True,
                f"round {round_}: the source released the slot of the lost position (was {(before.get('position') or {}).get('slot')})",
            )
            # The first run of the new job fails when the worker of the deleted job still reads the slot, and the scheduler starts it again.
            doc = await job_is(rig, "in_progress", timeout=180)
            check(
                True,
                f"round {round_}: the job reads its tables again itself (restart count {(doc.get('restart') or {}).get('count')})",
            )
            await stop()
            first_try = await connector.sync("full", expect=None)
            if first_try["status"] != "completed":
                # The epoch counter went with the document: the first job that meets a higher version raises it.
                check(
                    "a later claim of the connector wrote it"
                    in str(first_try.get("error")),
                    f"round {round_}: the first full sync fails on the versions of the lost epochs ({str(first_try.get('error'))[:120]})",
                )
                await connector.sync("full")
            await rig.streaming_recovers(f"round {round_}: after the full sync")
            await rig.owner.execute(
                "UPDATE items SET v = 'after the delete' WHERE k % 79 = 0"
            )
            await rig.clean(f"round {round_}: new snapshots", timeout=300)
            await connector.one_streaming_job(f"round {round_}")
            await no_stranded_slot(rig, f"round {round_}")
        await rig.verify_all("at the end")
        rig.check_monitor("deleted job document")
    finally:
        await rig.stop()


async def full():
    rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 5
    rig = Rig("fullvs", service_extra=SETTINGS)
    await rig.start()
    connector = rig.connector
    try:
        await rig.first_sync()
        for number in range(1, rounds + 1):
            stop = rig.writers(3, pause=0.05)
            await asyncio.sleep(6)
            # Updates that are streamed right before, and while, the full sync is claimed.
            marker = f"streamed before full sync {number}"
            await rig.owner.execute(
                "UPDATE items SET v = $1 WHERE k % 53 = $2", marker, number
            )
            job_id = await connector.create_job("full")
            await rig.owner.execute(
                "UPDATE orders SET v = $1 WHERE seq % 53 = $2", marker, number
            )
            doc = await connector.wait_job(job_id, timeout=600)
            check(
                doc["status"] == "completed",
                f"round {number}: the full sync completed ({doc['status']})",
            )
            await stop()
            await rig.streaming_recovers(f"round {number}: after the full sync")
            await rig.clean(
                f"round {number}: no update was overwritten by an older snapshot row",
                timeout=240,
            )
            overlap = [
                j
                for j in await connector.jobs()
                if j["id"] == job_id and j.get("started_at")
            ]
            log(
                f"round {number}: full sync {job_id} started {overlap[0]['started_at'] if overlap else '?'}"
            )
        both = list(rig.service.grep("has to stop before a full sync can start"))
        log(f"full syncs that had to wait for the streaming job: {len(both)}")
        await rig.verify_all("at the end")
        await connector.one_streaming_job("full syncs next to the stream")
        await no_stranded_slot(rig, "at the end")
        rig.check_monitor("full syncs next to the stream")
    finally:
        await rig.stop()


async def dead():
    rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 3
    rig = Rig("dead", service_extra=SETTINGS)
    await rig.start()
    connector = rig.connector
    first = rig.service
    second = Service(f"{first.name}-b", [rig.cid], service_extra=SETTINGS)
    try:
        await rig.first_sync()
        second.start()
        stop = rig.writers()
        for number in range(1, rounds + 1):
            section(f"Round {number}: the worker is killed, then the job is canceled")

            async def _streaming():
                doc = await job(rig)
                return (
                    doc
                    if doc["status"] == "in_progress"
                    and doc["position"]
                    and (first.grep(doc["worker_id"]) or second.grep(doc["worker_id"]))
                    else None
                )

            before = await wait_for("a saved position", _streaming, 120)
            owner = first if first.grep(before["worker_id"]) else second
            other = second if owner is first else first
            # In the last round no service runs when the job is canceled.
            alone = number == rounds
            if alone:
                other.kill()
            owner.kill()
            killed = time.monotonic()
            await connector.api(
                "PUT", f"/_connector/_sync_job/{connector.streaming_job_id}/_cancel"
            )
            check(
                (await job(rig))["status"] == "canceling",
                f"round {number}: the job is canceling and its worker is dead",
            )
            if alone:
                other.start()
            doc = await job_is(rig, "canceled", timeout=120)
            took = time.monotonic() - killed
            check(
                took <= TAKEOVER + 15,
                f"round {number}: {'a service that started afterwards' if alone else 'the other service'} ended the job {took:.1f} s after the kill (timeout {TAKEOVER} s, poll 2 s)",
            )
            flag = (await connector.raw())["scheduling"]["streaming"]["enabled"]
            check(flag is False, f"round {number}: scheduling.streaming.enabled is off")
            check(
                doc["position"] is not None and doc.get("release_at"),
                f"round {number}: the job keeps its position until {doc.get('release_at')} ({summary(doc)})",
            )
            held = await slots(rig)
            check(
                [s["slot_name"] for s in held] == [before["position"]["slot"]],
                f"round {number}: the slot is kept ({[s['slot_name'] for s in held]})",
            )
            owner.start()
            await asyncio.sleep(15)
            check(
                (await job(rig))["status"] == "canceled",
                f"round {number}: the job stays canceled after the killed service is back",
            )
            await connector.set_streaming(True)
            doc = await job_is(rig, "in_progress")
            check(
                doc["generation"] == before["generation"] + 1
                and doc["write_epoch"] > before["write_epoch"],
                f"round {number}: turned on again: generation {before['generation']} -> {doc['generation']}, write epoch {before['write_epoch']} -> {doc['write_epoch']}",
            )
            await connector.one_streaming_job(f"round {number}")
        await stop()
        await rig.clean("after the cancels of a dead worker", timeout=240)
        await no_stranded_slot(rig, "canceled with a dead worker")
    finally:
        second.kill()
        await rig.stop()


async def main():
    await {
        "ladder": ladder,
        "two": two,
        "changes": changes,
        "pause": pause,
        "deleted": deleted,
        "full": full,
        "dead": dead,
    }[PHASE]()


asyncio.run(run(main))
