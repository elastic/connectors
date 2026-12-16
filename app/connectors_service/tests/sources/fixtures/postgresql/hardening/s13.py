#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 13: soak. Hours of mixed writes on streamed, incremental and full tables, with schema changes,
a fault every few minutes, scheduled syncs, and an oracle check every five minutes.

The connector reaches PostgreSQL (PGH_FAULT_PORT, container PGH_FAULT_CONTAINER) through `netproxy.Proxy`.
With PGH_ES_CONTAINER set, the faults include restarts of that Elasticsearch container.

python s13.py [minutes] [minutes between faults]
"""

import asyncio
import os
import random
import subprocess
import sys
import time

import asyncpg
from f import FULL, INCREMENTAL, PORT, STREAMED, Rig, docker
from h import LOGS, check, es, log, run, section, wait_for
from netproxy import Proxy

MINUTES = float(sys.argv[1]) if len(sys.argv) > 1 else 240
FAULT_EVERY = int(sys.argv[2]) if len(sys.argv) > 2 else 7
ES_CONTAINER = os.environ.get("PGH_ES_CONTAINER")
PROXY_PORT = int(os.environ.get("PGH_PROXY_PORT", "19692"))
EVERYTHING = list(STREAMED | INCREMENTAL | FULL)
rng = random.Random(13)
counts = {}


def count(name):
    counts[name] = counts.get(name, 0) + 1


async def ddl(rig, n):
    """One schema change of a streamed table that streaming has to follow without a full sync."""
    statements = [
        f"ALTER TABLE items ADD COLUMN extra_{n} integer DEFAULT {n}",
        f"ALTER TABLE items ADD COLUMN note_{n} text",
        "VACUUM FULL orders",
        "REINDEX TABLE items",
        "CLUSTER orders USING orders_pkey",
        f"ALTER TABLE orders ADD COLUMN amount_{n} numeric(12, 2) DEFAULT 1.5",
        "ALTER TABLE items ALTER COLUMN pad TYPE varchar(400)",
        "ALTER TABLE items ALTER COLUMN pad TYPE text",
        "ANALYZE",
    ]
    dropped = await rig.admin.fetch(
        "SELECT attname FROM pg_attribute WHERE attrelid = 'items'::regclass AND attname LIKE 'extra_%' AND NOT attisdropped ORDER BY attname LIMIT 1"
    )
    if dropped and n % 3 == 0:
        statements.append(f"ALTER TABLE items DROP COLUMN {dropped[0]['attname']}")
    statement = rng.choice(statements)
    try:
        await rig.owner.execute(statement, timeout=300)
        count("ddl")
        return statement
    except (asyncpg.PostgresError, OSError, asyncio.TimeoutError) as e:
        return f"{statement} failed: {e}"


async def fault(rig, proxy, n):
    """One failure. Returns what it was."""
    service = rig.service
    kinds = [
        "kill service",
        "terminate walsender",
        "restart postgres",
        "pause postgres",
        "stall replication",
        "terminate backends",
        "stall everything",
        "kill service",
        "terminate walsender",
        "pause postgres",
    ]
    if ES_CONTAINER:
        kinds[1:1] = ["restart elasticsearch"]
        kinds[6:6] = ["kill service", "restart elasticsearch"]
    kind = kinds[n % len(kinds)]
    count(kind)
    if kind == "kill service":
        service.kill()
        await rig.abandon_content_jobs()
        service.start()
    elif kind == "restart elasticsearch":
        docker("restart", "-t", "20", ES_CONTAINER, check_=False)

        async def _answers():
            try:
                health = await es.cluster.health(
                    index=".elastic-connectors*", wait_for_status="yellow", timeout="5s"
                )
                return not health["timed_out"]
            except Exception:
                return False

        await wait_for("Elasticsearch to answer again", _answers, 300, 2)
    elif kind == "terminate walsender":
        await rig.admin.execute(
            "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE active_pid IS NOT NULL AND database = current_database()"
        )
    elif kind == "restart postgres":
        docker("restart", "-t", "30", rig_container(), check_=False)
        await rig.reconnect()
    elif kind == "pause postgres":
        docker("pause", rig_container())
        await asyncio.sleep(25)
        docker("unpause", rig_container())
    elif kind == "stall replication":
        proxy.stall(lambda link: link.replication, new=False)
        await asyncio.sleep(90)
        proxy.reset()
        proxy.resume()
    elif kind == "terminate backends":
        await rig.admin.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'pghc' AND datname = current_database() AND application_name NOT LIKE 'writer%' AND pid <> pg_backend_pid()"
        )
    elif kind == "stall everything":
        proxy.stall()
        await asyncio.sleep(60)
        proxy.reset()
        proxy.resume()
    return kind


def rig_container():
    from f import CONTAINER

    return CONTAINER


async def main():
    proxy = await Proxy(PROXY_PORT, "127.0.0.1", PORT).start()
    rig = Rig("soak", connector_port=PROXY_PORT, checkpoint_interval=30)
    await rig.start()
    connector, service = rig.connector, rig.service
    series = open(os.path.join(LOGS, "s13-series.csv"), "w")
    series.write(
        "minute,rss_mb,fds,connections,slots,retained_mb,streaming_jobs,failed_streaming_jobs,operations\n"
    )
    stop_writers = None
    try:
        await rig.first_sync()
        stop_writers = rig.writers(3, pause=0.1)
        started = time.monotonic()
        minute = checks = faults = changes = 0
        while time.monotonic() - started < MINUTES * 60:
            await asyncio.sleep(max(0, started + (minute + 1) * 60 - time.monotonic()))
            minute += 1
            try:
                fds = subprocess.run(
                    f"lsof -p {service.process.pid} | wc -l",
                    shell=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()
                slots = await rig.admin.fetch(
                    "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::float8 AS retained FROM pg_replication_slots WHERE database = current_database()"
                )
                connections = await rig.admin.fetchval(
                    "SELECT count(*) FROM pg_stat_activity WHERE usename = 'pghc' AND datname = current_database() AND application_name NOT LIKE 'writer%'"
                )
                jobs = await connector.jobs("streaming")
                failed = len([j for j in jobs if j["status"] == "error"])
                series.write(
                    f"{minute},{service.rss_mb():.0f},{fds},{connections},{len(slots)},{max([s['retained'] or 0 for s in slots] or [0]) / 1e6:.0f},{len(jobs)},{failed},{rig.ops}\n"
                )
                series.flush()
            except Exception as e:
                log(f"minute {minute}: no sample ({type(e).__name__}: {e})")

            if minute % 4 == 2:
                changes += 1
                log(f"minute {minute}: {await ddl(rig, changes)}")
            if minute % FAULT_EVERY == FAULT_EVERY // 2:
                faults += 1
                log(
                    f"minute {minute}: fault {faults}: {await fault(rig, proxy, faults)}"
                )
            if minute % 10 == 6:
                doc = await connector.sync("incremental", expect=None, timeout=1800)
                count(f"incremental {doc['status']}")
            if minute % 30 == 20:
                section(f"Minute {minute}: a full sync while the writers continue")
                doc = await connector.sync("full", expect=None, timeout=3600)
                count(f"full {doc['status']}")
            if minute % 5 == 0:
                checks += 1
                await stop_writers()
                await rig.streaming_recovers(
                    f"minute {minute}", full_sync_allowed=False
                )
                await rig.clean(
                    f"minute {minute}, check {checks}, {rig.ops} write transactions, {dict(counts)}",
                    timeout=900,
                )
                rig.check_monitor(f"minute {minute}")
                if minute % 10 == 0:
                    doc = await connector.sync("incremental", expect=None, timeout=1800)
                    count(f"incremental {doc['status']}")
                    if doc["status"] == "completed":
                        await rig.clean(
                            f"minute {minute}: incremental tables", list(INCREMENTAL)
                        )
                stop_writers = rig.writers(3, pause=0.1)

        await stop_writers()
        stop_writers = None
        await rig.streaming_recovers("the end")
        await rig.verify_all("the end of the soak")
        rig.check_monitor("the soak")
        await connector.one_streaming_job("the soak")
        job = await connector.streaming_job()
        log(
            f"the streaming job after the soak: generation {job['generation']}, write epoch {job['write_epoch']}, restart {job.get('restart')}, "
            f"events {[(e['from'], e['to'], e['reason'][:60]) for e in job['events'][-6:]]}"
        )
        slots = await rig.admin.fetch(
            "SELECT slot_name FROM pg_replication_slots WHERE database = current_database()"
        )
        check(
            len(slots) <= 1,
            f"the connector holds one replication slot ({[s['slot_name'] for s in slots]})",
        )
        log(f"totals: {rig.ops} write transactions, {dict(counts)}")
    finally:
        if stop_writers is not None:
            await stop_writers()
        series.close()
        await rig.stop()
        await proxy.stop()


assert check
asyncio.run(run(main))
