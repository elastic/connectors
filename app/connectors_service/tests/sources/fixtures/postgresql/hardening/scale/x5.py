#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scale 5: sustained write load in steps, end-to-end lag, slot lag, re-read cost, slot invalidation, backpressure.

python x5.py [phase ...]    phases: ramp unrelated overrun backpressure
"""

import asyncio
import os
import signal
import subprocess
import sys
import time

import asyncpg
from h import (
    CONN_PASSWORD,
    CONN_USER,
    HERE,
    LOGS,
    Connector,
    Service,
    check,
    dsn,
    fresh_database,
    log,
    run,
    section,
)
from xs import expect_agg, statements

PHASES = sys.argv[1:] or ["ramp", "unrelated", "overrun", "backpressure"]
# `overload` is the last step of the ramp alone, with the time the connector needs to apply what is left.
ROWS = 2_000_000
CONTAINER = os.environ.get("PGH_X_CONTAINER", "pgh-x-pg17")
SCRIPTS = {
    "update.sql": "\\set k random(1, 2000000)\nUPDATE load SET v = v + 1 WHERE k = :k;\n",
    "insert.sql": "INSERT INTO load (k) VALUES (nextval('kseq'));\n",
    "delete.sql": "\\set k random(1, 2000000)\nDELETE FROM load WHERE k = :k;\n",
    "bulk.sql": "\\set k random(1, 1999000)\nUPDATE load SET v = v + 1 WHERE k BETWEEN :k AND :k + 999;\n",
    "other.sql": "INSERT INTO unrelated (pad) SELECT repeat(md5(random()::text), 300) FROM generate_series(1, 200);\n",
    "fat.sql": "\\set k random(1, 1990000)\nUPDATE load SET v = v + 1, pad = repeat(md5(random()::text), 60) WHERE k BETWEEN :k AND :k + 4999;\n",
}


def sh(*args, **kwargs):
    return subprocess.run(args, capture_output=True, text=True, **kwargs)


def pgbench(files, rate, seconds, clients=4):
    """Starts pgbench in the PostgreSQL container at `rate` transactions per second."""
    args = [
        "docker",
        "exec",
        CONTAINER,
        "pgbench",
        "-n",
        "-U",
        "postgres",
        "-c",
        str(clients),
        "-j",
        "2",
        "-T",
        str(seconds),
    ]
    if rate:
        args += ["-R", str(rate)]
    for f in files:
        args += ["-f", f"/tmp/{f}"]
    return subprocess.Popen(
        [*args, "x_load"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )


class Probe:
    """A marker row written every 0.5 s; the lag is how old the indexed copy is."""

    def __init__(self, connector, owner):
        self.connector, self.owner, self.lags, self.task = connector, owner, [], None

    def start(self):
        self.task = [
            asyncio.create_task(self._write()),
            asyncio.create_task(self._read()),
        ]
        return self

    async def _write(self):
        while True:
            try:
                await self.owner.execute(
                    "UPDATE mark SET v = $1 WHERE k = 1", int(time.time() * 1000)
                )
            except Exception:
                pass
            await asyncio.sleep(0.5)

    async def _read(self):
        doc_id = "x_load_public_mark_1"
        while True:
            try:
                r = await self.connector.es.options(
                    ignore_status=404, request_timeout=5
                ).get(
                    index=self.connector.index,
                    id=doc_id,
                    source_includes=["public_mark_v"],
                )
                if r.get("found"):
                    self.lags.append(time.time() - r["_source"]["public_mark_v"] / 1000)
            except Exception:
                self.lags.append(-1)
            await asyncio.sleep(0.25)

    def take(self):
        lags, self.lags = [line for line in self.lags if line >= 0], []
        return (
            (round(sum(lags) / len(lags), 2), round(max(lags), 2))
            if lags
            else (None, None)
        )

    def stop(self):
        for t in self.task or []:
            t.cancel()


async def step(name, proc, seconds, connector, admin, service, probe, sample=10):
    """Samples while pgbench runs. Returns a summary row."""
    await admin.execute("SELECT pg_stat_statements_reset()")
    start = await admin.fetchrow(
        "SELECT pg_current_wal_lsn() AS lsn, (SELECT sum(n_tup_ins + n_tup_upd + n_tup_del) FROM pg_stat_user_tables WHERE relname = 'load') AS changes"
    )
    idx0 = (await connector.es.indices.stats(index=connector.index, metric="indexing"))[
        "_all"
    ]["primaries"]["indexing"]
    probe.take()
    t0 = time.monotonic()
    peak = {"lag_mb": 0, "retained_mb": 0, "rss": 0, "cpu": 0, "probe_max": 0}
    series = []
    while time.monotonic() - t0 < seconds:
        await asyncio.sleep(sample)
        slot = await connector.slot_row(admin)
        lag = await admin.fetchval(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::float8 FROM pg_replication_slots WHERE slot_name = $1",
            connector.slot,
        )
        cpu = float(
            sh("ps", "-o", "%cpu=", "-p", str(service.process.pid)).stdout.strip() or 0
        )
        avg, mx = probe.take()
        row = {
            "t": round(time.monotonic() - t0),
            "lag_mb": round((lag or 0) / 1e6, 1),
            "retained_mb": round((slot["retained"] or 0) / 1e6, 1) if slot else -1,
            "rss": round(service.rss_mb()),
            "cpu": cpu,
            "probe_avg": avg,
            "probe_max": mx,
            "wal_status": slot["wal_status"] if slot else None,
        }
        series.append(row)
        for key in peak:
            if row.get(key) is not None:
                peak[key] = max(peak[key], row[key])
    out = proc.communicate()[0] if proc else ""
    tps = next(
        (
            line.split("=")[1].split()[0]
            for line in out.splitlines()
            if line.startswith("tps")
        ),
        "?",
    )
    elapsed = time.monotonic() - t0
    end = await admin.fetchrow(
        "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1) ::float8 AS wal, (SELECT sum(n_tup_ins + n_tup_upd + n_tup_del) FROM pg_stat_user_tables WHERE relname = 'load') AS changes",
        start["lsn"],
    )
    idx1 = (await connector.es.indices.stats(index=connector.index, metric="indexing"))[
        "_all"
    ]["primaries"]["indexing"]
    reread = await admin.fetchrow(
        "SELECT coalesce(sum(calls), 0) AS calls, coalesce(sum(rows), 0) AS rows, coalesce(sum(total_exec_time), 0) AS ms FROM pg_stat_statements WHERE query LIKE 'SELECT k.*, t.*%' AND dbid = (SELECT oid FROM pg_database WHERE datname = current_database())"
    )
    changes = int(end["changes"] or 0) - int(start["changes"] or 0)
    last = series[-1] if series else {}
    summary = {
        "step": name,
        "pgbench_tps": tps,
        "changes_per_s": round(changes / elapsed),
        "wal_mb_per_s": round(float(end["wal"]) / 1e6 / elapsed, 2),
        "indexed_per_s": round(
            (
                idx1["index_total"]
                + idx1["delete_total"]
                - idx0["index_total"]
                - idx0["delete_total"]
            )
            / elapsed
        ),
        "lag_avg_s": round(
            sum(r["probe_avg"] or 0 for r in series) / max(len(series), 1), 2
        ),
        "lag_max_s": peak["probe_max"],
        "lag_end_s": last.get("probe_avg"),
        "slot_lag_peak_mb": peak["lag_mb"],
        "slot_lag_end_mb": last.get("lag_mb"),
        "retained_peak_mb": peak["retained_mb"],
        "rss_peak_mb": peak["rss"],
        "cpu_peak": peak["cpu"],
        "reread_calls": int(reread["calls"]),
        "reread_rows": int(reread["rows"]),
        "reread_ms_per_1000_rows": round(
            float(reread["ms"]) / max(int(reread["rows"]), 1) * 1000, 2
        ),
        "wal_status": last.get("wal_status"),
    }
    log(f"STEP {summary}")
    with open(os.path.join(LOGS, "x5-series.txt"), "a") as f:
        f.write(f"{name}\n" + "\n".join(str(r) for r in series) + "\n")
    return summary


async def settle(connector, admin, probe, label, timeout=900):
    """Waits until the slot is read to its end and changes arrive within seconds. Returns whether that happened in time."""
    t0 = time.monotonic()
    caught_up, lag = False, None
    while time.monotonic() - t0 < timeout:
        lag = await admin.fetchval(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::float8 FROM pg_replication_slots WHERE slot_name = $1",
            await connector.slot_name(),
        )
        probe.take()
        await asyncio.sleep(3)
        avg, _ = probe.take()
        if lag is not None and lag < 5e6 and avg is not None and avg < 3:
            caught_up = True
            break
    waited = time.monotonic() - t0
    log(
        f"{label}: caught up {waited:.0f}s after the load stopped"
        if caught_up
        else f"{label}: still behind {waited:.0f}s after the load stopped, the slot is {(lag or 0) / 1e6:.0f} MB behind"
    )
    return caught_up


async def main():
    for name, body in SCRIPTS.items():
        subprocess.run(
            ["docker", "exec", "-i", CONTAINER, "sh", "-c", f"cat > /tmp/{name}"],
            input=body,
            text=True,
            check=True,
        )
    admin = await fresh_database("x_load")
    await admin.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    owner = await asyncpg.create_pool(
        dsn("x_load", CONN_USER, CONN_PASSWORD), min_size=1, max_size=3
    )
    await owner.execute(
        f"""
        CREATE TABLE load (k bigint PRIMARY KEY, v bigint NOT NULL DEFAULT 1, ver bigint GENERATED ALWAYS AS (v) STORED, chk integer GENERATED ALWAYS AS (((k * 31 + v * 17) % 1000003)::integer) STORED, pad text DEFAULT repeat('p', 100));
        INSERT INTO load (k) SELECT g FROM generate_series(1, {ROWS}) g;
        CREATE SEQUENCE kseq START {ROWS * 10};
        CREATE TABLE mark (k integer PRIMARY KEY, v bigint);
        INSERT INTO mark VALUES (1, 0);
        CREATE TABLE unrelated (id bigserial PRIMARY KEY, pad text);
        GRANT ALL ON ALL TABLES IN SCHEMA public TO PUBLIC; GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO PUBLIC;
    """,
        timeout=900,
    )
    connector = Connector("pgh-x-load", "x_load", fetch_size=1000)
    await connector.create()
    service = Service("x5", ["pgh-x-load"], checkpoint_interval=5).start()
    probe = Probe(connector, owner)
    results = []
    try:
        await connector.configure()
        await connector.select({"load": "streaming", "mark": "streaming"})
        t0 = time.monotonic()
        await connector.sync("full", timeout=3600)
        log(f"full sync of {ROWS} rows: {time.monotonic() - t0:.0f}s")
        await connector.start_streaming()
        probe.start()
        await asyncio.sleep(10)

        if "ramp" in PHASES:
            section(
                "Single-row transactions (80% update, 10% insert, 10% delete) at a fixed rate"
            )
            results.append(
                await step("idle", None, 40, connector, admin, service, probe)
            )
            for rate in (500, 2000, 5000, 10000):
                seconds = 150
                proc = pgbench(
                    ["update.sql@8", "insert.sql@1", "delete.sql@1"],
                    rate,
                    seconds,
                    clients=8,
                )
                results.append(
                    await step(
                        f"single-row {rate}/s",
                        proc,
                        seconds,
                        connector,
                        admin,
                        service,
                        probe,
                    )
                )
                await settle(connector, admin, probe, f"after {rate}/s")
            section("Transactions of 1000 updates")
            for rate in (10, 30, 100):
                seconds = 150
                proc = pgbench(["bulk.sql"], rate, seconds, clients=4)
                results.append(
                    await step(
                        f"bulk {rate} tx/s x 1000 rows",
                        proc,
                        seconds,
                        connector,
                        admin,
                        service,
                        probe,
                    )
                )
                # The last step writes far more than the connector applies, and what is left takes it most of an hour.
                caught_up = await settle(
                    connector,
                    admin,
                    probe,
                    f"after bulk {rate} tx/s",
                    timeout=4800 if rate == 100 else 900,
                )
            check(caught_up, "the stream caught up after the heaviest step")
            await expect_agg(
                connector, admin, [("load", ["k"])], "after the ramp", timeout=600
            )
            jobs = await connector.jobs("streaming")
            check(
                len(jobs) == 1 and jobs[0]["status"] == "in_progress",
                f"one streaming job ran through the ramp ({[(j['status'], str(j.get('error'))[:200]) for j in jobs]})",
            )
            section("Statements of the connector role in the last step")
            await statements(admin, limit=5)

        if "overload" in PHASES:
            section("150 seconds of far more changes than the connector applies")
            proc = pgbench(["bulk.sql"], 100, 150, clients=4)
            results.append(
                await step(
                    "bulk 100 tx/s x 1000 rows",
                    proc,
                    150,
                    connector,
                    admin,
                    service,
                    probe,
                )
            )
            caught_up = await settle(
                connector, admin, probe, "after the overload", timeout=4800
            )
            check(caught_up, "the stream caught up after the overload")
            await expect_agg(
                connector, admin, [("load", ["k"])], "after the overload", timeout=600
            )
            jobs = await connector.jobs("streaming")
            check(
                len(jobs) == 1 and jobs[0]["status"] == "in_progress",
                f"one streaming job ran through the overload ({[(j['status'], str(j.get('error'))[:200]) for j in jobs]})",
            )

        if "unrelated" in PHASES or "overrun" in PHASES:
            await admin.execute("ALTER SYSTEM SET max_slot_wal_keep_size = '512MB'")
            await admin.execute("SELECT pg_reload_conf()")
            log(
                f"max_slot_wal_keep_size = {await admin.fetchval('SHOW max_slot_wal_keep_size')}"
            )

        if "unrelated" in PHASES:
            section(
                "2 GB of WAL from a table that is not streamed, max_slot_wal_keep_size 512MB: the slot is read and must survive"
            )
            proc = pgbench(["other.sql"], 0, 90, clients=4)
            results.append(
                await step(
                    "unrelated WAL",
                    proc,
                    90,
                    connector,
                    admin,
                    service,
                    probe,
                    sample=5,
                )
            )
            await admin.execute("CHECKPOINT")
            slot = await connector.slot_row(admin)
            check(
                slot and slot["wal_status"] in ("reserved", "extended"),
                f"slot survived: {slot}",
            )
            jobs = await connector.jobs("streaming")
            check(
                len(jobs) == 1 and jobs[0]["status"] == "in_progress",
                "the streaming job is still the same",
            )
            await admin.execute("TRUNCATE unrelated")

        if "overrun" in PHASES:
            section(
                "More changes of the streamed table than the connector can apply, max_slot_wal_keep_size 512MB"
            )
            proc = pgbench(["fat.sql"], 0, 120, clients=4)
            results.append(
                await step(
                    "overrun (5000-row updates, unthrottled)",
                    proc,
                    120,
                    connector,
                    admin,
                    service,
                    probe,
                    sample=5,
                )
            )
            await admin.execute("CHECKPOINT")
            await asyncio.sleep(20)
            slot = await connector.slot_row(admin)
            jobs = await connector.jobs("streaming")
            log(f"slot: {slot}")
            log(
                f"streaming jobs: {[(j['status'], str(j.get('error'))[:220]) for j in jobs[:4]]} ({len(jobs)} in total)"
            )
            if slot and slot["wal_status"] == "lost":
                await asyncio.sleep(30)
                jobs = await connector.jobs("streaming")
                check(
                    any("Run a full sync" in str(j.get("error")) for j in jobs),
                    "the job failed with a resync error after the slot was invalidated",
                )
                check(
                    not await connector.jobs("streaming", ("pending", "in_progress")),
                    "no streaming job is started without a position",
                )
                await connector.sync("full", timeout=3600)
                await connector.wait_streaming(300)
                await expect_agg(
                    connector,
                    admin,
                    [("load", ["k"])],
                    "after the full sync that followed the invalidated slot",
                    timeout=900,
                )
            else:
                await settle(connector, admin, probe, "after the overrun", timeout=1800)
                await expect_agg(
                    connector,
                    admin,
                    [("load", ["k"])],
                    "slot survived the overrun, after catch-up",
                    timeout=900,
                )

        if "backpressure" in PHASES:
            await admin.execute("ALTER SYSTEM SET max_slot_wal_keep_size = '8GB'")
            await admin.execute("SELECT pg_reload_conf()")
            section("Elasticsearch stopped (SIGSTOP) for 90s under 2000 changes/s")
            es_container = os.environ.get("PGH_ES_CONTAINER")
            es_pid = (
                None if es_container else int(open(os.path.join(HERE, "es.pid")).read())
            )

            def es_stop(stopped):
                if es_container:
                    subprocess.run(
                        ["docker", "pause" if stopped else "unpause", es_container],
                        check=True,
                        capture_output=True,
                    )
                else:
                    os.kill(es_pid, signal.SIGSTOP if stopped else signal.SIGCONT)

            proc = pgbench(
                ["update.sql@8", "insert.sql@1", "delete.sql@1"], 2000, 150, clients=8
            )
            await asyncio.sleep(20)
            rss0 = service.rss_mb()
            # Which slot the stream reads is on the job document, which nobody can read while Elasticsearch is stopped.
            slot_name = await connector.slot_name()
            es_stop(True)
            peak = rss0
            try:
                for _ in range(90):
                    await asyncio.sleep(1)
                    peak = max(peak, service.rss_mb())
                slot = dict(
                    await admin.fetchrow(
                        "SELECT confirmed_flush_lsn::text AS confirmed, restart_lsn::text AS restart, wal_status, active, "
                        "pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint AS retained FROM pg_replication_slots WHERE slot_name = $1",
                        slot_name,
                    )
                )
            finally:
                es_stop(False)
            log(
                f"service rss {rss0:.0f} MB before, peak {peak:.0f} MB while Elasticsearch was stopped; slot {slot}"
            )
            proc.communicate()
            probe.take()
            await settle(
                connector, admin, probe, "after Elasticsearch continued", timeout=900
            )
            jobs = await connector.jobs("streaming")
            log(
                f"streaming jobs: {[(j['status'], str(j.get('error'))[:200]) for j in jobs[:4]]}"
            )
            await expect_agg(
                connector,
                admin,
                [("load", ["k"])],
                "after the Elasticsearch stop",
                timeout=900,
            )
            log(f"service rss at the end {service.rss_mb():.0f} MB")
        await admin.execute("ALTER SYSTEM SET max_slot_wal_keep_size = '8GB'")
        await admin.execute("SELECT pg_reload_conf()")
        await connector.stop_streaming()
        section("Summary")
        for r in results:
            print(r)
    finally:
        probe.stop()
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
