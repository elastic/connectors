#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Shared setup of the failure-injection scenarios: tables, a mixed selection, writers and a delete monitor."""

import asyncio
import os
import random
import subprocess
import time

import asyncpg
import h
from h import (
    CONN_PASSWORD,
    CONN_USER,
    Connector,
    Service,
    Table,
    check,
    dsn,
    fresh_database,
    log,
)

PORT = int(os.environ.get("PGH_FAULT_PORT", "19518"))
CONTAINER = os.environ.get("PGH_FAULT_CONTAINER", "pgh-pgf")
COLS = "rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), u timestamptz NOT NULL DEFAULT clock_timestamp()"
STREAMED = {"items": ["k"], "orders": ["tenant", "seq"], "fixed": ["k"]}
INCREMENTAL = {"inc": ["k"], "inc_fixed": ["k"]}
FULL = {"plain": ["k"], "plain_fixed": ["k"]}
FIXED = {"fixed": 1000, "inc_fixed": 500, "plain_fixed": 500}


def ddl(items=40000):
    return f"""
CREATE SEQUENCE rid_seq;
CREATE TABLE items (k bigserial PRIMARY KEY, {COLS}, pad text DEFAULT repeat('p', 200));
CREATE TABLE orders (tenant text, seq integer, {COLS}, PRIMARY KEY (tenant, seq));
CREATE TABLE fixed (k integer PRIMARY KEY, {COLS});
CREATE TABLE inc (k bigserial PRIMARY KEY, {COLS});
CREATE TABLE inc_fixed (k integer PRIMARY KEY, {COLS});
CREATE TABLE plain (k bigserial PRIMARY KEY, {COLS});
CREATE TABLE plain_fixed (k integer PRIMARY KEY, {COLS});
INSERT INTO items (v) SELECT 'item ' || g FROM generate_series(1, {items}) g;
INSERT INTO orders (tenant, seq) SELECT (ARRAY['a_b', 'x%y', 'plain'])[1 + g % 3], g FROM generate_series(1, 10000) g;
INSERT INTO fixed (k) SELECT g FROM generate_series(1, 1000) g;
INSERT INTO inc (v) SELECT 'inc ' || g FROM generate_series(1, 5000) g;
INSERT INTO inc_fixed (k) SELECT g FROM generate_series(1, 500) g;
INSERT INTO plain (v) SELECT 'plain ' || g FROM generate_series(1, 5000) g;
INSERT INTO plain_fixed (k) SELECT g FROM generate_series(1, 500) g;
"""


def tables(names):
    every = STREAMED | INCREMENTAL | FULL
    return [Table(name, every[name]) for name in names]


def docker(*args, check_=True):
    return subprocess.run(
        ["docker", *args], capture_output=True, text=True, check=check_
    ).stdout.strip()


class Rig:
    """One database, one connector, one service, writers and the delete monitor."""

    def __init__(
        self,
        name,
        items=40000,
        es_url=None,
        connector_port=None,
        config=None,
        service_class=Service,
        **service_options,
    ):
        self.service_class = service_class
        self.name = name
        self.connector_port = connector_port or PORT
        self.config = config or {}
        self.db = f"f_{name}"
        self.cid = f"pgh-s5-{name}"
        self.items = items
        self.es_url = es_url
        self.service_options = service_options
        self.violations = []
        self.monitoring = False
        self.ops = 0

    async def start(self):
        self.admin = await self.pool(h.SUPER[0], h.SUPER[1], create=True)
        self.owner = await self.pool(CONN_USER, CONN_PASSWORD)
        await self.owner.execute(ddl(self.items))
        self.connector = Connector(
            self.cid, self.db, port=self.connector_port, **self.config
        )
        await self.connector.create()
        self.service = self.service_class(
            self.name and f"s5-{self.name}",
            [self.cid],
            es_url=self.es_url,
            **self.service_options,
        ).start()
        await self.connector.configure()
        selection = (
            dict.fromkeys(STREAMED, "streaming")
            | dict.fromkeys(INCREMENTAL, ("incremental", "u"))
            | dict.fromkeys(FULL, "full")
        )
        await self.connector.select(selection)

    async def pool(self, user, password, create=False):
        if create:
            return await fresh_database(self.db, port=PORT)
        return await asyncpg.create_pool(
            dsn(self.db, user, password, port=PORT), min_size=1, max_size=8
        )

    async def reconnect(self, timeout=120):
        """New pools after PostgreSQL was restarted."""
        deadline = time.monotonic() + timeout
        while True:
            try:
                for pool in (self.admin, self.owner):
                    try:
                        await asyncio.wait_for(pool.close(), 5)
                    except Exception:
                        pool.terminate()
                self.admin = await asyncpg.create_pool(
                    dsn(self.db, port=PORT), min_size=1, max_size=8
                )
                self.owner = await asyncpg.create_pool(
                    dsn(self.db, CONN_USER, CONN_PASSWORD, port=PORT),
                    min_size=1,
                    max_size=8,
                )
                return
            except Exception:
                if time.monotonic() > deadline:
                    raise
                await asyncio.sleep(1)

    async def first_sync(self):
        await self.connector.sync("full")
        await self.clean("first full sync", list(STREAMED | INCREMENTAL | FULL))
        self.monitor_task = asyncio.create_task(self.monitor())
        await self.connector.start_streaming()

    async def monitor(self):
        """A document of a table that never changes must never disappear, whatever fails."""
        self.monitoring = True
        client = self.connector.es
        while self.monitoring:
            try:
                for name, expected in FIXED.items():
                    count = (
                        await client.count(
                            index=self.connector.index,
                            query={"term": {"_sync_stream": f"table:public.{name}"}},
                        )
                    )["count"]
                    if count != expected:
                        self.violations.append((time.strftime("%H:%M:%S"), name, count))
            except Exception:
                pass
            await asyncio.sleep(0.4)

    def check_monitor(self, label):
        check(
            not self.violations,
            f"{label}: no document of an unchanged table was ever deleted"
            + (f" (violations: {self.violations[:5]})" if self.violations else ""),
        )

    async def churn(self, stop, pause=0.15, moves=True):
        r = random.Random(self.ops + 1)
        while not stop.is_set():
            try:
                async with self.owner.acquire() as c, c.transaction():
                    await c.execute(
                        "INSERT INTO items (v) SELECT 'new ' || g FROM generate_series(1, 20) g"
                    )
                    ids = [
                        row["k"]
                        for row in await c.fetch(
                            "SELECT k FROM items WHERE k >= (SELECT min(k) + (random() * (max(k) - min(k)))::bigint FROM items) ORDER BY k LIMIT 40"
                        )
                    ]
                    if ids:
                        await c.execute(
                            "UPDATE items SET v = md5(random()::text), u = clock_timestamp() WHERE k = ANY($1)",
                            ids[:30],
                        )
                        await c.execute(
                            "DELETE FROM items WHERE k = ANY($1)", ids[30:35]
                        )
                        if moves and len(ids) > 36:
                            await c.execute(
                                "UPDATE items SET k = nextval('items_k_seq'), v = 'moved' WHERE k = ANY($1)",
                                ids[35:37],
                            )
                    seq = r.randint(1, 10000)
                    await c.execute(
                        "UPDATE orders SET v = md5(random()::text) WHERE seq BETWEEN $1 AND $1 + 9",
                        seq,
                    )
                    await c.execute(
                        "INSERT INTO orders (tenant, seq) SELECT 'new_%', nextval('rid_seq')::integer + 100000 FROM generate_series(1, 5)"
                    )
                    await c.execute(
                        "DELETE FROM orders WHERE seq IN ($1 + 20, $1 + 21)", seq
                    )
                    await c.execute(
                        "UPDATE inc SET v = md5(random()::text), u = clock_timestamp() WHERE k IN (SELECT k FROM inc ORDER BY random() LIMIT 10)"
                    )
                    await c.execute("INSERT INTO inc (v) VALUES ('new'), ('new')")
                    await c.execute(
                        "UPDATE plain SET v = md5(random()::text) WHERE k IN (SELECT k FROM plain ORDER BY random() LIMIT 5)"
                    )
                    await c.execute(
                        "INSERT INTO plain (v) VALUES ('new'); DELETE FROM plain WHERE k = (SELECT k FROM plain ORDER BY random() LIMIT 1)"
                    )
                self.ops += 1
            except (
                asyncpg.PostgresError,
                OSError,
                asyncpg.InterfaceError,
                asyncio.TimeoutError,
            ):
                await asyncio.sleep(0.5)
            await asyncio.sleep(pause)

    def writers(self, count=2, **kwargs):
        stop = asyncio.Event()
        tasks = [asyncio.create_task(self.churn(stop, **kwargs)) for _ in range(count)]

        async def _stop():
            stop.set()
            await asyncio.gather(*tasks, return_exceptions=True)

        return _stop

    async def clean(self, label, names=None, timeout=0, allow=("orphans",)):
        return await self.connector.expect_clean(
            self.admin,
            tables(names or list(STREAMED)),
            label,
            allow=allow,
            timeout=timeout,
        )

    async def abandon_content_jobs(self):
        """What the job cleanup does after five minutes without a report from a killed full or incremental sync."""
        for job in await self.connector.jobs(
            statuses=("in_progress", "pending", "canceling")
        ):
            if job["job_type"] in ("full", "incremental"):
                await self.connector.es.update(
                    index=".elastic-connectors-sync-jobs",
                    id=job["id"],
                    doc={"status": "error", "error": "killed by the test"},
                    refresh=True,
                )
        await self.connector.update({"last_sync_status": "error"})

    async def streaming_recovers(self, label, timeout=240, full_sync_allowed=False):
        """Waits for a streaming job in progress. Runs the full sync a resync error asks for when that is the documented outcome."""
        start = time.monotonic()
        # After failed jobs the scheduler waits up to 15 minutes before it creates the next one.
        timeout = max(timeout, 960)
        while time.monotonic() - start < timeout:
            jobs = await self.connector.jobs("streaming", ("in_progress",))
            if jobs:
                return True
            positions = await self.connector.positions()
            lost = [
                s
                for s, c in positions.items()
                if s.removeprefix("table:public.") in STREAMED and c["state"] is None
            ]
            if lost and full_sync_allowed:
                log(
                    f"{label}: positions of {lost} were removed, running the full sync the error asks for"
                )
                await self.connector.sync("full")
            elif lost:
                check(
                    False,
                    f"{label}: streaming continues without a full sync (positions removed: {lost})",
                )
                await self.connector.sync("full")
            await asyncio.sleep(1)
        check(False, f"{label}: a streaming job runs again within {timeout}s")
        return False

    async def verify_all(self, label):
        """Streaming converged, then incremental and full syncs bring the other tables to the state of the database."""
        await self.clean(f"{label}: streamed tables", timeout=180)
        doc = await self.connector.sync("incremental", expect=None)
        if doc["status"] == "completed":
            await self.clean(f"{label}: incremental tables", list(INCREMENTAL))
        else:
            check(
                False,
                f"{label}: incremental sync completes ({str(doc.get('error'))[:200]})",
            )
        await self.connector.sync("full")
        await self.connector.wait_streaming(180)
        await self.clean(
            f"{label}: every table after a full sync",
            list(STREAMED | INCREMENTAL | FULL),
            timeout=120,
        )

    async def stop(self):
        self.monitoring = False
        try:
            await asyncio.wait_for(self.monitor_task, 5)
        except Exception:
            pass
        self.service.stop()
        for pool in (self.owner, self.admin):
            try:
                await asyncio.wait_for(pool.close(), 10)
            except Exception:
                pool.terminate()
