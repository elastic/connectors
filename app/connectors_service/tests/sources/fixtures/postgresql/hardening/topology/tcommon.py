#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Shared pieces of the topology scenarios: two tables the oracle can check, and a write load."""

import asyncio

import asyncpg
from h import CONN_PASSWORD, CONN_USER, Table, dsn, log

COLS = "rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), u timestamptz NOT NULL DEFAULT clock_timestamp()"
DDL = f"""
CREATE SEQUENCE rid_seq;
CREATE TABLE a (k bigint PRIMARY KEY, {COLS});
CREATE TABLE b (t text NOT NULL, n integer NOT NULL, {COLS}, PRIMARY KEY (t, n));
"""
TABLES = [Table("a", ["k"]), Table("b", ["t", "n"])]


async def setup_tables(owner, rows=3000):
    await owner.execute(DDL)
    await owner.execute(f"INSERT INTO a (k) SELECT g FROM generate_series(1, {rows}) g")
    await owner.execute(
        f"INSERT INTO b (t, n) SELECT (ARRAY['x_y', 'p%q', 'z'])[1 + g % 3], g FROM generate_series(1, {rows // 3}) g"
    )


async def owner_pool(database, port, user=CONN_USER, password=CONN_PASSWORD):
    return await asyncpg.create_pool(
        dsn(database, user, password, port=port), min_size=1, max_size=4
    )


async def churn_once(pool, n=40):
    """One transaction of inserts, updates, key moves and deletes on both tables."""
    async with pool.acquire() as c, c.transaction():
        top = await c.fetchval("SELECT coalesce(max(k), 0) FROM a WHERE k < 100000000")
        await c.execute(
            "INSERT INTO a (k) SELECT $1 + g FROM generate_series(1, $2) g", top, n
        )
        await c.execute(
            "UPDATE a SET v = md5(random()::text), u = clock_timestamp() WHERE k IN (SELECT k FROM a ORDER BY random() LIMIT $1)",
            n,
        )
        await c.execute(
            "DELETE FROM a WHERE k IN (SELECT k FROM a ORDER BY random() LIMIT $1)",
            n // 4,
        )
        await c.execute(
            "UPDATE a SET k = 100000000 + nextval('rid_seq'), v = 'moved', u = clock_timestamp() WHERE k = (SELECT k FROM a WHERE k < 100000000 ORDER BY random() LIMIT 1)"
        )
        topb = await c.fetchval("SELECT coalesce(max(n), 0) FROM b")
        await c.execute(
            "INSERT INTO b (t, n) SELECT 'x_y', $1 + g FROM generate_series(1, $2) g",
            topb,
            n // 4,
        )
        await c.execute(
            "UPDATE b SET v = md5(random()::text), u = clock_timestamp() WHERE (t, n) IN (SELECT t, n FROM b ORDER BY random() LIMIT $1)",
            n // 2,
        )
        await c.execute(
            "DELETE FROM b WHERE (t, n) IN (SELECT t, n FROM b ORDER BY random() LIMIT $1)",
            n // 8,
        )


async def churn(pool, stop, pause=0.05, n=40):
    count = 0
    while not stop.is_set():
        try:
            await churn_once(pool, n)
            count += 1
        except Exception as e:
            log(
                f"load stopped after {count} transactions: {type(e).__name__}: {str(e)[:120]}"
            )
            return count
        await asyncio.sleep(pause)
    return count


async def doc_count(connector):
    try:
        await connector.es.indices.refresh(index=connector.index)
        return (await connector.es.count(index=connector.index))["count"]
    except Exception:
        return 0


def sh(*args, check_=False, timeout=120):
    import subprocess

    out = subprocess.run(list(args), capture_output=True, text=True, timeout=timeout)
    if check_ and out.returncode:
        raise RuntimeError(f"{args}: {out.stderr}")
    return (out.stdout + out.stderr).strip()


def psql(container, sql, db="postgres"):
    return sh(
        "docker", "exec", container, "psql", "-U", "postgres", "-d", db, "-Atc", sql
    )
