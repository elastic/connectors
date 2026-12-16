#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Shared pieces of the scale scenarios: sampler, aggregate oracle, statement statistics."""

import asyncio
import os
import random
import time

from h import LOGS, check, encode, log

rnd = random.Random(11)


class Sampler:
    """Writes one CSV line every `interval` seconds: service, slot, vacuum and index numbers."""

    def __init__(self, name, service, connector, admin, tables, interval=5):
        self.path = os.path.join(LOGS, f"samples-{name}.csv")
        self.service, self.connector, self.admin, self.tables, self.interval = (
            service,
            connector,
            admin,
            tables,
            interval,
        )
        self.rows = []
        self.task = None
        self.marks = []

    def start(self):
        self.f = open(self.path, "w")
        self.t0 = time.monotonic()
        self.task = asyncio.create_task(self._run())
        return self

    def mark(self, label):
        self.marks.append((round(time.monotonic() - self.t0, 1), label))
        self.f.write(f"# {self.marks[-1]}\n")
        self.f.flush()

    async def sample(self):
        a = self.admin
        slot = await a.fetchrow(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint AS retained, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint AS lag, "
            "age(catalog_xmin) AS catalog_xmin_age, age(xmin) AS xmin_age, wal_status, active FROM pg_replication_slots WHERE slot_name = $1",
            self.connector.slot,
        )
        act = await a.fetchrow(
            "SELECT count(*) AS conns, coalesce(max(age(backend_xmin)), 0) AS xmin_age FROM pg_stat_activity WHERE usename = 'pghc' AND datname = current_database() AND application_name NOT LIKE 'writer%'"
        )
        dead = await a.fetch(
            "SELECT relname, n_dead_tup, n_live_tup, autovacuum_count FROM pg_stat_user_tables WHERE relname = ANY($1)",
            self.tables,
        )
        try:
            docs = (await self.connector.es.count(index=self.connector.index))["count"]
        except Exception:
            docs = -1
        row = {
            "t": round(time.monotonic() - self.t0, 1),
            "rss_mb": round(self.service.rss_mb(), 1),
            "docs": docs,
            "retained_mb": round((slot["retained"] or 0) / 1e6, 1) if slot else -1,
            "lag_mb": round((slot["lag"] or 0) / 1e6, 1) if slot else -1,
            "catalog_xmin_age": slot["catalog_xmin_age"] if slot else None,
            "slot_xmin_age": slot["xmin_age"] if slot else None,
            "wal_status": slot["wal_status"] if slot else None,
            "slot_active": slot["active"] if slot else None,
            "conns": act["conns"],
            "backend_xmin_age": act["xmin_age"],
            "dead": sum(d["n_dead_tup"] for d in dead),
            "autovac": sum(d["autovacuum_count"] for d in dead),
        }
        return row

    async def _run(self):
        header = False
        while True:
            try:
                row = await self.sample()
                self.rows.append(row)
                if not header:
                    self.f.write(",".join(row) + "\n")
                    header = True
                self.f.write(",".join(str(v) for v in row.values()) + "\n")
                self.f.flush()
            except Exception as e:
                self.f.write(f"# sample failed: {e}\n")
            await asyncio.sleep(self.interval)

    async def stop(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
        self.f.close()

    def peak(self, key, since=0, until=1e18):
        values = [
            r[key] for r in self.rows if since <= r["t"] <= until and r[key] is not None
        ]
        return max(values) if values else None


async def agg_oracle(
    connector, pg, table, key, label, sample=3000, numeric=("ver", "chk")
):
    """Counts, sums, min and max of numeric columns, and a random sample of rows compared by id and `ver`."""
    await connector.es.indices.refresh(index=connector.index)
    stream = f"table:public.{table}"

    def f(c):
        return f"public_{table}_{c}"

    aggs = {}
    for c in numeric:
        aggs |= {
            f"sum_{c}": {"sum": {"field": f(c)}},
            f"min_{c}": {"min": {"field": f(c)}},
            f"max_{c}": {"max": {"field": f(c)}},
        }
    r = await connector.es.search(
        index=connector.index,
        size=0,
        track_total_hits=True,
        query={"term": {"_sync_stream": stream}},
        aggs=aggs,
    )
    es_side = {"count": r["hits"]["total"]["value"]} | {
        k: (int(v["value"]) if v["value"] is not None else None)
        for k, v in r["aggregations"].items()
    }
    cols = ", ".join(
        f"sum({c})::bigint AS sum_{c}, min({c})::bigint AS min_{c}, max({c})::bigint AS max_{c}"
        for c in numeric
    )
    row = await pg.fetchrow(
        f"SELECT count(*) AS count, {cols} FROM {table}", timeout=600
    )
    pg_side = dict(row)
    same = pg_side == es_side
    # sample of rows -> documents
    keys = ", ".join(key)
    rows = await pg.fetch(
        f"SELECT {keys}, ver FROM {table} TABLESAMPLE SYSTEM (0.5) ORDER BY random() LIMIT {sample}",
        timeout=600,
    )
    ids = {
        f"{connector.database}_public_{table}_"
        + "_".join(encode(r_[k]) for k in key): r_["ver"]
        for r_ in rows
    }
    missing = stale = 0
    id_list = list(ids)
    for i in range(0, len(id_list), 1000):
        got = await connector.es.mget(
            index=connector.index, ids=id_list[i : i + 1000], source_includes=[f("ver")]
        )
        for d in got["docs"]:
            if not d.get("found"):
                missing += 1
            elif d["_source"].get(f("ver")) != ids[d["_id"]]:
                stale += 1
    # sample of documents -> rows
    r = await connector.es.search(
        index=connector.index,
        size=2000,
        query={
            "function_score": {
                "query": {"term": {"_sync_stream": stream}},
                "random_score": {},
            }
        },
        source_includes=[f(k) for k in key],
    )
    resurrected = 0
    hits = r["hits"]["hits"]
    if hits:
        if len(key) == 1:
            found = {
                x[0]
                for x in await pg.fetch(
                    f"SELECT {key[0]} FROM {table} WHERE {key[0]} = ANY($1)",
                    [h["_source"][f(key[0])] for h in hits],
                )
            }
            resurrected = sum(1 for h in hits if h["_source"][f(key[0])] not in found)
        else:
            a = [h["_source"][f(key[0])] for h in hits]
            b = [h["_source"][f(key[1])] for h in hits]
            found = {
                (x[0], x[1])
                for x in await pg.fetch(
                    f"SELECT {key[0]}, {key[1]} FROM {table} WHERE ({key[0]}, {key[1]}) IN (SELECT * FROM unnest($1::text[], $2::text[]))",
                    a,
                    b,
                )
            }
            resurrected = sum(1 for x in zip(a, b) if x not in found)
    ok = same and not missing and not stale and not resurrected
    return (
        ok,
        f"{label} {table}: pg {pg_side} | es {es_side} | sample {len(ids)} rows: missing {missing} stale {stale}; {len(hits)} docs: resurrected {resurrected}",
    )


async def expect_agg(connector, pg, tables, label, timeout=0):
    start = time.monotonic()
    while True:
        results = [await agg_oracle(connector, pg, t, k, label) for t, k in tables]
        if all(ok for ok, _ in results) or time.monotonic() - start >= timeout:
            break
        await asyncio.sleep(3)
    for ok, message in results:
        log(("" if ok else "DIFFERENT ") + message)
    check(
        all(ok for ok, _ in results),
        f"{label}: aggregates and samples equal"
        + (f" (after {time.monotonic() - start:.0f}s)" if timeout else ""),
    )
    return time.monotonic() - start


async def statements(admin, pattern="%", limit=12):
    rows = await admin.fetch(
        "SELECT calls, round(total_exec_time::numeric, 0) AS total_ms, round(mean_exec_time::numeric, 2) AS mean_ms, round(max_exec_time::numeric, 1) AS max_ms, rows, left(query, 150) AS query "
        "FROM pg_stat_statements s JOIN pg_roles r ON r.oid = s.userid WHERE r.rolname = 'pghc' AND s.dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND query LIKE $1 ORDER BY total_exec_time DESC LIMIT $2",
        pattern,
        limit,
    )
    for r in rows:
        print(
            f"       calls {r['calls']:>8} total {r['total_ms']:>9} ms mean {r['mean_ms']:>8} ms max {r['max_ms']:>8} ms rows {r['rows']:>9}  {r['query']}",
            flush=True,
        )
    return rows
