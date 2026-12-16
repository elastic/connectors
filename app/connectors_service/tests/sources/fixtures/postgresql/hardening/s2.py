#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 2, schema objects: partitions, inheritance, views, foreign and unlogged tables, row-level security, privileges.

python s2.py [phase ...]     phases: full stream
"""

import asyncio
import sys

import asyncpg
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
    run,
    section,
    wait_for,
)

PHASES = sys.argv[1:] or ["full", "stream"]
COLS = "rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), u timestamptz NOT NULL DEFAULT clock_timestamp()"

OWNER_DDL = f"""
CREATE SEQUENCE rid_seq;
CREATE TABLE plain (k integer PRIMARY KEY, {COLS});
INSERT INTO plain (k) SELECT g FROM generate_series(1, 20) g;

CREATE TABLE part (k integer NOT NULL, region text NOT NULL, {COLS}, PRIMARY KEY (k, region)) PARTITION BY LIST (region);
CREATE TABLE part_eu PARTITION OF part FOR VALUES IN ('eu');
CREATE TABLE part_us PARTITION OF part FOR VALUES IN ('us');
CREATE TABLE part_rest PARTITION OF part DEFAULT;
INSERT INTO part (k, region) SELECT g, (ARRAY['eu', 'us', 'apac'])[1 + g % 3] FROM generate_series(1, 30) g;

CREATE TABLE sub (k integer NOT NULL, d date NOT NULL, {COLS}, PRIMARY KEY (k, d)) PARTITION BY RANGE (d);
CREATE TABLE sub_2024 PARTITION OF sub FOR VALUES FROM ('2024-01-01') TO ('2025-01-01') PARTITION BY HASH (k);
CREATE TABLE sub_2024_0 PARTITION OF sub_2024 FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE sub_2024_1 PARTITION OF sub_2024 FOR VALUES WITH (MODULUS 2, REMAINDER 1);
INSERT INTO sub (k, d) SELECT g, '2024-03-01' FROM generate_series(1, 20) g;

CREATE TABLE inh_parent (k integer PRIMARY KEY, {COLS});
CREATE TABLE inh_child (extra text, PRIMARY KEY (k)) INHERITS (inh_parent);
INSERT INTO inh_parent (k) SELECT g FROM generate_series(1, 5) g;
INSERT INTO inh_child (k, extra) SELECT g, 'child' FROM generate_series(101, 105) g;

CREATE VIEW plain_view AS SELECT * FROM plain;
CREATE MATERIALIZED VIEW plain_mat AS SELECT * FROM plain;
CREATE UNIQUE INDEX ON plain_mat (k);

CREATE UNLOGGED TABLE unlogged (k integer PRIMARY KEY, {COLS});
INSERT INTO unlogged (k) SELECT g FROM generate_series(1, 5) g;

CREATE TABLE rls (k integer PRIMARY KEY, visible boolean NOT NULL DEFAULT true, {COLS});
INSERT INTO rls (k, visible) SELECT g, g % 2 = 0 FROM generate_series(1, 20) g;
CREATE POLICY only_visible ON rls USING (visible);
ALTER TABLE rls ENABLE ROW LEVEL SECURITY;
ALTER TABLE rls FORCE ROW LEVEL SECURITY;

CREATE TABLE gen (k integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, n integer DEFAULT 1, doubled integer GENERATED ALWAYS AS (n * 2) STORED, {COLS});
INSERT INTO gen (n) SELECT g FROM generate_series(1, 10) g;
CREATE TABLE gen_key (n integer NOT NULL, k integer GENERATED ALWAYS AS (n * 10) STORED PRIMARY KEY, {COLS});
INSERT INTO gen_key (n) SELECT g FROM generate_series(1, 10) g;
"""

SUPER_DDL = f"""
CREATE EXTENSION IF NOT EXISTS postgres_fdw;
CREATE SERVER loopback FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host '127.0.0.1', port '5432', dbname 'obj');
CREATE USER MAPPING FOR PUBLIC SERVER loopback OPTIONS (user 'postgres', password 'changeme');
CREATE FOREIGN TABLE foreign_plain (k integer, rid bigint, v text) SERVER loopback OPTIONS (table_name 'plain');
GRANT SELECT ON foreign_plain TO {CONN_USER};

CREATE TABLE col_priv (k integer PRIMARY KEY, secret text DEFAULT 's', {COLS});
INSERT INTO col_priv (k) SELECT g FROM generate_series(1, 5) g;
GRANT SELECT (k, rid, v) ON col_priv TO {CONN_USER};

CREATE TABLE no_priv (k integer PRIMARY KEY, {COLS});
INSERT INTO no_priv (k) SELECT g FROM generate_series(1, 5) g;
GRANT USAGE ON SEQUENCE rid_seq TO PUBLIC;
"""

SYNCED = [
    Table("plain", ["k"]),
    Table("part_eu", ["k", "region"]),
    Table("part_us", ["k", "region"]),
    Table("part_rest", ["k", "region"]),
    Table("sub_2024_0", ["k", "d"]),
    Table("sub_2024_1", ["k", "d"]),
    Table("inh_parent", ["k"], where="tableoid = 'inh_parent'::regclass"),
    Table("inh_child", ["k"]),
    Table("unlogged", ["k"]),
    Table("rls", ["k"], where="visible"),
    Table("gen", ["k"]),
    Table("gen_key", ["k"]),
]
NOT_SYNCED = [
    Table(name, ["k"], where="false")
    for name in (
        "part",
        "sub",
        "sub_2024",
        "plain_view",
        "plain_mat",
        "foreign_plain",
        "col_priv",
        "no_priv",
    )
]


async def churn(owner, admin):
    for table in (
        "plain",
        "part",
        "sub",
        "inh_parent",
        "inh_child",
        "rls",
        "gen",
        "gen_key",
        "unlogged",
    ):
        await owner.execute(
            f"UPDATE {table} SET v = md5(random()::text), u = clock_timestamp() WHERE rid % 3 = 0"
        )
    await owner.execute(
        "INSERT INTO plain (k) SELECT max(k) + 1 FROM plain; DELETE FROM plain WHERE k = (SELECT min(k) FROM plain)"
    )
    await owner.execute(
        "INSERT INTO part (k, region) SELECT max(k) + 1, 'eu' FROM part; DELETE FROM part WHERE (k, region) = (SELECT k, region FROM part ORDER BY k LIMIT 1)"
    )
    # A row that moves from one partition to another.
    await owner.execute(
        "UPDATE part SET region = CASE region WHEN 'us' THEN 'eu' ELSE 'us' END, v = 'moved' WHERE (k, region) = (SELECT k, region FROM part WHERE region IN ('us', 'eu') ORDER BY k DESC LIMIT 1)"
    )
    await owner.execute(
        "INSERT INTO sub (k, d) SELECT max(k) + 1, '2024-03-01' FROM sub; DELETE FROM sub WHERE k = (SELECT min(k) FROM sub)"
    )
    await owner.execute(
        "INSERT INTO inh_child (k, extra) SELECT max(k) + 1, 'new' FROM inh_child; DELETE FROM inh_child WHERE k = (SELECT min(k) FROM inh_child)"
    )
    await owner.execute(
        "INSERT INTO inh_parent (k) SELECT max(k) + 1 FROM ONLY inh_parent; DELETE FROM ONLY inh_parent WHERE k = (SELECT min(k) FROM ONLY inh_parent)"
    )
    # Rows that become hidden and visible.
    await admin.execute(
        "UPDATE rls SET visible = NOT visible, v = 'flipped' WHERE k IN (SELECT k FROM rls ORDER BY k LIMIT 4)"
    )
    await admin.execute(
        "INSERT INTO rls (k, visible) SELECT max(k) + 1, false FROM rls; INSERT INTO rls (k, visible) SELECT max(k) + 1, true FROM rls"
    )
    await owner.execute(
        "INSERT INTO gen (n) VALUES (99); UPDATE gen SET n = n + 1 WHERE k % 2 = 0; DELETE FROM gen WHERE k = (SELECT min(k) FROM gen)"
    )
    await owner.execute(
        "UPDATE gen_key SET n = n + 100, v = 'moved' WHERE n = (SELECT min(n) FROM gen_key)"
    )


async def main():
    admin = await fresh_database("obj")
    owner = await asyncpg.create_pool(
        dsn("obj", CONN_USER, CONN_PASSWORD), min_size=1, max_size=4
    )
    await owner.execute(OWNER_DDL)
    await admin.execute(SUPER_DDL)
    cid = "pgh-s2"
    connector = Connector(cid, "obj", fetch_size=7)
    await connector.create()
    service = Service("s2", [cid]).start()
    everything = SYNCED + NOT_SYNCED
    try:
        await connector.configure()
        if "full" in PHASES:
            section("Full sync of every table the user can see, tables = *")
            doc = await connector.sync("full", expect=None)
            if doc["status"] != "completed":
                check(
                    False,
                    f"full sync with tables = * completes although some tables can't be read: {str(doc.get('error'))[:300]}",
                )
            await connector.expect_clean(admin, everything, "after the first full sync")
            await churn(owner, admin)
            await connector.sync("full", expect=None)
            await connector.expect_clean(admin, everything, "full sync after changes")

        if "stream" in PHASES:
            section(
                "Streaming of partitions, inheritance children and tables with row-level security"
            )

            async def _catalog():
                doc = await connector.raw()
                return (doc.get("catalog") or {}).get("streams")

            catalog = await wait_for("catalog", _catalog, 400)
            modes = {s["name"]: s["supported_sync_modes"] for s in catalog}
            log(
                f"catalog: { {name.removeprefix('table:public.'): ','.join(m) for name, m in modes.items()} }"
            )
            for t in NOT_SYNCED:
                check(t.stream not in modes, f"catalog does not contain {t.name}")
            check(
                "streaming" not in modes.get("table:public.unlogged", []),
                "streaming is not offered for an unlogged table, which PostgreSQL can't publish",
            )
            streamed = [
                t
                for t in SYNCED
                if "streaming" in modes.get(t.stream, []) and t.name != "unlogged"
            ]
            check(
                "streaming" not in modes.get("table:public.gen_key", []),
                "streaming is not offered for a table whose primary key is a generated column",
            )
            await connector.select(
                {t.name: "streaming" if t in streamed else "full" for t in SYNCED}
            )
            await connector.sync("full")
            await connector.expect_clean(
                admin, everything, "full sync that prepares streaming"
            )
            await connector.start_streaming()
            for round_ in range(1, 4):
                await churn(owner, admin)
                await connector.expect_clean(
                    admin,
                    streamed,
                    f"streaming, round {round_}",
                    allow=("orphans",),
                    timeout=45,
                )

            section("Partition maintenance mid-stream")
            await owner.execute(
                "CREATE TABLE part_apac (LIKE part INCLUDING ALL); INSERT INTO part_apac (k, region) VALUES (9001, 'apac')"
            )
            await owner.execute("ALTER TABLE part DETACH PARTITION part_us")
            await owner.execute(
                "INSERT INTO part_us (k, region) VALUES (9002, 'us'); UPDATE part_eu SET v = 'after detach' WHERE rid % 2 = 0"
            )
            await connector.expect_clean(
                admin,
                streamed,
                "after a partition was detached and written to",
                allow=("orphans",),
                timeout=45,
            )
            await owner.execute(
                "ALTER TABLE part ATTACH PARTITION part_us FOR VALUES IN ('us')"
            )
            await owner.execute(
                "INSERT INTO part (k, region) VALUES (9003, 'us'), (9004, 'eu')"
            )
            await connector.expect_clean(
                admin,
                streamed,
                "after the partition was attached again",
                allow=("orphans",),
                timeout=45,
            )
            jobs = await connector.jobs("streaming")
            check(
                len(jobs) == 1 and jobs[0]["status"] == "in_progress",
                f"one streaming job ran throughout ({[(j['status'], str(j.get('error'))[:200]) for j in jobs]})",
            )
            await connector.stop_streaming()
            await connector.sync("full")
            await connector.expect_clean(
                admin,
                everything + [Table("part_apac", ["k", "region"], where="false")],
                "full sync after streaming",
                allow=("orphans",),
            )
    finally:
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
