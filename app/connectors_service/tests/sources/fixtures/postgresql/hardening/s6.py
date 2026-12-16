#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 6: sync rules with full, incremental and streaming syncs.

python s6.py
"""

import asyncio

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
)

COLS = "rid bigint NOT NULL DEFAULT nextval('rid_seq'), v text DEFAULT md5(random()::text), u timestamptz NOT NULL DEFAULT clock_timestamp()"
DDL = f"""
CREATE SEQUENCE rid_seq;
CREATE TABLE a (k integer PRIMARY KEY, kind text NOT NULL DEFAULT 'keep', {COLS});
CREATE TABLE b (k integer PRIMARY KEY, kind text NOT NULL DEFAULT 'keep', {COLS});
CREATE TABLE c (k integer PRIMARY KEY, a integer, {COLS});
INSERT INTO a (k, kind) SELECT g, CASE WHEN g % 10 = 0 THEN 'drop' ELSE 'keep' END FROM generate_series(1, 300) g;
INSERT INTO b (k, kind) SELECT g, CASE WHEN g % 10 = 0 THEN 'drop' ELSE 'keep' END FROM generate_series(1, 300) g;
INSERT INTO c (k, a) SELECT g, 1 + g % 300 FROM generate_series(1, 300) g;
"""
RULE = {
    "id": "r1",
    "policy": "exclude",
    "field": "public_{t}_kind",
    "rule": "equals",
    "value": "drop",
    "order": 0,
    "created_at": "2024-01-01T00:00:00Z",
    "updated_at": "2024-01-01T00:00:00Z",
}


def rules(*tables):
    return [
        dict(RULE, id=f"r-{t}", field=f"public_{t}_kind", order=i)
        for i, t in enumerate(tables)
    ]


async def main():
    admin = await fresh_database("rules")
    owner = await asyncpg.create_pool(
        dsn("rules", CONN_USER, CONN_PASSWORD), min_size=1, max_size=4
    )
    await owner.execute(DDL)
    cid = "pgh-s6"
    connector = Connector(cid, "rules")
    await connector.create()
    service = Service("s6", [cid]).start()
    kept = [
        Table("a", ["k"], where="kind <> 'drop'"),
        Table("b", ["k"], where="kind <> 'drop'"),
    ]
    try:
        await connector.configure()
        section("Basic rules")
        await connector.select(
            {"a": "streaming", "b": ("incremental", "u"), "c": "full"}
        )
        await connector.set_rules(basic=rules("a", "b"))
        await asyncio.sleep(4)
        doc = await connector.sync("full")
        await connector.expect_clean(
            admin, kept, "full sync with an exclude rule", allow=("orphans",)
        )
        await connector.start_streaming()
        await owner.execute(
            "UPDATE a SET kind = 'drop', v = 'now excluded' WHERE k IN (1, 2, 3); UPDATE a SET kind = 'keep', v = 'now included' WHERE k IN (10, 20); INSERT INTO a (k, kind) VALUES (1001, 'drop'), (1002, 'keep'); DELETE FROM a WHERE k = 30"
        )
        await connector.expect_clean(
            admin,
            kept[:1],
            "streaming: rows that start and stop matching the rule",
            allow=("orphans",),
            timeout=60,
        )
        await owner.execute(
            "UPDATE b SET kind = 'drop', v = 'now excluded', u = clock_timestamp() WHERE k IN (1, 2, 3); UPDATE b SET kind = 'keep', v = 'now included', u = clock_timestamp() WHERE k IN (10, 20); INSERT INTO b (k, kind) VALUES (1001, 'drop'), (1002, 'keep')"
        )
        await connector.sync("incremental")
        await connector.expect_clean(
            admin,
            kept[1:],
            "incremental: rows that start and stop matching the rule",
            allow=("orphans",),
        )
        await connector.wait_streaming(120)

        section("Basic rule changed while the streaming job runs")
        started = len(service.grep("Executing streaming sync"))
        await connector.set_rules(basic=[])
        # The job notices within seconds. A change it reads before that is still handled with the old rules.
        await asyncio.sleep(40)
        await owner.execute(
            "UPDATE a SET v = 'after the rule was removed' WHERE k IN (1, 40)"
        )
        await asyncio.sleep(10)
        restarted = len(service.grep("Executing streaming sync")) - started
        clean, diffs = await connector.oracle(
            admin,
            [Table("a", ["k"], where="kind <> 'drop' OR k IN (1, 40)")],
            allow=("orphans",),
            quiet=True,
        )
        log(
            f"rule removed mid-stream: the streaming job restarted {restarted} times; a row the old rule excluded and that changed since is {'indexed' if clean else 'not indexed: the running job keeps the rules it started with'}"
        )
        check(
            clean and restarted >= 1,
            "a streaming job is started again with changed basic rules",
        )
        await connector.set_rules(basic=rules("a", "b"))

        section("Advanced rules")
        await connector.stop_streaming()
        advanced = [
            {"tables": ["a"], "query": "SELECT * FROM a WHERE k <= 100"},
            {
                "tables": ["a", "c"],
                "query": "SELECT c.k, c.rid, c.v, a.kind FROM c JOIN a ON a.k = c.a WHERE c.k <= 50",
                "id_columns": ["k"],
            },
        ]
        await connector.set_rules(advanced=advanced, basic=[])
        await asyncio.sleep(4)
        doc = await connector.sync("full")
        count = (await connector.es.count(index=connector.index))["count"]
        check(
            count
            == await admin.fetchval(
                "SELECT (SELECT count(*) FROM a WHERE k <= 100) + (SELECT count(*) FROM c JOIN a ON a.k = c.a WHERE c.k <= 50)"
            ),
            f"full sync with advanced rules indexed the rows of both queries and deleted the table documents ({count} documents)",
        )
        await owner.execute(
            "DELETE FROM a WHERE k = 5; UPDATE a SET v = 'changed' WHERE k = 6"
        )
        doc = await connector.sync("full")
        count = (await connector.es.count(index=connector.index))["count"]
        check(
            count
            == await admin.fetchval(
                "SELECT (SELECT count(*) FROM a WHERE k <= 100) + (SELECT count(*) FROM c JOIN a ON a.k = c.a WHERE c.k <= 50)"
            ),
            f"the next full sync deleted the document of the row that left the query ({count} documents)",
        )

        # A query that fails: nothing may be deleted.
        await connector.set_rules(
            advanced=[
                advanced[0],
                {
                    "tables": ["c"],
                    "query": "SELECT k, rid, v, 1 / (k - 40) AS boom FROM c ORDER BY k",
                },
            ]
        )
        await asyncio.sleep(4)
        doc = await connector.sync("full", expect="error")
        after = (await connector.es.count(index=connector.index))["count"]
        check(
            after >= count and doc["deleted_document_count"] == 0,
            f"a full sync whose query fails halfway deletes nothing ({count} -> {after} documents, deleted {doc['deleted_document_count']})",
        )

        section("Advanced rules and streaming")
        await connector.set_rules(advanced=advanced)
        await asyncio.sleep(4)
        await connector.sync("full")
        before = len(await connector.jobs("streaming"))
        await connector.set_streaming(True)
        await asyncio.sleep(40)
        jobs = await connector.jobs("streaming")
        new = jobs[: len(jobs) - before]
        log(
            f"streaming with advanced rules: {len(new)} streaming jobs in 40s: {[(j['status'], str(j.get('error'))[:120]) for j in new[:2]]}"
        )
        check(
            len(new) <= 4,
            f"a streaming job that can't run is not created on every scheduler pass ({len(new)} jobs in 40s with a pass every 2s)",
        )
        await connector.set_streaming(False)
    finally:
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
