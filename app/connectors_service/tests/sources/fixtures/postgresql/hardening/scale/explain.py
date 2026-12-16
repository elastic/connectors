#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import random
import time

import asyncpg
from h import CONN_PASSWORD, CONN_USER, dsn


async def main():
    c = await asyncpg.connect(dsn("x_big", CONN_USER, CONN_PASSWORD))

    async def explain(label, q, *args, analyze=True):
        rows = await c.fetch(
            (
                "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) "
                if analyze
                else "EXPLAIN "
            )
            + q,
            *args,
        )
        print("==", label)
        print("\n".join(r[0] for r in rows[:14]))

    page = 'SELECT *, ARRAY[CAST("id" AS text)] AS "_sync_position" FROM ONLY "public"."big" WHERE ("id") > (CAST(CAST($1 AS text) AS bigint)) ORDER BY "id" LIMIT 1000'
    await explain("big, first page", page, "0")
    await explain("big, last page", page, "9999000")
    cpage = 'SELECT *, ARRAY[CAST("tenant" AS text), CAST("code" AS text)] AS "_sync_position" FROM ONLY "public"."ckey" WHERE ("tenant", "code") > (CAST(CAST($1 AS text) AS text), CAST(CAST($2 AS text) AS text)) ORDER BY "tenant", "code" LIMIT 1000'
    await explain("ckey (en_US.utf8), first page", cpage, "", "")
    await explain("ckey, middle page", cpage, "Tenant_5", "c%8")
    await explain("ckey, last page", cpage, "Tenant_999", "c%f")
    bykey = 'SELECT k.*, t.* FROM (SELECT CAST(text_0 AS bigint) AS "_sync_key_0" FROM unnest(CAST($1 AS text[])) AS u(text_0)) AS k LEFT JOIN ONLY "public"."big" AS t ON t."id" = k."_sync_key_0"'
    for n in (1, 1000):
        keys = [str(random.randint(1, 10_000_000)) for _ in range(n)]
        await explain(f"rows by key, {n} keys", bykey, keys)
    # the driver prepares the statement: time repeated executions, the plan can become generic
    stmt = await c.prepare(bykey)
    times = []
    for _i in range(12):
        keys = [str(random.randint(1, 10_000_000)) for _ in range(1000)]
        t = time.perf_counter()
        await stmt.fetch(keys)
        times.append(round((time.perf_counter() - t) * 1000, 1))
    print("== 12 prepared executions with 1000 keys, ms:", times)
    ck = 'SELECT k.*, t.* FROM (SELECT CAST(text_0 AS text) AS "_sync_key_0", CAST(text_1 AS text) AS "_sync_key_1" FROM unnest(CAST($1 AS text[]), CAST($2 AS text[])) AS u(text_0, text_1)) AS k LEFT JOIN ONLY "public"."ckey" AS t ON t."tenant" = k."_sync_key_0" AND t."code" = k."_sync_key_1"'
    rows = await c.fetch(
        "SELECT tenant, code FROM ckey TABLESAMPLE SYSTEM (1) LIMIT 1000"
    )
    await explain(
        "ckey rows by key, 1000 keys", ck, [r[0] for r in rows], [r[1] for r in rows]
    )


asyncio.run(main())
