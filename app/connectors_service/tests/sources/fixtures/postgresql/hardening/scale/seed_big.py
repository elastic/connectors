#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import time

import asyncpg
from h import CONN_PASSWORD, CONN_USER, dsn, fresh_database


async def main():
    admin = await fresh_database("x_big")
    await admin.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    o = await asyncpg.connect(dsn("x_big", CONN_USER, CONN_PASSWORD))
    t = time.time()
    await o.execute(
        """
      CREATE TABLE big (id bigint PRIMARY KEY, ver bigint NOT NULL DEFAULT 1, body text, u timestamptz NOT NULL DEFAULT now(),
                        chk integer GENERATED ALWAYS AS (((id * 31 + ver * 17) % 1000003)::integer) STORED);
      INSERT INTO big (id, ver, body) SELECT g, 1, 'row ' || g FROM generate_series(1, 10000000) g;
      CREATE TABLE ckey (tenant text NOT NULL, code text NOT NULL, ver bigint NOT NULL DEFAULT 1, body text,
                        chk integer GENERATED ALWAYS AS (((hashtext(tenant || '/' || code)::bigint & 65535) * 31 + ver * 17)::integer) STORED,
                        PRIMARY KEY (tenant, code));
      INSERT INTO ckey (tenant, code, body) SELECT 'Tenant_' || (g % 997) || CASE WHEN g % 3 = 0 THEN ' é' ELSE '' END, 'c%' || md5(g::text), 'row ' || g FROM generate_series(1, 2000000) g;
    """,
        timeout=1800,
    )
    await o.execute("ANALYZE", timeout=600)
    print(
        "seeded in",
        round(time.time() - t),
        "s",
        await o.fetchval("select pg_size_pretty(pg_database_size('x_big'))"),
        await o.fetchval("select datcollate from pg_database where datname='x_big'"),
    )


asyncio.run(main())
