#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 9: soak. Mixed writes with a fault every few minutes, a schema change every four, a full sync every thirty,
and the oracle every five. The service writes through the fault proxy. MSH_ES_CONTAINER adds restarts of Elasticsearch.

python s9.py [minutes] [minutes between faults]
"""

import asyncio
import random
import sys

from h import be, sqlh, sqlscn
from sqlh import USER

MINUTES = float(sys.argv[1]) if len(sys.argv) > 1 else 90
FAULT_EVERY = int(sys.argv[2]) if len(sys.argv) > 2 else 4
r = random.Random(29)


async def kill_sessions(rig):
    admin = sqlh.Db(be)
    try:
        for row in await admin.fetch(
            f"SELECT session_id FROM sys.dm_exec_sessions WHERE login_name = '{USER}'"
        ):
            try:
                await admin.execute(f"KILL {row['session_id']}")
            except Exception:
                pass
    finally:
        admin.close()


async def capture_job_stopped(rig):
    await be.stop_capture(rig.db)
    await asyncio.sleep(45)
    await be.start_capture(rig.db)


async def large_transaction(rig):
    await rig.db.script(
        [
            "BEGIN TRANSACTION",
            "INSERT INTO items (v) SELECT TOP (5000) CONCAT('soak bulk ', ROW_NUMBER() OVER (ORDER BY (SELECT NULL))) FROM sys.all_objects a CROSS JOIN sys.all_objects b",
            "DELETE FROM items WHERE v LIKE 'soak bulk %' AND k % 2 = 0",
            "COMMIT",
        ]
    )


async def rollbacks(rig):
    for _ in range(20):
        await rig.db.script(
            [
                "BEGIN TRANSACTION",
                "INSERT INTO items (v) VALUES (N'rolled back')",
                "DELETE FROM orders WHERE seq < 50",
                "ROLLBACK",
            ]
        )


async def ddl(rig, n):
    statements = [
        f"ALTER TABLE items ADD extra_{n} int NULL",
        f"ALTER TABLE orders ADD note_{n} nvarchar(40) NULL",
        "ALTER INDEX ALL ON tags REBUILD",
        "UPDATE STATISTICS items",
        "ALTER TABLE blobs ALTER COLUMN v nvarchar(300) NULL",
        "ALTER TABLE blobs ALTER COLUMN v nvarchar(200) NULL",
    ]
    statement = r.choice(statements)
    await rig.db.execute(statement)
    return statement


async def main():
    await sqlscn.soak(
        be,
        MINUTES,
        FAULT_EVERY,
        [
            ("sessions of the connector killed", kill_sessions),
            ("capture job stopped for 45 seconds", capture_job_stopped),
            ("transaction of 7,500 changes", large_transaction),
            ("20 rollbacks", rollbacks),
            ("capture job stopped for 45 seconds", capture_job_stopped),
        ],
        ddl,
    )


asyncio.run(sqlh.run(main, "mssql.s9"))
