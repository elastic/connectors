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


async def kill_dump(rig):
    admin = sqlh.Db(be)
    try:
        for row in await admin.fetch(
            f"SELECT ID FROM information_schema.PROCESSLIST WHERE USER = '{USER}'"
        ):
            await admin.execute(f"KILL {row['ID']}")
    finally:
        admin.close()


async def rotate_and_purge(rig):
    admin = sqlh.Db(be)
    try:
        for _ in range(3):
            await admin.execute("FLUSH BINARY LOGS")
            await asyncio.sleep(2)
        position = await rig.connector.position() or {}
        logs = [row["Log_name"] for row in await admin.fetch("SHOW BINARY LOGS")]
        # With a file position, files before the one of the saved position are behind it. A GTID position does not name its file, so nothing is purged.
        if position.get("file") in logs:
            await admin.execute(f"PURGE BINARY LOGS TO '{position['file']}'")
    finally:
        admin.close()


async def large_transaction(rig):
    await rig.db.script(
        [
            "SET SESSION cte_max_recursion_depth = 1000000",
            "START TRANSACTION",
            "INSERT INTO items (v) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 20000) SELECT CONCAT('soak bulk ', n) FROM s",
            "DELETE FROM items WHERE v LIKE 'soak bulk %' AND k % 2 = 0",
            "COMMIT",
        ]
    )


async def xa_and_rollbacks(rig):
    name = f"{rig.database}-{r.randint(1, 10**9)}"

    def prepare():
        connection = rig.db.connect()
        cursor = connection.cursor()
        cursor.execute(f"XA START '{name}'")
        cursor.execute("INSERT INTO items (v) VALUES ('xa soak'), ('xa soak')")
        cursor.execute(
            "UPDATE orders SET v = 'xa soak' WHERE tenant = 'a_b' AND seq IN (12, 15, 18, 21)"
        )
        cursor.execute(f"XA END '{name}'")
        cursor.execute(f"XA PREPARE '{name}'")
        connection.close()

    await asyncio.to_thread(prepare)
    try:
        for _ in range(20):
            await rig.db.script(
                [
                    "START TRANSACTION",
                    "INSERT INTO items (v) VALUES ('rolled back')",
                    "DELETE FROM tags WHERE code LIKE 'new-%' LIMIT 5",
                    "ROLLBACK",
                ]
            )
        await asyncio.sleep(20)
    finally:
        # A transaction that stays prepared holds the position of the stream back for the rest of the soak.
        await rig.db.execute(
            f"XA {'COMMIT' if r.random() < 0.7 else 'ROLLBACK'} '{name}'"
        )


async def ddl(rig, n):
    columns = [
        row["COLUMN_NAME"]
        for row in await rig.db.fetch(
            f"SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '{rig.database}' AND TABLE_NAME = 'items' AND COLUMN_NAME LIKE 'extra_%'"
        )
    ]
    statements = [
        f"ALTER TABLE items ADD COLUMN extra_{n} int DEFAULT {n}",
        f"ALTER TABLE orders ADD COLUMN note_{n} varchar(40) DEFAULT 'n', ALGORITHM=INSTANT",
        "ALTER TABLE items MODIFY pad varchar(400)",
        "ALTER TABLE items MODIFY pad varchar(300)",
        "OPTIMIZE TABLE tags",
        "ANALYZE TABLE items",
        f"ALTER TABLE tags ADD COLUMN first_{n} int AFTER code",
    ]
    if columns and n % 3 == 0:
        statements = [f"ALTER TABLE items DROP COLUMN {columns[0]}"]
    statement = r.choice(statements)
    await rig.db.execute(statement)
    return statement


async def main():
    await sqlscn.soak(
        be,
        MINUTES,
        FAULT_EVERY,
        [
            ("connections of the connector killed", kill_dump),
            ("binary logs rotated and read files purged", rotate_and_purge),
            ("transaction of 30,000 changes", large_transaction),
            ("XA transaction prepared, 20 rollbacks, then resolved", xa_and_rollbacks),
            ("connections of the connector killed", kill_dump),
        ],
        ddl,
    )


asyncio.run(sqlh.run(main, "mysql.s9"))
