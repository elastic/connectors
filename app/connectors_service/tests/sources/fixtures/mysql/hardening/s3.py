#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 3: transactions. Large ones, rollbacks, savepoints, XA, interleaved sessions, a table without transactions,
and one above `binlog_max_transaction_rows`.

python s3.py [step ...]     steps: large rollback savepoint xa interleaved myisam bound
"""

import asyncio
import sys

import pymysql
from h import be, sqlh
from sqlh import Rig, check, log, section

ONLY = sys.argv[1:]
BOUND = 20000
MYISAM = "CREATE TABLE plain (k int NOT NULL PRIMARY KEY, rid bigint NOT NULL DEFAULT (UUID_SHORT()), v varchar(200)) ENGINE=MyISAM"


def numbers(count):
    return f"WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < {count}) SELECT CONCAT('bulk ', n) FROM s"


async def main():
    rig = Rig(
        be,
        "tx",
        config={"binlog_max_transaction_rows": BOUND},
        extra_ddl=[MYISAM, "INSERT INTO plain (k, v) VALUES (1, 'one'), (2, 'two')"],
        extra_tables=["plain"],
    )
    await rig.start()
    connector, db = rig.connector, rig.db
    every = [*sqlh.STREAMED, "plain"]
    full_syncs = 1

    async def clean(label, wait=240):
        await rig.clean(label, every, timeout=wait)

    async def index_has(v):
        await sqlh.es.indices.refresh(index=connector.index)
        return (
            await sqlh.es.count(index=connector.index, query={"match_phrase": {"v": v}})
        )["count"]

    try:
        await rig.first_sync()
        await clean("first full sync")

        if not ONLY or "large" in ONLY:
            section("One transaction of 16,500 changed rows, below the bound of 20,000")
            await db.script(
                [
                    "SET SESSION cte_max_recursion_depth = 1000000",
                    "START TRANSACTION",
                    f"INSERT INTO items (v) {numbers(12000)}",
                    "UPDATE items SET v = 'large update' WHERE k BETWEEN 1 AND 4000",
                    "DELETE FROM items WHERE k BETWEEN 4001 AND 4500",
                    "COMMIT",
                ]
            )
            await clean("large transaction", 420)

        if not ONLY or "rollback" in ONLY:
            section(
                "Transactions that are rolled back, 20 times, between committed ones"
            )
            for i in range(20):
                await db.script(
                    [
                        "START TRANSACTION",
                        "INSERT INTO items (v) VALUES ('rolled back'), ('rolled back')",
                        f"UPDATE orders SET v = 'rolled back' WHERE seq = {100 + i}",
                        "DELETE FROM tags WHERE code LIKE 'tag-%' LIMIT 3",
                        f"UPDATE items SET k = -{900000 + i} WHERE k = {5000 + i}",
                        "ROLLBACK",
                        f"INSERT INTO items (v) VALUES ('committed {i}')",
                    ]
                )
            await clean("rollbacks")
            found = await index_has("rolled back")
            check(
                found == 0,
                f"no document has a value of a rolled-back transaction ({found})",
            )

        if not ONLY or "savepoint" in ONLY:
            section("Savepoints: rollback to a savepoint, nested savepoints, release")
            for i in range(10):
                await db.script(
                    [
                        "START TRANSACTION",
                        f"INSERT INTO items (v) VALUES ('before savepoint {i}')",
                        "SAVEPOINT a",
                        "INSERT INTO items (v) VALUES ('undone'), ('undone')",
                        f"UPDATE orders SET v = 'undone' WHERE seq = {200 + i}",
                        "SAVEPOINT b",
                        f"DELETE FROM orders WHERE seq = {300 + i}",
                        "ROLLBACK TO SAVEPOINT a",
                        f"UPDATE orders SET v = 'after rollback {i}' WHERE seq = {400 + i}",
                        "SAVEPOINT c",
                        f"INSERT INTO tags (code) VALUES ('kept {i}')",
                        "RELEASE SAVEPOINT c",
                        "SAVEPOINT d",
                        f"INSERT INTO tags (code) VALUES ('undone {i}')",
                        "ROLLBACK TO d",
                        "COMMIT",
                    ]
                )
            await clean("savepoints")
            found = await index_has("undone")
            check(
                found == 0,
                f"no document has a value that was rolled back to a savepoint ({found})",
            )

        if not ONLY or "xa" in ONLY:
            section(
                "XA: prepared, then committed or rolled back, one phase, across a restart of the service and a new binary log file"
            )

            def xa(name, statements, end):
                name = f"{rig.database}-{name}"
                connection = db.connect()
                cursor = connection.cursor()
                cursor.execute(f"XA START '{name}'")
                for statement in statements:
                    cursor.execute(statement)
                cursor.execute(f"XA END '{name}'")
                if end == "one phase":
                    cursor.execute(f"XA COMMIT '{name}' ONE PHASE")
                else:
                    cursor.execute(f"XA PREPARE '{name}'")
                connection.close()

            async def resolve(name, commit):
                await db.execute(
                    f"XA {'COMMIT' if commit else 'ROLLBACK'} '{rig.database}-{name}'"
                )

            codes = iter(range(300, 900, 3))

            def changes(tag):
                # Rows by their key: a range would lock the gaps the writers insert into for as long as the transaction is prepared.
                return [
                    f"INSERT INTO items (v) VALUES ('xa {tag}'), ('xa {tag}')",
                    f"UPDATE orders SET v = 'xa {tag}' WHERE tenant = 'a_b' AND seq IN (510, 513, 516)",
                    f"DELETE FROM tags WHERE code IN ('tag-{next(codes)}', 'tag-{next(codes)}')",
                ]

            await asyncio.to_thread(xa, "one", changes("one phase"), "one phase")
            await clean("XA COMMIT ONE PHASE")

            await asyncio.to_thread(xa, "two", changes("prepared"), "prepare")
            await rig.write(rounds=5)
            await asyncio.sleep(8)
            found = await index_has("xa prepared")
            check(
                found == 0, f"a prepared XA transaction is not in the index ({found})"
            )
            position = await connector.position()
            log(f"position while the XA transaction is prepared: {position}")
            await resolve("two", True)
            await clean("XA PREPARE, later transactions, XA COMMIT")
            check(
                await index_has("xa prepared") > 0,
                "the committed XA transaction is in the index",
            )

            await asyncio.to_thread(xa, "three", changes("undone"), "prepare")
            await rig.write(rounds=3)
            await resolve("three", False)
            await rig.write(rounds=1)
            await clean("XA PREPARE, XA ROLLBACK")
            found = await index_has("xa undone")
            check(
                found == 0,
                f"a rolled-back XA transaction is not in the index ({found})",
            )

            await asyncio.to_thread(xa, "four", changes("across restart"), "prepare")
            await rig.write(rounds=3)
            await asyncio.sleep(5)
            rig.service.kill()
            await rig.write(rounds=3)
            rig.service.start()
            await asyncio.sleep(20)
            await resolve("four", True)
            await rig.streaming_recovers("XA across a kill")
            await clean("XA prepared, the service killed and restarted, XA COMMIT", 300)

            await asyncio.to_thread(xa, "five", changes("across files"), "prepare")
            await db.execute("FLUSH BINARY LOGS")
            await rig.write(rounds=3)
            await db.execute("FLUSH BINARY LOGS")
            rig.service.stop()
            rig.service.start()
            await rig.streaming_recovers("XA across files")
            await resolve("five", True)
            await clean(
                "XA prepared, two new binary log files, a restart, XA COMMIT", 300
            )

        if not ONLY or "interleaved" in ONLY:
            section(
                "Transactions of several sessions that overlap on several tables, 60 pairs"
            )

            def pairs():
                a, b = db.connect(), db.connect()
                ca, cb = a.cursor(), b.cursor()
                for i in range(60):
                    ca.execute("START TRANSACTION")
                    cb.execute("START TRANSACTION")
                    ca.execute(
                        f"UPDATE items SET v = 'a {i}' WHERE k BETWEEN {6000 + i * 10} AND {6004 + i * 10}"
                    )
                    cb.execute(
                        f"UPDATE orders SET v = 'b {i}' WHERE seq BETWEEN {600 + i * 5} AND {602 + i * 5}"
                    )
                    ca.execute(f"INSERT INTO tags (code) VALUES ('pair a {i}')")
                    cb.execute(f"INSERT INTO items (v) VALUES ('pair b {i}')")
                    cb.execute(
                        f"UPDATE items SET v = 'b {i}' WHERE k BETWEEN {6005 + i * 10} AND {6009 + i * 10}"
                    )
                    if i % 3 == 0:
                        cb.execute("ROLLBACK")
                    else:
                        cb.execute("COMMIT")
                    ca.execute(f"DELETE FROM orders WHERE seq = {1500 + i}")
                    ca.execute("COMMIT")
                a.close()
                b.close()

            stop = rig.writers(3)
            await asyncio.to_thread(pairs)
            await stop()
            await clean(f"interleaved sessions, {rig.ops} writer transactions")

        if not ONLY or "myisam" in ONLY:
            section(
                "A table without transactions: its rows stay when the transaction is rolled back"
            )
            try:
                await db.script(
                    [
                        "START TRANSACTION",
                        "INSERT INTO items (v) VALUES ('rolled back with myisam')",
                        "INSERT INTO plain (k, v) VALUES (10, 'stays')",
                        "UPDATE plain SET v = 'stays too' WHERE k = 1",
                        "ROLLBACK",
                    ]
                )
                mixed = True
            except pymysql.MySQLError as e:
                mixed = False
                log(
                    f"the server refuses a transaction over both engines ({e.args[0]}), the table is written on its own"
                )
                await db.script(
                    [
                        "INSERT INTO plain (k, v) VALUES (10, 'stays')",
                        "UPDATE plain SET v = 'stays too' WHERE k = 1",
                        "DELETE FROM plain WHERE k = 2",
                    ]
                )
            await rig.write(rounds=1)
            await clean(
                "MyISAM table" + (" in a rolled-back transaction" if mixed else "")
            )

        if not ONLY or "bound" in ONLY:
            section(
                f"One transaction of 30,000 rows, above binlog_max_transaction_rows = {BOUND}"
            )
            position = await connector.position()
            await db.script(
                [
                    "SET SESSION cte_max_recursion_depth = 1000000",
                    "START TRANSACTION",
                    f"INSERT INTO items (v) {numbers(30000)}",
                    "COMMIT",
                ]
            )
            error = await connector.wait_streaming_error("holds in memory", 180)
            check(
                error is not None and "full sync" in error.lower(),
                f"the job failed with the documented error ({str(error or await connector.streaming_error())[:400]})",
            )
            pending = await connector.pending_streams()
            check(
                len(pending) == len(every) + 1,
                f"every followed table waits for a full sync ({len(pending)} streams)",
            )
            job = await connector.streaming_job()
            check(
                job.get("position") is None,
                f"the position was cleared ({job.get('position')})",
            )
            await rig.write(rounds=3)
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            if "gtid" not in (position or {}):
                # The stream reads the last transactions before the position of the full sync again, this one among them.
                error = await connector.wait_streaming_error("FLUSH BINARY LOGS", 180)
                job = await connector.streaming_job()
                check(
                    error is not None
                    and not await connector.pending_streams()
                    and job["streams"][be.stream("items")]["snapshot"] == "done",
                    f"file positions: the job fails on the transaction again without asking for another full sync ({str(error or await connector.streaming_error())[:300]})",
                )
                await connector.reconfigure(binlog_max_transaction_rows=50000)
            await rig.streaming_recovers("after the full sync", timeout=1000)
            await rig.write(rounds=3)
            await clean("after the transaction above the bound and a full sync", 300)

        rig.check_monitor("transactions")
        await connector.one_streaming_job("transactions")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the scenario did not ask for ({found} of {full_syncs})",
        )
    finally:
        await rig.stop()


asyncio.run(sqlh.run(main, "mysql.s3"))
