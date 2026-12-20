#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 10: the transaction a full or incremental sync reads a table in.

held         the transactions of the connector and the history list of InnoDB while a full sync reads under three writers
kill         SIGKILL, SIGINT and SIGSTOP of the service while it reads: what stays open on the server, and the sync that continues
between      changes committed after the full sync read its binlog position and before it opened the transaction of their table
incremental  incremental syncs of a table next to its writers and next to the stream of the other tables

python s10.py [step ...]
"""

import asyncio
import signal
import sys
import time

from h import be, sqlh
from sqlh import USER, Rig, check, log, section

ONLY = sys.argv[1:]


class Transactions:
    """Samples the InnoDB transactions of the connector's sessions and the length of the history list."""

    def __init__(self, rig, every=0.5):
        self.rig = rig
        self.every = every
        self.admin = sqlh.Db(be)
        self.seen = {}
        self.most_at_once = 0
        self.history = []
        self.other_levels = set()
        self._task = None

    async def now(self):
        return await self.admin.fetch(
            # A read-only transaction has no id of its own, InnoDB shows a number the next one can get again.
            "SELECT CONCAT(t.trx_mysql_thread_id, ' ', t.trx_started) AS id, t.trx_is_read_only AS read_only, t.trx_isolation_level AS level, "
            "TIMESTAMPDIFF(MICROSECOND, t.trx_started, NOW(6)) / 1000000 AS age, p.COMMAND AS command, p.STATE AS state "
            "FROM information_schema.INNODB_TRX t JOIN information_schema.PROCESSLIST p ON p.ID = t.trx_mysql_thread_id "
            f"WHERE p.USER = '{USER}' AND p.DB = '{self.rig.database}'"
        )

    async def history_length(self):
        return int(
            await self.admin.fetchval(
                "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME = 'trx_rseg_history_len'"
            )
        )

    async def _sample(self):
        while True:
            try:
                rows = await self.now()
                self.most_at_once = max(self.most_at_once, len(rows))
                for row in rows:
                    self.seen[row["id"]] = max(
                        self.seen.get(row["id"], 0), float(row["age"])
                    )
                    # The queries on the catalog run in short transactions of their own.
                    if float(row["age"]) > 1 and (
                        not row["read_only"] or row["level"] != "REPEATABLE READ"
                    ):
                        self.other_levels.add(
                            (row["read_only"], row["level"], row["state"])
                        )
                self.history.append(await self.history_length())
            except Exception as e:
                log(f"sample failed: {e}")
            await asyncio.sleep(self.every)

    def start(self):
        self.seen, self.most_at_once, self.history = {}, 0, []
        self._task = asyncio.create_task(self._sample())

    async def stop(self):
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass

    async def gone_within(self, seconds):
        """Seconds until the connector has no transaction older than a second, `None` if one stays."""
        start = time.monotonic()
        while time.monotonic() - start < seconds:
            if not [row for row in await self.now() if float(row["age"]) > 1]:
                return time.monotonic() - start
            await asyncio.sleep(0.2)
        return None

    async def reading(self, seconds=120):
        """Waits for a transaction of the connector that has been open for a second, and returns it."""

        async def _open():
            rows = [row for row in await self.now() if float(row["age"]) > 1]
            return rows[0] if rows else None

        return await sqlh.wait_for("a transaction of the connector", _open, seconds)

    def close(self):
        self.admin.close()


async def converged(rig, label, seconds=300):
    await rig.streaming_recovers(label)
    await rig.clean(label, timeout=seconds)


async def held():
    rig = Rig(be, "snaphold", items=400000)
    await rig.start()
    connector = rig.connector
    transactions = Transactions(rig)
    try:
        await rig.first_sync()
        section("The stream alone, no full sync")
        stop = rig.writers(3)
        transactions.start()
        await asyncio.sleep(30)
        await transactions.stop()
        oldest = max(transactions.seen.values(), default=0)
        check(
            oldest < 10,
            f"streaming: no transaction of the connector stays open (oldest {oldest:.1f}s, {len(transactions.seen)} seen)",
        )
        before = await transactions.history_length()

        section("A full sync of 400,000 rows under three writers")
        transactions.start()
        started = time.monotonic()
        doc = await connector.sync("full", timeout=1800)
        seconds = time.monotonic() - started
        left = await transactions.gone_within(10)
        await transactions.stop()
        oldest = max(transactions.seen.values(), default=0)
        log(
            f"full sync of {doc['indexed_document_count']} documents in {seconds:.0f}s: {len(transactions.seen)} transactions of the connector, "
            f"at most {transactions.most_at_once} at once, the oldest open for {oldest:.1f}s. "
            f"History list {before} before, at most {max(transactions.history)} during"
        )
        check(
            transactions.seen and oldest > 1,
            f"the full sync read in transactions the server shows ({len(transactions.seen)})",
        )
        check(
            not transactions.other_levels,
            f"every transaction of the connector that is open for more than a second is read only and REPEATABLE READ ({sorted(transactions.other_levels)})",
        )
        check(
            oldest <= seconds + 2,
            f"no transaction is older than the full sync ({oldest:.1f}s of {seconds:.0f}s)",
        )
        check(
            left is not None,
            f"no transaction of the connector is open after the full sync ({left})",
        )
        await stop()

        async def _purged():
            length = await transactions.history_length()
            return length if length <= max(before, 2000) else None

        try:
            length = await sqlh.wait_for("the history list to be purged", _purged, 180)
        except TimeoutError:
            length = None
        check(
            length is not None,
            f"the history list is purged after the full sync ({length}, was {max(transactions.history)} at most)",
        )
        await converged(rig, "after the full sync under writers")
        rig.check_monitor("held")
    finally:
        transactions.close()
        await rig.stop()


async def kill():
    rig = Rig(be, "snapkill", items=300000)
    await rig.start()
    connector, service = rig.connector, rig.service
    transactions = Transactions(rig)
    try:
        await rig.first_sync()
        for how in ("SIGKILL", "SIGINT", "SIGSTOP"):
            section(f"{how} while a full sync reads")
            stop = rig.writers(2)
            job_id = await connector.create_job("full")
            await connector.wait_job(job_id, ("in_progress",), 300)
            row = await transactions.reading()
            log(f"{how}: the full sync reads in transaction {row['id']}")
            if how == "SIGKILL":
                service.kill()
                left = await transactions.gone_within(15)
                check(
                    left is not None,
                    f"SIGKILL: the server ended the transaction of the killed service ({left if left is None else round(left, 1)}s)",
                )
                await rig.abandon_content_jobs()
                service.start()
                job_id = await connector.create_job("full")
                await connector.wait_job(job_id, ("in_progress",), 300)
            elif how == "SIGINT":
                service.stop(timeout=120)
                left = await transactions.gone_within(15)
                check(
                    left is not None,
                    f"SIGINT: the stopped service left no transaction ({left if left is None else round(left, 1)}s)",
                )
                service.start()
            else:
                service.process.send_signal(signal.SIGSTOP)
                await asyncio.sleep(25)
                rows = [r for r in await transactions.now() if r["id"] == row["id"]]
                log(
                    f"SIGSTOP: a frozen service keeps its transaction open, {float(rows[0]['age']):.0f}s by now"
                    if rows
                    else "SIGSTOP: the transaction of the frozen service is gone"
                )
                service.process.send_signal(signal.SIGCONT)
            if how != "SIGSTOP":
                again = await transactions.reading()
                check(
                    again["id"] != row["id"],
                    f"{how}: the sync that continues reads in a new transaction ({row['id']} then {again['id']})",
                )
            doc = await connector.wait_job(job_id, timeout=1800)
            check(
                doc["status"] == "completed",
                f"{how}: the full sync completes ({doc['status']}: {str(doc.get('error'))[:200]})",
            )
            left = await transactions.gone_within(10)
            check(
                left is not None,
                f"{how}: no transaction of the connector is open after the full sync",
            )
            await stop()
            await converged(rig, f"after {how}")
        rig.check_monitor("kill")
    finally:
        transactions.close()
        await rig.stop()


async def between():
    rig = Rig(be, "snapwin", items=5000)
    await rig.start()
    connector = rig.connector
    admin = sqlh.Db(be)
    try:
        await rig.first_sync()
        await rig.write(rounds=3)
        await converged(rig, "before the window")
        section(
            "Changes between the binlog position of a full sync and the transaction of their table"
        )
        # The full sync reads items first. While its first page waits for this lock, the other tables are not opened yet.
        holder = rig.db.connect()
        cursor = holder.cursor()
        cursor.execute("LOCK TABLES items WRITE")
        job_id = await connector.create_job("full")

        async def _waiting():
            rows = await admin.fetch(
                "SELECT INFO FROM information_schema.PROCESSLIST "
                f"WHERE USER = '{USER}' AND DB = '{rig.database}' AND STATE = 'Waiting for table metadata lock'"
            )
            for row in rows:
                if "ORDER BY" in (row["INFO"] or ""):
                    return row["INFO"]
            if rows:
                # A check of the configuration reads one row of every table. It is let through, and the lock is taken again.
                await asyncio.to_thread(cursor.execute, "UNLOCK TABLES")
                await asyncio.to_thread(cursor.execute, "LOCK TABLES items WRITE")
            return None

        waiting = await sqlh.wait_for(
            "the first page of items to wait for the lock", _waiting, 120, 0.2
        )
        log(f"the full sync waits with: {waiting[:120]}")
        check(
            (await connector.job(job_id))["status"] == "in_progress",
            "the full sync is in progress and waits for its first page",
        )
        await rig.db.script(
            [
                "INSERT INTO orders (tenant, seq, v) VALUES ('between', 900001, 'between'), ('between', 900002, 'between'), ('between', 900003, 'between')",
                "UPDATE orders SET v = 'between updated' WHERE tenant = 'a_b' AND seq IN (3, 6, 9)",
                "DELETE FROM orders WHERE tenant = 'a_b' AND seq IN (12, 15)",
                "UPDATE orders SET tenant = 'moved between' WHERE tenant = 'a_b' AND seq = 18",
                "INSERT INTO orders (tenant, seq, v) VALUES ('gone', 900009, 'between')",
                "DELETE FROM orders WHERE tenant = 'gone' AND seq = 900009",
                "INSERT INTO tags (code, v) VALUES ('between-1', 'between'), ('between-2', 'between')",
                "UPDATE tags SET v = 'between updated' WHERE code IN ('tag-3', 'tag-6')",
                "DELETE FROM tags WHERE code = 'tag-9'",
                "UPDATE tags SET code = 'between renamed' WHERE code = 'tag-12'",
                f"INSERT INTO blobs (id, v) VALUES ({be.new_uuid}, 'between'), ({be.new_uuid}, 'between')",
                "UPDATE blobs SET v = 'between updated' ORDER BY rid LIMIT 3",
                "DELETE FROM blobs WHERE v NOT LIKE 'between%' ORDER BY rid DESC LIMIT 2",
            ]
        )
        # The session that holds the lock may write to items: these changes are after the transaction of items was opened.
        for statement in (
            "INSERT INTO items (v) VALUES ('between'), ('between'), ('between')",
            "UPDATE items SET v = 'between updated' WHERE k IN (1, 2, 3)",
            "DELETE FROM items WHERE k IN (4, 5)",
            f"UPDATE items SET k = {be.new_key}, v = 'between moved' WHERE k = 6",
            "UNLOCK TABLES",
        ):
            await asyncio.to_thread(cursor.execute, statement)
        holder.close()
        doc = await connector.wait_job(job_id, timeout=600)
        check(
            doc["status"] == "completed",
            f"the full sync completes after the lock ({doc['status']}: {str(doc.get('error'))[:200]})",
        )
        await converged(rig, "changes between the position and the transactions", 120)
        for table, value, expected in (
            ("orders", "between", 3),
            ("orders", "between updated", 3),
            ("tags", "between", 2),
            ("tags", "between updated", 2),
            ("blobs", "between", 2),
            ("blobs", "between updated", 3),
            ("items", "between", 3),
            ("items", "between updated", 3),
            ("items", "between moved", 1),
        ):
            await sqlh.es.indices.refresh(index=connector.index)
            found = await sqlh.es.search(
                index=connector.index,
                size=100,
                query={
                    "bool": {
                        "filter": [
                            {"term": {"_sync_stream": be.stream(table)}},
                            {"match_phrase": {"v": value}},
                        ]
                    }
                },
            )
            count = len(
                [hit for hit in found["hits"]["hits"] if hit["_source"]["v"] == value]
            )
            rows = await rig.db.fetchval(
                f"SELECT COUNT(*) FROM {table} WHERE v = %s", (value,)
            )
            check(
                count == rows == expected,
                f"{table}: {expected} rows with '{value}' have one document each (rows {rows}, documents {count})",
            )
        await rig.write(rounds=3)
        await converged(rig, "writes after the window")
        rig.check_monitor("between")
    finally:
        admin.close()
        await rig.stop()


async def incremental():
    events = (
        f"CREATE TABLE events (k bigint AUTO_INCREMENT PRIMARY KEY, {be.columns}, KEY (rid), KEY (u))",
        "INSERT INTO events (v) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 50000) SELECT CONCAT('event ', n) FROM s",
    )
    rig = Rig(be, "snapinc", items=20000, extra_ddl=events)
    await rig.start(select=False)
    connector = rig.connector
    transactions = Transactions(rig)
    table = sqlh.tables(be, ["events"])
    writing = True

    def write():
        connection = rig.db.connect()
        cursor = connection.cursor()
        n = 0
        try:
            while writing:
                n += 1
                cursor.execute(
                    f"INSERT INTO events (v) VALUES ('new {n} a'), ('new {n} b'), ('new {n} c')"
                )
                cursor.execute(
                    f"UPDATE events SET v = {be.random_v}, u = {be.now} WHERE k BETWEEN {n * 37 % 50000} AND {n * 37 % 50000 + 20}"
                )
                time.sleep(0.02)
        finally:
            connection.close()
        return n

    try:
        await connector.update(
            {
                "selected_streams": [
                    *(
                        {"name": be.stream(name), "sync_mode": "streaming"}
                        for name in sqlh.EVERY
                    ),
                    {
                        "name": be.stream("events"),
                        "sync_mode": "incremental",
                        "cursor_field": "u",
                    },
                ]
            }
        )
        await rig.first_sync()
        await connector.expect_clean(
            rig.db, table, "events after the full sync", allow=("orphans",)
        )
        for round_ in (1, 2, 3):
            section(
                f"Round {round_}: incremental syncs while events and the streamed tables are written"
            )
            stop = rig.writers(2)
            writing = True
            writer = asyncio.create_task(asyncio.to_thread(write))
            await asyncio.sleep(5)
            transactions.start()
            first = await connector.sync("incremental", timeout=900)
            second = await connector.sync("incremental", timeout=900)
            writing = False
            rounds = await writer
            await stop()
            # Rows committed while the last sync read are above its position or inside the overlap.
            last = await connector.sync("incremental", timeout=900)
            left = await transactions.gone_within(10)
            await transactions.stop()
            log(
                f"round {round_}: {rounds} writer rounds, incremental syncs indexed {first['indexed_document_count']}, "
                f"{second['indexed_document_count']} and {last['indexed_document_count']}, deleted "
                f"{first['deleted_document_count'] + second['deleted_document_count'] + last['deleted_document_count']}. "
                f"{len(transactions.seen)} transactions of the connector, the oldest open for {max(transactions.seen.values(), default=0):.1f}s"
            )
            check(
                not transactions.other_levels,
                f"round {round_}: every transaction of the connector that is open for more than a second is read only and REPEATABLE READ ({sorted(transactions.other_levels)})",
            )
            check(
                left is not None,
                f"round {round_}: no transaction of the connector is open after the incremental syncs",
            )
            await connector.expect_clean(
                rig.db,
                table,
                f"round {round_}: events after the incremental syncs",
                allow=("orphans",),
            )
            await converged(rig, f"round {round_}: the streamed tables")
        section("A full sync next to the writers, then an incremental sync")
        stop = rig.writers(2)
        writing = True
        writer = asyncio.create_task(asyncio.to_thread(write))
        await connector.sync("full", timeout=1800)
        writing = False
        await writer
        await stop()
        await connector.sync("incremental", timeout=900)
        await connector.expect_clean(
            rig.db,
            table,
            "events after a full sync under writes and an incremental",
            allow=("orphans",),
        )
        await converged(rig, "the streamed tables at the end")
        rig.check_monitor("incremental")
    finally:
        transactions.close()
        await rig.stop()


async def main():
    steps = {
        "held": held,
        "kill": kill,
        "between": between,
        "incremental": incremental,
    }
    for name, step in steps.items():
        if not ONLY or name in ONLY:
            await step()


asyncio.run(sqlh.run(main, "mysql.s10"))
