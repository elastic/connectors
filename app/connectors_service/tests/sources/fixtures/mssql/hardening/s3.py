#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 3: transactions and the capture job. Large transactions with a kill inside one, rollbacks, savepoints,
interleaved sessions, a transaction that stays open over several polls, the capture job stopped and started,
the cleanup job removing changes the stream has not read, change data capture disabled and enabled again on a table,
and a second capture instance after a column was added.

python s3.py [step ...]     steps: large rollback interleaved open capture cleanup disable instance
"""

import asyncio
import sys

from h import be, sqlh, sqlscn
from sqlh import Rig, check, es, log, section

ONLY = sys.argv[1:]
NUMBERS = "FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects a CROSS JOIN sys.all_objects b) s"


async def main():
    rig = Rig(be, "tx")
    await rig.start()
    connector, db = rig.connector, rig.db
    full_syncs = 1

    async def index_has(v):
        await es.indices.refresh(index=connector.index)
        return (
            await es.count(
                index=connector.index,
                query={"match_phrase": {be.field("items", "v"): v}},
            )
        )["count"]

    async def resync(label, table, text):
        nonlocal full_syncs
        error = await connector.wait_streaming_error(text, 240)
        pending = await connector.pending_streams()
        check(
            error is not None and pending == [be.stream(table)],
            f"{label}: the job asks for a full sync of '{table}' alone (waiting: {pending}, error: {str(error or await connector.streaming_error())[:300]})",
        )

    try:
        await rig.first_sync()

        if not ONLY or "large" in ONLY:
            section(
                "One transaction of 6,500 changes, read in pages of 1,000, and the service killed inside it"
            )
            await db.script(
                [
                    "BEGIN TRANSACTION",
                    f"INSERT INTO items (v) SELECT TOP (4000) CONCAT('bulk ', n) {NUMBERS}",
                    "UPDATE items SET v = N'large update' WHERE k BETWEEN 1 AND 2000",
                    "DELETE FROM items WHERE k BETWEEN 2001 AND 2500",
                    "COMMIT",
                ]
            )
            await rig.clean("large transaction", timeout=420)
            rig.service.stop()
            await db.script(
                [
                    "BEGIN TRANSACTION",
                    f"INSERT INTO items (v) SELECT TOP (120000) CONCAT('second bulk ', n) {NUMBERS}",
                    "UPDATE items SET v = N'second large update' WHERE k BETWEEN 1 AND 1500",
                    "COMMIT",
                ]
            )
            rig.service.start()

            async def _inside():
                job = await connector.streaming_job() or {}
                position = (job.get("position") or {}).get(be.stream("items")) or {}
                return position if "command_id" in position else None

            try:
                position = await sqlh.wait_for(
                    "a saved position inside the transaction", _inside, 900, 0.05
                )
                rig.service.kill()
                log(f"position of items at the kill: {position}")
                check(
                    True,
                    "the service was killed with a saved position inside the transaction",
                )
            except TimeoutError:
                check(False, "a position inside the transaction was saved")
            if not rig.service.alive():
                rig.service.start()
            await rig.streaming_recovers("kill inside a transaction")
            await rig.clean("after a kill inside a large transaction", timeout=420)
            check(
                bool(rig.service.grep("inside the transaction with commit LSN")),
                "the restarted job continued inside the transaction",
            )

        if not ONLY or "rollback" in ONLY:
            section(
                "Rollbacks and rollbacks to a savepoint between committed transactions, 15 times"
            )
            for i in range(15):
                await db.script(
                    [
                        "BEGIN TRANSACTION",
                        "INSERT INTO items (v) VALUES (N'rolled back'), (N'rolled back')",
                        f"UPDATE orders SET v = N'rolled back' WHERE seq = {100 + i}",
                        "ROLLBACK",
                        "BEGIN TRANSACTION",
                        f"INSERT INTO items (v) VALUES (N'before savepoint {i}')",
                        "SAVE TRANSACTION a",
                        "INSERT INTO items (v) VALUES (N'undone'), (N'undone')",
                        f"DELETE FROM orders WHERE seq = {300 + i}",
                        "ROLLBACK TRANSACTION a",
                        f"UPDATE orders SET v = N'after rollback {i}' WHERE seq = {400 + i}",
                        "COMMIT",
                    ]
                )
            await rig.clean("rollbacks and savepoints", timeout=240)
            found = await index_has("rolled back") + await index_has("undone")
            check(found == 0, f"no document has a value that was rolled back ({found})")

        if not ONLY or "interleaved" in ONLY:
            section(
                "Transactions of two sessions that overlap on several tables, 40 pairs, next to three writers"
            )

            def pairs():
                a, b = db.connect(), db.connect()
                ca, cb = a.cursor(), b.cursor()
                for i in range(40):
                    try:
                        ca.execute("BEGIN TRANSACTION")
                        cb.execute("BEGIN TRANSACTION")
                        ca.execute(
                            f"UPDATE tags SET v = N'a {i}' WHERE code = N'tag-{3 + i * 3}'"
                        )
                        cb.execute(
                            f"UPDATE orders SET v = N'b {i}' WHERE seq BETWEEN {600 + i * 5} AND {602 + i * 5}"
                        )
                        ca.execute(f"INSERT INTO tags (code) VALUES (N'pair a {i}')")
                        cb.execute(f"INSERT INTO blobs (v) VALUES (N'pair b {i}')")
                        cb.execute("ROLLBACK" if i % 3 == 0 else "COMMIT")
                        ca.execute(f"DELETE FROM orders WHERE seq = {1500 + i}")
                        ca.execute("COMMIT")
                    except Exception:
                        # The server ended one of them as the victim of a deadlock with a writer.
                        for cursor in (ca, cb):
                            try:
                                cursor.execute("IF @@TRANCOUNT > 0 ROLLBACK")
                            except Exception:
                                pass
                a.close()
                b.close()

            stop = rig.writers(3)
            await asyncio.to_thread(pairs)
            await stop()
            await rig.clean(
                f"interleaved sessions, {rig.ops} writer transactions", timeout=420
            )

        if not ONLY or "open" in ONLY:
            section(
                "A transaction stays open for 25 seconds, over several polls, while others commit"
            )

            def opened():
                connection = db.connect()
                cursor = connection.cursor()
                cursor.execute("BEGIN TRANSACTION")
                cursor.execute("INSERT INTO items (v) VALUES (N'spans polls 1')")
                return connection

            connection = await asyncio.to_thread(opened)
            await db.execute("INSERT INTO blobs (v) VALUES (N'committed meanwhile')")
            await db.execute(
                "UPDATE orders SET v = N'committed meanwhile' WHERE seq = 77"
            )
            await asyncio.sleep(25)
            check(
                await index_has("spans polls 1") == 0,
                "nothing of the open transaction is in the index",
            )

            def finish():
                cursor = connection.cursor()
                cursor.execute("INSERT INTO items (v) VALUES (N'spans polls 2')")
                cursor.execute("COMMIT")
                connection.close()

            await asyncio.to_thread(finish)
            await rig.clean("a transaction over several polls", timeout=240)

        if not ONLY or "capture" in ONLY:
            section("The capture job is stopped for 70 seconds while rows are written")
            await asyncio.sleep(15)
            idle = await sqlscn.sample_health(connector, 10)
            await be.stop_capture(db)
            stop = rig.writers()
            stopped = await sqlscn.sample_health(connector, 70, 2)
            await stop()
            clean, diffs = await connector.oracle(
                db, sqlh.tables(be, list(sqlh.STREAMED)), quiet=True
            )
            behind = sum(
                len(d.missing) + len(d.stale) + len(d.resurrected) for d in diffs
            )
            check(
                behind > 0,
                f"the index is behind while the capture job is stopped ({behind} rows differ)",
            )
            job = await connector.streaming_job()
            check(
                job["status"] == "in_progress",
                "the streaming job does not fail while the capture job is stopped",
            )
            check(
                not stopped["caught_up_last"] and (stopped["lag_max"] or 0) > 30,
                f"capture job stopped: the stream is not caught up and its lag is not zero (before {idle}, stopped {stopped})",
            )
            await be.start_capture(db)
            await rig.clean(
                "the changes arrive once the capture job runs again", timeout=420
            )
            await asyncio.sleep(20)
            after = await sqlscn.sample_health(connector, 15)
            check(
                after["caught_up_last"] and (after["lag_last"] or 0) <= 10,
                f"capture job running again: caught up ({after})",
            )

            section("The capture job scans every 40 seconds")
            await db.execute(
                "EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 40"
            )
            await be.stop_capture(db)
            await be.start_capture(db)
            await asyncio.sleep(10)
            stop = rig.writers()
            slow = await sqlscn.sample_health(connector, 90, 2)
            await stop()
            check(
                (slow["lag_max"] or 0) > 15 and slow["caught_up"] < slow["samples"],
                f"a capture job that scans every 40 seconds: the lag shows the wait ({slow})",
            )
            await db.execute(
                "EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 5"
            )
            await be.stop_capture(db)
            await be.start_capture(db)
            await rig.clean("after the slow capture job", timeout=420)

        if not ONLY or "cleanup" in ONLY:
            section(
                "The cleanup removes changes of a table that the stream has not read"
            )
            rig.service.stop()
            await rig.write(rounds=10)
            await asyncio.sleep(20)
            await db.script(
                [
                    "DECLARE @lsn binary(10) = sys.fn_cdc_get_max_lsn(); EXEC sys.sp_cdc_cleanup_change_table @capture_instance = N'dbo_tags', @low_water_mark = @lsn, @threshold = 100000"
                ]
            )
            rig.service.start()
            await resync("cleanup", "tags", "not in the change table anymore")
            await rig.write(rounds=5)
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers("after the cleanup and a full sync")
            await rig.clean("after the cleanup and a full sync", timeout=420)

        if not ONLY or "disable" in ONLY:
            section(
                "Change data capture is disabled for a table while it is streamed, and enabled again"
            )
            await db.execute(
                "EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'blobs', @capture_instance = N'all'"
            )
            await db.execute("INSERT INTO blobs (v) VALUES (N'not captured')")
            await rig.write(rounds=3)
            await resync(
                "capture disabled", "blobs", "not enabled for the table anymore"
            )
            await be.enable_table(db, "blobs")
            await rig.write(rounds=3)
            full_syncs += 1
            await connector.sync("full", timeout=1800)
            await rig.streaming_recovers("after capture was enabled again")
            await rig.write(rounds=3)
            await rig.clean("capture disabled, enabled, full sync", timeout=420)

        if not ONLY or "instance" in ONLY:
            section(
                "A column is added and a second capture instance is created: the stream switches to it"
            )
            # Rows of this step alone: the writers delete rows of the first 3,000.
            await db.execute(
                "INSERT INTO orders (tenant, seq) VALUES (N'note', 900042), (N'note', 900045)"
            )
            await db.execute("ALTER TABLE orders ADD note nvarchar(40) NULL")
            await be.enable_table(db, "orders", "dbo_orders_v2")
            await db.execute(
                "UPDATE orders SET note = N'captured', v = N'after the second instance' WHERE seq = 900042 AND tenant = N'note'"
            )
            await rig.write(rounds=5)

            async def _switched():
                return rig.service.grep(
                    "is now read from capture instance 'dbo_orders_v2'"
                )

            try:
                await sqlh.wait_for(
                    "the switch to the new capture instance", _switched, 180
                )
                check(
                    True,
                    "the service logs that table 'orders' is read from the new capture instance",
                )
            except TimeoutError:
                check(
                    False,
                    "the service logs that table 'orders' is read from the new capture instance",
                )
            await db.execute(
                "EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'orders', @capture_instance = N'dbo_orders'"
            )
            await db.execute(
                "UPDATE orders SET note = N'after the drop' WHERE seq = 900045 AND tenant = N'note'"
            )
            await rig.write(rounds=5)
            await rig.clean(
                "second capture instance, the first one dropped", timeout=420
            )
            await es.indices.refresh(index=connector.index)
            docs = await sqlscn.stream_docs(connector, be.stream("orders"))
            notes = sorted(
                {
                    str(doc.get(be.field("orders", "note")))
                    for doc in docs.values()
                    if doc.get(be.field("orders", "note"))
                }
            )
            check(
                notes == ["after the drop", "captured"],
                f"the values of the new column are in the documents ({notes})",
            )
            check(
                not await connector.pending_streams(), "the switch needed no full sync"
            )

        rig.check_monitor("transactions and capture")
        await connector.one_streaming_job("transactions and capture")
        found = await connector.full_syncs()
        check(
            found == full_syncs,
            f"no full sync ran that the scenario did not ask for ({found} of {full_syncs})",
        )
    finally:
        try:
            await be.start_capture(db)
        except Exception:
            pass
        await rig.stop()


asyncio.run(sqlh.run(main, "mssql.s3"))
