#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 9: a full sync of streamed tables while a transaction that writes is open.

A new replication slot waits for such transactions. The full sync has to say which ones it waits for,
fail after the configured time with their names, leave the stream running, and complete once they ended.

python s9.py
"""

import asyncio
import time

import asyncpg
from f import PORT, STREAMED, Rig
from h import CONN_PASSWORD, CONN_USER, check, dsn, log, run, section

WAIT = 30


async def blocked_sync(rig, label, expect_in_error, expect_in_warning=None):
    connector, service = rig.connector, rig.service
    since = service.log_size()
    started = time.monotonic()
    job = await connector.create_job("full")
    doc = await connector.wait_job(job, timeout=WAIT + 120)
    took = time.monotonic() - started
    error = str(doc.get("error"))
    log(f"{label}: full sync {doc['status']} after {took:.0f} s: {error[:500]}")
    check(
        doc["status"] == "error" and took <= WAIT + 45,
        f"{label}: the full sync fails after the configured wait of {WAIT} s (after {took:.0f} s)",
    )
    for text in expect_in_error:
        check(text in error, f"{label}: the error names {text!r}")
    warnings = service.grep("has been waiting", since)
    check(bool(warnings), f"{label}: a warning says what the slot waits for")
    for text in expect_in_warning or expect_in_error:
        check(
            any(text in line for line in warnings),
            f"{label}: the warning names {text!r}",
        )
    if warnings:
        log(f"{label}: {warnings[0][-300:]}")
    slots = await rig.admin.fetch(
        "SELECT slot_name FROM pg_replication_slots WHERE database = current_database()"
    )
    check(
        len(slots) == 1,
        f"{label}: the slot that was not created is gone ({len(slots)} slots)",
    )


async def main():
    rig = Rig("blocked", items=5000, config={"slot_creation_timeout": WAIT})
    await rig.start()
    connector = rig.connector
    try:
        await rig.first_sync()

        section("A transaction of another user is idle after a write")
        other = await asyncpg.connect(
            dsn(rig.db, port=PORT), server_settings={"application_name": "batch-job"}
        )
        transaction = other.transaction()
        await transaction.start()
        await other.execute("INSERT INTO plain (v) VALUES ('held')")
        pid = await other.fetchval("SELECT pg_backend_pid()")
        stop = rig.writers()
        await blocked_sync(rig, "another user", [f"backend {pid}", "postgres"])
        await stop()
        await rig.streaming_recovers(
            "another user: the stream after the failed full sync"
        )
        await rig.clean("another user: the stream continued", timeout=120)
        await transaction.commit()
        await other.close()
        await connector.sync("full")

        section("A transaction of the connector user, whose state it may see")
        own = await asyncpg.connect(
            dsn(rig.db, CONN_USER, CONN_PASSWORD, port=PORT),
            server_settings={"application_name": "nightly import"},
        )
        transaction = own.transaction()
        await transaction.start()
        await own.execute("INSERT INTO plain (v) VALUES ('held')")
        pid = await own.fetchval("SELECT pg_backend_pid()")
        await blocked_sync(
            rig,
            "same user",
            [f"backend {pid}", "nightly import", "idle in transaction", "open for"],
        )
        await transaction.rollback()
        await own.close()

        section("A prepared transaction that nobody finished")
        prepared = await asyncpg.connect(dsn(rig.db, port=PORT))
        await prepared.execute(
            "BEGIN; INSERT INTO plain (v) VALUES ('prepared'); PREPARE TRANSACTION 'forgotten'"
        )
        await prepared.close()
        await blocked_sync(rig, "prepared", ["prepared transaction 'forgotten'"])
        await rig.admin.execute("COMMIT PREPARED 'forgotten'")

        section("A transaction that ends while the full sync waits")
        short = await asyncpg.connect(dsn(rig.db, port=PORT))
        transaction = short.transaction()
        await transaction.start()
        await short.execute("INSERT INTO plain (v) VALUES ('short')")
        started = time.monotonic()
        job = await connector.create_job("full")
        await asyncio.sleep(15)
        await transaction.commit()
        await short.close()
        doc = await connector.wait_job(job, timeout=300)
        check(
            doc["status"] == "completed",
            f"the full sync completes once the transaction ended ({doc['status']} after {time.monotonic() - started:.0f} s: {str(doc.get('error'))[:200]})",
        )
        await connector.wait_streaming(180)
        await rig.clean("after the full syncs", list(STREAMED), timeout=120)
        rig.check_monitor("blocked full syncs")
    finally:
        await rig.stop()


asyncio.run(run(main))
