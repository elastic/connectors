#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 8: `sync_health` of a MySQL stream. Idle, written to, the server frozen, a transaction left open,
and with `replica` a source that is a replica which stopped applying what its own source sends.

python s8.py
python s8.py replica    MSH_MYSQL_PORT and MSH_MYSQL_CONTAINER name the replica, MSH_MYSQL_SOURCE_PORT its source
"""

import asyncio
import os
import sys

from h import be, sqlh, sqlscn
from sqlh import Rig, check, log, section

ONLY = sys.argv[1:]
SERVICE = "  streaming_lag_warning_threshold: 15\n"


async def replica():
    """The connector reads a replica. The replica stops applying, its source goes on writing."""
    source = sqlh.MySQL()
    source.port = int(os.environ["MSH_MYSQL_SOURCE_PORT"])
    rig = Rig(be, "lagrep", items=2000, service_extra=SERVICE)
    primary = sqlh.Db(source)
    replica_admin = sqlh.Db(be)
    # The database and its rows are made on the source and arrive at the replica through replication.
    be_create, rig_db = be.create_database, None

    async def create_on_source(name):
        nonlocal rig_db
        rig_db = await source.create_database(name)

        async def _there():
            return await replica_admin.fetchval(
                f"SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = '{name}'"
            )

        await sqlh.wait_for("the database on the replica", _there, 60)
        return rig_db

    be.create_database = create_on_source
    try:
        await rig.start()
    finally:
        be.create_database = be_create
    connector = rig.connector
    on_replica = sqlh.Db(be, rig.database)
    try:

        async def _copied():
            return await on_replica.fetchval("SELECT COUNT(*) FROM fixed") == 500

        await sqlh.wait_for("the rows on the replica", _copied, 120)
        await connector.sync("full", timeout=600)
        await connector.start_streaming()
        await rig.write(rounds=5)
        await connector.expect_clean(
            on_replica,
            sqlh.tables(be, list(sqlh.STREAMED)),
            "streaming from the replica",
            allow=("orphans",),
            timeout=180,
        )
        await asyncio.sleep(15)
        idle = await sqlscn.sample_health(connector, 20)
        # The source of the replica can be busy with other databases, which the replica writes as empty transactions.
        check(
            idle["lag_max"] is not None
            and idle["lag_max"] <= 10
            and not idle["issues"],
            f"replica applying: the lag stays low ({idle})",
        )

        section("The replica stops applying, its source is written to for 60 seconds")
        await replica_admin.execute("STOP REPLICA SQL_THREAD")
        stop = rig.writers()
        behind = await sqlscn.sample_health(connector, 60, 2)
        await stop()
        status = (await replica_admin.fetch("SHOW REPLICA STATUS"))[0]
        log(
            f"replica: SQL thread {status['Replica_SQL_Running']}, seconds behind {status['Seconds_Behind_Source']}, health of the job {behind}"
        )
        rows_source = await primary.fetchval(
            f"SELECT COUNT(*) FROM {rig.database}.items"
        )
        rows_replica = await on_replica.fetchval("SELECT COUNT(*) FROM items")
        check(
            rows_source != rows_replica,
            f"the replica is behind its source ({rows_replica} of {rows_source} rows)",
        )
        check(
            not behind["caught_up_last"] and (behind["lag_max"] or 0) > 15,
            f"a replica that stopped applying: the stream is not caught up and its lag grows ({behind})",
        )
        await replica_admin.execute("START REPLICA SQL_THREAD")
        await connector.expect_clean(
            rig_db,
            sqlh.tables(be, list(sqlh.STREAMED)),
            "the index equals the source after the replica applied again",
            allow=("orphans",),
            timeout=300,
        )
        await asyncio.sleep(15)
        after = await sqlscn.sample_health(connector, 15)
        check(
            (after["lag_max"] or 0) <= 10 and not after["issues"],
            f"replica applying again: the lag is low ({after})",
        )
    finally:
        try:
            await replica_admin.execute("START REPLICA SQL_THREAD")
        except Exception:
            pass
        for db in (primary, replica_admin, on_replica):
            db.close()
        await rig.stop()


async def main():
    if ONLY == ["replica"]:
        return await replica()
    rig = Rig(be, "health", service_extra=SERVICE)
    await rig.start()
    connector, db = rig.connector, rig.db
    try:
        await rig.first_sync()
        await sqlscn.health_common(be, rig)

        section("A transaction that changed 5,000 rows stays open for 40 seconds")

        def held():
            connection = db.connect()
            cursor = connection.cursor()
            cursor.execute("START TRANSACTION")
            cursor.execute("UPDATE items SET v = 'held open' WHERE k <= 5000")
            return connection

        connection = await asyncio.to_thread(held)
        open_ = await sqlscn.sample_health(connector, 40, 2)
        check(
            open_["caught_up_last"] and (open_["lag_max"] or 0) <= 5,
            f"an open transaction is not lag: nothing of it is committed ({open_})",
        )
        await asyncio.to_thread(connection.cursor().execute, "COMMIT")
        connection.close()
        await rig.clean("after the commit", timeout=180)

        section("Changes of another database only")
        other = sqlh.Db(be)
        await other.execute("CREATE DATABASE IF NOT EXISTS h_other")
        await other.execute(
            "CREATE TABLE IF NOT EXISTS h_other.t (k int PRIMARY KEY AUTO_INCREMENT, v varchar(100))"
        )

        async def noise():
            for i in range(200):
                await other.execute(f"INSERT INTO h_other.t (v) VALUES ('noise {i}')")
                await asyncio.sleep(0.1)

        task = asyncio.create_task(noise())
        busy = await sqlscn.sample_health(connector, 25)
        await task
        other.close()
        check(
            (busy["lag_max"] or 0) <= 10 and "stalled" not in busy["issues"],
            f"writes to another database do not show as lag ({busy})",
        )
        rig.check_monitor("health")
        check(await connector.full_syncs() == 1, "no second full sync ran")
    finally:
        await rig.stop()


asyncio.run(sqlh.run(main, "mysql.s8"))
