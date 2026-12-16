#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The service with --uvloop: full sync, streaming over TLS, kill and restart, full sync next to streaming.

Against pgh-t-auth (port 19530, TLS with certs/good.crt):    PGH_PG_PORT=19530 python t6_uvloop.py [default]
"""

import asyncio
import os
import sys

from h import (
    PG_PORT,
    Connector,
    Service,
    check,
    fresh_database,
    log,
    run,
    wait_for,
)
from tcommon import TABLES, churn, churn_once, owner_pool, setup_tables

UVLOOP = "default" not in sys.argv[1:]
DB = "t_uv" if UVLOOP else "t_nouv"


async def main():
    admin = await fresh_database(DB)
    owner = await owner_pool(DB, PG_PORT)
    await setup_tables(owner, rows=30000)
    cid = "pgh-t-uv" if UVLOOP else "pgh-t-nouv"
    connector = Connector(
        cid,
        DB,
        port=PG_PORT,
        ssl_enabled=True,
        ssl_ca=open(
            os.path.join(os.environ.get("PGH_CERTS", "certs"), "good.crt")
        ).read(),
    )
    await connector.create()
    service = Service(
        cid.removeprefix("pgh-t-"), [cid], args=["--uvloop"] if UVLOOP else []
    ).start()
    try:
        await connector.configure()
        check(
            not service.grep("Unable to enable uvloop"),
            "uvloop was enabled" if UVLOOP else "default event loop",
        )

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        await wait_for("catalog", _catalog, 400)
        await connector.select({"a": "streaming", "b": "streaming"})
        await connector.sync("full")
        await connector.expect_clean(
            admin, TABLES, "full sync in the snapshot of the slot, over TLS"
        )
        await connector.start_streaming()
        stop = asyncio.Event()
        task = asyncio.create_task(churn(owner, stop, pause=0.01))
        rss = []
        for _ in range(6):
            await asyncio.sleep(5)
            rss.append(round(service.rss_mb()))
        stop.set()
        log(f"{await task} load transactions, service RSS over time {rss} MB")
        await connector.expect_clean(admin, TABLES, "streaming under load", timeout=90)
        async with owner.acquire() as c, c.transaction():
            await c.execute(
                "INSERT INTO a (k) SELECT 500000000 + g FROM generate_series(1, 100000) g"
            )
        await connector.expect_clean(
            admin, TABLES, "one transaction of 100000 inserts", timeout=180
        )
        service.kill()
        for _ in range(5):
            await churn_once(owner)
        service.start()
        await connector.expect_clean(
            admin,
            TABLES,
            "streaming after the service was killed and started again",
            timeout=180,
        )
        stop = asyncio.Event()
        task = asyncio.create_task(churn(owner, stop))
        await connector.sync("full")
        stop.set()
        await task
        await connector.wait_streaming(180)
        await connector.expect_clean(
            admin, TABLES, "full sync next to streaming under load", timeout=120
        )
        # The replication connection is terminated on the server.
        await admin.execute(
            "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE active_pid IS NOT NULL"
        )
        for _ in range(3):
            await churn_once(owner)
        await connector.expect_clean(
            admin, TABLES, "streaming after the WAL sender was terminated", timeout=90
        )
        jobs = await connector.jobs("streaming")
        log(
            f"streaming jobs: {[(j['status'], str(j.get('error'))[:160]) for j in jobs]}"
        )
        check(
            not [j for j in jobs if j["status"] == "error"], "no streaming job failed"
        )
        await connector.stop_streaming()
        service.stop()
        check(
            service.process.returncode in (0, -2),
            f"the service stopped cleanly on SIGINT (exit code {service.process.returncode})",
        )
    finally:
        service.stop()
        await owner.close()
        await admin.close()


asyncio.run(run(main))
