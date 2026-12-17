#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A connector whose ingest pipeline does not exist: a full sync and a streaming sync fail, nothing is deleted, the position stays."""

import asyncio

from harness import (
    Connector,
    Service,
    api,
    check,
    connector_key,
    es,
    fresh_database,
    log,
    run,
    wait_for,
)


async def set_pipeline(c, name):
    await api(
        "PUT",
        f"/_connector/{c.cid}/_pipeline",
        {
            "pipeline": {
                "name": name,
                "extract_binary_content": False,
                "reduce_whitespace": False,
                "run_ml_inference": False,
            }
        },
    )


async def count(c):
    await es.indices.refresh(index=c.index)
    return (await es.count(index=c.index))["count"]


async def main():
    pool = await fresh_database("dlqpipe")
    await pool.execute("CREATE TABLE items (id int PRIMARY KEY, v text)")
    await pool.execute(
        "INSERT INTO items SELECT g, 'v' || g FROM generate_series(1, 50) g"
    )
    await es.ingest.put_pipeline(id="dlq-noop", processors=[])
    await es.options(ignore_status=404).ingest.delete_pipeline(id="dlq-missing")
    c = Connector("dlq-pipe", "dlqpipe")
    await c.create()
    service = Service("pipe", c.cid, await connector_key(c.index)).start()
    try:
        await c.configure()
        await c.select(["items"])
        job = await c.sync()
        check(await count(c) == 50, "50 documents with the pipeline in place")
        cursor_before = (await c.doc()).get("sync_cursor")

        log("--- full sync, the pipeline does not exist")
        await pool.execute("DELETE FROM items WHERE id > 40")
        await pool.execute("UPDATE items SET v = 'changed' WHERE id <= 5")
        await set_pipeline(c, "dlq-missing")
        job = await c.sync(expect="error")
        log(f"   error: {str(job.get('error'))[:400]}")
        check(
            "can't be written" in str(job.get("error"))
            and "pipeline with id [dlq-missing] does not exist"
            in str(job.get("error")),
            "the job fails and names the pipeline",
        )
        check(
            (job.get("rejected_document_count") or 0) == 0
            and (job.get("deleted_document_count") or 0) == 0,
            f"nothing recorded as rejected, nothing deleted (rejected {job.get('rejected_document_count')}, deleted {job.get('deleted_document_count')})",
        )
        check(
            await count(c) == 50,
            "the 50 documents of the previous sync are still there",
        )
        connector = await c.doc()
        check(
            connector.get("last_sync_status") == "error",
            f"the connector says the last sync failed ({connector.get('last_sync_status')})",
        )
        streams = ((connector.get("sync_cursor") or {}).get("checkpoint") or {}).get(
            "streams"
        )
        check(
            streams == ((cursor_before or {}).get("checkpoint") or {}).get("streams"),
            "the positions of the last completed sync are unchanged",
        )

        log("--- the pipeline is back")
        await set_pipeline(c, "dlq-noop")
        await c.sync()
        check(
            await count(c) == 40, "the next full sync applies the deletes: 40 documents"
        )

        log("--- streaming, the pipeline goes missing")
        await c.start_streaming()
        await pool.execute(
            "INSERT INTO items SELECT g, 'v' || g FROM generate_series(101, 110) g"
        )

        async def _indexed():
            return await count(c) == 50

        await wait_for("10 streamed rows", _indexed, 60)
        positions = (await c.doc())["sync_cursor"]["checkpoint"]["streams"]
        generation = (await c.jobs("streaming"))[0]["generation"]
        await set_pipeline(c, "dlq-missing")

        async def _new_job():
            jobs = await c.jobs("streaming", ("in_progress", "error"))
            return jobs[0] if jobs and jobs[0]["generation"] > generation else None

        await wait_for("a streaming job with the missing pipeline", _new_job, 180)
        await pool.execute(
            "INSERT INTO items SELECT g, 'v' || g FROM generate_series(201, 210) g"
        )

        async def _failed():
            jobs = [
                j
                for j in await c.jobs("streaming", ("error",))
                if j["generation"] > generation
            ]
            return jobs[0] if jobs else None

        failed = await wait_for("the streaming job to fail", _failed, 180)
        log(f"   error: {str(failed.get('error'))[:300]}")
        check(
            "pipeline with id [dlq-missing] does not exist" in str(failed.get("error")),
            "the streaming job fails and names the pipeline",
        )
        check(
            (failed.get("rejected_document_count") or 0) == 0,
            "nothing recorded as rejected",
        )
        check(await count(c) == 50, "no document written or deleted")

        def lsn(streams):
            return [s["state"].get("lsn") for s in streams]

        now = (await c.doc())["sync_cursor"]["checkpoint"]["streams"]
        log(f"   positions before {lsn(positions)}, after {lsn(now)}")

        await set_pipeline(c, "dlq-noop")

        async def _caught_up():
            return await count(c) == 60

        await wait_for(
            "the 10 rows after the pipeline is back", _caught_up, 400, interval=2
        )
        check(True, "with the pipeline back the next streaming job applies the 10 rows")
        await c.stop_streaming()
    finally:
        service.stop()
        await pool.close()


asyncio.run(run(main))
