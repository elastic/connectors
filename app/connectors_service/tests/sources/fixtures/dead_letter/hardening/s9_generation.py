#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The counters of a streaming job after its settings changed while it writes dead letter entries.

A changed setting starts a new generation of the job, which counts from zero.
"""

import asyncio

from harness import (
    Connector,
    Service,
    check,
    connector_key,
    es,
    fresh_database,
    install_template,
    log,
    run,
    wait_for,
)

MAPPINGS = {"properties": {"public_items_n": {"type": "integer"}}}
COUNTERS = (
    "rejected_document_count",
    "dead_letter_document_count",
    "dead_letter_failed_count",
)


async def main():
    pool = await fresh_database("dlqgen")
    await pool.execute("CREATE TABLE items (id int PRIMARY KEY, v text, n text)")
    await pool.execute(
        "INSERT INTO items SELECT g, 'v' || g, g::text FROM generate_series(1, 20) g"
    )
    await es.ingest.put_pipeline(id="dlq-noop", processors=[])
    c = Connector("dlq-gen", "dlqgen")
    await c.create(mappings=MAPPINGS)
    await install_template(c.stream_name)
    key = await connector_key(c.index, dead_letter=c.stream_name)
    service = Service("gen", c.cid, key)
    service.start()
    try:
        await c.configure()
        await c.reconfigure(dead_letter_enabled=True)
        await c.select(["items"])
        await c.sync()
        await c.start_streaming()

        async def state():
            job = (await c.jobs("streaming"))[0]
            return {key: job.get(key) for key in ("generation", "status", *COUNTERS)}

        async def rejected(count):
            async def _reached():
                now = await state()
                return (
                    now
                    if now["status"] == "in_progress"
                    and (now["rejected_document_count"] or 0) >= count
                    and (now["dead_letter_document_count"] or 0) >= count
                    else None
                )

            return await wait_for(f"{count} rejections on the job", _reached, 120)

        await pool.execute(
            "INSERT INTO items SELECT g, 'v', 'bad-' || g FROM generate_series(101, 105) g"
        )
        first = await rejected(5)
        log(f"before the change: {first}")
        await c.reconfigure(fetch_size=40)

        async def _next():
            now = await state()
            return (
                now
                if now["generation"] > first["generation"]
                and now["status"] == "in_progress"
                else None
            )

        log(
            f"claimed with the changed setting: {await wait_for('the next generation', _next, 180)}"
        )
        await pool.execute(
            "INSERT INTO items SELECT g, 'v', 'bad-' || g FROM generate_series(201, 203) g"
        )
        await rejected(3)
        await asyncio.sleep(5)
        second = await state()
        total, _, keys = await c.dead_letters(size=0)
        check(
            [second[key] for key in COUNTERS] == [3, 3, 0],
            f"the new generation counts 3 rejections and 3 entries ({second})",
        )
        check(
            (total, keys) == (8, 8),
            f"the data stream has the entries of both generations ({total} entries, {keys} keys)",
        )
        await c.stop_streaming()
    finally:
        service.stop()
        await pool.close()


asyncio.run(run(main))
