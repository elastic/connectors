#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A streaming job that rejects documents is killed and taken up again: job counter against data stream.

Usage: s3_kill.py <iterations>
"""

import asyncio
import sys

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
PER_ROUND = 3000


async def main():
    iterations = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    pool = await fresh_database("dlqkill")
    await pool.execute("CREATE TABLE items (id int PRIMARY KEY, v text, n text)")
    await pool.execute(
        "INSERT INTO items SELECT g, 'v' || g, g::text FROM generate_series(1, 100) g"
    )
    await es.ingest.put_pipeline(id="dlq-noop", processors=[])
    c = Connector("dlq-kill", "dlqkill")
    await c.create(mappings=MAPPINGS)
    await install_template(c.stream_name)
    key = await connector_key(c.index, dead_letter=c.stream_name)
    extra = "    error_monitor:\n      enabled: false\n"
    extra_service = "  streaming_takeover_timeout: 10\n"
    service = Service("kill", c.cid, key, extra_bulk=extra, extra_service=extra_service)
    service.start()
    try:
        await c.configure()
        await c.reconfigure(dead_letter_enabled=True)
        await c.select(["items"])
        await c.sync()
        job = await c.start_streaming()
        job_id = job["id"]
        written = 0
        for iteration in range(iterations):
            base = 10000 * (iteration + 1)

            async def writer(base=base):
                for offset in range(0, PER_ROUND, 100):
                    await pool.execute(
                        "INSERT INTO items SELECT g, 'v' || g, 'bad-' || g FROM generate_series($1::int, $2::int) g",
                        base + offset,
                        base + offset + 99,
                    )
                    await asyncio.sleep(0.05)

            entries_before, _, _ = await c.dead_letters(size=0)
            task = asyncio.create_task(writer())

            async def _some(target=entries_before + 800):
                total, _, _ = await c.dead_letters(size=0)
                return total >= target

            await wait_for("some entries of this round", _some, 120, interval=0.1)
            service.kill()
            await task
            written += PER_ROUND
            service.start()

            async def _all(target=written):
                _, _, keys = await c.dead_letters(size=0)
                return keys >= target

            await wait_for(
                f"{written} distinct rejections in the data stream", _all, 300
            )
            await asyncio.sleep(8)
            jobs = await c.jobs("streaming")
            log(
                f"streaming jobs: {[(j['id'], j['status'], j.get('rejected_document_count'), j.get('dead_letter_document_count'), j.get('dead_letter_failed_count')) for j in jobs]}"
            )
            total, _, keys = await c.dead_letters(size=0)
            counted = sum(j.get("rejected_document_count") or 0 for j in jobs)
            written_counter = sum(
                j.get("dead_letter_document_count") or 0 for j in jobs
            )
            exact = (
                await es.search(
                    index=c.stream_name,
                    size=0,
                    aggs={
                        "k": {
                            "terms": {
                                "field": "dedupe_key",
                                "size": 50000,
                                "min_doc_count": 2,
                            }
                        }
                    },
                )
            )["aggregations"]["k"]["buckets"]
            by_doc = (
                await es.search(
                    index=c.stream_name,
                    size=0,
                    aggs={
                        "k": {
                            "cardinality": {
                                "field": "document_id",
                                "precision_threshold": 40000,
                            }
                        }
                    },
                )
            )["aggregations"]["k"]["value"]
            log(
                f"RESULT iteration {iteration}: source rejections {written}, job counters {counted}, dead_letter_document_count {written_counter}, "
                f"entries {total}, distinct dedupe keys {keys}, distinct document ids {by_doc}, keys seen more than once {len(exact)}"
            )
            check(
                total - len(exact) == written,
                f"every rejected row has one entry once duplicates are collapsed ({total} entries, {len(exact)} keys twice, about {by_doc} document ids)",
            )
            check(total >= written, "no rejection is missing from the data stream")
            job_ids = {j["id"] for j in jobs}
            check(
                job_id in job_ids, "the job that was killed is among the streaming jobs"
            )
        await c.stop_streaming()
    finally:
        service.stop()
        await pool.close()


asyncio.run(run(main))
