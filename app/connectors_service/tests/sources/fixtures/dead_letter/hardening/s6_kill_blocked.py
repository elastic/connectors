#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The service is killed while the dead letter data stream can't be written: every rejected row has an entry or is in the failure count on the job.

Usage: s6_kill_blocked.py <iterations> block|pause
block: a write block on the data stream, the service is killed 20 seconds later.
pause: the Elasticsearch container (DLQ_ES_CONTAINER) is paused for 20 seconds, the service is killed 8 seconds into it.
"""

import asyncio
import os
import subprocess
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
CONTAINER = os.environ.get("DLQ_ES_CONTAINER", "dlq-es")


async def accounted(c):
    """Rows with an entry, entries, and what the streaming jobs counted."""
    await es.indices.refresh(index=c.stream_name)
    found = await es.search(
        index=c.stream_name,
        size=0,
        track_total_hits=True,
        aggs={"d": {"terms": {"field": "document_id", "size": 60000}}},
    )
    buckets = found["aggregations"]["d"]["buckets"]
    jobs = await c.jobs("streaming")
    return {
        "rows_with_entry": len(buckets),
        "entries": found["hits"]["total"]["value"],
        "rows_twice": sum(1 for b in buckets if b["doc_count"] > 1),
        "rejected": sum(j.get("rejected_document_count") or 0 for j in jobs),
        "written": sum(j.get("dead_letter_document_count") or 0 for j in jobs),
        "failed": sum(j.get("dead_letter_failed_count") or 0 for j in jobs),
    }


async def main():
    iterations = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    mode = sys.argv[2] if len(sys.argv) > 2 else "block"
    pool = await fresh_database("dlqkillb")
    await pool.execute("CREATE TABLE items (id int PRIMARY KEY, v text, n text)")
    await pool.execute(
        "INSERT INTO items SELECT g, 'v' || g, g::text FROM generate_series(1, 100) g"
    )
    await es.ingest.put_pipeline(id="dlq-noop", processors=[])
    c = Connector(f"dlq-kill-{mode}", "dlqkillb")
    await c.create(mappings=MAPPINGS)
    await install_template(c.stream_name)
    key = await connector_key(c.index, dead_letter=c.stream_name)
    service = Service(
        f"kill-{mode}",
        c.cid,
        key,
        extra_bulk="    error_monitor:\n      enabled: false\n",
        extra_service="  streaming_takeover_timeout: 10\n",
    )
    service.start()
    try:
        await c.configure()
        await c.reconfigure(dead_letter_enabled=True)
        await c.select(["items"])
        await c.sync()
        await c.start_streaming()
        rows = 0
        for iteration in range(iterations):
            base = 10000 * (iteration + 1)
            before = (await accounted(c))["entries"]

            async def writer(base=base):
                for offset in range(0, PER_ROUND, 100):
                    await pool.execute(
                        "INSERT INTO items SELECT g, 'v' || g, 'bad-' || g FROM generate_series($1::int, $2::int) g",
                        base + offset,
                        base + offset + 99,
                    )
                    await asyncio.sleep(0.2)

            task = asyncio.create_task(writer())

            async def _some(target=before + 500):
                return (await accounted(c))["entries"] >= target

            await wait_for("some entries of this round", _some, 120, interval=0.1)
            if mode == "block":
                await es.indices.put_settings(
                    index=c.stream_name, settings={"index.blocks.write": True}
                )
                await asyncio.sleep(20)
                service.kill()
                await task
                await es.indices.put_settings(
                    index=c.stream_name, settings={"index.blocks.write": None}
                )
            else:
                subprocess.run(["docker", "pause", CONTAINER], check=True)
                await asyncio.sleep(8)
                service.kill()
                await asyncio.sleep(12)
                subprocess.run(["docker", "unpause", CONTAINER], check=True)
                await task
            rows += PER_ROUND
            service.start()

            async def _all(target=rows):
                state = await accounted(c)
                return (
                    state["rows_with_entry"] + state["failed"] >= target
                    and state["rejected"] >= target
                )

            await wait_for(f"{rows} rejected rows accounted for", _all, 400, interval=1)
            await asyncio.sleep(10)
            state = await accounted(c)
            missing = rows - state["rows_with_entry"]
            log(
                f"RESULT {mode} iteration {iteration}: rejected rows {rows}, {state}, rows without an entry {missing}"
            )
            check(
                missing <= state["failed"],
                f"every rejected row has an entry or is counted as failed on the job ({missing} without an entry, {state['failed']} counted)",
            )
            check(
                state["written"] + state["failed"] >= state["rejected"]
                or state["entries"] >= rows,
                "the counters on the job cover every rejection",
            )
        try:
            await c.stop_streaming()
        except TimeoutError:
            # Nothing takes over a job that is canceled while its worker is gone, the job cleanup ends it.
            log("the streaming job was not ended within the time of this scenario")
    finally:
        subprocess.run(["docker", "unpause", CONTAINER], capture_output=True)
        service.stop()
        await pool.close()


asyncio.run(run(main))
