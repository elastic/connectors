#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A write block on the dead letter data stream while a MongoDB streaming job rejects documents: counted as failed, the stream continues.

Usage: m3_block.py [batches] [--keep]
A batch has 75 rejected changes and 27 that are indexed. Default 4 batches before, during and after the block.
"""

import asyncio
import sys

from harness import connector_key, es, install_template, log, run, wait_for
from mongo import (
    MAPPINGS,
    MongoConnector,
    MongoService,
    Workload,
    accounted,
    brief,
    converged,
    counters,
    equal,
    record,
    start_mongo,
)


async def block(c, enabled):
    await es.indices.put_settings(
        index=c.stream_name,
        settings={"index.blocks.write": True if enabled else None},
        expand_wildcards="all",
    )


async def main():
    numbers = [int(a) for a in sys.argv[1:] if not a.startswith("--")]
    batches = numbers[0] if numbers else 4
    topology = start_mongo("m3", 10)
    c = MongoConnector("dlq-m3", topology, "dlqm3", "items")
    workload = Workload(c, seed=3 * batches * 12 + 200)
    await es.ingest.put_pipeline(id="dlq-noop", processors=[])
    await c.create(mappings=MAPPINGS)
    await install_template(c.stream_name)
    service = MongoService(
        "m3",
        c.cid,
        await connector_key(c.index, dead_letter=c.stream_name),
        extra_bulk="    error_monitor:\n      enabled: false\n",
    ).start()

    async def phase(expect_entries):
        """Writes the batches and waits until the job counted every rejected change as written or failed."""
        for _ in range(batches):
            await asyncio.to_thread(workload.batch)

        async def _counted():
            job = await c.streaming_job()
            done = (job.get("dead_letter_document_count") or 0) + (
                job.get("dead_letter_failed_count") or 0
            )
            return job if done >= len(workload.rejected) else None

        try:
            await wait_for("the job to count every rejected change", _counted, 240, 1)
        except TimeoutError:
            log("the job did not count every rejected change")
        diff = await converged(workload.expected, c, 120)
        return await c.streaming_job(), await accounted(c, workload), diff

    try:
        await c.configure()
        await c.reconfigure(dead_letter_enabled=True)
        await c.enable_streaming()
        await c.sync()
        job = await c.wait_streaming()
        generation = job.get("generation")

        job, state, diff = await phase(True)
        first = len(workload.rejected)
        record(
            "m3.before",
            not state["without_entry"]
            and equal(diff)
            and job.get("dead_letter_document_count") == first
            and job.get("dead_letter_failed_count") == 0,
            index=diff,
            **counters(job),
            **brief(state),
        )

        record(
            "m3.before.entry_documents",
            not state["wrong_document"],
            wrong=state["wrong_document"][:5],
        )

        await block(c, True)
        log("write block on the data stream")
        job, state, diff = await phase(False)
        blocked = len(workload.rejected) - first
        record(
            "m3.blocked.counted_as_failed",
            job.get("generation") == generation
            and job.get("rejected_document_count") == first + blocked
            and job.get("dead_letter_failed_count") == blocked
            and job.get("dead_letter_document_count") == first
            and len(state["without_entry"]) == blocked,
            blocked=blocked,
            dead_letter_error=str(job.get("dead_letter_error"))[:300],
            **{k: v for k, v in counters(job).items() if k != "dead_letter_error"},
            **brief(state, 3),
        )
        listed = job.get("rejected_documents") or []
        record(
            "m3.blocked.record_on_the_job",
            len(listed) == 100
            and {r["id"] for r in listed} <= workload.rejected.keys(),
            listed=len(listed),
        )
        record(
            "m3.blocked.stream_continues",
            job["status"] == "in_progress" and equal(diff) and not job.get("error"),
            status=job["status"],
            error=job.get("error"),
            restart=job.get("restart"),
            **diff,
        )
        warnings = service.grep("Could not write")
        for line in warnings[-2:]:
            log("   log: " + line[:420])
        record("m3.blocked.logged", bool(warnings), lines=len(warnings))

        await block(c, False)
        log("write block removed")
        job, state, diff = await phase(True)
        record(
            "m3.after",
            job["status"] == "in_progress"
            and job.get("generation") == generation
            and job.get("dead_letter_failed_count") == blocked
            and job.get("dead_letter_document_count")
            == len(workload.rejected) - blocked
            and len(state["without_entry"]) == blocked
            and not state["unexpected"]
            and not state["several_keys"]
            and equal(diff),
            index=diff,
            **counters(job),
            **brief(state, 3),
        )
        ended = await c.stop_streaming()
        record("m3.stopped", ended["status"] == "canceled", status=ended["status"])
    finally:
        await es.options(ignore_status=404).indices.put_settings(
            index=c.stream_name,
            settings={"index.blocks.write": None},
            expand_wildcards="all",
        )
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


asyncio.run(run(main))
