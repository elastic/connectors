#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The service is killed while a MongoDB streaming job writes dead letter entries: entries against the rejected changes, index against the collection.

Usage: m2_stream_kill.py [iterations] [legacy|tail] [--batches N] [--keep]
legacy: streaming is on before the full sync. tail: the stream is also selected with sync mode streaming.
A batch has 75 rejected changes (70 inserts, 5 updates) and 27 that are indexed. Default 40 batches per iteration.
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

SEED_REJECTED = 10


def option(name, default):
    return int(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


async def main():
    positional = [
        a
        for i, a in enumerate(sys.argv[1:], 1)
        if not a.startswith("--") and not sys.argv[i - 1].startswith("--")
    ]
    iterations = int(positional[0]) if positional else 2
    mode = positional[1] if len(positional) > 1 else "legacy"
    batches = option("--batches", 40)
    topology = start_mongo("m2", 10)
    c = MongoConnector(f"dlq-m2-{mode}", topology, "dlqm2", "items")
    workload = Workload(c, seed=iterations * batches * 12 + 200)
    seed_rejected = workload.seed_rejected(SEED_REJECTED)
    await es.ingest.put_pipeline(id="dlq-noop", processors=[])
    await c.create(mappings=MAPPINGS)
    await install_template(c.stream_name)
    service = MongoService(
        f"m2-{mode}",
        c.cid,
        await connector_key(c.index, dead_letter=c.stream_name),
        extra_bulk="    error_monitor:\n      enabled: false\n",
        extra_service="  streaming_takeover_timeout: 10\n",
    ).start()
    try:
        await c.configure()
        await c.reconfigure(dead_letter_enabled=True)
        await c.enable_streaming()
        if mode == "tail":
            await c.select("streaming")
        full = await c.sync()
        full_entries = await c.entries(full["id"])
        record(
            f"m2.{mode}.full_sync",
            {e["document_id"] for e in full_entries} == seed_rejected.keys()
            and len({e["dedupe_key"] for e in full_entries}) == SEED_REJECTED
            # A full sync that reads the change stream reads the last write before it again.
            and SEED_REJECTED <= len(full_entries) <= SEED_REJECTED + 1
            and full.get("rejected_document_count") == len(full_entries)
            and full.get("dead_letter_document_count") == len(full_entries),
            entries=len(full_entries),
            **counters(full),
        )
        job = await c.wait_streaming()
        generation = job.get("generation")
        log(f"streaming job {job['id']} in progress, generation {generation}")
        for iteration in range(iterations):
            before = (await accounted(c, workload, seed_rejected))["entries"]

            def write():
                for _ in range(batches):
                    workload.batch()

            task = asyncio.create_task(asyncio.to_thread(write))

            async def _some(target=before + 300):
                return len(await c.entries(c.streaming_job_id, source=False)) >= target

            await wait_for("some entries of this iteration", _some, 180, interval=0.1)
            at_kill = counters(await c.streaming_job())
            service.kill()
            await task
            entries_at_kill = len(await c.entries(c.streaming_job_id, source=False))
            service.start()

            async def _all():
                state = await accounted(c, workload, seed_rejected)
                return not state["without_entry"]

            try:
                await wait_for("an entry for every rejected change", _all, 300, 2)
            except TimeoutError:
                log("not every rejected change has an entry")
            diff = await converged(workload.expected, c, 240)
            await asyncio.sleep(8)
            state = await accounted(c, workload, seed_rejected)
            job = await c.streaming_job()
            label = f"m2.{mode}.kill{iteration}"
            log(
                f"iteration {iteration}: {entries_at_kill} entries when the service came back, job at the kill {at_kill}, "
                f"now {counters(job)}, {brief(state)}"
            )
            record(
                f"{label}.no_entry_lost",
                not state["without_entry"],
                rejected_changes=state["rejected_changes"],
                documents_with_entry=state["documents_with_entry"],
                without_entry=state["without_entry"][:10],
            )
            record(
                f"{label}.one_entry_per_change_after_collapse",
                state["dedupe_keys"] == state["rejected_changes"]
                and not state["several_keys"]
                and not state["unexpected"]
                and len(state["repeated"]) <= 1
                and not state["wrong_document"],
                **brief(state),
            )
            record(f"{label}.index", equal(diff), **diff)
            same_generation = job.get("generation") == generation
            rejected_count = job.get("rejected_document_count") or 0
            written = job.get("dead_letter_document_count") or 0
            failed = job.get("dead_letter_failed_count") or 0
            record(
                f"{label}.job",
                job["id"] == c.streaming_job_id
                and job["status"] == "in_progress"
                and failed == 0
                and not job.get("dead_letter_error")
                and written <= state["entries"]
                and (
                    not same_generation
                    or (
                        rejected_count >= state["rejected_changes"]
                        and written >= state["rejected_changes"]
                        and written <= rejected_count
                    )
                ),
                same_generation=same_generation,
                entries=state["entries"],
                rejected_changes=state["rejected_changes"],
                restart=job.get("restart"),
                **counters(job),
            )
        ended = await c.stop_streaming()
        record(
            f"m2.{mode}.stopped",
            ended["status"] == "canceled",
            status=ended["status"],
            error=ended.get("error"),
        )
        state = await accounted(c, workload, seed_rejected)
        diff = await converged(workload.expected, c, 10)
        record(
            f"m2.{mode}.final",
            not state["without_entry"] and equal(diff),
            index=diff,
            **brief(state),
        )
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


asyncio.run(run(main))
