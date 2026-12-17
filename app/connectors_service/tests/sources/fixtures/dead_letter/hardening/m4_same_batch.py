#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Several changes of one MongoDB document in one bulk request while streaming: which document its dead letter entry holds.

Usage: m4_same_batch.py [documents] [--keep]
accepted_then_rejected: a document is inserted with a number and replaced with text in the long field.
rejected_twice: a document is inserted with text, deleted, and inserted with another text.
Both are written in one ordered bulk write per kind, so the changes of a document follow each other in the change stream.
"""

import asyncio
import sys

from harness import connector_key, es, install_template, log, run, wait_for
from mongo import (
    FRAMEWORK_FIELDS,
    MAPPINGS,
    MongoConnector,
    MongoService,
    Workload,
    bad,
    body,
    converged,
    counters,
    equal,
    es_id,
    good,
    record,
    start_mongo,
)
from pymongo import DeleteOne, InsertOne, ReplaceOne


def stored(entry):
    return {
        k: v
        for k, v in (entry.get("document") or {}).items()
        if k not in FRAMEWORK_FIELDS
    }


async def main():
    numbers = [int(a) for a in sys.argv[1:] if not a.startswith("--")]
    count = numbers[0] if numbers else 50
    topology = start_mongo("m4", 10)
    c = MongoConnector("dlq-m4", topology, "dlqm4", "items")
    workload = Workload(c, seed=100)
    await es.ingest.put_pipeline(id="dlq-noop", processors=[])
    await c.create(mappings=MAPPINGS)
    await install_template(c.stream_name)
    service = MongoService(
        "m4",
        c.cid,
        await connector_key(c.index, dead_letter=c.stream_name),
        extra_bulk="    error_monitor:\n      enabled: false\n",
    ).start()
    try:
        await c.configure()
        await c.reconfigure(dead_letter_enabled=True)
        await c.enable_streaming()
        await c.sync()
        await c.wait_streaming()

        first = list(range(1000, 1000 + count))
        operations = []
        for i in first:
            operations += [
                InsertOne(good(i)),
                ReplaceOne(
                    {"_id": i}, {k: v for k, v in bad(i, 1).items() if k != "_id"}
                ),
            ]
        c.coll.bulk_write(operations, ordered=True)
        second = list(range(2000, 2000 + count))
        operations = []
        for i in second:
            again = bad(i, 1) | {"n": f"bad-again-{i}"}
            operations += [InsertOne(bad(i)), DeleteOne({"_id": i}), InsertOne(again)]
        c.coll.bulk_write(operations, ordered=True)

        async def _counted():
            job = await c.streaming_job()
            return (
                job
                if (job.get("dead_letter_document_count") or 0) >= 3 * count
                else None
            )

        try:
            await wait_for("the job to count every rejected change", _counted, 120, 1)
        except TimeoutError:
            log("the job did not count every rejected change")
        job = await c.streaming_job()
        entries = await c.entries(c.streaming_job_id)
        by_id = {}
        for entry in entries:
            by_id.setdefault(entry["document_id"], []).append(entry)

        wrong = []
        for i in first:
            found = by_id.get(es_id(i), [])
            if len(found) != 1 or stored(found[0]) != body(bad(i, 1)):
                wrong.append(
                    {
                        "id": es_id(i),
                        "rejected": body(bad(i, 1)),
                        "entries": [
                            {"reason": e.get("reason"), "document": stored(e)}
                            for e in found
                        ],
                    }
                )
        record(
            "m4.accepted_then_rejected.entry_has_the_rejected_document",
            not wrong,
            documents=count,
            wrong=len(wrong),
            sample=wrong[:1],
        )
        wrong = []
        for i in second:
            found = by_id.get(es_id(i), [])
            versions = sorted(str(stored(e).get("n")) for e in found)
            keys = {e.get("dedupe_key") for e in found}
            if versions != sorted([f"bad-{i}", f"bad-again-{i}"]) or len(keys) != 2:
                wrong.append(
                    {
                        "id": es_id(i),
                        "dedupe_keys": len(keys),
                        "entries": [
                            {"reason": e.get("reason"), "document": stored(e)}
                            for e in found
                        ],
                    }
                )
        record(
            "m4.rejected_twice.both_versions_are_kept",
            not wrong,
            documents=count,
            wrong=len(wrong),
            sample=wrong[:1],
        )
        record(
            "m4.counters",
            job.get("rejected_document_count") == 3 * count
            and job.get("dead_letter_document_count") == 3 * count
            and len(entries) == 3 * count,
            entries=len(entries),
            expected=3 * count,
            **counters(job),
        )
        # A rejected replace leaves the version before it in the index.
        expected = dict(workload.index) | {es_id(i): body(good(i)) for i in first}
        diff = await converged(lambda: asyncio.sleep(0, expected), c, 60)
        record("m4.index", equal(diff), **diff)
        await c.stop_streaming()
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


asyncio.run(run(main))
