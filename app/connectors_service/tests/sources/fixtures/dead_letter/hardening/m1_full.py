#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Full syncs of a MongoDB collection with rejected documents, with the dead letter data stream off, on and on again.

Usage: m1_full.py [documents] [rejected] [--keep]
Defaults: 20,000 documents of which 2,000 have text in a field mapped as long.
"""

import asyncio
import sys

from harness import check, connector_key, es, install_template, log, run
from mongo import (
    FRAMEWORK_FIELDS,
    MAPPINGS,
    MongoConnector,
    MongoService,
    bad,
    body,
    compare,
    counters,
    equal,
    es_id,
    good,
    record,
    start_mongo,
)

RECORD_FIELDS = ("id", "stream", "operation", "status", "type", "reason", "at")


async def off(c, rejected, expected):
    log("--- feature off")
    job = await c.sync()
    listed = job.get("rejected_documents") or []
    record(
        "m1.off.counter",
        job.get("rejected_document_count") == len(rejected),
        rejected_document_count=job.get("rejected_document_count"),
        expected=len(rejected),
    )
    record(
        "m1.off.record",
        len(listed) == min(len(rejected), 100)
        and all(all(f in r for f in RECORD_FIELDS) for r in listed)
        and {r["id"] for r in listed} <= rejected.keys()
        and {r["stream"] for r in listed} == {c.stream},
        listed=len(listed),
        sample=listed[:1],
    )
    record(
        "m1.off.no_dead_letter",
        not [k for k in job if k.startswith("dead_letter")]
        and await c.stream_exists() == [],
        job_fields=[k for k in job if k.startswith("dead_letter")],
        data_streams=await c.stream_exists(),
    )
    diff = compare(expected, await c.index_docs())
    record(
        "m1.off.index",
        equal(diff) and job.get("indexed_document_count") == len(expected),
        indexed_document_count=job.get("indexed_document_count"),
        **diff,
    )


async def on(c, label, rejected, expected, entries_before):
    log(f"--- feature on ({label})")
    job = await c.sync()
    record(
        f"m1.{label}.counters",
        job.get("rejected_document_count") == len(rejected)
        and job.get("dead_letter_document_count") == len(rejected)
        and job.get("dead_letter_failed_count") == 0
        and not job.get("dead_letter_error")
        and job.get("dead_letter_data_stream") == c.stream_name,
        expected=len(rejected),
        **counters(job),
    )
    listed = job.get("rejected_documents") or []
    record(
        f"m1.{label}.record",
        len(listed) == min(len(rejected), 100)
        and {r["id"] for r in listed} <= rejected.keys(),
        listed=len(listed),
    )
    entries = await c.entries(job["id"])
    keys = {}
    for entry in entries:
        keys.setdefault(entry.get("dedupe_key"), []).append(entry["document_id"])
    ids = {entry["document_id"] for entry in entries}
    record(
        f"m1.{label}.one_entry_per_rejected_document",
        len(entries) == len(rejected)
        and len(keys) == len(rejected)
        and None not in keys
        and ids == rejected.keys(),
        entries=len(entries),
        dedupe_keys=len(keys),
        document_ids=len(ids),
        without_entry=sorted(rejected.keys() - ids)[:5],
        unexpected=sorted(ids - rejected.keys())[:5],
        keys_twice=[v for v in keys.values() if len(v) > 1][:3],
    )
    wrong = []
    for entry in entries:
        document = entry.get("document") or {}
        problems = [
            name
            for name, ok in (
                ("@timestamp", bool(entry.get("@timestamp"))),
                ("connector_id", entry.get("connector_id") == c.cid),
                ("sync_job_id", entry.get("sync_job_id") == job["id"]),
                ("index_name", entry.get("index_name") == c.index),
                ("stream", entry.get("stream") == c.stream),
                ("operation", entry.get("operation") == "index"),
                ("status", entry.get("status") == 400),
                (
                    "reason_type",
                    entry.get("reason_type") == "document_parsing_exception",
                ),
                (
                    "reason",
                    "[n]" in (entry.get("reason") or "")
                    and str(document.get("n")) in (entry.get("reason") or ""),
                ),
                ("document_truncated", entry.get("document_truncated") is False),
                ("document_size", (entry.get("document_size") or 0) > 0),
                ("document_withheld", "document_withheld" not in entry),
                ("document.id", document.get("id") == entry.get("document_id")),
                (
                    "document",
                    {k: v for k, v in document.items() if k not in FRAMEWORK_FIELDS}
                    == rejected.get(entry.get("document_id")),
                ),
            )
            if not ok
        ]
        if problems:
            wrong.append({"problems": problems, "entry": entry})
    record(
        f"m1.{label}.entry_content",
        entries and not wrong,
        wrong=len(wrong),
        sample=(wrong or entries)[:1],
    )
    total = len(await c.entries())
    record(
        f"m1.{label}.only_new_entries",
        total == entries_before + len(rejected),
        entries=total,
        before=entries_before,
    )
    diff = compare(expected, await c.index_docs())
    record(
        f"m1.{label}.index",
        equal(diff) and job.get("indexed_document_count") == len(expected),
        indexed_document_count=job.get("indexed_document_count"),
        **diff,
    )
    return total


async def main():
    numbers = [int(a) for a in sys.argv[1:] if not a.startswith("--")]
    total = numbers[0] if numbers else 20000
    rejected_count = numbers[1] if len(numbers) > 1 else total // 10
    step = total // rejected_count
    topology = start_mongo("m1", 10)
    c = MongoConnector("dlq-m1", topology, "dlqm1", "items")
    bad_ids = set(list(range(step, total + 1, step))[:rejected_count])
    docs = [bad(i) if i in bad_ids else good(i) for i in range(1, total + 1)]
    for start in range(0, total, 5000):
        c.coll.insert_many(docs[start : start + 5000])
    rejected = {es_id(d["_id"]): body(d) for d in docs if d["_id"] in bad_ids}
    expected = {es_id(d["_id"]): body(d) for d in docs if d["_id"] not in bad_ids}
    log(f"{total} documents, {len(rejected)} with text in the long field")
    await es.ingest.put_pipeline(id="dlq-noop", processors=[])
    await c.create(mappings=MAPPINGS)
    await install_template(c.stream_name)
    service = MongoService(
        "m1", c.cid, await connector_key(c.index, dead_letter=c.stream_name)
    ).start()
    try:
        await c.configure()
        await off(c, rejected, expected)
        check(
            (await c.reconfigure(dead_letter_enabled=True)).get("result") == "updated",
            "dead_letter_enabled set through the connector API",
        )
        entries = await on(c, "on", rejected, expected, 0)
        entries = await on(c, "on_again", rejected, expected, entries)
        await c.reconfigure(dead_letter_enabled=False)
        log("--- feature off again")
        job = await c.sync()
        record(
            "m1.off_again",
            job.get("rejected_document_count") == len(rejected)
            and not [k for k in job if k.startswith("dead_letter")]
            and len(await c.entries()) == entries,
            entries=len(await c.entries()),
            **counters(job),
        )
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


asyncio.run(run(main))
