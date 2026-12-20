#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Feature off, template missing, feature on, retention, truncation, streaming, a blocked data stream, feature off again."""

import asyncio
import json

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

MAPPINGS = {
    "properties": {
        "public_items_n": {"type": "integer"},
        "public_items_v": {"type": "keyword"},
    }
}
BAD_N = 10
IMMENSE = 10
PIPELINE = 10
EXPECTED = BAD_N + IMMENSE + PIPELINE + 1


async def seed(pool):
    await pool.execute(
        "CREATE TABLE items (id int PRIMARY KEY, v text, n text, big text)"
    )
    await pool.execute(
        "INSERT INTO items SELECT g, 'v' || g, g::text, null FROM generate_series(1, 300) g"
    )
    await pool.execute("UPDATE items SET n = 'bad-' || id WHERE id <= 10")
    await pool.execute(
        "UPDATE items SET v = repeat('x', 40000) WHERE id BETWEEN 11 AND 20"
    )
    await pool.execute(
        "UPDATE items SET v = 'pipeline-fail' WHERE id BETWEEN 21 AND 30"
    )
    await pool.execute(
        "UPDATE items SET big = repeat('0123456789', 150000) WHERE id = 31"
    )


async def indexed(c):
    await es.indices.refresh(index=c.index)
    return (await es.count(index=c.index))["count"]


async def main():
    pool = await fresh_database("dlqmain")
    await seed(pool)
    await es.ingest.put_pipeline(
        id="dlq-fail",
        processors=[
            {
                "convert": {
                    "if": "ctx.public_items_v == 'pipeline-fail'",
                    "field": "public_items_v",
                    "type": "integer",
                }
            }
        ],
    )
    c = Connector("dlq-main", "dlqmain")
    await c.create(mappings=MAPPINGS, pipeline="dlq-fail")
    service = Service(
        "main",
        c.cid,
        await connector_key(c.index),
        extra_bulk="    max_text_document_size: 1\n",
    ).start()
    try:
        await c.configure()

        log("--- 1. feature off")
        job = await c.sync()
        check(
            job.get("rejected_document_count") == EXPECTED,
            f"off: {EXPECTED} rejected on the job (was {job.get('rejected_document_count')})",
        )
        check(
            len(job.get("rejected_documents") or []) == EXPECTED,
            "off: the job lists them",
        )
        check(
            not [k for k in job if k.startswith("dead_letter")],
            "off: no dead letter fields on the job",
        )
        check(await c.stream_exists() == [], "off: no dead letter data stream")
        check(
            await indexed(c) == 300 - EXPECTED,
            f"off: {300 - EXPECTED} documents indexed",
        )
        baseline = {
            k: job.get(k)
            for k in (
                "indexed_document_count",
                "deleted_document_count",
                "rejected_document_count",
            )
        }
        types_off = sorted(
            {(r["status"], r["type"]) for r in job["rejected_documents"]}, key=str
        )
        log(f"off: rejection kinds {types_off}")

        log("--- 2a. feature on with the API key Kibana creates")
        response = await c.reconfigure(dead_letter_enabled=True)
        log(f"PUT _connector/_configuration: {response}")

        async def refused(label, expected_text):
            job = await c.sync()
            check(
                job.get("rejected_document_count") == EXPECTED,
                f"{label}: the job still counts every rejection",
            )
            check(
                len(job.get("rejected_documents") or []) == EXPECTED,
                f"{label}: the job still lists them",
            )
            check(
                job.get("dead_letter_failed_count") == EXPECTED,
                f"{label}: dead_letter_failed_count is {EXPECTED} (was {job.get('dead_letter_failed_count')})",
            )
            check(
                job.get("dead_letter_document_count") == 0, f"{label}: nothing written"
            )
            check(
                job.get("indexed_document_count") == baseline["indexed_document_count"],
                f"{label}: the same documents indexed",
            )
            log(f"   dead_letter_error: {job.get('dead_letter_error')}")
            check(
                expected_text in (job.get("dead_letter_error") or ""),
                f"{label}: the job says what is missing",
            )
            check(await c.stream_exists() == [], f"{label}: no data stream")
            found = await es.options(ignore_status=404).indices.get(
                index=c.stream_name, expand_wildcards="all"
            )
            check(
                "error" in found.body or not found.body,
                f"{label}: no plain index under the name",
            )

        await refused("stock key", "lack 'create_doc', 'view_index_metadata'")

        log("--- 2b. key with the index privileges, the template is missing")
        service.stop()
        service = Service(
            "main",
            c.cid,
            await connector_key(c.index, dead_letter=c.stream_name),
            extra_bulk="    max_text_document_size: 1\n",
        ).start()
        await refused("no template", '"manage_index_templates" to "cluster"')

        log("--- 3. feature on, template installed by an administrator")
        await install_template(c.stream_name)
        job = await c.sync()
        total, entries, keys = await c.dead_letters()
        check(
            job.get("rejected_document_count") == EXPECTED,
            "on: the job counts every rejection",
        )
        check(
            job.get("dead_letter_document_count") == EXPECTED
            and job.get("dead_letter_failed_count") == 0,
            f"on: {EXPECTED} written, 0 failed on the job (was {job.get('dead_letter_document_count')}/{job.get('dead_letter_failed_count')})",
        )
        check(
            total == EXPECTED,
            f"on: {EXPECTED} entries in the data stream (was {total})",
        )
        check(keys == EXPECTED, "on: every entry has its own dedupe_key")
        check(
            job.get("dead_letter_data_stream") == c.stream_name
            and job.get("dead_letter_error") is None,
            "on: the job names the data stream and has no error",
        )
        check(
            {k: job.get(k) for k in baseline} == baseline,
            f"on: the counts of the job equal those with the feature off {baseline}",
        )
        check(
            sorted(
                {(r["status"], r["type"]) for r in job["rejected_documents"]}, key=str
            )
            == types_off,
            "on: the same rejection kinds on the job",
        )
        by_id = {e["document_id"]: e for e in entries}
        sample = by_id["dlqmain_public_items_1"]
        log("entry: " + json.dumps(sample, indent=1))
        check(
            sample["connector_id"] == c.cid
            and sample["sync_job_id"] == job["id"]
            and sample["index_name"] == c.index
            and sample["stream"] == "table:public.items"
            and sample["operation"] == "index"
            and sample["status"] == 400
            and sample["reason_type"] == "document_parsing_exception"
            and "bad-1" in sample["reason"]
            and isinstance(sample["write_epoch"], int)
            and sample["document"]["public_items_n"] == "bad-1"
            and sample["document_truncated"] is False,
            "on: the entry of a mapping conflict has every field and the document",
        )
        immense = by_id["dlqmain_public_items_11"]
        log("immense: " + immense["reason"][:300])
        check(
            "immense term" in immense["reason"]
            and len(immense["reason"]) == 2000
            and len(immense["document"]["public_items_v"]) == 40000
            and not immense["document_truncated"],
            f"on: immense term entry ({immense['reason_type']})",
        )
        failed = by_id["dlqmain_public_items_21"]
        check(
            "unable to convert [pipeline-fail]" in failed["reason"],
            f"on: pipeline failure entry ({failed['reason_type']}, status {failed['status']})",
        )
        large = by_id["dlqmain_public_items_31"]
        check(
            large["reason_type"] == "document_too_large"
            and large["document_truncated"] is True
            and len(json.dumps(large["document"])) <= 100000,
            f"on: the 1.5 MB document is stored cut to {len(json.dumps(large['document']))} bytes",
        )
        lifecycle = await c.lifecycle()
        check(
            lifecycle.get("data_retention") == "7d" and lifecycle.get("enabled"),
            f"on: lifecycle {lifecycle}",
        )
        hidden = (
            await es.indices.get_data_stream(name=c.stream_name, expand_wildcards="all")
        )["data_streams"][0]
        check(hidden["hidden"] is False, "on: the data stream is visible")
        mapping = await es.indices.get_mapping(
            index=c.stream_name, expand_wildcards="all"
        )
        mapped = next(iter(mapping.body.values()))["mappings"]
        check(
            mapped["dynamic"] == "false"
            and mapped["properties"]["document"]
            == {"type": "object", "enabled": False},
            "on: fixed mappings, the document is not indexed",
        )

        log("--- 4. retention 3d and a 2000 byte cap, set with the connector API")
        await c.reconfigure(
            dead_letter_retention="3d", dead_letter_max_document_size=2000
        )
        job = await c.sync()
        lifecycle = await c.lifecycle()
        check(
            lifecycle.get("data_retention") == "3d", f"retention: lifecycle {lifecycle}"
        )
        total, entries, keys = await c.dead_letters(
            {"term": {"sync_job_id": job["id"]}}
        )
        check(total == EXPECTED, f"cap: {EXPECTED} entries of this job")
        cut = [e for e in entries if e["document_truncated"]]
        check(
            len(cut) == IMMENSE + 1
            and all(len(json.dumps(e["document"])) <= 2000 for e in cut),
            f"cap: {len(cut)} entries cut to at most 2000 bytes",
        )
        check(
            all(
                e["document"].get("public_items_id")
                for e in cut
                if e["document_id"] != "dlqmain_public_items_31"
            ),
            "cap: a cut document keeps the fields before the large one",
        )
        total, _, keys = await c.dead_letters()
        check(
            total == 2 * EXPECTED and keys == 2 * EXPECTED,
            f"two jobs: {total} entries, {keys} dedupe keys",
        )
        await c.reconfigure(dead_letter_max_document_size=100000)

        log("--- 5. streaming")
        await c.select(["items"])
        job = await c.sync()
        check(
            job.get("dead_letter_document_count") == EXPECTED,
            "full sync before streaming: every rejection written",
        )
        stream_job = await c.start_streaming()
        log(f"streaming job {stream_job['id']}")
        before, _, _ = await c.dead_letters()
        await pool.execute(
            "INSERT INTO items SELECT g, 'v' || g, 'stream-bad-' || g, null FROM generate_series(1001, 1020) g"
        )
        await pool.execute(
            "INSERT INTO items SELECT g, 'v' || g, g::text, null FROM generate_series(1021, 1040) g"
        )

        async def counted(expected):
            async def _reached():
                doc = await c.job(stream_job["id"])
                return (
                    doc
                    if (doc.get("rejected_document_count") or 0) >= expected
                    and (doc.get("dead_letter_document_count") or 0)
                    + (doc.get("dead_letter_failed_count") or 0)
                    >= expected
                    else None
                )

            return await wait_for(
                f"{expected} rejections on the streaming job", _reached, 120
            )

        await counted(20)
        await pool.execute("UPDATE items SET n = 'again-' || id WHERE id = 1001")
        await pool.execute("UPDATE items SET v = 'pipeline-fail' WHERE id = 1021")
        doc = await counted(22)
        total, entries, keys = await c.dead_letters(
            {"term": {"sync_job_id": stream_job["id"]}}
        )
        check(
            doc["rejected_document_count"] == 22 and doc["status"] == "in_progress",
            f"streaming: 22 rejected, job in progress (was {doc['rejected_document_count']}, {doc['status']})",
        )
        check(
            total == 22
            and doc["dead_letter_document_count"] == 22
            and doc["dead_letter_failed_count"] == 0,
            f"streaming: 22 entries, counter 22 (was {total}, {doc['dead_letter_document_count']})",
        )
        check(keys == 22, f"streaming: 22 dedupe keys (was {keys})")
        twice = [e for e in entries if e["document_id"] == "dlqmain_public_items_1001"]
        check(
            len(twice) == 2
            and {e["document"]["public_items_n"] for e in twice}
            == {"stream-bad-1001", "again-1001"},
            "streaming: both rejected versions of one row are kept",
        )
        check(
            all(
                e["stream"] == "table:public.items"
                and e["operation"] == "index"
                and e["write_epoch"] == doc.get("write_epoch", e["write_epoch"])
                for e in entries
            ),
            "streaming: stream, operation and write epoch on every entry",
        )
        check(
            await indexed(c) == 300 - EXPECTED + 20,
            "streaming: the other rows are in the index",
        )
        stale = (await es.get(index=c.index, id="dlqmain_public_items_1021"))["_source"]
        check(
            stale["public_items_v"] == "v1021",
            "streaming: the rejected update left the previous version of its document",
        )

        log("--- 6. the data stream can't be written")
        await es.indices.put_settings(
            index=c.stream_name,
            settings={"index.blocks.write": True},
            expand_wildcards="all",
        )
        await pool.execute(
            "INSERT INTO items SELECT g, 'v' || g, 'blocked-' || g, null FROM generate_series(2001, 2015) g"
        )
        await pool.execute(
            "INSERT INTO items SELECT g, 'v' || g, g::text, null FROM generate_series(2016, 2030) g"
        )
        doc = await counted(37)
        check(
            doc["status"] == "in_progress",
            "blocked: the streaming job is still in progress",
        )
        check(
            doc["rejected_document_count"] == 37,
            "blocked: the job counts the 15 rejections",
        )
        check(
            doc["dead_letter_failed_count"] == 15
            and doc["dead_letter_document_count"] == 22,
            f"blocked: dead_letter_failed_count 15 (was {doc['dead_letter_failed_count']}), written stays 22 (was {doc['dead_letter_document_count']})",
        )
        check(
            sum(1 for r in doc["rejected_documents"] if "blocked-" in r["reason"])
            == 15,
            "blocked: the job lists the 15 rejections",
        )

        async def _good_rows():
            return await indexed(c) == 300 - EXPECTED + 20 + 15

        await wait_for("the good rows to be indexed", _good_rows, 60)
        check(True, "blocked: the 15 good rows written meanwhile are in the index")
        for line in service.grep("Could not write")[-2:]:
            log("   log: " + line[:420])
        check(bool(service.grep("Could not write")), "blocked: a warning is logged")
        await es.indices.put_settings(
            index=c.stream_name,
            settings={"index.blocks.write": None},
            expand_wildcards="all",
        )
        await pool.execute(
            "INSERT INTO items SELECT g, 'v' || g, 'unblocked-' || g, null FROM generate_series(2101, 2105) g"
        )
        doc = await counted(42)
        check(
            doc["dead_letter_document_count"] == 27
            and doc["dead_letter_failed_count"] == 15,
            f"unblocked: writes continue (written {doc['dead_letter_document_count']}, failed {doc['dead_letter_failed_count']})",
        )
        health = (await c.doc()).get("sync_health") or {}
        log(
            f"sync_health: {health.get('status')} {health.get('issues')} rejected {health.get('rejected_document_count')}"
        )

        log("--- 7. feature off again")
        total_before, _, _ = await c.dead_letters()
        generation = (await c.jobs("streaming"))[0]["generation"]
        await c.reconfigure(dead_letter_enabled=False)

        async def _continued():
            jobs = await c.jobs("streaming", ("in_progress",))
            return jobs[0] if jobs and jobs[0]["generation"] > generation else None

        await wait_for(
            "the streaming job to continue with the new configuration", _continued, 180
        )
        await pool.execute(
            "INSERT INTO items SELECT g, 'v' || g, 'off-' || g, null FROM generate_series(3001, 3005) g"
        )

        # The counters of a streaming job start again with every generation.
        async def _five():
            doc = await c.job(stream_job["id"])
            return doc if (doc.get("rejected_document_count") or 0) == 5 else None

        doc = await wait_for(
            "5 rejections in the new generation of the streaming job", _five, 120
        )
        total, _, _ = await c.dead_letters()
        check(total == total_before, f"off again: no new entries ({total})")
        counters = ("dead_letter_document_count", "dead_letter_failed_count")
        check(
            not any(doc.get(key) for key in counters),
            f"off again: the job counts no dead letter entries in its new generation ({[doc.get(key) for key in counters]})",
        )
        check(
            await c.stream_exists() == [c.stream_name],
            "off again: the data stream stays",
        )
        await c.stop_streaming()
    finally:
        service.stop()
        await pool.close()


asyncio.run(run(main))
