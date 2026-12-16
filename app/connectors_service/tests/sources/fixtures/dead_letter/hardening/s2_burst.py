#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Full syncs with 10,000 rejected documents, with the feature off and on, alternating.

Usage: s2_burst.py <rounds> [mixed|all]
mixed: 80,000 rows of which every eighth is rejected. all: 10,000 rows that are all rejected, error monitor off.
"""

import asyncio
import statistics
import sys
from datetime import datetime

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
)

MAPPINGS = {"properties": {"public_items_n": {"type": "integer"}}}


def seconds(job):
    started = datetime.fromisoformat(job["started_at"])
    completed = datetime.fromisoformat(job["completed_at"])
    return round((completed - started).total_seconds(), 2)


async def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    mode = sys.argv[2] if len(sys.argv) > 2 else "mixed"
    total = 80000 if mode == "mixed" else 10000
    pool = await fresh_database("dlqburst")
    await pool.execute("CREATE TABLE items (id int PRIMARY KEY, v text, n text)")
    bad = "g % 8 = 0" if mode == "mixed" else "true"
    await pool.execute(
        f"INSERT INTO items SELECT g, 'value ' || g || repeat(' lorem ipsum', 20), CASE WHEN {bad} THEN 'bad-' || g ELSE g::text END FROM generate_series(1, {total}) g"
    )
    await es.ingest.put_pipeline(id="dlq-noop", processors=[])
    c = Connector(f"dlq-burst-{mode}", "dlqburst")
    await c.create(mappings=MAPPINGS)
    await install_template(c.stream_name)
    extra = "" if mode == "mixed" else "    error_monitor:\n      enabled: false\n"
    service = Service(
        f"burst-{mode}",
        c.cid,
        await connector_key(c.index, dead_letter=c.stream_name),
        extra_bulk=extra,
    ).start()
    times = {False: [], True: []}
    try:
        await c.configure()
        await c.sync()
        for number in range(rounds):
            for enabled in (False, True) if number % 2 == 0 else (True, False):
                await c.reconfigure(dead_letter_enabled=enabled)
                before, _, _ = await c.dead_letters(size=0)
                job = await c.sync()
                after, _, _ = await c.dead_letters(size=0)
                times[enabled].append((seconds(job), job["wall_seconds"]))
                check(
                    job["rejected_document_count"] == 10000,
                    f"{'on ' if enabled else 'off'}: 10,000 rejected on the job",
                )
                if enabled:
                    check(
                        after - before == 10000
                        and job["dead_letter_document_count"] == 10000
                        and job["dead_letter_failed_count"] == 0,
                        f"on : 10,000 new entries (was {after - before}), counter {job['dead_letter_document_count']}, failed {job['dead_letter_failed_count']}",
                    )
                else:
                    check(after == before, "off: no new entries")
        for enabled, values in times.items():
            job_times = [v[0] for v in values]
            wall = [v[1] for v in values]
            log(
                f"RESULT {mode} feature {'on ' if enabled else 'off'}: job seconds {job_times} median {statistics.median(job_times)}, "
                f"wall {wall} median {statistics.median(wall)}"
            )
        total_entries, _, keys = await c.dead_letters(size=0)
        log(
            f"RESULT {mode}: {total_entries} entries, {keys} dedupe keys (approximate count)"
        )
        stats = await es.indices.stats(index=c.stream_name, expand_wildcards="all")
        log(
            f"RESULT {mode}: data stream size {stats['_all']['primaries']['store']['size_in_bytes']} bytes"
        )
    finally:
        service.stop()
        await pool.close()


asyncio.run(run(main))
