#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Throughput of the write path (extractor, queue, sink) against a real Elasticsearch.

    .venv/bin/python scripts/bench_write_path.py --host http://localhost:9200 [scenario ...]

Scenarios:

flap           200 ids deleted and indexed again 40 times, as a streaming sync
insert_delete  3,000 ids indexed and deleted right away, as a streaming sync
stream         50,000 different ids indexed, as a streaming sync
full           200,000 different ids indexed, as a full sync with checkpoints

Every scenario runs with a write fence unless `--no-fence` is given, prints operations
per second and fails when the index does not hold what the operations add up to.
The index `bench-write-path` is deleted and created again.
"""

import argparse
import asyncio
import sys
import time

from connectors_sdk.source import STREAM_FIELD, Checkpoint

from connectors.checkpoints import SyncCheckpoints
from connectors.es.sink import OP_DELETE, OP_INDEX, SyncOrchestrator
from connectors.fencing import WriteFence
from connectors.protocol import JobType
from connectors.rejections import RejectedDocuments

INDEX = "bench-write-path"
STREAM = "bench"
PIPELINE = {
    "name": None,
    "extract_binary_content": False,
    "reduce_whitespace": False,
    "run_ml_inference": False,
}


def _index(doc_id, value):
    return {"_id": doc_id, "value": value, STREAM_FIELD: STREAM}, None, OP_INDEX


def _delete(doc_id):
    return {"_id": doc_id, STREAM_FIELD: STREAM}, None, OP_DELETE


async def _with_checkpoints(operations, every, complete):
    count = 0
    for operation in operations:
        yield operation
        count += 1
        if count % every == 0:
            yield Checkpoint(STREAM, {"position": count}, complete=complete)
    yield Checkpoint(STREAM, {"position": count}, complete=True)


def flap(ids=200, rounds=40):
    expected = {}
    operations = []
    for round_ in range(rounds):
        for n in range(ids):
            doc_id = f"flap-{n}"
            operations.append(_delete(doc_id))
            expected.pop(doc_id, None)
            if round_ < rounds - 1 or n % 2:
                operations.append(_index(doc_id, round_))
                expected[doc_id] = round_
    return JobType.STREAMING, operations, expected, 500


def insert_delete(ids=3000):
    operations = []
    for n in range(ids):
        operations.append(_index(f"gone-{n}", n))
        operations.append(_delete(f"gone-{n}"))
    return JobType.STREAMING, operations, {}, 500


def stream(ids=50_000):
    operations = [_index(f"stream-{n}", n) for n in range(ids)]
    return JobType.STREAMING, operations, {f"stream-{n}": n for n in range(ids)}, 500


def full(ids=200_000):
    operations = [_index(f"full-{n}", n) for n in range(ids)]
    return JobType.FULL, operations, {f"full-{n}": n for n in range(ids)}, 1000


SCENARIOS = {
    "flap": flap,
    "insert_delete": insert_delete,
    "stream": stream,
    "full": full,
}


async def _indexed(orchestrator):
    client = orchestrator.es_management_client.client
    await client.indices.refresh(index=INDEX)
    found = {}
    search_after = None
    while True:
        page = await client.search(
            index=INDEX,
            size=10_000,
            sort=[{"_doc": "asc"}],
            search_after=search_after,
            source=["value"],
        )
        hits = page["hits"]["hits"]
        if not hits:
            return found
        for hit in hits:
            found[hit["_id"]] = hit["_source"]["value"]
        search_after = hits[-1]["sort"]


async def run(name, config, fenced, write_epoch):
    job_type, operations, expected, checkpoint_every = SCENARIOS[name]()
    orchestrator = SyncOrchestrator(config)
    client = orchestrator.es_management_client.client
    try:
        await client.options(ignore_status=404).indices.delete(index=INDEX)
        await orchestrator.prepare_content_index(INDEX)
        await orchestrator.prepare_checkpoint_fields(INDEX)

        fence = None
        if fenced:

            async def renew():
                return WriteFence.mark()

            fence = WriteFence(write_epoch, 30, renew)
            await fence.renew()
        checkpoints = SyncCheckpoints(None, job_type, "bench")
        started = time.monotonic()
        await orchestrator.async_bulk(
            INDEX,
            _with_checkpoints(
                operations, checkpoint_every, job_type == JobType.STREAMING
            ),
            PIPELINE,
            job_type,
            options=config.get("bulk", {}),
            checkpoints=checkpoints,
            fence=fence,
            rejected=RejectedDocuments(None),
        )
        while not orchestrator.done():  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        seconds = time.monotonic() - started
        error = orchestrator.get_error()
        if error is not None:
            raise error

        found = await _indexed(orchestrator)
        rate = len(operations) / seconds
        sys.stdout.write(
            f"{name:14} {'fenced' if fenced else 'plain ':6} {len(operations):7} operations "
            f"{seconds:7.2f} s {rate:8.0f} per second\n"
        )
        sys.stdout.flush()
        if found != expected:
            wrong = sum(found.get(k) != v for k, v in expected.items())
            extra = len(set(found) - set(expected))
            sys.stdout.write(
                f"  WRONG: {wrong} documents missing or stale, {extra} too many\n"
            )
            return False
        return True
    finally:
        await orchestrator.close()


async def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("scenarios", nargs="*", default=list(SCENARIOS))
    parser.add_argument("--host", default="http://localhost:9200")
    parser.add_argument("--username")
    parser.add_argument("--password")
    parser.add_argument("--api-key")
    parser.add_argument("--no-fence", action="store_true")
    parser.add_argument("--repeat", type=int, default=1)
    args = parser.parse_args()

    config = {"host": args.host, "bulk": {}}
    for key in ("username", "password", "api_key"):
        if getattr(args, key):
            config[key] = getattr(args, key)

    ok = True
    write_epoch = 0
    for _ in range(args.repeat):
        for name in args.scenarios:
            write_epoch += 1
            ok = await run(name, config, not args.no_fence, write_epoch) and ok
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
