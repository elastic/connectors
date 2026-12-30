#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Operations travel from the extractor to the sink in batches. These tests
hold the queue to its limits while they do."""

import asyncio
from unittest import mock
from unittest.mock import AsyncMock, Mock

import pytest

from connectors.es.sink import (
    END_DOCS,
    EXTRACTOR_ERROR,
    OP_INDEX,
    QUEUE_BATCH_MAX_DOCS,
    QUEUE_BATCH_MAX_SIZE,
    ElasticsearchOverloadedError,
    Extractor,
    Sink,
    SyncOrchestrator,
    bulk_operation,
)
from connectors.protocol import JobType
from connectors.utils import MemQueue
from tests.commons import AsyncIterator

INDEX = "search-idx"
KIB = 1024
MIB = 1024 * 1024


def _extractor(queue, **kwargs):
    client = Mock()
    client.yield_existing_documents_metadata = Mock(return_value=AsyncIterator([]))
    return Extractor(client, queue, INDEX, **kwargs)


def _docs(count, body_size=0):
    return [
        ({"_id": str(i), "_timestamp": "t", "body": "x" * body_size}, None, OP_INDEX)
        for i in range(count)
    ]


async def _drain(queue):
    """Takes everything out of the queue the way the sink does. Returns the
    batches, the closing marker and the most the queue held."""
    batches = []
    most_memory = 0
    most_docs = 0
    while True:
        most_memory = max(most_memory, queue.qmemsize())
        most_docs = max(most_docs, queue.qcount())
        _, item = await queue.get()
        if isinstance(item, str):
            return batches, item, most_memory, most_docs
        batches.append(item)
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_batch_is_queued_at_the_document_count():
    queue = MemQueue(maxsize=10_000, maxmemsize=100 * MIB)
    extractor = _extractor(queue)

    await extractor.run(AsyncIterator(_docs(600)), JobType.FULL)

    batches, marker, _, _ = await _drain(queue)
    assert [len(batch) for batch in batches] == [
        QUEUE_BATCH_MAX_DOCS,
        QUEUE_BATCH_MAX_DOCS,
        600 - 2 * QUEUE_BATCH_MAX_DOCS,
    ]
    assert [op.doc_id for batch in batches for op in batch] == [
        str(i) for i in range(600)
    ]
    assert marker == END_DOCS


@pytest.mark.asyncio
async def test_batch_is_queued_at_the_byte_budget():
    queue = MemQueue(maxsize=10_000, maxmemsize=100 * MIB)
    extractor = _extractor(queue)

    await extractor.run(AsyncIterator(_docs(20, body_size=100 * KIB)), JobType.FULL)

    batches, _, _, _ = await _drain(queue)
    # five documents of 100 KiB stay under 512 KiB and the sixth goes over
    assert [len(batch) for batch in batches] == [6, 6, 6, 2]
    for batch in batches[:-1]:
        size = sum(len(op.payload) for op in batch)
        assert QUEUE_BATCH_MAX_SIZE <= size < QUEUE_BATCH_MAX_SIZE + 101 * KIB


@pytest.mark.asyncio
async def test_300_documents_of_100_kib_do_not_fit_a_1_mib_queue():
    queue = MemQueue(
        maxsize=1024, maxmemsize=1 * MIB, refresh_interval=0.01, refresh_timeout=30
    )
    extractor = _extractor(queue, queue_batch_size=min(QUEUE_BATCH_MAX_SIZE, 1 * MIB))
    read = 0

    async def source():
        nonlocal read
        for doc in _docs(300, body_size=100 * KIB):
            read += 1
            yield doc

    task = asyncio.create_task(extractor.run(source(), JobType.FULL))
    await asyncio.sleep(0.1)

    # Nothing takes from the queue yet: the extractor has to stop reading.
    assert not task.done()
    assert queue.qmemsize() < 1 * MIB
    assert read <= 13

    batches, marker, most_memory, _ = await _drain(queue)
    await task

    assert marker == END_DOCS
    assert sum(len(batch) for batch in batches) == 300
    assert most_memory < 1 * MIB
    assert extractor.error is None


@pytest.mark.asyncio
async def test_queue_holds_no_more_documents_than_its_size():
    queue = MemQueue(
        maxsize=100, maxmemsize=100 * MIB, refresh_interval=0.01, refresh_timeout=30
    )
    extractor = _extractor(queue, queue_batch_docs=min(QUEUE_BATCH_MAX_DOCS, 100))

    task = asyncio.create_task(extractor.run(AsyncIterator(_docs(1000)), JobType.FULL))
    await asyncio.sleep(0.05)
    assert queue.qcount() == 100

    batches, _, _, most_docs = await _drain(queue)
    await task

    assert sum(len(batch) for batch in batches) == 1000
    assert most_docs == 100


@pytest.mark.asyncio
async def test_extractor_blocked_on_a_full_queue_stops_at_once_when_canceled():
    """Nothing is queued on the way out, so a sink that is gone can't hold
    the extractor until the queue gives up."""
    queue = MemQueue(
        maxsize=1024, maxmemsize=1 * MIB, refresh_interval=0.01, refresh_timeout=1300
    )
    extractor = _extractor(queue)
    task = asyncio.create_task(
        extractor.run(AsyncIterator(_docs(300, body_size=100 * KIB)), JobType.FULL)
    )
    await asyncio.sleep(0.05)
    queued = queue.qsize()

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1)

    assert queue.qsize() == queued


@pytest.mark.asyncio
async def test_documents_read_before_a_source_error_are_queued_first():
    queue = MemQueue(maxsize=1024, maxmemsize=1 * MIB)
    extractor = _extractor(queue)

    async def source():
        for doc in _docs(3):
            yield doc
        msg = "source went away"
        raise RuntimeError(msg)

    await extractor.run(source(), JobType.FULL)

    batches, marker, _, _ = await _drain(queue)
    assert [[op.doc_id for op in batch] for batch in batches] == [["0", "1", "2"]]
    assert marker == EXTRACTOR_ERROR
    assert isinstance(extractor.error, RuntimeError)


@pytest.mark.asyncio
async def test_overloaded_queue_drops_the_batch_that_was_not_queued_yet():
    queue = MemQueue(
        maxsize=4, maxmemsize=1 * MIB, refresh_interval=0.01, refresh_timeout=0.05
    )
    extractor = _extractor(queue, queue_batch_docs=2)

    await extractor.run(AsyncIterator(_docs(7)), JobType.FULL)

    assert isinstance(extractor.error, ElasticsearchOverloadedError)
    assert queue.qsize() == 1
    assert queue.get_nowait()[1] == EXTRACTOR_ERROR


@pytest.mark.asyncio
async def test_extractor_yields_once_per_batch():
    queue = MemQueue(maxsize=10_000, maxmemsize=100 * MIB)
    extractor = _extractor(queue)
    real_sleep = asyncio.sleep

    with mock.patch("connectors.es.sink.asyncio.sleep", wraps=real_sleep) as sleep:
        await extractor.run(AsyncIterator(_docs(600)), JobType.FULL)

    assert sleep.await_args_list == [mock.call(0)] * 3


def _sink(queue, chunk_size=500):
    client = Mock()
    client.bulk_insert = AsyncMock(return_value={"errors": False, "items": []})
    return Sink(
        client=client,
        queue=queue,
        chunk_size=chunk_size,
        pipeline={"name": "pipeline"},
        chunk_mem_size=3,
        max_concurrency=1,
        max_retries=3,
        retry_interval=0,
        error_monitor=Mock(),
    )


def _operations(first, count):
    return [
        bulk_operation(
            {"_op_type": OP_INDEX, "_index": INDEX, "_id": str(i), "doc": {"id": i}}
        )
        for i in range(first, first + count)
    ]


@pytest.mark.asyncio
async def test_sink_splits_a_queued_batch_into_bulk_requests():
    queue = MemQueue(maxsize=1024, maxmemsize=1 * MIB)
    await queue.put(_operations(0, 5), 100, 5)
    await queue.put(_operations(5, 2), 100, 2)
    await queue.put(END_DOCS)
    sink = _sink(queue, chunk_size=6)

    await sink.run()

    sent = [
        [payload.split(b'"_id":"')[1][:1] for payload in call.args[0]]
        for call in sink.client.bulk_insert.await_args_list
    ]
    assert sent == [[b"0", b"1", b"2"], [b"3", b"4", b"5"], [b"6"]]


@pytest.mark.asyncio
async def test_sink_yields_once_per_queued_batch():
    queue = MemQueue(maxsize=1024, maxmemsize=1 * MIB)
    await queue.put(_operations(0, 100), 100, 100)
    await queue.put(_operations(100, 100), 100, 100)
    await queue.put(END_DOCS)
    sink = _sink(queue)
    real_sleep = asyncio.sleep

    with mock.patch("connectors.es.sink.asyncio.sleep", wraps=real_sleep) as sleep:
        await sink.run()

    assert sleep.await_args_list == [mock.call(0)] * 2


@mock.patch("connectors.es.sink.CANCELATION_TIMEOUT", -1)
@pytest.mark.parametrize(
    "options, batch_docs, batch_size",
    [
        ({}, QUEUE_BATCH_MAX_DOCS, QUEUE_BATCH_MAX_SIZE),
        ({"queue_max_size": 100}, 100, QUEUE_BATCH_MAX_SIZE),
        ({"queue_max_size": 0}, QUEUE_BATCH_MAX_DOCS, QUEUE_BATCH_MAX_SIZE),
        ({"queue_max_mem_size": 0.25}, QUEUE_BATCH_MAX_DOCS, 256 * KIB),
        ({"queue_max_mem_size": 1}, QUEUE_BATCH_MAX_DOCS, QUEUE_BATCH_MAX_SIZE),
    ],
)
@pytest.mark.asyncio
async def test_batches_stay_within_the_configured_queue(
    options, batch_docs, batch_size
):
    orchestrator = SyncOrchestrator({"host": "http://nowhere.com:9200"})
    orchestrator.es_management_client.yield_existing_documents_metadata = Mock(
        return_value=AsyncIterator([])
    )

    await orchestrator.async_bulk(
        INDEX, AsyncIterator([]), {"name": None}, JobType.FULL, options=options
    )
    await asyncio.gather(orchestrator._extractor_task, orchestrator._sink_task)

    assert orchestrator._extractor.queue_batch_docs == batch_docs
    assert orchestrator._extractor.queue_batch_size == batch_size
    await orchestrator.close()
