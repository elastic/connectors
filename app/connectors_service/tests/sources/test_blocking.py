#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import threading

import pytest

from connectors.sources.shared.blocking import BlockingThread


def _wait_for_worker_exit(worker: BlockingThread, threads: list[threading.Thread]):
    for thread in threads:
        thread.join(timeout=2)
        assert not thread.is_alive()
    assert worker.is_closed


def test_blocking_thread_rejects_non_positive_max_outstanding():
    with pytest.raises(ValueError, match="max_outstanding"):
        BlockingThread("test", max_outstanding=0)


@pytest.mark.asyncio
async def test_blocking_thread_keeps_event_loop_responsive():
    worker = BlockingThread("responsive", max_outstanding=1)
    started = threading.Event()
    release = threading.Event()
    ticks = 0

    def slow_call():
        started.set()
        assert release.wait(timeout=2)
        return "done"

    async def heartbeat():
        nonlocal ticks
        while not release.is_set():
            ticks += 1
            await asyncio.sleep(0.005)

    try:
        call_task = asyncio.create_task(worker.run(slow_call))
        await asyncio.to_thread(started.wait, 2)
        heartbeat_task = asyncio.create_task(heartbeat())

        while ticks < 5:
            await asyncio.sleep(0.005)

        assert not call_task.done()
        release.set()
        assert await call_task == "done"
        await heartbeat_task
        assert ticks >= 5
    finally:
        await worker.aclose()


@pytest.mark.asyncio
async def test_blocking_thread_preserves_thread_affinity():
    worker = BlockingThread("affinity", max_outstanding=1)
    loop_thread_id = threading.get_ident()
    thread_ids: list[int] = []

    def record():
        thread_ids.append(threading.get_ident())

    for _ in range(5):
        await worker.run(record)

    await worker.close_resource(record)
    await worker.aclose(cleanup=record)

    assert len(thread_ids) == 7
    assert len(set(thread_ids)) == 1
    assert thread_ids[0] != loop_thread_id


@pytest.mark.asyncio
async def test_blocking_thread_bounds_outstanding_calls():
    worker = BlockingThread("bounded", max_outstanding=1)
    started = threading.Event()
    release = threading.Event()
    second_ran = False

    def first_call():
        started.set()
        assert release.wait(timeout=2)
        return 1

    def second_call():
        nonlocal second_ran
        second_ran = True
        return 2

    try:
        task1 = asyncio.create_task(worker.run(first_call))
        await asyncio.to_thread(started.wait, 2)

        task2 = asyncio.create_task(worker.run(second_call))
        await asyncio.sleep(0.01)
        assert not task2.done()
        assert not second_ran

        task2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task2

        release.set()
        assert await task1 == 1
        assert not second_ran
    finally:
        await worker.aclose()


@pytest.mark.asyncio
async def test_blocking_thread_cancellation_runs_abort_and_queued_cleanup():
    worker = BlockingThread("cancel", max_outstanding=1)
    started = threading.Event()
    release = threading.Event()
    final_done = threading.Event()
    events: list[str] = []
    thread_ids: list[int] = []

    def blocked_call():
        thread_ids.append(threading.get_ident())
        events.append("blocked_start")
        started.set()
        assert release.wait(timeout=2)
        events.append("blocked_end")

    def abort_call():
        events.append("abort")
        release.set()

    def resource_cleanup():
        thread_ids.append(threading.get_ident())
        events.append("resource_cleanup")

    def final_cleanup():
        thread_ids.append(threading.get_ident())
        events.append("final_cleanup")
        final_done.set()

    task = asyncio.create_task(worker.run(blocked_call))
    await asyncio.to_thread(started.wait, 2)
    assert worker.is_busy
    threads = list(worker._executor._threads) if worker._executor is not None else []

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    await worker.close_resource(resource_cleanup)
    await worker.aclose(cleanup=final_cleanup, abort=abort_call)

    assert await asyncio.to_thread(final_done.wait, 2)
    assert events == [
        "blocked_start",
        "abort",
        "blocked_end",
        "resource_cleanup",
        "final_cleanup",
    ]
    assert len(set(thread_ids)) == 1
    _wait_for_worker_exit(worker, threads)


@pytest.mark.asyncio
async def test_blocking_thread_propagates_exceptions_and_stays_usable():
    worker = BlockingThread("errors", max_outstanding=1)
    thread_ids: list[int] = []

    def fail():
        thread_ids.append(threading.get_ident())
        msg = "driver boom"
        raise ValueError(msg)

    def succeed():
        thread_ids.append(threading.get_ident())
        return "ok"

    try:
        with pytest.raises(ValueError, match="driver boom"):
            await worker.run(fail)

        assert await worker.run(succeed) == "ok"
        assert len(set(thread_ids)) == 1
    finally:
        await worker.aclose()


def test_blocking_thread_sync_close_without_executor():
    worker = BlockingThread("sync-close", max_outstanding=1)
    cleaned = []

    worker.close(cleanup=lambda: cleaned.append(True))

    assert cleaned == [True]
    assert worker.is_closed
