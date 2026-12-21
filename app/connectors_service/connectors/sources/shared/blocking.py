#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import functools
import threading
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, ParamSpec, TypeVar

P = ParamSpec("P")
T = TypeVar("T")


def _consume_future_exception(future: asyncio.Future[Any]) -> None:
    if not future.cancelled():
        future.exception()


class BlockingThread:
    """Runs synchronous driver calls on one dedicated worker thread.

    Keeping every call for a connection or file handle on one thread respects
    driver thread affinity, while `max_outstanding` bounds how many calls can
    be submitted at once.
    """

    def __init__(self, name: str, *, max_outstanding: int = 1) -> None:
        if max_outstanding < 1:
            msg = f"max_outstanding must be at least 1, got {max_outstanding}"
            raise ValueError(msg)
        self._name = name
        self._semaphore = asyncio.Semaphore(max_outstanding)
        self._executor: ThreadPoolExecutor | None = None
        self._lock = threading.Lock()
        self._inflight = 0
        self._closed = False

    @property
    def is_busy(self) -> bool:
        with self._lock:
            return self._inflight > 0

    @property
    def is_closed(self) -> bool:
        with self._lock:
            return self._closed

    def _get_executor_locked(self) -> ThreadPoolExecutor:
        if self._executor is None:
            self._executor = ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix=f"connectors-{self._name}",
            )
        return self._executor

    def _decrement_inflight(self, _future: Future[Any]) -> None:
        with self._lock:
            self._inflight -= 1

    async def run(
        self,
        func: Callable[P, T],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> T:
        await self._semaphore.acquire()
        loop = asyncio.get_running_loop()
        call = functools.partial(func, *args, **kwargs) if (args or kwargs) else func

        try:
            with self._lock:
                if self._closed:
                    msg = f"BlockingThread '{self._name}' is closed"
                    raise RuntimeError(msg)
                executor = self._get_executor_locked()
                self._inflight += 1
                try:
                    cf_future: Future[T] = executor.submit(call)  # pyright: ignore[reportArgumentType]
                except BaseException:
                    self._inflight -= 1
                    raise
        except BaseException:
            self._semaphore.release()
            raise

        def _on_done(_future: Future[T]) -> None:
            with self._lock:
                self._inflight -= 1
            if not loop.is_closed():
                try:
                    loop.call_soon_threadsafe(self._semaphore.release)
                except RuntimeError:
                    pass

        cf_future.add_done_callback(_on_done)
        return await asyncio.wrap_future(cf_future, loop=loop)

    async def close_resource(self, func: Callable[[], Any]) -> None:
        with self._lock:
            if self._closed:
                return
            executor = self._executor
            if executor is None:
                cf_future = None
                busy = False
            else:
                busy = self._inflight > 0
                self._inflight += 1
                try:
                    cf_future = executor.submit(func)
                except BaseException:
                    self._inflight -= 1
                    raise

        if cf_future is None:
            await asyncio.to_thread(func)
            return

        cf_future.add_done_callback(self._decrement_inflight)
        if busy:
            return

        inner = asyncio.wrap_future(cf_future, loop=asyncio.get_running_loop())
        inner.add_done_callback(_consume_future_exception)
        await asyncio.shield(inner)

    async def aclose(
        self,
        cleanup: Callable[[], Any] | None = None,
        *,
        abort: Callable[[], Any] | None = None,
    ) -> None:
        cleanup_future: Future[Any] | None = None
        with self._lock:
            if self._closed:
                return
            self._closed = True
            executor = self._executor
            self._executor = None
            busy = self._inflight > 0
            if executor is not None and cleanup is not None:
                cleanup_future = executor.submit(cleanup)

        if executor is None:
            if cleanup is not None:
                await asyncio.to_thread(cleanup)
            return

        executor.shutdown(wait=False)
        if busy:
            if abort is not None:
                await asyncio.to_thread(abort)
            return
        if cleanup_future is not None:
            inner = asyncio.wrap_future(cleanup_future, loop=asyncio.get_running_loop())
            inner.add_done_callback(_consume_future_exception)
            await asyncio.shield(inner)

    def close(
        self,
        cleanup: Callable[[], Any] | None = None,
        *,
        abort: Callable[[], Any] | None = None,
    ) -> None:
        cleanup_future: Future[Any] | None = None
        with self._lock:
            if self._closed:
                return
            self._closed = True
            executor = self._executor
            self._executor = None
            busy = self._inflight > 0
            if executor is not None and cleanup is not None:
                cleanup_future = executor.submit(cleanup)

        if executor is None:
            if cleanup is not None:
                cleanup()
            return

        if busy:
            executor.shutdown(wait=False)
            if abort is not None:
                abort()
            return

        executor.shutdown(wait=True)
        if cleanup_future is not None:
            cleanup_future.result()
