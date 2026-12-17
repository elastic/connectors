#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import time
from unittest.mock import AsyncMock, Mock, patch

import pytest
from elastic_transport import ConnectionError as TransportConnectionError
from elastic_transport import ConnectionTimeout
from elasticsearch import ApiError

from connectors.es import index_watcher
from connectors.es.index_watcher import IndexWatcher, WakeUp, Watch

MIN_INTERVAL = 0.05
IDLING = 0.2
LONG_IDLING = 5

CONNECTORS = "connectors"
SYNC_JOBS = "sync_jobs"


def api_error(status, type_="status_exception", reason="nope"):
    return ApiError(
        reason,
        meta=Mock(status=status),
        body={"error": {"type": type_, "reason": reason}, "status": status},
    )


def _duration(value):
    return int(value[:-2]) / 1000 if value.endswith("ms") else int(value[:-1])


class FakeElasticsearch:
    """Answers `POST _connector/_wait` and its capability check the way Elasticsearch does."""

    def __init__(self):
        self.supported = True
        self.indices = {}
        self.requests = []
        self.capability_requests = []
        self.errors = []
        self.capability_errors = []
        self.options_used = []
        self.cancelled = 0
        self.held = 0
        self._changed = asyncio.Event()
        self.create(CONNECTORS)
        self.create(SYNC_JOBS)

    def options(self, **kwargs):
        self.options_used.append(kwargs)
        return self

    def create(self, index, checkpoint=0):
        self.indices[index] = {"checkpoint": checkpoint, "docs": {}}
        self._notify()

    def delete(self, index):
        self.indices[index] = {"checkpoint": -1, "docs": {}}
        self._notify()

    def put_connector(self, id_="1", **fields):
        self._put(
            CONNECTORS,
            {"service_type": "mongodb", "is_native": False, "status": "connected"}
            | fields
            | {"id": id_},
        )

    def put_job(self, id_="job-1", **fields):
        self._put(
            SYNC_JOBS,
            {"connector_id": "1", "job_type": "full", "status": "in_progress"}
            | fields
            | {"id": id_},
        )

    def _put(self, index, doc):
        state = self.indices[index]
        state["checkpoint"] += 1
        state["docs"][doc["id"]] = doc | {"_seq_no": state["checkpoint"]}
        self._notify()

    def _notify(self):
        self._changed.set()
        self._changed = asyncio.Event()

    async def perform_request(
        self, method, path, *, params=None, headers=None, body=None
    ):
        if (method, path) == ("GET", "/_capabilities"):
            self.capability_requests.append(params)
            if self.capability_errors:
                raise self.capability_errors.pop(0)
            return {"supported": self.supported}

        assert (method, path) == ("POST", "/_connector/_wait")
        assert headers["content-type"] == "application/json"
        self.requests.append(body)
        if self.errors:
            error = self.errors.pop(0)
            if error is not None:
                raise error
        if not self.supported:
            raise api_error(400, "illegal_argument_exception", "no handler found")

        self.held += 1
        try:
            return await self._wait(body)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.held -= 1

    async def _wait(self, body):
        asked = {CONNECTORS: -1, SYNC_JOBS: -1} | body.get("checkpoints", {})
        deadline = time.monotonic() + _duration(body.get("timeout", "30s"))

        while True:
            current = {name: self.indices[name]["checkpoint"] for name in asked}
            moved = [name for name in asked if current[name] != asked[name]]
            if moved:
                response = self._response(body, asked, current)
                reset = any(
                    asked[name] == -1 or current[name] < asked[name] for name in moved
                )
                found = response[CONNECTORS] or response[SYNC_JOBS]
                if reset or found or not body.get("wait_for_match"):
                    return response
                asked = current

            if time.monotonic() >= deadline:
                return self._response(body, current, current) | {"timed_out": True}
            try:
                await asyncio.wait_for(
                    self._changed.wait(), max(deadline - time.monotonic(), 0.001)
                )
            except asyncio.TimeoutError:
                pass

    def _response(self, body, asked, current):
        size = body.get("size", 100)
        response = {"timed_out": False, "checkpoints": current, "truncated": {}}
        for name in (CONNECTORS, SYNC_JOBS):
            docs = sorted(
                (
                    doc
                    for doc in self.indices[name]["docs"].values()
                    if -1 < asked[name] < doc["_seq_no"] <= current[name]
                    and _matches(name, doc, body)
                ),
                key=lambda doc: doc["_seq_no"],
            )
            response[name] = docs[:size]
            response["truncated"][name] = len(docs) > size
        return response


def _matches(index, doc, body):
    if index == CONNECTORS:
        return ("connector_ids" not in body or doc["id"] in body["connector_ids"]) and (
            "service_types" not in body or doc["service_type"] in body["service_types"]
        )
    return (
        "connector_ids" not in body or doc["connector_id"] in body["connector_ids"]
    ) and ("job_types" not in body or doc["job_type"] in body["job_types"])


class Logs:
    def __init__(self):
        self.infos = []
        self.debugs = []
        self.warnings = []

    def info(self, msg, *args, **kwargs):
        self.infos.append(msg)

    def debug(self, msg, *args, **kwargs):
        self.debugs.append(msg)

    def warning(self, msg, *args, **kwargs):
        self.warnings.append(msg)


@pytest.fixture
def es():
    return FakeElasticsearch()


@pytest.fixture
def es_client(es):
    client = Mock()
    client.client = es
    client.close = AsyncMock()
    with (
        patch("connectors.es.index_watcher.ESClient", return_value=client) as klass,
        patch("connectors.es.index_watcher.SMALLEST_MIN_INTERVAL", 0.01),
    ):
        client.klass = klass
        yield client


@pytest.fixture
def logs():
    return Logs()


def pending_job(_connectors, sync_jobs):
    return any(job["status"] == "pending" for job in sync_jobs)


def make_watcher(logs, watch=None, **service_config):
    if watch is None:
        watch = Watch(relevant=pending_job, connector_ids=("1",), job_types=("full",))
    return IndexWatcher(
        {"host": "http://nowhere:9200"},
        {"wait_for_changes_min_interval": MIN_INTERVAL, **service_config},
        watch,
        logs,
    )


async def started_watcher(logs, watch=None, **service_config):
    watcher = make_watcher(logs, watch, **service_config)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    await asyncio.sleep(MIN_INTERVAL)
    return watcher


def later(delay, func, *args, **kwargs):
    async def _run():
        await asyncio.sleep(delay)
        func(*args, **kwargs)

    return asyncio.ensure_future(_run())


async def timed(awaitable):
    started = time.monotonic()
    result = await awaitable
    return result, time.monotonic() - started


def unavailable(logs):
    return [line for line in logs.infos if "Can't wait for changes" in line]


@pytest.mark.asyncio
async def test_first_wait_takes_the_starting_point_and_returns_at_once(
    es, es_client, logs
):
    es.put_job(status="pending")
    watcher = make_watcher(logs)

    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert waited < 0.5
    assert len(es.requests) == 1
    assert es.requests[0]["checkpoints"] == {CONNECTORS: -1, SYNC_JOBS: -1}
    assert es.capability_requests == [
        {
            "method": "POST",
            "path": "/_connector/_wait",
            "capabilities": "wait_for_match",
        }
    ]
    await watcher.close()


@pytest.mark.asyncio
async def test_returns_when_a_relevant_document_is_written(es, es_client, logs):
    watcher = await started_watcher(logs)
    later(0.1, es.put_job, status="pending")

    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert 0.1 <= waited < 1
    assert es.held == 0
    assert es.requests[-1]["checkpoints"] == {CONNECTORS: 0, SYNC_JOBS: 0}
    assert es.requests[-1]["wait_for_match"] is True
    assert len(es.capability_requests) == 1
    await watcher.close()


@pytest.mark.asyncio
async def test_rule_gets_the_documents_written_since_the_last_look(es, es_client, logs):
    seen = []

    def _relevant(connectors, sync_jobs):
        seen.append((connectors, sync_jobs))
        return True

    watcher = await started_watcher(logs, Watch(relevant=_relevant))
    es.put_connector("1", status="configured", filtering_draft_state="edited")
    es.put_job("job-1", status="pending")
    es.put_job("job-1", status="in_progress")

    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    connectors, sync_jobs = seen[0]
    assert [(c["id"], c["status"], c["_seq_no"]) for c in connectors] == [
        ("1", "configured", 1)
    ]
    assert [(j["id"], j["status"], j["_seq_no"]) for j in sync_jobs] == [
        ("job-1", "in_progress", 2)
    ]
    await watcher.close()


@pytest.mark.asyncio
async def test_returns_after_the_idling_time_without_writes(es, es_client, logs):
    watcher = await started_watcher(logs)

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.TIMEOUT
    assert IDLING <= waited < IDLING + 0.5
    assert _duration(es.requests[-1]["timeout"]) <= IDLING
    await watcher.close()


@pytest.mark.asyncio
async def test_irrelevant_writes_do_not_wake_up(es, es_client, logs):
    watcher = await started_watcher(logs)
    later(0.05, es.put_job, status="in_progress")

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.TIMEOUT
    assert waited >= IDLING
    assert es.requests[-1]["checkpoints"] == {CONNECTORS: 0, SYNC_JOBS: 1}
    await watcher.close()


@pytest.mark.asyncio
async def test_writes_that_match_no_filter_are_not_answered(es, es_client, logs):
    watcher = await started_watcher(logs)
    asked = len(es.requests)
    later(0.05, es.put_job, connector_id="2", status="pending")
    later(0.05, es.put_job, job_type="access_control", status="pending")
    later(0.05, es.put_connector, "2", status="configured")

    assert await watcher.wait(IDLING) is WakeUp.TIMEOUT

    assert len(es.requests) == asked + 1
    await watcher.close()


@pytest.mark.asyncio
async def test_write_between_two_waits_is_noticed_by_the_next_wait(es, es_client, logs):
    watcher = await started_watcher(logs)
    assert await watcher.wait(0.1) is WakeUp.TIMEOUT

    es.put_job(status="pending")
    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert waited < 1
    await watcher.close()


@pytest.mark.parametrize(
    "watch, filters",
    [
        (
            Watch(relevant=pending_job, connector_ids=("1", "2")),
            {"connector_ids": ["1", "2"]},
        ),
        (
            Watch(relevant=pending_job, service_types=("mongodb",)),
            {"service_types": ["mongodb"]},
        ),
        (
            Watch(
                relevant=pending_job, connector_ids=("1",), service_types=("mongodb",)
            ),
            {},
        ),
        (
            Watch(
                relevant=pending_job,
                connector_ids=("1",),
                job_types=("full", "incremental"),
            ),
            {"connector_ids": ["1"], "job_types": ["full", "incremental"]},
        ),
        (Watch(relevant=pending_job), {}),
    ],
)
@pytest.mark.asyncio
async def test_asks_for_the_documents_of_the_service(
    es, es_client, logs, watch, filters
):
    watcher = await started_watcher(logs, watch)

    await watcher.wait(0.1)

    request = dict(es.requests[-1])
    assert request.pop("checkpoints") == {CONNECTORS: 0, SYNC_JOBS: 0}
    assert request.pop("wait_for_match") is True
    assert request.pop("size") == index_watcher.SIZE
    assert _duration(request.pop("timeout")) <= 0.1
    assert request == filters
    await watcher.close()


@pytest.mark.parametrize("index", [CONNECTORS, SYNC_JOBS])
@pytest.mark.asyncio
async def test_truncated_answer_wakes_up(es, es_client, logs, index):
    with patch("connectors.es.index_watcher.SIZE", 2):
        watcher = await started_watcher(logs, Watch(relevant=pending_job))
        for number in range(3):
            if index == CONNECTORS:
                es.put_connector(str(number))
            else:
                es.put_job(f"job-{number}", status="in_progress")

        assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    await watcher.close()


@pytest.mark.asyncio
async def test_wake_ups_are_at_least_the_minimum_interval_apart(es, es_client, logs):
    watcher = await started_watcher(logs, wait_for_changes_min_interval=0.2)
    es.put_job(status="pending")
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    es.put_job(status="pending")
    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert 0.2 <= waited < 1
    await watcher.close()


@pytest.mark.asyncio
async def test_idling_time_wins_over_the_minimum_interval(es, es_client, logs):
    watcher = make_watcher(logs, wait_for_changes_min_interval=10)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    es.put_job(status="pending")
    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.TIMEOUT
    assert IDLING <= waited < IDLING + 0.5
    await watcher.close()


@pytest.mark.asyncio
async def test_busy_index_is_asked_once_per_minimum_interval(es, es_client, logs):
    watcher = await started_watcher(logs)
    asked = len(es.requests)

    async def _write():
        while True:
            es.put_job(status="in_progress")
            await asyncio.sleep(0.005)

    writing = asyncio.ensure_future(_write())
    cause, waited = await timed(watcher.wait(0.5))
    writing.cancel()

    assert cause is WakeUp.TIMEOUT
    assert 2 <= len(es.requests) - asked <= waited / MIN_INTERVAL + 1
    await watcher.close()


@pytest.mark.asyncio
async def test_long_idling_time_is_split_into_held_requests(es, es_client, logs):
    with patch("connectors.es.index_watcher.MAX_HOLD", 0.1):
        watcher = await started_watcher(logs, wait_for_changes_min_interval=0.01)
        asked = len(es.requests)

        assert await watcher.wait(0.35) is WakeUp.TIMEOUT

    assert len(es.requests) - asked >= 3
    assert all(_duration(r["timeout"]) <= 0.1 for r in es.requests[asked:])
    await watcher.close()


@pytest.mark.asyncio
async def test_requests_are_not_retried_by_the_client(es, es_client, logs):
    watcher = await started_watcher(logs)

    await watcher.wait(IDLING)

    assert all(options["max_retries"] == 0 for options in es.options_used)
    held = es.options_used[-1]["request_timeout"]
    assert IDLING < held <= IDLING + index_watcher.REQUEST_TIMEOUT_MARGIN
    await watcher.close()


@pytest.mark.parametrize("supported", [False, None])
@pytest.mark.asyncio
async def test_missing_endpoint_sleeps_and_is_logged_once(
    es, es_client, logs, supported
):
    es.supported = supported
    watcher = make_watcher(logs)

    cause, waited = await timed(watcher.wait(IDLING))
    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert await watcher.wait(0.1) is WakeUp.FALLBACK

    assert es.requests == []
    assert len(es.capability_requests) == 1
    assert len(unavailable(logs)) == 1
    assert "Elasticsearch does not have the endpoint" in unavailable(logs)[0]
    assert "fallback" in logs.debugs[-1]
    await watcher.close()


@pytest.mark.parametrize("status", [400, 404, 405])
@pytest.mark.asyncio
async def test_refused_capability_check_means_no_endpoint(es, es_client, logs, status):
    es.capability_errors = [api_error(status)]
    watcher = make_watcher(logs)

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert es.requests == []
    assert len(unavailable(logs)) == 1
    await watcher.close()


@pytest.mark.parametrize("status", [400, 404, 405])
@pytest.mark.asyncio
async def test_refused_first_request_means_no_endpoint(es, es_client, logs, status):
    es.errors = [api_error(status, reason="no handler found")]
    watcher = make_watcher(logs)

    cause, waited = await timed(watcher.wait(IDLING))
    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert await watcher.wait(0.1) is WakeUp.FALLBACK

    assert len(es.requests) == 1
    assert len(unavailable(logs)) == 1
    assert f"({status}: no handler found)" in unavailable(logs)[0]
    await watcher.close()


@pytest.mark.asyncio
async def test_missing_endpoint_is_asked_for_again_later(es, es_client, logs):
    es.supported = False
    with patch("connectors.es.index_watcher.REPROBE_INTERVAL", 0.15):
        watcher = make_watcher(logs)

        assert await watcher.wait(0.1) is WakeUp.FALLBACK
        assert await watcher.wait(0.1) is WakeUp.FALLBACK
        assert len(es.capability_requests) == 1

        assert await watcher.wait(0.1) is WakeUp.FALLBACK
        assert len(es.capability_requests) == 2
        assert len(unavailable(logs)) == 1

        es.supported = True
        await asyncio.sleep(0.15)
        assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
        assert logs.infos[-1] == "Waiting for changes works again"

        later(0.05, es.put_job, status="pending")
        assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    await watcher.close()


@pytest.mark.asyncio
async def test_missing_privilege_is_named_once_and_falls_back(es, es_client, logs):
    es.errors = [api_error(403, "security_exception", "unauthorized")]
    watcher = make_watcher(logs)

    cause, waited = await timed(watcher.wait(IDLING))
    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert await watcher.wait(0.1) is WakeUp.FALLBACK

    assert len(es.requests) == 1
    assert len(unavailable(logs)) == 1
    assert "needs the `monitor_connector` cluster privilege" in unavailable(logs)[0]
    await watcher.close()


@pytest.mark.asyncio
async def test_refused_capability_check_leaves_it_to_the_request(es, es_client, logs):
    es.capability_errors = [api_error(403, "security_exception", "unauthorized")]
    watcher = await started_watcher(logs)
    later(0.05, es.put_job, status="pending")

    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    assert unavailable(logs) == []
    await watcher.close()


@pytest.mark.parametrize(
    "error",
    [
        api_error(500),
        api_error(503),
        api_error(429),
        api_error(408),
        TransportConnectionError("connection refused"),
        ConnectionTimeout("timed out"),
        asyncio.TimeoutError(),
    ],
    ids=lambda error: type(error).__name__ + str(getattr(error, "status_code", "")),
)
@pytest.mark.asyncio
async def test_transient_error_falls_back_for_one_round(es, es_client, logs, error):
    watcher = await started_watcher(logs)
    es.errors = [error]

    cause, waited = await timed(watcher.wait(IDLING))
    assert cause is WakeUp.FALLBACK
    assert IDLING <= waited < IDLING + 0.5
    assert "Could not wait for changes this time" in logs.debugs[-2]

    es.put_job(status="pending")
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    assert unavailable(logs) == []
    assert len(es.capability_requests) == 1
    await watcher.close()


@pytest.mark.asyncio
async def test_failing_start_is_tried_again_in_the_next_round(es, es_client, logs):
    es.errors = [TransportConnectionError("connection refused")]
    watcher = make_watcher(logs)

    assert await watcher.wait(0.1) is WakeUp.FALLBACK
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    assert [request["checkpoints"] for request in es.requests] == [
        {CONNECTORS: -1, SYNC_JOBS: -1}
    ] * 2
    await watcher.close()


@pytest.mark.asyncio
async def test_writes_during_an_outage_are_noticed(es, es_client, logs):
    watcher = await started_watcher(logs)
    es.errors = [TransportConnectionError("connection refused")]
    assert await watcher.wait(0.1) is WakeUp.FALLBACK

    es.put_job(status="pending")
    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert waited < 1
    await watcher.close()


@pytest.mark.asyncio
async def test_replaced_index_wakes_up(es, es_client, logs):
    es.create(SYNC_JOBS, checkpoint=5)
    watcher = await started_watcher(logs)
    later(0.05, es.create, SYNC_JOBS, 2)

    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    await asyncio.sleep(MIN_INTERVAL)
    await watcher.wait(0.1)
    assert es.requests[-1]["checkpoints"] == {CONNECTORS: 0, SYNC_JOBS: 2}
    await watcher.close()


@pytest.mark.asyncio
async def test_index_created_during_the_wait_wakes_up(es, es_client, logs):
    es.delete(SYNC_JOBS)
    watcher = await started_watcher(logs)
    later(0.1, es.put_job, status="in_progress")

    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert 0.1 <= waited < 1
    assert es.requests[-1]["checkpoints"] == {CONNECTORS: 0, SYNC_JOBS: -1}
    await watcher.close()


@pytest.mark.asyncio
async def test_first_wait_without_the_indices_is_held_until_one_is_created(
    es, es_client, logs
):
    es.delete(CONNECTORS)
    es.delete(SYNC_JOBS)
    watcher = make_watcher(logs)

    cause, waited = await timed(watcher.wait(IDLING))
    assert cause is WakeUp.TIMEOUT
    assert waited >= IDLING
    assert len(es.requests) == 1

    later(0.05, es.put_connector, "2")
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    await watcher.close()


@pytest.mark.asyncio
async def test_missing_index_waits_the_idling_time(es, es_client, logs):
    es.delete(SYNC_JOBS)
    watcher = await started_watcher(logs)
    asked = len(es.requests)

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.TIMEOUT
    assert waited >= IDLING
    assert len(es.requests) == asked + 1
    await watcher.close()


@pytest.mark.asyncio
async def test_turned_off_sleeps_without_a_client(es, es_client, logs):
    watcher = make_watcher(logs, wait_for_changes=False)
    es.put_job(status="pending")

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert es.requests == []
    assert es.capability_requests == []
    es_client.klass.assert_not_called()
    assert logs.infos == [
        "Waiting for changes is off (service.wait_for_changes), sleeping between polls"
    ]
    await watcher.close()


@pytest.mark.asyncio
async def test_sleeps_through_the_sleep_of_its_service(es, es_client, logs):
    sleep = AsyncMock()
    watcher = IndexWatcher({}, {"wait_for_changes": False}, None, logs, sleep=sleep)

    assert await watcher.wait(3) is WakeUp.FALLBACK

    sleep.assert_awaited_once_with(3)
    await watcher.close()


@pytest.mark.asyncio
async def test_sleeps_what_is_left_of_the_interval_after_a_request_that_failed(
    es, es_client, logs
):
    slept = []

    async def sleep(seconds):
        slept.append(seconds)

    es.errors = [api_error(503, "unavailable_shards_exception", "no shard")]
    watcher = IndexWatcher(
        {},
        {"wait_for_changes_min_interval": MIN_INTERVAL},
        Watch(relevant=pending_job),
        logs,
        sleep=sleep,
    )

    assert await watcher.wait(3) is WakeUp.FALLBACK

    assert len(es.requests) == 1
    [left] = slept
    assert 2.5 < left <= 3
    await watcher.close()


@pytest.mark.asyncio
async def test_zero_idling_returns_without_holding_a_request(es, es_client, logs):
    watcher = await started_watcher(logs)
    asked = len(es.requests)

    assert await watcher.wait(0) is WakeUp.TIMEOUT
    assert len(es.requests) == asked
    await watcher.close()


@pytest.mark.asyncio
async def test_cancel_ends_a_held_request(es, es_client, logs):
    watcher = await started_watcher(logs)
    tasks_before = asyncio.all_tasks()
    waiting = asyncio.ensure_future(watcher.wait(LONG_IDLING))
    await asyncio.sleep(0.1)
    assert es.held == 1

    started = time.monotonic()
    watcher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting

    assert time.monotonic() - started < 0.5
    assert es.held == 0
    assert es.cancelled == 1
    assert asyncio.all_tasks() == tasks_before

    await watcher.close()
    es_client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_cancelling_the_waiting_task_ends_a_held_request(es, es_client, logs):
    watcher = await started_watcher(logs)
    tasks_before = asyncio.all_tasks()
    waiting = asyncio.ensure_future(watcher.wait(LONG_IDLING))
    await asyncio.sleep(0.1)
    assert es.held == 1

    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting

    assert es.held == 0
    assert asyncio.all_tasks() == tasks_before
    await watcher.close()


@pytest.mark.parametrize("config", [{"wait_for_changes": False}, {}])
@pytest.mark.asyncio
async def test_cancel_during_the_fallback_sleep(es, es_client, logs, config):
    es.supported = False
    watcher = make_watcher(logs, **config)
    waiting = asyncio.ensure_future(watcher.wait(LONG_IDLING))
    await asyncio.sleep(0.05)

    watcher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    await watcher.close()


@pytest.mark.asyncio
async def test_close_is_safe_to_repeat_and_stops_waiting(es, es_client, logs):
    watcher = await started_watcher(logs)

    await watcher.close()
    await watcher.close()

    es_client.close.assert_awaited_once()
    asked = len(es.requests)
    assert await watcher.wait(0.05) is WakeUp.FALLBACK
    assert len(es.requests) == asked


@pytest.mark.asyncio
async def test_logs_the_cause_of_every_wake_up(es, es_client, logs):
    watcher = await started_watcher(logs)
    later(0.05, es.put_job, status="pending")

    await watcher.wait(LONG_IDLING)
    await watcher.wait(0.1)

    assert "change" in logs.debugs[-2]
    assert "timeout" in logs.debugs[-1]
    assert logs.infos == []
    await watcher.close()


@pytest.mark.asyncio
async def test_failing_rule_is_reported_and_falls_back(es, es_client, logs):
    def _relevant(_connectors, _sync_jobs):
        msg = "boom"
        raise ValueError(msg)

    watcher = await started_watcher(logs, Watch(relevant=_relevant))
    es.put_job(status="pending")

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert logs.warnings == ["Unexpected error while waiting for changes"]
    assert "ValueError: boom" in unavailable(logs)[0]
    await watcher.close()


@pytest.mark.asyncio
async def test_minimum_interval_has_a_lower_bound(es, es_client, logs):
    with patch("connectors.es.index_watcher.SMALLEST_MIN_INTERVAL", 0.1):
        watcher = make_watcher(logs, wait_for_changes_min_interval=0)
        await watcher.wait(LONG_IDLING)
        asked = len(es.requests)

        async def _write():
            while True:
                es.put_job(status="in_progress")
                await asyncio.sleep(0.005)

        writing = asyncio.ensure_future(_write())
        assert await watcher.wait(0.35) is WakeUp.TIMEOUT
        writing.cancel()

    assert 2 <= len(es.requests) - asked <= 0.35 / 0.1 + 1
    await watcher.close()


@pytest.mark.asyncio
async def test_failing_capability_check_is_repeated_in_the_next_round(
    es, es_client, logs
):
    es.capability_errors = [api_error(503)]
    watcher = make_watcher(logs)

    assert await watcher.wait(0.1) is WakeUp.FALLBACK
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    assert len(es.capability_requests) == 2
    assert unavailable(logs) == []
    await watcher.close()


@pytest.mark.asyncio
async def test_refusal_without_a_reason_is_logged_with_its_message(es, es_client, logs):
    es.errors = [ApiError("Bad Request", meta=Mock(status=400), body="nope")]
    watcher = make_watcher(logs)

    assert await watcher.wait(0.1) is WakeUp.FALLBACK

    assert "(400: Bad Request)" in unavailable(logs)[0]
    await watcher.close()
