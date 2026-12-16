#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import re
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest
from elastic_transport import ConnectionError as TransportConnectionError
from elastic_transport import ConnectionTimeout
from elasticsearch import ApiError

from connectors.es import index_watcher
from connectors.es.index_watcher import IndexWatch, IndexWatcher, WakeUp, _Budget

INDEX = ".elastic-connectors-sync-jobs"
OTHER_INDEX = ".elastic-connectors"
QUERY = {"term": {"status": "pending"}}
MIN_INTERVAL = 0.05
IDLING = 0.2
LONG_IDLING = 5


def api_error(status, type_="status_exception", reason="nope"):
    return ApiError(
        reason,
        meta=Mock(status=status),
        body={"error": {"type": type_, "reason": reason}, "status": status},
    )


def _values(source, field):
    values = [source]
    for part in field.split("."):
        values = [
            item
            for value in values
            if isinstance(value, dict) and part in value
            for item in (
                value[part] if isinstance(value[part], list) else [value[part]]
            )
        ]
    return values


def _date(value):
    relative = re.fullmatch(r"now-(\d+)s", value)
    if relative:
        return datetime.now(timezone.utc) - timedelta(seconds=int(relative[1]))
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def matches(query, doc):
    """Evaluates the part of the query DSL the wake-up queries use against `{"_id": ..., **source}`."""
    ((kind, body),) = query.items()
    if kind == "bool":
        clauses = {
            key: value if isinstance(value, list) else [value]
            for key, value in body.items()
            if key != "minimum_should_match"
        }
        should = [matches(clause, doc) for clause in clauses.get("should", [])]
        required = clauses.get("filter", []) + clauses.get("must", [])
        needed = body.get("minimum_should_match", 0 if required or not should else 1)
        return (
            all(matches(clause, doc) for clause in required)
            and not any(matches(clause, doc) for clause in clauses.get("must_not", []))
            and sum(should) >= needed
        )
    ((field, expected),) = body.items()
    values = _values(doc, field)
    if kind == "term":
        return expected in values
    if kind == "terms":
        return any(value in expected for value in values)
    if kind == "range":
        return any(
            all(
                {
                    "lte": _date(value) <= _date(bound),
                    "gt": _date(value) > _date(bound),
                }[operator]
                for operator, bound in expected.items()
            )
            for value in values
        )
    raise NotImplementedError(kind)


def _included(source, fields):
    included = {}
    for field in fields:
        value, target = source, included
        parts = field.split(".")
        for part in parts[:-1]:
            value = value.get(part) if isinstance(value, dict) else None
            target = target.setdefault(part, {})
        if isinstance(value, dict) and parts[-1] in value:
            target[parts[-1]] = value[parts[-1]]
    return included


class FakeElasticsearch:
    """Holds global checkpoint requests the way Elasticsearch does.

    A write with `source` is a document the queries of a search are evaluated against.
    """

    def __init__(self):
        self.indices = {}
        self.requests = []
        self.searches = []
        self.errors = []
        self.search_errors = []
        self.options_used = []
        self.cancelled = 0
        self.held = 0
        self.fleet = self
        self._changed = asyncio.Event()

    def options(self, **kwargs):
        self.options_used.append(kwargs)
        return self

    def create(self, index, shards=1):
        self.indices[index] = {"checkpoints": [-1] * shards, "docs": []}
        self._notify()

    def delete(self, index):
        del self.indices[index]
        self._notify()

    def write(self, index, relevant=False, searchable=True, shard=0, source=None):
        if index not in self.indices:
            self.create(index)
        state = self.indices[index]
        state["checkpoints"][shard] += 1
        if source is not None:
            # A document has one version, the one that was written last.
            state["docs"] = [
                doc
                for doc in state["docs"]
                if doc["source"] is None or doc["source"]["_id"] != source["_id"]
            ]
        state["docs"].append(
            {
                "seq_no": state["checkpoints"][shard],
                "relevant": relevant,
                "searchable": searchable,
                "source": source,
            }
        )
        self._notify()

    def refresh(self, index):
        for doc in self.indices[index]["docs"]:
            doc["searchable"] = True

    def _notify(self):
        self._changed.set()
        self._changed = asyncio.Event()

    async def global_checkpoints(
        self,
        *,
        index,
        wait_for_advance=None,
        wait_for_index=None,
        checkpoints=None,
        timeout=None,  # noqa: ASYNC109
    ):
        self.requests.append(
            {
                "index": index,
                "checkpoints": checkpoints,
                "wait_for_advance": wait_for_advance,
                "wait_for_index": wait_for_index,
                "timeout": timeout,
            }
        )
        if self.errors:
            error = self.errors.pop(0)
            if error is not None:
                raise error

        hold = int(timeout[:-2]) / 1000 if timeout else 0
        deadline = time.monotonic() + hold
        waited_for_index = False
        self.held += 1
        try:
            while True:
                expired = time.monotonic() >= deadline
                state = self.indices.get(index)
                if state is None:
                    if not wait_for_index or expired:
                        raise api_error(
                            404, "index_not_found_exception", "no such index"
                        )
                    waited_for_index = True
                else:
                    current = list(state["checkpoints"])
                    known = checkpoints
                    if known is None and waited_for_index:
                        known = [-1] * len(current)
                    if not wait_for_advance or known is None:
                        return {"timed_out": False, "global_checkpoints": current}
                    if len(current) > 1:
                        raise api_error(
                            400,
                            reason="wait_for_advance only supports indices with one shard",
                        )
                    advanced = any(
                        new > old for new, old in zip(current, known, strict=True)
                    )
                    if advanced or expired:
                        return {
                            "timed_out": not advanced,
                            "global_checkpoints": current,
                        }
                try:
                    await asyncio.wait_for(
                        self._changed.wait(), max(deadline - time.monotonic(), 0.001)
                    )
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.held -= 1

    async def search(self, *, index, query, aggs, **kwargs):
        self.searches.append({"index": index, "query": query, "aggs": aggs, **kwargs})
        if self.search_errors:
            error = self.search_errors.pop(0)
            if error is not None:
                raise error

        above = query["range"]["_seq_no"]["gt"]
        docs = [
            doc
            for doc in self.indices[index]["docs"]
            if doc["searchable"] and doc["seq_no"] > above
        ]
        hits = [{"sort": [max(doc["seq_no"] for doc in docs)]}] if docs else []

        def found(doc, filter_):
            if doc["source"] is None:
                return doc["relevant"]
            return matches(filter_, doc["source"])

        aggregations = {
            "relevant": {
                "doc_count": sum(found(doc, aggs["relevant"]["filter"]) for doc in docs)
            }
        }
        if "candidates" in aggs:
            top_hits = aggs["candidates"]["aggs"]["hits"]["top_hits"]
            candidates = [
                doc
                for doc in docs
                if doc["source"] is not None
                and matches(aggs["candidates"]["filter"], doc["source"])
            ]
            aggregations["candidates"] = {
                "doc_count": len(candidates),
                "hits": {
                    "hits": {
                        "hits": [
                            {
                                "_id": doc["source"]["_id"],
                                "_source": _included(
                                    doc["source"], top_hits["_source"]
                                ),
                            }
                            for doc in candidates[: top_hits["size"]]
                        ]
                    }
                },
            }
        return {"hits": {"hits": hits}, "aggregations": aggregations}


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
    fake = FakeElasticsearch()
    fake.create(INDEX)
    fake.create(OTHER_INDEX)
    return fake


@pytest.fixture
def es_client(es):
    client = Mock()
    client.client = es
    client.close = AsyncMock()
    with (
        patch("connectors.es.index_watcher.ESClient", return_value=client) as klass,
        patch("connectors.es.index_watcher.VISIBILITY_DELAYS", (0, 0.02, 0.02)),
        patch("connectors.es.index_watcher.SMALLEST_MIN_INTERVAL", 0.01),
    ):
        client.klass = klass
        yield client


@pytest.fixture
def logs():
    return Logs()


def make_watcher(logs, watches=None, **service_config):
    if watches is None:
        watches = [IndexWatch(INDEX, QUERY)]
    return IndexWatcher(
        {"host": "http://nowhere:9200"},
        {"long_poll_min_interval": MIN_INTERVAL, **service_config},
        watches,
        logs,
    )


def later(delay, func, *args, **kwargs):
    async def _run():
        await asyncio.sleep(delay)
        func(*args, **kwargs)

    return asyncio.ensure_future(_run())


async def timed(awaitable):
    started = time.monotonic()
    result = await awaitable
    return result, time.monotonic() - started


def long_polls(es, index=INDEX):
    return [
        request
        for request in es.requests
        if request["index"] == index and request["wait_for_advance"]
    ]


@pytest.mark.asyncio
async def test_returns_when_a_relevant_document_is_written(es, es_client, logs):
    watcher = make_watcher(logs)
    later(0.1, es.write, INDEX, relevant=True)

    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert 0.1 <= waited < 1
    assert es.held == 0
    await watcher.close()


@pytest.mark.asyncio
async def test_returns_after_the_idling_time_without_writes(es, es_client, logs):
    watcher = make_watcher(logs)

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.TIMEOUT
    assert IDLING <= waited < IDLING + 0.5
    assert long_polls(es)[0]["checkpoints"] == [-1]
    assert long_polls(es)[0]["wait_for_index"] is True
    await watcher.close()


@pytest.mark.asyncio
async def test_irrelevant_writes_do_not_wake_up(es, es_client, logs):
    watcher = make_watcher(logs)
    later(0.05, es.write, INDEX, relevant=False)

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.TIMEOUT
    assert waited >= IDLING
    assert len(es.searches) == 1
    await watcher.close()


@pytest.mark.asyncio
async def test_write_between_two_waits_is_noticed_by_the_next_wait(es, es_client, logs):
    watcher = make_watcher(logs)
    assert await watcher.wait(0.1) is WakeUp.TIMEOUT

    es.write(INDEX, relevant=True)
    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert waited < 1
    await watcher.close()


@pytest.mark.asyncio
async def test_documents_written_before_the_first_wait_do_not_wake_up(
    es, es_client, logs
):
    es.write(INDEX, relevant=True)
    watcher = make_watcher(logs)

    assert await watcher.wait(IDLING) is WakeUp.TIMEOUT
    assert es.searches == []
    await watcher.close()


@pytest.mark.asyncio
async def test_waits_for_a_write_to_become_searchable(es, es_client, logs):
    watcher = make_watcher(logs)
    later(0.05, es.write, INDEX, relevant=True, searchable=False)
    later(0.07, es.refresh, INDEX)

    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    assert len(es.searches) == 2
    await watcher.close()


@pytest.mark.asyncio
async def test_gives_up_on_a_write_that_never_becomes_searchable(es, es_client, logs):
    watcher = make_watcher(logs)
    later(0.05, es.write, INDEX, relevant=True, searchable=False)

    assert await watcher.wait(IDLING) is WakeUp.TIMEOUT
    assert len(es.searches) == len(index_watcher.VISIBILITY_DELAYS)
    assert long_polls(es)[-1]["checkpoints"] == [0]
    await watcher.close()


@pytest.mark.asyncio
async def test_relevant_document_behind_a_later_unsearchable_write_wakes_up_once(
    es, es_client, logs
):
    watcher = make_watcher(logs)
    es.write(INDEX)
    assert await watcher.wait(0.1) is WakeUp.TIMEOUT

    es.write(INDEX, relevant=True)
    es.write(INDEX, relevant=False, searchable=False)

    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    assert await watcher.wait(IDLING) is WakeUp.TIMEOUT
    await watcher.close()


@pytest.mark.asyncio
async def test_search_asks_for_writes_above_the_last_seen_checkpoint(
    es, es_client, logs
):
    es.write(INDEX)
    es.write(INDEX)
    watcher = make_watcher(logs)
    later(0.05, es.write, INDEX, relevant=True)

    await watcher.wait(LONG_IDLING)

    search = es.searches[0]
    assert search["query"] == {"range": {"_seq_no": {"gt": 1}}}
    assert search["aggs"] == {"relevant": {"filter": QUERY}}
    assert search["size"] == 1
    await watcher.close()


@pytest.mark.asyncio
async def test_wake_ups_are_at_least_the_minimum_interval_apart(es, es_client, logs):
    watcher = make_watcher(logs, long_poll_min_interval=0.2)
    es.write(INDEX)
    assert await watcher.wait(0.05) is WakeUp.TIMEOUT

    es.write(INDEX, relevant=True)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    first = time.monotonic()
    es.write(INDEX, relevant=True)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    assert time.monotonic() - first >= 0.2
    await watcher.close()


@pytest.mark.asyncio
async def test_idling_time_wins_over_the_minimum_interval(es, es_client, logs):
    watcher = make_watcher(logs, long_poll_min_interval=10)
    later(0.02, es.write, INDEX, relevant=True)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    es.write(INDEX, relevant=True)
    cause, waited = await timed(watcher.wait(0.1))

    assert cause is WakeUp.TIMEOUT
    assert waited < 0.5
    await watcher.close()


@pytest.mark.asyncio
async def test_busy_index_is_asked_once_per_minimum_interval(es, es_client, logs):
    watcher = make_watcher(logs)

    async def _write_all_the_time():
        while True:
            es.write(INDEX, relevant=False)
            await asyncio.sleep(0.005)

    writer = asyncio.ensure_future(_write_all_the_time())
    try:
        cause, waited = await timed(watcher.wait(0.4))
    finally:
        writer.cancel()

    assert cause is WakeUp.TIMEOUT
    assert len(long_polls(es)) <= waited / MIN_INTERVAL + 1
    assert len(es.searches) <= len(long_polls(es)) * len(
        index_watcher.VISIBILITY_DELAYS
    )
    await watcher.close()


@pytest.mark.asyncio
async def test_index_that_stays_busy_is_asked_less_often(es, es_client, logs):
    with patch("connectors.es.index_watcher.BURST", 2):
        watcher = make_watcher(logs)

    async def _write_all_the_time():
        while True:
            es.write(INDEX, relevant=False)
            await asyncio.sleep(0.005)

    writer = asyncio.ensure_future(_write_all_the_time())
    try:
        await watcher.wait(0.5)
    finally:
        writer.cancel()

    sustained = MIN_INTERVAL * index_watcher.BUSY_INTERVAL_FACTOR
    assert len(long_polls(es)) <= 2 + 0.5 / sustained + 1
    await watcher.close()


def test_budget_allows_a_burst_then_refills():
    with patch("connectors.es.index_watcher.time.monotonic") as monotonic:
        monotonic.return_value = 100.0
        budget = _Budget(capacity=2, refill=5)
        assert budget.delay() == 0

        budget.spend()
        assert budget.delay() == 0
        budget.spend()
        assert budget.delay() == 5

        monotonic.return_value = 103.0
        assert budget.delay() == pytest.approx(2)

        monotonic.return_value = 1000.0
        assert budget.delay() == 0
        budget.spend()
        budget.spend()
        assert budget.delay() == 5


@pytest.mark.asyncio
async def test_remembers_checkpoints_per_index(es, es_client, logs):
    es.write(OTHER_INDEX)
    es.write(OTHER_INDEX)
    watcher = make_watcher(
        logs, watches=[IndexWatch(INDEX, QUERY), IndexWatch(OTHER_INDEX, QUERY)]
    )

    assert await watcher.wait(0.1) is WakeUp.TIMEOUT
    es.write(INDEX)
    assert await watcher.wait(0.2) is WakeUp.TIMEOUT
    assert await watcher.wait(0.1) is WakeUp.TIMEOUT

    assert long_polls(es, INDEX)[0]["checkpoints"] == [-1]
    assert long_polls(es, INDEX)[-1]["checkpoints"] == [0]
    assert {tuple(r["checkpoints"]) for r in long_polls(es, OTHER_INDEX)} == {(1,)}
    await watcher.close()


@pytest.mark.asyncio
async def test_any_watched_index_wakes_up(es, es_client, logs):
    watcher = make_watcher(
        logs, watches=[IndexWatch(INDEX, QUERY), IndexWatch(OTHER_INDEX, QUERY)]
    )
    later(0.05, es.write, OTHER_INDEX, relevant=True)

    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    assert es.held == 0
    assert f"{OTHER_INDEX} advanced" in logs.debugs[-1]
    await watcher.close()


@pytest.mark.asyncio
async def test_index_created_during_the_wait_wakes_up(es, es_client, logs):
    es.delete(INDEX)
    watcher = make_watcher(logs)
    later(0.1, es.write, INDEX, relevant=True)

    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert waited < 1
    assert long_polls(es)[0]["checkpoints"] is None
    assert es.searches[0]["query"] == {"range": {"_seq_no": {"gt": -1}}}
    await watcher.close()


@pytest.mark.asyncio
async def test_missing_index_waits_the_idling_time_and_keeps_trying(
    es, es_client, logs
):
    es.delete(INDEX)
    watcher = make_watcher(logs)

    cause, waited = await timed(watcher.wait(IDLING))
    assert cause is WakeUp.TIMEOUT
    assert IDLING <= waited < IDLING + 0.5

    es.write(INDEX, relevant=True)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    assert logs.infos == [f"Long polling is on: waking up on changes in {INDEX}"]
    await watcher.close()


@pytest.mark.asyncio
async def test_recreated_index_resets_the_checkpoints(es, es_client, logs):
    for _ in range(5):
        es.write(INDEX)
    watcher = make_watcher(logs)
    assert await watcher.wait(0.1) is WakeUp.TIMEOUT
    assert long_polls(es)[-1]["checkpoints"] == [4]

    es.delete(INDEX)
    es.create(INDEX)
    es.write(INDEX, relevant=True)

    assert await watcher.wait(0.2) is WakeUp.ADVANCED
    assert es.searches[-1]["query"] == {"range": {"_seq_no": {"gt": -1}}}

    assert await watcher.wait(0.1) is WakeUp.TIMEOUT
    assert long_polls(es)[-1]["checkpoints"] == [0]

    later(0.02, es.write, INDEX, relevant=True)
    cause, waited = await timed(watcher.wait(LONG_IDLING))
    assert cause is WakeUp.ADVANCED
    assert waited < 0.5
    await watcher.close()


@pytest.mark.asyncio
async def test_index_deleted_during_the_wait_falls_back_for_that_round(
    es, es_client, logs
):
    watcher = make_watcher(logs)
    es.errors = [
        None,
        api_error(503, "no_shard_available_action_exception", "No shard available"),
    ]

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert logs.infos == [f"Long polling is on: waking up on changes in {INDEX}"]

    later(0.05, es.write, INDEX, relevant=True)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    await watcher.close()


@pytest.mark.asyncio
async def test_checkpoints_that_stay_the_same_after_a_failover_keep_waiting(
    es, es_client, logs
):
    es.write(INDEX)
    watcher = make_watcher(logs)
    es.errors = [None, api_error(503, reason="primary shard is not active")]
    assert await watcher.wait(0.1) is WakeUp.FALLBACK

    assert await watcher.wait(IDLING) is WakeUp.TIMEOUT
    assert long_polls(es)[-1]["checkpoints"] == [0]
    assert es.searches == []
    await watcher.close()


@pytest.mark.asyncio
async def test_index_with_several_shards_falls_back(es, es_client, logs):
    es.create(INDEX, shards=3)
    watcher = make_watcher(logs)

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert long_polls(es)[0]["checkpoints"] == [-1, -1, -1]
    assert "only supports indices with one shard" in logs.infos[-1]
    await watcher.close()


@pytest.mark.parametrize("status", [400, 401, 403, 404, 405, 410])
@pytest.mark.asyncio
async def test_refused_request_falls_back_and_is_logged_once(
    es, es_client, logs, status
):
    watcher = make_watcher(logs)
    es.errors = [api_error(status, "security_exception", "not for you")]

    cause, waited = await timed(watcher.wait(IDLING))
    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING

    asked = len(es.requests)
    assert await watcher.wait(0.1) is WakeUp.FALLBACK
    assert len(es.requests) == asked

    refusals = [line for line in logs.infos if "Can't long poll" in line]
    assert len(refusals) == 1
    assert f"{INDEX} ({status}: not for you)" in refusals[0]
    assert "fallback" in logs.debugs[-1]
    await watcher.close()


@pytest.mark.asyncio
async def test_refused_request_is_tried_again_later(es, es_client, logs):
    with patch("connectors.es.index_watcher.REPROBE_INTERVAL", 0.15):
        watcher = make_watcher(logs)
        es.errors = [api_error(403), api_error(403)]

        assert await watcher.wait(0.1) is WakeUp.FALLBACK
        assert await watcher.wait(0.1) is WakeUp.FALLBACK
        assert len(es.requests) == 1

        assert await watcher.wait(0.1) is WakeUp.FALLBACK
        assert len(es.requests) == 2
        assert len([line for line in logs.infos if "Can't long poll" in line]) == 1

        await asyncio.sleep(0.15)
        later(0.05, es.write, INDEX, relevant=True)
        assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
        assert logs.infos[-1] == f"Long polling {INDEX} works again"
    await watcher.close()


@pytest.mark.asyncio
async def test_one_refused_index_does_not_stop_the_other(es, es_client, logs):
    es.create(OTHER_INDEX, shards=2)
    watcher = make_watcher(
        logs, watches=[IndexWatch(OTHER_INDEX, QUERY), IndexWatch(INDEX, QUERY)]
    )
    later(0.1, es.write, INDEX, relevant=True)

    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    assert len([line for line in logs.infos if "Can't long poll" in line]) == 1
    await watcher.close()


@pytest.mark.parametrize(
    "error",
    [
        TransportConnectionError("connection refused"),
        ConnectionTimeout("timed out"),
        api_error(429, reason="too many requests"),
        api_error(500, reason="boom"),
        api_error(503, reason="unavailable"),
        asyncio.TimeoutError(),
    ],
)
@pytest.mark.asyncio
async def test_transient_error_falls_back_for_one_round(es, es_client, logs, error):
    watcher = make_watcher(logs)
    es.errors = [error]

    cause, waited = await timed(watcher.wait(IDLING))
    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert len(logs.infos) == 1

    later(0.05, es.write, INDEX, relevant=True)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    await watcher.close()


@pytest.mark.asyncio
async def test_failing_search_falls_back_for_one_round(es, es_client, logs):
    watcher = make_watcher(logs)
    es.search_errors = [TransportConnectionError("connection reset")]
    later(0.05, es.write, INDEX, relevant=True)

    assert await watcher.wait(IDLING) is WakeUp.FALLBACK
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    await watcher.close()


@pytest.mark.asyncio
async def test_requests_are_not_retried_by_the_client(es, es_client, logs):
    watcher = make_watcher(logs)

    await watcher.wait(0.2)

    held = es.options_used[-1]
    assert held["max_retries"] == 0
    assert held["request_timeout"] >= 0.2
    await watcher.close()


@pytest.mark.asyncio
async def test_long_idling_time_is_split_into_held_requests(es, es_client, logs):
    with patch("connectors.es.index_watcher.MAX_HOLD", 0.1):
        watcher = make_watcher(logs, long_poll_min_interval=0.01)

        assert await watcher.wait(0.35) is WakeUp.TIMEOUT

    assert len(long_polls(es)) >= 3
    assert all(int(r["timeout"][:-2]) <= 100 for r in long_polls(es))
    await watcher.close()


@pytest.mark.asyncio
async def test_turned_off_sleeps_without_a_client(es, es_client, logs):
    watcher = make_watcher(logs, long_poll=False)

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert es.requests == []
    es_client.klass.assert_not_called()
    assert logs.infos == [
        "Long polling is off (service.long_poll), sleeping between polls"
    ]
    await watcher.close()
    es_client.close.assert_not_awaited()


@pytest.mark.asyncio
async def test_nothing_to_watch_sleeps(es, es_client, logs):
    watcher = make_watcher(logs, watches=[IndexWatch(INDEX, None)])

    assert await watcher.wait(0.1) is WakeUp.FALLBACK
    assert es.requests == []
    assert "there is no index to watch" in logs.infos[0]
    await watcher.close()


@pytest.mark.asyncio
async def test_zero_idling_returns_without_a_request(es, es_client, logs):
    watcher = make_watcher(logs)

    assert await watcher.wait(0) is WakeUp.TIMEOUT
    assert es.requests == []
    await watcher.close()


@pytest.mark.asyncio
async def test_cancel_ends_a_held_request(es, es_client, logs):
    watcher = make_watcher(logs)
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
    watcher = make_watcher(
        logs, watches=[IndexWatch(INDEX, QUERY), IndexWatch(OTHER_INDEX, QUERY)]
    )
    tasks_before = asyncio.all_tasks()
    waiting = asyncio.ensure_future(watcher.wait(LONG_IDLING))
    await asyncio.sleep(0.1)
    assert es.held == 2

    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting

    assert es.held == 0
    assert asyncio.all_tasks() == tasks_before
    await watcher.close()


@pytest.mark.asyncio
async def test_cancel_during_the_fallback_sleep(es, es_client, logs):
    watcher = make_watcher(logs, long_poll=False)
    waiting = asyncio.ensure_future(watcher.wait(LONG_IDLING))
    await asyncio.sleep(0.05)

    watcher.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting


@pytest.mark.asyncio
async def test_close_is_safe_to_repeat_and_stops_watching(es, es_client, logs):
    watcher = make_watcher(logs)
    await watcher.wait(0.1)

    await watcher.close()
    await watcher.close()

    es_client.close.assert_awaited_once()
    asked = len(es.requests)
    assert await watcher.wait(0.05) is WakeUp.FALLBACK
    assert len(es.requests) == asked


@pytest.mark.asyncio
async def test_logs_the_cause_of_every_wake_up(es, es_client, logs):
    watcher = make_watcher(logs)
    later(0.05, es.write, INDEX, relevant=True)

    await watcher.wait(LONG_IDLING)
    await watcher.wait(0.1)

    assert f"{INDEX} advanced" in logs.debugs[-2]
    assert logs.debugs[-1].endswith("timeout")
    assert logs.infos == [f"Long polling is on: waking up on changes in {INDEX}"]
    await watcher.close()


@pytest.mark.asyncio
async def test_wake_ups_from_different_indices_are_the_minimum_interval_apart(
    es, es_client, logs
):
    watcher = make_watcher(
        logs,
        watches=[IndexWatch(INDEX, QUERY), IndexWatch(OTHER_INDEX, QUERY)],
        long_poll_min_interval=0.2,
    )
    assert await watcher.wait(0.05) is WakeUp.TIMEOUT

    es.write(INDEX, relevant=True)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    first = time.monotonic()
    es.write(OTHER_INDEX, relevant=True)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    assert time.monotonic() - first >= 0.2
    await watcher.close()


@pytest.mark.asyncio
async def test_write_that_becomes_searchable_after_a_wake_up_wakes_up_again(
    es, es_client, logs
):
    watcher = make_watcher(logs)
    assert await watcher.wait(0.05) is WakeUp.TIMEOUT

    es.write(INDEX, relevant=True)
    es.write(INDEX, relevant=True, searchable=False)
    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED

    es.refresh(INDEX)
    cause, waited = await timed(watcher.wait(LONG_IDLING))
    assert cause is WakeUp.ADVANCED
    assert waited < 0.5

    assert await watcher.wait(0.1) is WakeUp.TIMEOUT
    await watcher.close()


@pytest.mark.parametrize(
    "error",
    [
        TransportConnectionError("connection refused"),
        api_error(503, reason="unavailable"),
    ],
)
@pytest.mark.asyncio
async def test_index_recreated_during_an_outage_is_noticed_without_a_held_request(
    es, es_client, logs, error
):
    for _ in range(5):
        es.write(INDEX)
    watcher = make_watcher(logs)
    es.errors = [None, error]
    assert await watcher.wait(0.1) is WakeUp.FALLBACK

    es.delete(INDEX)
    es.write(INDEX, relevant=True)
    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert waited < 0.5
    assert es.searches[-1]["query"] == {"range": {"_seq_no": {"gt": -1}}}
    await watcher.close()


@pytest.mark.asyncio
async def test_index_deleted_during_an_outage_is_waited_for(es, es_client, logs):
    es.write(INDEX)
    watcher = make_watcher(logs)
    es.errors = [None, TransportConnectionError("connection refused")]
    assert await watcher.wait(0.1) is WakeUp.FALLBACK

    es.delete(INDEX)
    later(0.1, es.write, INDEX, relevant=True)

    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    assert long_polls(es)[-1]["checkpoints"] is None
    await watcher.close()


@pytest.mark.asyncio
async def test_writes_during_an_outage_are_noticed(es, es_client, logs):
    es.write(INDEX)
    watcher = make_watcher(logs)
    es.errors = [None, api_error(503, reason="unavailable")]
    assert await watcher.wait(0.1) is WakeUp.FALLBACK

    es.write(INDEX, relevant=True)

    assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    await watcher.close()


@pytest.mark.asyncio
async def test_unexpected_error_is_reported_and_falls_back(es, es_client, logs):
    watcher = make_watcher(logs)
    es.errors = [KeyError("global_checkpoints")]

    cause, waited = await timed(watcher.wait(IDLING))
    assert cause is WakeUp.FALLBACK
    assert waited >= IDLING
    assert logs.warnings == [f"Unexpected error while watching {INDEX}"]
    assert "Can't long poll" in logs.infos[-1]

    asked = len(es.requests)
    assert await watcher.wait(0.1) is WakeUp.FALLBACK
    assert len(es.requests) == asked
    assert len(logs.warnings) == 1
    await watcher.close()


@pytest.mark.asyncio
async def test_minimum_interval_has_a_lower_bound(es, es_client, logs):
    with patch("connectors.es.index_watcher.SMALLEST_MIN_INTERVAL", 0.1):
        watcher = make_watcher(logs, long_poll_min_interval=0)

    async def _write_all_the_time():
        while True:
            es.write(INDEX, relevant=False)
            await asyncio.sleep(0.005)

    writer = asyncio.ensure_future(_write_all_the_time())
    try:
        await watcher.wait(0.35)
    finally:
        writer.cancel()

    assert 2 <= len(long_polls(es)) <= 0.35 / index_watcher.SMALLEST_MIN_INTERVAL + 1
    assert logs.warnings == []
    await watcher.close()


CANDIDATES = {"term": {"service_type": "mongodb"}}


def watch_with_candidates(changed):
    return IndexWatch(
        INDEX, QUERY, candidates=CANDIDATES, source=("flag",), changed=changed
    )


@pytest.mark.asyncio
async def test_candidate_that_changed_wakes_up(es, es_client, logs):
    asked = []

    def changed(hit):
        asked.append(hit)
        return hit["_source"]["flag"]

    watcher = make_watcher(logs, [watch_with_candidates(changed)])
    document = {"_id": "1", "service_type": "mongodb", "flag": True, "other": 1}
    later(0.05, es.write, INDEX, source=document)

    cause, waited = await timed(watcher.wait(LONG_IDLING))

    assert cause is WakeUp.ADVANCED
    assert waited < 1
    assert asked == [{"_id": "1", "_source": {"flag": True}}]
    assert es.searches[0]["aggs"]["candidates"] == {
        "filter": CANDIDATES,
        "aggs": {
            "hits": {
                "top_hits": {
                    "size": index_watcher.MAX_CANDIDATES,
                    "_source": ["flag"],
                }
            }
        },
    }
    await watcher.close()


@pytest.mark.asyncio
async def test_candidates_that_did_not_change_do_not_wake_up(es, es_client, logs):
    watcher = make_watcher(logs, [watch_with_candidates(lambda hit: False)])
    later(0.05, es.write, INDEX, source={"_id": "1", "service_type": "mongodb"})
    later(0.06, es.write, INDEX, source={"_id": "2", "service_type": "mysql"})

    cause, waited = await timed(watcher.wait(IDLING))

    assert cause is WakeUp.TIMEOUT
    assert waited >= IDLING
    await watcher.close()


@pytest.mark.asyncio
async def test_documents_that_are_no_candidates_are_not_asked_about(
    es, es_client, logs
):
    changed = Mock(return_value=True)
    watcher = make_watcher(logs, [watch_with_candidates(changed)])
    later(0.05, es.write, INDEX, source={"_id": "2", "service_type": "mysql"})

    assert await watcher.wait(IDLING) is WakeUp.TIMEOUT
    changed.assert_not_called()
    await watcher.close()


@pytest.mark.asyncio
async def test_more_candidates_than_one_look_takes_wake_up(es, es_client, logs):
    changed = Mock(return_value=False)
    watcher = make_watcher(logs, [watch_with_candidates(changed)])

    def write_two():
        es.write(INDEX, source={"_id": "1", "service_type": "mongodb"})
        es.write(INDEX, source={"_id": "2", "service_type": "mongodb"})

    with patch("connectors.es.index_watcher.MAX_CANDIDATES", 1):
        later(0.05, write_two)
        assert await watcher.wait(LONG_IDLING) is WakeUp.ADVANCED
    await watcher.close()
