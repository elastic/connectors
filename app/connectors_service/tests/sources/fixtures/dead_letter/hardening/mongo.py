#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""MongoDB as the source of the dead letter scenarios: topologies and the oracle of the MongoDB harness, Elasticsearch and API keys of this one."""

import asyncio
import datetime as dt
import importlib.util
import json
import os

import harness as dlq
from elasticsearch import Elasticsearch
from elasticsearch.helpers import async_scan
from harness import ADMIN, ES_URL, HERE, LOGS, Connector, Service, api, es, log

os.environ.setdefault("MDBH_WORK", LOGS)
os.environ.setdefault("MDBH_ES_URL", ES_URL)
os.environ.setdefault("MDBH_STOCK", "1")
_spec = importlib.util.spec_from_file_location(
    "mongodb_harness",
    os.path.join(HERE, "..", "..", "mongodb", "hardening", "harness.py"),
)
mh = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mh)
# The oracle of the MongoDB harness reads the index through the client of its module.
mh.es = Elasticsearch(ES_URL, basic_auth=ADMIN, request_timeout=120)

MAPPINGS = {"properties": {"n": {"type": "long"}}}
FRAMEWORK_FIELDS = (
    *mh.FRAMEWORK_FIELDS,
    "_extract_binary_content",
    "_reduce_whitespace",
    "_run_ml_inference",
)
RESULTS = os.path.join(LOGS, "results.jsonl")
STREAMING_ENDED = ("canceled", "error")


def record(scenario, passed, **details):
    entry = {
        "at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "scenario": scenario,
        "passed": bool(passed),
        **details,
    }
    with open(RESULTS, "a") as f:
        f.write(json.dumps(entry, default=str) + "\n")
    log(
        f"RESULT {scenario}: {'PASS' if passed else 'FAIL'} {json.dumps(details, default=str)[:900]}"
    )
    if not passed:
        dlq.failures.append(scenario)
    return passed


def good(i, version=0):
    return {"_id": i, "name": f"doc {i}", "n": i + version, "v": version}


def bad(i, version=0):
    return {"_id": i, "name": f"doc {i}", "n": f"bad-{i}", "v": version}


def es_id(i):
    return mh.expected_id(i)


def body(doc):
    return mh.canon({k: v for k, v in doc.items() if k != "_id"})


class MongoService(Service):
    def __init__(self, name, cid, api_key, **kwargs):
        super().__init__(name, cid, api_key, **kwargs)
        with open(self.config) as f:
            config = f.read()
        with open(self.config, "w") as f:
            f.write(config.replace("service_type: postgresql", "service_type: mongodb"))


class MongoConnector(Connector):
    def __init__(self, cid, topology, database, collection):
        super().__init__(cid, database)
        self.topology = topology
        self.collection_name = collection
        self.stream = f"{database}.{collection}"
        self.streaming_job_id = f"{cid}-streaming"
        self.values = {
            "host": topology.url,
            "database": database,
            "collection": collection,
            "direct_connection": topology.direct,
        }

    @property
    def coll(self):
        return self.topology.client[self.database][self.collection_name]

    async def create(self, mappings=None, pipeline=None):
        quiet = es.options(ignore_status=404)
        await quiet.delete(index=".elastic-connectors", id=self.cid, refresh=True)
        await quiet.delete_by_query(
            index=".elastic-connectors-sync-jobs",
            query={"term": {"connector.id": self.cid}},
            refresh=True,
            conflicts="proceed",
        )
        await quiet.delete(
            index=".elastic-connectors-sync-jobs",
            id=self.streaming_job_id,
            refresh=True,
        )
        await quiet.indices.delete(index=self.index)
        await dlq.remove_dead_letter(self.stream_name)
        if mappings:
            await es.indices.create(index=self.index, mappings=mappings)
        await api(
            "PUT",
            f"/_connector/{self.cid}",
            {"index_name": self.index, "name": self.cid, "service_type": "mongodb"},
        )
        await api(
            "PUT",
            f"/_connector/{self.cid}/_pipeline",
            {
                "pipeline": {
                    "name": pipeline or "dlq-noop",
                    "extract_binary_content": False,
                    "reduce_whitespace": False,
                    "run_ml_inference": False,
                }
            },
        )

    async def select(self, mode="streaming"):
        await self.update(
            {"selected_streams": [{"name": self.stream, "sync_mode": mode}]}
        )

    async def enable_streaming(self, enabled=True):
        await self.update({"scheduling": {"streaming": {"enabled": enabled}}})

    async def streaming_job(self):
        hit = await es.options(ignore_status=404).get(
            index=".elastic-connectors-sync-jobs", id=self.streaming_job_id
        )
        return hit["_source"] | {"id": hit["_id"]} if hit.get("found") else None

    async def wait_streaming(self, statuses=("in_progress",), timeout=180):
        async def _reached():
            job = await self.streaming_job()
            return job if job and job["status"] in statuses else None

        return await dlq.wait_for(
            f"the streaming job of {self.cid} to be {statuses}", _reached, timeout
        )

    async def stop_streaming(self, timeout=120):
        await self.enable_streaming(False)
        try:
            return await self.wait_streaming(STREAMING_ENDED, timeout)
        except TimeoutError:
            job = await self.streaming_job()
            log(f"the streaming job is still {job and job['status']}")
            return job

    async def entries(self, sync_job_id=None, source=None):
        """Every entry of the data stream, of one job when given."""
        if not await self.stream_exists():
            return []
        await es.indices.refresh(index=self.stream_name, expand_wildcards="all")
        query = (
            {"term": {"sync_job_id": sync_job_id}} if sync_job_id else {"match_all": {}}
        )
        search = {"query": query}
        if source:
            search["_source"] = source
        return [
            hit["_source"]
            async for hit in async_scan(
                es, index=self.stream_name, query=search, size=2000
            )
        ]

    async def index_docs(self):
        found = await asyncio.to_thread(mh.index_state, self.index)
        return {
            key: {k: v for k, v in doc.items() if k not in FRAMEWORK_FIELDS}
            for key, doc in found.items()
        }

    async def mongo_docs(self):
        """Elasticsearch id -> the document as the index should hold it."""
        found = await asyncio.to_thread(lambda: list(self.coll.find({})))
        return {es_id(doc["_id"]): body(doc) for doc in found}


def compare(expected, index):
    """`expected` and `index` map an Elasticsearch id to a document."""
    missing = sorted(expected.keys() - index.keys())
    extra = sorted(index.keys() - expected.keys())
    different = sorted(
        k for k in expected.keys() & index.keys() if expected[k] != index[k]
    )
    return {
        "expected": len(expected),
        "index": len(index),
        "missing": len(missing),
        "extra": len(extra),
        "different": len(different),
        "samples": {
            name: ids[:5]
            for name, ids in (
                ("missing", missing),
                ("extra", extra),
                ("different", different),
            )
            if ids
        },
    }


def equal(diff):
    return not (diff["missing"] or diff["extra"] or diff["different"])


async def converged(expected_of, c, timeout=240):
    """Polls until the index equals what `expected_of()` returns. Returns the last comparison either way."""
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        diff = compare(await expected_of(), await c.index_docs())
        if equal(diff) or asyncio.get_running_loop().time() > deadline:
            return diff
        await asyncio.sleep(2)


def start_mongo(name, offset):
    return mh.start_single(f"{mh.PREFIX}-mongo-{name}", mh.port(offset))


def counters(job):
    return {
        key: job.get(key)
        for key in (
            "status",
            "generation",
            "indexed_document_count",
            "deleted_document_count",
            "rejected_document_count",
            "dead_letter_data_stream",
            "dead_letter_document_count",
            "dead_letter_failed_count",
            "dead_letter_withheld_count",
            "dead_letter_error",
        )
        if key in job
    }


class Workload:
    """Changes with a known outcome: every document is changed once, so a change that is read again is the same change."""

    def __init__(self, c, seed):
        self.c = c
        self.next_id = 1
        self.untouched = []
        self.index = {}
        self.rejected = {}
        docs = [good(i) for i in range(1, seed + 1)]
        self.next_id = seed + 1
        c.coll.insert_many(docs)
        for doc in docs:
            self.untouched.append(doc["_id"])
            self.index[es_id(doc["_id"])] = body(doc)

    def seed_rejected(self, count):
        docs = [bad(self._new()) for _ in range(count)]
        self.c.coll.insert_many(docs)
        return {es_id(d["_id"]): body(d) for d in docs}

    def _new(self):
        self.next_id += 1
        return self.next_id - 1

    def batch(
        self, bad_inserts=70, good_inserts=20, bad_updates=5, updates=5, deletes=2
    ):
        """Applies one batch and returns how many of its changes Elasticsearch rejects."""
        coll = self.c.coll
        docs = [bad(self._new()) for _ in range(bad_inserts)]
        fine = [good(self._new()) for _ in range(good_inserts)]
        coll.insert_many(docs + fine)
        for doc in docs:
            self.rejected[es_id(doc["_id"])] = body(doc)
        for doc in fine:
            self.index[es_id(doc["_id"])] = body(doc)
        for _ in range(bad_updates):
            i = self.untouched.pop()
            doc = bad(i, 1)
            coll.update_one({"_id": i}, {"$set": {"n": doc["n"], "v": 1}})
            # The index keeps the version before a rejected change.
            self.rejected[es_id(i)] = body(doc)
        for _ in range(updates):
            i = self.untouched.pop()
            doc = good(i, 1)
            coll.update_one({"_id": i}, {"$set": {"n": doc["n"], "v": 1}})
            self.index[es_id(i)] = body(doc)
        for _ in range(deletes):
            i = self.untouched.pop()
            coll.delete_one({"_id": i})
            del self.index[es_id(i)]
        return bad_inserts + bad_updates

    async def expected(self):
        return self.index


async def accounted(c, workload, repeated=()):
    """The entries of the streaming job against the rejected changes of the workload.

    `repeated` are documents that were rejected before the stream started: a stream starts at the last write before its full sync and reads that one again.
    """
    entries = await c.entries(
        c.streaming_job_id,
        source=["document_id", "dedupe_key", "operation", "write_epoch", "document"],
    )
    keys = {}
    for entry in entries:
        keys.setdefault(entry["document_id"], set()).add(entry.get("dedupe_key"))
    wrong_document = [
        entry["document_id"]
        for entry in entries
        if entry["document_id"] in workload.rejected
        and {
            k: v
            for k, v in (entry.get("document") or {}).items()
            if k not in FRAMEWORK_FIELDS
        }
        != workload.rejected[entry["document_id"]]
    ]
    return {
        "rejected_changes": len(workload.rejected),
        "entries": len(entries),
        "documents_with_entry": len(keys),
        "dedupe_keys": len(
            {k for i, v in keys.items() if i in workload.rejected for k in v}
        ),
        "repeated": sorted(keys.keys() & set(repeated)),
        "without_entry": sorted(workload.rejected.keys() - keys.keys()),
        "unexpected": sorted(keys.keys() - workload.rejected.keys() - set(repeated)),
        "several_keys": sorted(k for k, v in keys.items() if len(v) > 1),
        "wrong_document": sorted(set(wrong_document)),
        "operations": sorted({str(e.get("operation")) for e in entries}),
        "write_epochs": sorted(
            {e.get("write_epoch") for e in entries if e.get("write_epoch") is not None}
        ),
    }


def brief(state, limit=5):
    return {
        k: (
            v[:limit]
            if isinstance(v, list) and k not in ("operations", "write_epochs")
            else v
        )
        for k, v in state.items()
    } | {
        f"{k}_count": len(state[k])
        for k in ("without_entry", "unexpected", "several_keys", "wrong_document")
    }
