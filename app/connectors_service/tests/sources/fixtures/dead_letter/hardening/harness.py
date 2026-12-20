#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Harness for the dead letter data stream: PostgreSQL 17, Elasticsearch 8.19.14 with security, the real service with a connector API key."""

import asyncio
import json
import os
import signal
import subprocess
import sys
import time

import asyncpg
from elasticsearch import AsyncElasticsearch

HERE = os.path.dirname(os.path.abspath(__file__))
SERVICE_DIR = os.environ.get(
    "DLQ_SERVICE_DIR", os.path.abspath(os.path.join(HERE, *[".."] * 5))
)
sys.path.insert(0, SERVICE_DIR)
ES_URL = os.environ.get("DLQ_ES_URL", "http://localhost:19900")
ADMIN = (
    os.environ.get("DLQ_ES_USER", "elastic"),
    os.environ.get("DLQ_ES_PASSWORD", "dlqpass123"),
)
PG_HOST = os.environ.get("DLQ_PG_HOST", "127.0.0.1")
PG_PORT = int(os.environ.get("DLQ_PG_PORT", "19901"))
PG_PASSWORD = os.environ.get("DLQ_PG_PASSWORD", "dlqpass")
PG = f"postgresql://postgres:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}"
LOGS = os.environ.get("DLQ_LOGS", os.path.join(HERE, "logs"))
os.makedirs(LOGS, exist_ok=True)
DLQ_PRIVILEGES = [
    "create_doc",
    "view_index_metadata",
    "create_index",
    "manage_data_stream_lifecycle",
]

es = AsyncElasticsearch(ES_URL, basic_auth=ADMIN, request_timeout=120)
failures = []
started = time.monotonic()


def log(message=""):
    print(f"[{time.monotonic() - started:7.1f}] {message}", flush=True)


def check(condition, message):
    log(("ok   " if condition else "FAIL ") + message)
    if not condition:
        failures.append(message)
    return condition


async def api(method, path, body=None, client=None):
    response = await (client or es).perform_request(
        method,
        path,
        body=body,
        headers={"accept": "application/json", "content-type": "application/json"},
    )
    return response.body


async def wait_for(description, condition, timeout=300, interval=0.5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = await condition()
        if value:
            return value
        await asyncio.sleep(interval)
    msg = f"timed out waiting for {description}"
    raise TimeoutError(msg)


def connector_role(index, dead_letter=None, templates=False, name=None):
    """The role descriptor Kibana and the connectors CLI give the API key of a connector, optionally with what the dead letter data stream needs."""
    role = {
        "cluster": ["monitor", "manage_connector"]
        + (["manage_index_templates"] if templates else []),
        "index": [
            {
                "names": [index, f".search-acl-filter-{index}", ".elastic-connectors*"],
                "privileges": ["all"],
            }
        ],
    }
    if dead_letter:
        role["index"].append({"names": [dead_letter], "privileges": DLQ_PRIVILEGES})
    return {f"{index}-connector-role": role}


async def connector_key(index, dead_letter=None, templates=False):
    response = await es.security.create_api_key(
        name=f"{index}-connector",
        role_descriptors=connector_role(index, dead_letter, templates),
    )
    return response["encoded"]


async def fleet_like_key(index):
    """An API key with what the fleet-server service account of Elasticsearch 9 has on the connector indices."""
    privileges = [
        "read",
        "write",
        "monitor",
        "create_index",
        "auto_configure",
        "maintenance",
        "view_index_metadata",
    ]
    response = await es.security.create_api_key(
        name=f"{index}-fleet-like",
        role_descriptors={
            "fleet-like": {
                "cluster": [
                    "monitor",
                    "manage_own_api_key",
                    "read_fleet_secrets",
                    "manage_connector",
                ],
                "index": [
                    {"names": [".elastic-connectors*"], "privileges": privileges},
                    {
                        "names": ["content-*", ".search-acl-filter-*"],
                        "privileges": privileges,
                    },
                ],
            }
        },
    )
    return response["encoded"]


class Service:
    def __init__(
        self,
        name,
        cid,
        api_key,
        extra_bulk="",
        extra_es="",
        log_level="INFO",
        extra_service="",
    ):
        self.name = name
        self.config = os.path.join(LOGS, f"config-{name}.yml")
        self.log_path = os.path.join(LOGS, f"service-{name}.log")
        self.process = None
        with open(self.config, "w") as f:
            f.write(
                f"elasticsearch:\n  host: {ES_URL}\n  api_key: {api_key}\n{extra_es}  bulk:\n    checkpoint:\n      interval: 2\n{extra_bulk}"
                f"service:\n  idling: 2\n  heartbeat: 30\n  job_cleanup_interval: 30\n  log_level: {log_level}\n{extra_service}"
                f"connectors:\n  - connector_id: {cid}\n    service_type: postgresql\n"
            )
        with open(self.log_path, "w"):
            pass

    def start(self):
        self.log_file = open(self.log_path, "a")
        env = dict(os.environ) | {"ALLOW_ES_VERSION_MISMATCH": "true"}
        self.process = subprocess.Popen(
            [os.path.join(SERVICE_DIR, ".venv/bin/elastic-ingest"), "-c", self.config],
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
            cwd=SERVICE_DIR,
            env=env,
        )
        log(f"service {self.name} started, pid {self.process.pid}")
        return self

    def kill(self):
        if self.process and self.process.poll() is None:
            self.process.send_signal(signal.SIGKILL)
            self.process.wait()
            log(f"service {self.name} killed")

    def stop(self, timeout=60):
        if self.process and self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(timeout)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
            log(f"service {self.name} stopped")

    def grep(self, text):
        with open(self.log_path, errors="replace") as f:
            return [line.rstrip() for line in f if text in line]


class Connector:
    def __init__(self, cid, database, index=None):
        self.cid = cid
        self.index = index or f"search-{cid}"
        self.database = database
        self.stream_name = f"{self.index}-dlq"
        self.values = {
            "host": PG_HOST,
            "port": PG_PORT,
            "username": "postgres",
            "password": PG_PASSWORD,
            "database": database,
            "schema": "public",
            "tables": "*",
            "fetch_size": 1000,
            "retry_count": 3,
            "ssl_enabled": False,
            "ssl_ca": "",
        }

    async def create(self, mappings=None, pipeline=None):
        quiet = es.options(ignore_status=404)
        await quiet.delete(index=".elastic-connectors", id=self.cid, refresh=True)
        await quiet.delete_by_query(
            index=".elastic-connectors-sync-jobs",
            query={"term": {"connector.id": self.cid}},
            refresh=True,
            conflicts="proceed",
        )
        await quiet.indices.delete(index=self.index)
        await remove_dead_letter(self.stream_name)
        if mappings:
            await es.indices.create(index=self.index, mappings=mappings)
        await api(
            "PUT",
            f"/_connector/{self.cid}",
            {"index_name": self.index, "name": self.cid, "service_type": "postgresql"},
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

    async def configure(self, timeout=120):
        await wait_for(
            f"{self.cid} configuration schema",
            lambda: self._status(
                ("needs_configuration", "configured", "connected", "error")
            ),
            timeout,
        )
        await api(
            "PUT", f"/_connector/{self.cid}/_configuration", {"values": self.values}
        )
        await wait_for(
            f"{self.cid} to connect", lambda: self._status(("connected",)), timeout
        )

    async def reconfigure(self, **values):
        """Uses the connector API, as a user or Kibana would."""
        return await api(
            "PUT", f"/_connector/{self.cid}/_configuration", {"values": values}
        )

    async def _status(self, statuses):
        return (await self.doc())["status"] in statuses

    async def doc(self):
        return await api("GET", f"/_connector/{self.cid}")

    async def update(self, doc):
        await es.update(index=".elastic-connectors", id=self.cid, doc=doc, refresh=True)

    async def job(self, job_id):
        return (await es.get(index=".elastic-connectors-sync-jobs", id=job_id))[
            "_source"
        ] | {"id": job_id}

    async def create_job(self, job_type):
        return (
            await api(
                "POST",
                "/_connector/_sync_job",
                {"id": self.cid, "job_type": job_type, "trigger_method": "on_demand"},
            )
        )["id"]

    async def sync(self, job_type="full", expect="completed", timeout=900):
        start = time.monotonic()
        job_id = await self.create_job(job_type)

        async def _done():
            doc = await self.job(job_id)
            return doc if doc["status"] in ("completed", "error", "canceled") else None

        doc = await wait_for(f"job {job_id}", _done, timeout, interval=0.25)
        doc["wall_seconds"] = round(time.monotonic() - start, 2)
        log(
            f"{job_type} sync {doc['status']} in {doc['wall_seconds']}s, indexed {doc.get('indexed_document_count')}, "
            f"rejected {doc.get('rejected_document_count')}, dead letter {doc.get('dead_letter_document_count')} "
            f"failed {doc.get('dead_letter_failed_count')}"
            + (f", error {str(doc.get('error'))[:300]}" if doc.get("error") else "")
        )
        if expect:
            check(doc["status"] == expect, f"{job_type} sync ended as {expect}")
        return doc

    async def jobs(self, job_type=None, statuses=None):
        await es.indices.refresh(index=".elastic-connectors-sync-jobs")
        filters = [{"term": {"connector.id": self.cid}}]
        if job_type:
            filters.append({"term": {"job_type": job_type}})
        hits = (
            await es.search(
                index=".elastic-connectors-sync-jobs",
                size=200,
                query={"bool": {"filter": filters}},
                sort=[{"created_at": "desc"}],
            )
        )["hits"]["hits"]
        return [
            {"id": h["_id"], **h["_source"]}
            for h in hits
            if statuses is None or h["_source"]["status"] in statuses
        ]

    async def select(self, tables, mode="streaming"):
        await self.update(
            {
                "selected_streams": [
                    {"name": f"table:public.{table}", "sync_mode": mode}
                    for table in tables
                ]
            }
        )

    async def start_streaming(self, timeout=180):
        await self.update({"scheduling": {"streaming": {"enabled": True}}})

        async def _running():
            jobs = await self.jobs("streaming", ("in_progress",))
            return jobs[0] if jobs else None

        return await wait_for("a streaming job in progress", _running, timeout)

    async def stop_streaming(self, timeout=120):
        await self.update({"scheduling": {"streaming": {"enabled": False}}})
        for job in await self.jobs(
            "streaming", ("pending", "in_progress", "suspended")
        ):
            try:
                await api("PUT", f"/_connector/_sync_job/{job['id']}/_cancel")
            except Exception as e:
                log(f"cancel {job['id']}: {e}")

        async def _none():
            return not await self.jobs(
                "streaming", ("pending", "in_progress", "canceling")
            )

        await wait_for("no streaming job", _none, timeout)

    async def stream_exists(self):
        found = await es.options(ignore_status=404).indices.get_data_stream(
            name=self.stream_name, expand_wildcards="all"
        )
        return [s["name"] for s in found.get("data_streams", [])]

    async def dead_letters(self, query=None, size=1000):
        await es.options(ignore_status=404).indices.refresh(
            index=self.stream_name, expand_wildcards="all"
        )
        response = await es.options(ignore_status=404).search(
            index=self.stream_name,
            query=query or {"match_all": {}},
            size=size,
            track_total_hits=True,
            sort=[{"@timestamp": "asc"}],
            # Counted exactly: a cardinality aggregation is an estimate above a few thousand values.
            aggs={"keys": {"terms": {"field": "dedupe_key", "size": 65000}}},
        )
        if "hits" not in response:
            return 0, [], 0
        return (
            response["hits"]["total"]["value"],
            [h["_source"] for h in response["hits"]["hits"]],
            len(response["aggregations"]["keys"]["buckets"]),
        )

    async def lifecycle(self):
        found = await es.indices.get_data_stream(
            name=self.stream_name, expand_wildcards="all"
        )
        return found["data_streams"][0].get("lifecycle")


async def fresh_database(name):
    c = await asyncpg.connect(f"{PG}/postgres")
    try:
        for row in await c.fetch(
            "SELECT slot_name, active_pid FROM pg_replication_slots WHERE database = $1",
            name,
        ):
            if row["active_pid"]:
                await c.execute("SELECT pg_terminate_backend($1)", row["active_pid"])
                await asyncio.sleep(0.5)
            await c.execute("SELECT pg_drop_replication_slot($1)", row["slot_name"])
        await c.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await c.execute(f'CREATE DATABASE "{name}"')
    finally:
        await c.close()
    return await asyncpg.create_pool(f"{PG}/{name}", min_size=1, max_size=5)


async def install_template(name):
    """What an administrator does once for a connector whose API key may not manage index templates."""
    from connectors.dead_letter import index_template, template_name

    body = index_template(name)
    body["_meta"] = body.pop("meta")
    await api("PUT", f"/_index_template/{template_name(name)}", body)


async def remove_dead_letter(name):
    from connectors.dead_letter import template_name

    quiet = es.options(ignore_status=404)
    await quiet.indices.delete_data_stream(name=name, expand_wildcards="all")
    await quiet.indices.delete_index_template(name=template_name(name))


async def run(main):
    try:
        await main()
    finally:
        await es.close()
    log(
        "ALL CHECKS PASSED"
        if not failures
        else f"FAILED: {json.dumps(failures, indent=1)}"
    )
    if failures:
        sys.exit(1)
