#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Harness for live PostgreSQL connector tests: real PostgreSQL, real Elasticsearch, the real connector service.

Every scenario ends with `Connector.oracle()`, which compares each table with the documents of its
stream: missing, resurrected, stale, duplicate and wrong-id documents.
"""

import asyncio
import contextlib
import hashlib
import itertools
import os
import random
import re
import signal
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field

import asyncpg
from elasticsearch import AsyncElasticsearch, Elasticsearch, NotFoundError

HERE = os.path.dirname(os.path.abspath(__file__))
SERVICE_DIR = os.environ.get(
    "PGH_SERVICE_DIR", os.path.abspath(os.path.join(HERE, *[".."] * 5))
)
ES_URL = os.environ.get("PGH_ES", "http://localhost:19500")
# For a secured Elasticsearch: the key of the harness's own requests and the key the services get.
ES_API_KEY = os.environ.get("PGH_ES_API_KEY")
SERVICE_API_KEY = os.environ.get("PGH_SERVICE_API_KEY")
# The services of a run take these URLs in turn, so two services of a scenario talk to two nodes.
SERVICE_ES = itertools.cycle(os.environ.get("PGH_SERVICE_ES", ES_URL).split(","))
INDEX_PREFIX = os.environ.get("PGH_INDEX_PREFIX", "search-")
PG_HOST = "127.0.0.1"
PG_PORT = int(os.environ.get("PGH_PG_PORT", "19517"))
SUPER = ("postgres", "changeme")
CONN_USER = "pghc"
CONN_PASSWORD = "c0nnector"
LOGS = os.environ.get(
    "PGH_LOGS", os.path.join(tempfile.gettempdir(), "postgresql-hardening")
)
os.makedirs(LOGS, exist_ok=True)
# Appended to connector ids and service names, so runs against several servers can share one Elasticsearch.
SUFFIX = os.environ.get("PGH_SUFFIX", "")
# The value of "Deconflicted document ids" of the connectors of a run, unless a scenario sets it.
DECONFLICTED = os.environ.get("PGH_DECONFLICTED", "") == "1"
# For an Elasticsearch with the streaming job endpoints: the harness reads and deletes sync jobs through the `_connector` API too.
JOB_API = os.environ.get("PGH_JOB_API", "") == "1"

started = time.monotonic()
failures = []
rng = random.Random(int(os.environ.get("PGH_SEED", "7")))


def log(message=""):
    print(f"[{time.monotonic() - started:7.1f}s] {message}", flush=True)


def section(title):
    print(f"\n{'=' * 100}\n{title}\n{'=' * 100}", flush=True)


def check(condition, message):
    print(f"{'ok  ' if condition else 'FAIL'} {message}", flush=True)
    if not condition:
        failures.append(message)
    return bool(condition)


def q(name):
    return '"' + name.replace('"', '""') + '"'


def lsn_int(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def object_name(connector_id, cluster_uuid):
    readable = re.sub(r"[^a-z0-9_]", "_", connector_id.lower())[:32]
    cluster, connector = (
        hashlib.sha256(value.encode()).hexdigest()[:8]
        for value in (cluster_uuid, connector_id)
    )
    return f"elastic_{readable}_{cluster}_{connector}"


_cluster_uuids = {}


def cluster_uuid(client):
    """The UUID of the cluster behind an async client, which is part of the name of a slot."""
    urls = tuple(node.base_url for node in client.transport.node_pool.all())
    if urls not in _cluster_uuids:
        with Elasticsearch(
            list(urls), api_key=ES_API_KEY, request_timeout=30
        ) as sync_client:
            _cluster_uuids[urls] = sync_client.info()["cluster_uuid"]
    return _cluster_uuids[urls]


def encode(value):
    """A key value as the released ids have it."""
    return str(value)


# Several URLs separated by commas are the nodes of one cluster.
es = AsyncElasticsearch(ES_URL.split(","), api_key=ES_API_KEY, request_timeout=120)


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


def dsn(database, user=SUPER[0], password=SUPER[1], port=None, host=PG_HOST):
    return f"postgresql://{user}:{password}@{host}:{port or PG_PORT}/{database}"


async def super_conn(database="postgres", port=None):
    return await asyncpg.connect(dsn(database, port=port))


async def fresh_database(name, port=None, owner=CONN_USER):
    """Drops and creates a database owned by the connector role, and returns a superuser pool on it."""
    c = await super_conn(port=port)
    try:
        if not await c.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", CONN_USER):
            # Scenarios that start next to each other on a new server all find no role.
            with contextlib.suppress(
                asyncpg.DuplicateObjectError, asyncpg.UniqueViolationError
            ):
                await c.execute(
                    f"CREATE ROLE {CONN_USER} LOGIN REPLICATION PASSWORD '{CONN_PASSWORD}'"
                )
        for row in await c.fetch(
            "SELECT slot_name, active_pid FROM pg_replication_slots WHERE database = $1",
            name,
        ):
            if row["active_pid"]:
                await c.execute("SELECT pg_terminate_backend($1)", row["active_pid"])
                await asyncio.sleep(0.5)
            try:
                await c.execute("SELECT pg_drop_replication_slot($1)", row["slot_name"])
            except Exception as e:
                log(f"could not drop slot {row['slot_name']}: {e}")
        await c.execute(f"DROP DATABASE IF EXISTS {q(name)} WITH (FORCE)")
        await c.execute(f"CREATE DATABASE {q(name)} OWNER {owner}")
    finally:
        await c.close()
    return await asyncpg.create_pool(dsn(name, port=port), min_size=1, max_size=10)


class Service:
    """One `elastic-ingest` process that serves a list of connector ids."""

    killpoint_script = os.path.join(HERE, "killpoint.py")

    def __init__(
        self,
        name,
        connector_ids,
        es_url=None,
        checkpoint_interval=2,
        idling=2,
        extra="",
        log_level="INFO",
        env=None,
        service_extra="",
        args=(),
        service_type="postgresql",
    ):
        self.name = name
        connector_ids = [cid + SUFFIX for cid in connector_ids]
        self.config = os.path.join(LOGS, f"config-{name}.yml")
        self.log_path = os.path.join(LOGS, f"service-{name}.log")
        self.process = None
        self.env = env
        self.args = list(args)
        # Lines for the `service` section of every service of a run, such as "  long_poll: false".
        service_extra += "".join(
            f"{line}\n"
            for line in os.environ.get("PGH_SERVICE_EXTRA", "").split(";")
            if line
        )
        connectors = "".join(
            f"  - connector_id: {cid}\n    service_type: {service_type}\n"
            for cid in connector_ids
        )
        self.es_url = es_url or next(SERVICE_ES)
        if SERVICE_API_KEY:
            extra = f"  api_key: {SERVICE_API_KEY}\n{extra}"
        with open(self.config, "w") as f:
            f.write(
                f"elasticsearch:\n  host: {self.es_url}\n  bulk:\n    checkpoint:\n      interval: {checkpoint_interval}\n{extra}"
                f"service:\n  idling: {idling}\n  heartbeat: 30\n  job_cleanup_interval: 30\n  log_level: {log_level}\n{service_extra}"
                f"connectors:\n{connectors}"
            )
        open(self.log_path, "w").close()

    def start(self):
        self.log_file = open(self.log_path, "a")
        env = dict(os.environ)
        # A service that does not stop is sent SIGABRT, which then writes the stack of every thread to its log.
        env["PYTHONFAULTHANDLER"] = "1"
        env.update(self.env or {})
        command = [os.path.join(SERVICE_DIR, ".venv/bin/elastic-ingest")]
        if "PGH_CLOCK_OFFSET" in env:
            # The service runs with a clock that is off, see skewed.py.
            command = [
                os.path.join(SERVICE_DIR, ".venv/bin/python"),
                os.path.join(HERE, "skewed.py"),
            ]
        if "PGH_KILL" in env:
            # The service kills itself at a named point, see killpoint.py.
            command = [
                os.path.join(SERVICE_DIR, ".venv/bin/python"),
                self.killpoint_script,
            ]
        self.process = subprocess.Popen(
            [*command, "-c", self.config, *self.args],
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
            cwd=SERVICE_DIR,
            env=env,
            # A scenario that runs in the background has SIGINT ignored, and a service that inherits that loses a SIGINT sent while it starts.
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
        )
        log(f"service {self.name} started, pid {self.process.pid}")
        return self

    def rss_mb(self):
        out = subprocess.run(
            ["ps", "-o", "rss=", "-p", str(self.process.pid)],
            capture_output=True,
            text=True,
        ).stdout.strip()
        return int(out) / 1024 if out else 0

    def alive(self):
        return self.process is not None and self.process.poll() is None

    def kill(self):
        if self.alive():
            self.process.send_signal(signal.SIGKILL)
            self.process.wait()
            log(f"service {self.name} killed with SIGKILL")

    def stop(self, timeout=60):
        if self.alive():
            self.process.send_signal(signal.SIGINT)
            try:
                self.process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.process.send_signal(signal.SIGABRT)
                try:
                    self.process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                log(f"service {self.name} did not stop within {timeout}s, killed")
                return
            log(f"service {self.name} stopped")

    def grep(self, text, since=0):
        with open(self.log_path, errors="replace") as f:
            f.seek(since)
            return [line.rstrip() for line in f if text in line]

    def log_size(self):
        return os.path.getsize(self.log_path)


@dataclass
class Table:
    """A table the oracle can check: `rid` identifies the row whatever its key, `v` is its content."""

    name: str
    key: list
    schema: str = "public"
    rid: str | None = "rid"
    v: str | None = "v"
    # Tables whose rows the connector user can't all see, or that are not synced: (visible predicate SQL)
    where: str | None = None
    # Off for keys whose text in a document id the harness does not rebuild.
    check_id: bool = True

    @property
    def stream(self):
        return f"table:{self.schema}.{self.name}"

    def field(self, column):
        return f"{self.schema}_{self.name}_{column}".lower()

    def sql(self):
        return f"{q(self.schema)}.{q(self.name)}"


@dataclass
class Diff:
    table: str
    rows: int = 0
    docs: int = 0
    missing: list = field(default_factory=list)
    resurrected: list = field(default_factory=list)
    stale: list = field(default_factory=list)
    duplicate: list = field(default_factory=list)
    wrong_id: list = field(default_factory=list)

    @property
    def clean(self):
        return not (
            self.missing
            or self.resurrected
            or self.stale
            or self.duplicate
            or self.wrong_id
        )

    def __str__(self):
        parts = [f"{self.table}: rows {self.rows} docs {self.docs}"]
        for name in ("missing", "resurrected", "stale", "duplicate", "wrong_id"):
            items = getattr(self, name)
            if items:
                parts.append(f"{name} {len(items)} e.g. {items[:3]}")
        return " | ".join(parts)


class Connector:
    service_type = "postgresql"
    source_name = "PostgreSQL"

    def __init__(
        self,
        cid,
        database,
        schema="public",
        tables="*",
        user=CONN_USER,
        password=CONN_PASSWORD,
        port=None,
        host=PG_HOST,
        index=None,
        fetch_size=1000,
        es_client=None,
        **config,
    ):
        cid += SUFFIX
        self.cid = cid
        self.index = index or f"{INDEX_PREFIX}{cid}"
        self.database = database
        self.schema = schema
        self.es = es_client or es
        self.slot = object_name(cid, cluster_uuid(self.es))
        self.values = {
            "host": host,
            "port": port or PG_PORT,
            "username": user,
            "password": password,
            "database": database,
            "schema": schema,
            "tables": tables,
            "fetch_size": fetch_size,
            "retry_count": 3,
            "ssl_enabled": False,
            "ssl_ca": "",
            # The scenarios check the ids of connectors that exist, a connector created today gets the others.
            "deconflicted_ids": DECONFLICTED,
        } | config

    async def api(self, method, path, body=None):
        return await api(method, path, body, client=self.es)

    def doc_id(self, table, key):
        if self.values["deconflicted_ids"]:
            parts = [self.database, self.schema, table.name, *key]
            doc_id = "_".join(
                str(part).replace("%", "%25").replace("_", "%5F").replace(",", "%2C")
                for part in parts
            )
            if len(doc_id.encode()) > 512:
                return f"hash:{hashlib.sha256(doc_id.encode()).hexdigest()}"
            return doc_id
        return f"{self.database}_{self.schema}_{table.name}_" + "_".join(
            encode(value) for value in key
        )

    async def create(self, drop_index=True):
        quiet = self.es.options(ignore_status=404)
        await quiet.delete(index=".elastic-connectors", id=self.cid, refresh=True)
        await quiet.delete_by_query(
            index=".elastic-connectors-sync-jobs",
            query={"term": {"connector.id": self.cid}},
            refresh=True,
            conflicts="proceed",
        )
        if drop_index:
            await quiet.indices.delete(index=self.index)
        await self.api(
            "PUT",
            f"/_connector/{self.cid}",
            {
                "index_name": self.index,
                "name": self.cid,
                "service_type": self.service_type,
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
        await self.api(
            "PUT", f"/_connector/{self.cid}/_configuration", {"values": self.values}
        )
        await wait_for(
            f"{self.cid} to connect", lambda: self._status(("connected",)), timeout
        )

    async def reconfigure(self, **values):
        self.values |= values
        await self.api(
            "PUT", f"/_connector/{self.cid}/_configuration", {"values": values}
        )

    async def _status(self, statuses):
        return (await self.doc())["status"] in statuses

    async def doc(self):
        return await self.api("GET", f"/_connector/{self.cid}")

    async def raw(self):
        return (await self.es.get(index=".elastic-connectors", id=self.cid))["_source"]

    async def update(self, doc):
        # The service writes to the document too.
        await self.es.update(
            index=".elastic-connectors",
            id=self.cid,
            doc=doc,
            refresh=True,
            retry_on_conflict=5,
        )

    async def select(self, streams):
        """`streams`: table -> mode, or table -> (mode, cursor_field). `None` clears the selection."""
        selected = []
        for table, mode in (streams or {}).items():
            cursor = None
            if isinstance(mode, tuple):
                mode, cursor = mode
            entry = {"name": f"table:{self.schema}.{table}", "sync_mode": mode}
            if cursor:
                entry["cursor_field"] = cursor
            selected.append(entry)
        await self.update({"selected_streams": selected})

    async def set_streaming(self, enabled, pause_retention=None):
        """`pause_retention`: seconds a stream that is turned off keeps its position and its slot."""
        streaming = {"enabled": enabled}
        if pause_retention is not None:
            streaming["pause_retention"] = pause_retention
        await self.update({"scheduling": {"streaming": streaming}})

    @property
    def streaming_job_id(self):
        return f"{self.cid}-streaming"

    async def streaming_job(self):
        """The one streaming job of the connector, `None` if it has none."""
        try:
            if JOB_API:
                # The endpoints create a job without these and remove the ones a direct write sets to null.
                return {
                    "position": None,
                    "streams": {},
                    "events": [],
                    "release_at": None,
                    "error": None,
                } | await self.job(self.streaming_job_id)
            return (
                await self.es.get(
                    index=".elastic-connectors-sync-jobs", id=self.streaming_job_id
                )
            )["_source"]
        except NotFoundError:
            return None

    async def delete_streaming_job(self):
        if JOB_API:
            await self.api(
                "DELETE", f"/_connector/_sync_job/{self.streaming_job_id}?force=true"
            )
            return
        await self.es.delete(
            index=".elastic-connectors-sync-jobs",
            id=self.streaming_job_id,
            refresh=True,
        )

    async def health(self):
        return ((await self.streaming_job()) or {}).get("sync_health") or {}

    async def one_streaming_job(self, label):
        """A connector has one streaming job document after any restart, takeover or change."""
        jobs = await self.jobs("streaming")
        check(
            [job["id"] for job in jobs] == [self.streaming_job_id],
            f"{label}: the connector has one streaming job, {self.streaming_job_id} ({[job['id'] for job in jobs]})",
        )

    async def set_rules(self, advanced=None, basic=None):
        """Writes active filtering: advanced rules (a list of {tables, query}) and basic rules."""
        default_rule = {
            "id": "DEFAULT",
            "policy": "include",
            "field": "_",
            "rule": "regex",
            "value": ".*",
            "order": 0,
            "created_at": "2024-01-01T00:00:00Z",
            "updated_at": "2024-01-01T00:00:00Z",
        }
        rules = list(basic or []) + [default_rule]
        filtering = {
            "advanced_snippet": {
                "value": advanced or {},
                "created_at": "2024-01-01T00:00:00Z",
                "updated_at": "2024-01-01T00:00:00Z",
            },
            "rules": rules,
            "validation": {"state": "valid", "errors": []},
        }
        await self.update(
            {
                "filtering": [
                    {"domain": "DEFAULT", "active": filtering, "draft": filtering}
                ]
            }
        )

    async def job(self, job_id):
        return await self.api("GET", f"/_connector/_sync_job/{job_id}")

    async def create_job(self, job_type):
        return (
            await self.api(
                "POST",
                "/_connector/_sync_job",
                {"id": self.cid, "job_type": job_type, "trigger_method": "on_demand"},
            )
        )["id"]

    async def wait_job(
        self, job_id, statuses=("completed", "error", "canceled"), timeout=900
    ):
        async def _done():
            doc = await self.job(job_id)
            return doc if doc["status"] in statuses else None

        return await wait_for(f"job {job_id} to be {statuses}", _done, timeout)

    async def sync(self, job_type="full", expect="completed", timeout=900, quiet=False):
        start = time.monotonic()
        job_id = await self.create_job(job_type)
        doc = await self.wait_job(job_id, timeout=timeout)
        message = f"{self.cid}: {job_type} sync {doc['status']} in {time.monotonic() - start:.1f}s, indexed {doc['indexed_document_count']}, deleted {doc['deleted_document_count']}"
        if doc.get("error"):
            message += f", error: {doc['error'][:600]}"
        log(message)
        if expect is not None:
            check(
                doc["status"] == expect,
                f"{self.cid}: {job_type} sync ended as {expect}"
                + (
                    ""
                    if doc["status"] == expect
                    else f" (was {doc['status']}: {str(doc.get('error'))[:300]})"
                ),
            )
        return doc

    async def jobs(self, job_type=None, statuses=None):
        await self.es.indices.refresh(index=".elastic-connectors-sync-jobs")
        if JOB_API:
            path = f"/_connector/_sync_job?connector_id={self.cid}&size=200"
            if job_type:
                path += f"&job_type={job_type}"
            listed = (await self.api("GET", path))["results"]
            return [
                job for job in listed if statuses is None or job["status"] in statuses
            ]
        filters = [{"term": {"connector.id": self.cid}}]
        if job_type:
            filters.append({"term": {"job_type": job_type}})
        hits = (
            await self.es.search(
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

    async def wait_streaming(self, timeout=120):
        async def _running():
            jobs = await self.jobs("streaming", ("in_progress",))
            return jobs[0] if jobs else None

        # After failed jobs the scheduler waits up to 15 minutes before it creates the next one.
        return await wait_for(
            f"{self.cid}: a streaming job in progress", _running, max(timeout, 960)
        )

    async def start_streaming(self, timeout=120):
        await self.set_streaming(True)
        return await self.wait_streaming(timeout)

    async def stop_streaming(self, timeout=120, pause_retention=0):
        """Turns streaming off. Without a `pause_retention` the job gives up its position and its slot at once."""
        await self.set_streaming(False, pause_retention)

        async def _stopped():
            job = await self.streaming_job()
            return job is None or (
                job["status"] == "canceled"
                and (pause_retention or job.get("release_at") is None)
            )

        await wait_for(f"{self.cid}: the streaming job is stopped", _stopped, timeout)

    async def positions(self):
        """The state of every stream as the next sync continues it: a streamed one at the position of the streaming job."""
        checkpoint = ((await self.doc()).get("sync_cursor") or {}).get(
            "checkpoint"
        ) or {}
        positions = {s["stream"]: s for s in checkpoint.get("streams") or []}
        job = await self.streaming_job() or {}
        position = job.get("position")
        for name, entry in (job.get("streams") or {}).items():
            start = entry.get("start_position") or {}
            if (
                start.get("snapshot") != checkpoint.get("completed_snapshot")
                and name in positions
            ):
                # The job takes the snapshot of the last full sync at its next claim.
                continue
            state = None
            if entry.get("snapshot") == "done":
                state = dict(start["state"])
                if position and position.get("slot") == state.get("slot"):
                    state |= {"lsn": position["lsn"], "timeline": position["timeline"]}
            positions[name] = {"stream": name, "state": state, "complete": True}
        return positions

    async def saved_lsn(self):
        lsns = [
            s["state"]["lsn"]
            for s in (await self.positions()).values()
            if isinstance(s["state"], dict) and s["state"].get("lsn")
        ]
        return min(lsns, key=lsn_int) if lsns else None

    async def slot_name(self):
        """The slot the stored positions belong to, one of the two names of the connector."""
        for stream in (await self.positions()).values():
            if isinstance(stream["state"], dict) and stream["state"].get("slot"):
                return stream["state"]["slot"]
        return self.slot

    async def slot_row(self, pg):
        name = await self.slot_name()
        row = await pg.fetchrow(
            "SELECT confirmed_flush_lsn::text AS confirmed, restart_lsn::text AS restart, wal_status, active, active_pid, "
            "pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END, restart_lsn)::bigint AS retained "
            "FROM pg_replication_slots WHERE slot_name = $1",
            name,
        )
        return dict(row) if row else None

    async def index_docs(self, fields):
        """Every document of the index as (id, stream, {field: value})."""
        try:
            await self.es.indices.refresh(index=self.index)
        except NotFoundError:
            return []
        docs = []
        pit = (await self.es.open_point_in_time(index=self.index, keep_alive="2m"))[
            "id"
        ]
        search_after = None
        try:
            while True:
                page = (
                    await self.es.search(
                        pit={"id": pit, "keep_alive": "2m"},
                        size=5000,
                        sort=["_shard_doc"],
                        search_after=search_after,
                        source_includes=["_sync_stream", *fields],
                    )
                )["hits"]["hits"]
                if not page:
                    break
                for hit in page:
                    docs.append(
                        (hit["_id"], hit["_source"].get("_sync_stream"), hit["_source"])
                    )
                search_after = page[-1]["sort"]
        finally:
            await self.es.close_point_in_time(id=pit)
        return docs

    async def table_count(self, pg, t):
        where = f" WHERE {t.where}" if t.where else ""
        return await pg.fetchval(f"SELECT count(*) FROM {t.sql()}{where}")

    async def table_rows(self, pg, t):
        """Every row of a table with `rid`, `v` as text and its key columns."""
        where = f" WHERE {t.where}" if t.where else ""
        keys = "".join(f", {q(k)}" for k in t.key)
        return await pg.fetch(
            f"SELECT {q(t.rid)} AS rid, {q(t.v)}::text AS v{keys} FROM {t.sql()}{where}"
        )

    async def oracle(self, pg, tables, allow=(), label="", quiet=False):
        """Compares tables with the index. Returns (clean, diffs). `allow` names difference kinds that are expected."""
        fields = set()
        for t in tables:
            fields |= {t.field(t.rid), t.field(t.v)} if t.rid else set()
        docs = await self.index_docs(sorted(fields))
        by_stream = {}
        for doc_id, stream, source in docs:
            by_stream.setdefault(stream, []).append((doc_id, source))
        diffs = []
        known = set()
        for t in tables:
            known.add(t.stream)
            d = Diff(t.name)
            stream_docs = by_stream.get(t.stream, [])
            d.docs = len(stream_docs)
            if t.rid is None:
                d.rows = await self.table_count(pg, t)
                if d.rows > d.docs:
                    d.missing = [f"{d.rows - d.docs} rows"]
                elif d.rows < d.docs:
                    d.resurrected = [f"{d.docs - d.rows} docs"]
                diffs.append(d)
                continue
            rows = await self.table_rows(pg, t)
            d.rows = len(rows)
            expected = {}
            for row in rows:
                doc_id = self.doc_id(t, [row[k] for k in t.key])
                if len(doc_id.encode()) > 512:
                    # The framework hashes ids Elasticsearch would refuse.
                    doc_id = hashlib.md5(doc_id.encode("utf8")).hexdigest()
                expected[row["rid"]] = (doc_id, row["v"])
            shared = set()
            if not self.values["deconflicted_ids"]:
                # Rows whose released ids are equal share a document, and which row it holds depends on the last write.
                by_id = {}
                for rid, (doc_id, _) in expected.items():
                    by_id.setdefault(doc_id, []).append(rid)
                shared = {
                    rid for rids in by_id.values() if len(rids) > 1 for rid in rids
                }
                shared_ids = {doc_id for doc_id, rids in by_id.items() if len(rids) > 1}
                for rid in shared:
                    del expected[rid]
                stream_docs = [d for d in stream_docs if d[0] not in shared_ids]
                if shared and not quiet:
                    log(
                        f"{t.name}: {len(shared)} rows share {len(shared_ids)} released ids and are not compared"
                    )
            seen = {}
            for doc_id, source in stream_docs:
                seen.setdefault(source.get(t.field(t.rid)), []).append(
                    (doc_id, source.get(t.field(t.v)))
                )
            for rid, (doc_id, v) in expected.items():
                found = seen.get(rid)
                if not found:
                    d.missing.append(rid)
                    continue
                if len(found) > 1:
                    d.duplicate.append((rid, [f[0] for f in found]))
                if t.check_id and all(f[0] != doc_id for f in found):
                    d.wrong_id.append((rid, doc_id, found[0][0]))
                current = next((f for f in found if f[0] == doc_id), found[0])
                if (None if current[1] is None else str(current[1])) != v:
                    d.stale.append((rid, v, current[1]))
            for rid, found in seen.items():
                if rid not in expected:
                    d.resurrected.append((rid, [f[0] for f in found]))
            diffs.append(d)
        orphans = {
            stream: len(found)
            for stream, found in by_stream.items()
            if stream not in known
        }
        clean = all(
            all(
                not getattr(d, kind) or kind in allow
                for kind in ("missing", "resurrected", "stale", "duplicate", "wrong_id")
            )
            for d in diffs
        )
        if orphans and "orphans" not in allow:
            clean = False
        if not quiet:
            total_rows = sum(d.rows for d in diffs)
            log(
                f"oracle {label}: {len(tables)} tables, {total_rows} rows, {len(docs)} docs -> {'CLEAN' if clean else 'DIFFERENT'}"
            )
            for d in diffs:
                if not d.clean:
                    print(
                        f"       {'(allowed) ' if all(not getattr(d, k) or k in allow for k in ('missing', 'resurrected', 'stale', 'duplicate', 'wrong_id')) else ''}{d}",
                        flush=True,
                    )
            if orphans:
                print(f"       documents of unknown streams: {orphans}", flush=True)
        return clean, diffs

    async def expect_clean(self, pg, tables, label, allow=(), timeout=0):
        """Asserts the oracle, waiting up to `timeout` seconds for the index to converge (streaming)."""
        start = time.monotonic()
        while True:
            clean, diffs = await self.oracle(
                pg, tables, allow=allow, label=label, quiet=True
            )
            if clean or time.monotonic() - start >= timeout:
                break
            await asyncio.sleep(1)
        if not clean:
            await self.oracle(pg, tables, allow=allow, label=label)
        elapsed = time.monotonic() - start
        rows = sum(d.rows for d in diffs)
        check(
            clean,
            f"{self.cid}: {label}: index equals {self.source_name} ({len(tables)} tables, {rows} rows"
            + (f", converged after {elapsed:.1f}s)" if timeout else ")"),
        )
        return clean, diffs


async def run(main):
    try:
        await main()
    finally:
        await es.close()
    print()
    if failures:
        print(f"FAILED: {len(failures)} checks")
        for failure in failures:
            print(f"  - {failure}")
        sys.exit(1)
    print("ALL CHECKS PASSED")
