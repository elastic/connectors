#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Harness for hardening tests of the MongoDB connector against real MongoDB and Elasticsearch.

Every scenario builds on: a MongoDB topology in Docker, one or more connector service processes,
connectors created through the connector API, a writer that changes the collection, and the oracle
`check()` that compares the index with the collection.

Containers and connectors are named `<MDBH_PREFIX>-*`, ports are `MDBH_PORT_BASE` plus an offset below 100.
"""

import base64
import datetime as dt
import decimal
import itertools
import json
import os
import random
import signal
import subprocess
import sys
import threading
import time
import uuid

import bson
from bson import ObjectId
from elasticsearch import ConflictError, Elasticsearch
from pymongo import MongoClient
from pymongo.errors import PyMongoError

HERE = os.path.dirname(os.path.abspath(__file__))
SERVICE_DIR = os.environ.get("MDBH_SERVICE_DIR") or os.path.abspath(
    os.path.join(HERE, *[".."] * 5)
)
# Scenarios that drive the source in process import `connectors` and `tests` from the service directory.
sys.path.insert(0, SERVICE_DIR)
PREFIX = os.environ.get("MDBH_PREFIX", "mdbh")
PORT_BASE = int(os.environ.get("MDBH_PORT_BASE", "19750"))
ES_URL = os.environ.get("MDBH_ES_URL", f"http://localhost:{PORT_BASE}")
# For a secured Elasticsearch: the key of the harness's own requests and the key the services get.
ES_API_KEY = os.environ.get("MDBH_ES_API_KEY")
SERVICE_API_KEY = os.environ.get("MDBH_SERVICE_API_KEY")
# The services of a run take these URLs in turn, so two services of a scenario talk to two nodes.
SERVICE_ES = itertools.cycle(os.environ.get("MDBH_SERVICE_ES", ES_URL).split(","))
INDEX_PREFIX = os.environ.get("MDBH_INDEX_PREFIX", "search-")
IMAGE = os.environ.get("MDBH_MONGO_IMAGE", "mongo:7")
STOCK = bool(os.environ.get("MDBH_STOCK"))
BASE = bool(os.environ.get("MDBH_BASE"))
IDLE_SECONDS = os.environ.get("MDBH_IDLE")
BASE_DIR = os.environ.get("MDBH_BASE_DIR")
WORK = os.environ.get("MDBH_WORK") or HERE
FRAMEWORK_FIELDS = ("id", "_timestamp", "_sync_stream", "_sync_snapshot")
RESULTS = os.path.join(WORK, "results.jsonl")
os.makedirs(os.path.join(WORK, "logs"), exist_ok=True)
os.makedirs(os.path.join(WORK, "run"), exist_ok=True)
if BASE and not BASE_DIR:
    msg = "MDBH_BASE needs MDBH_BASE_DIR, the app/connectors_service directory of the other checkout"
    raise SystemExit(msg)

es = Elasticsearch(
    ES_URL.split(","),
    api_key=ES_API_KEY,
    request_timeout=120,
    retry_on_timeout=True,
    max_retries=5,
)
_started = time.monotonic()


def port(offset):
    return PORT_BASE + offset


def log(message=""):
    print(f"[{time.monotonic() - _started:7.1f}s] {message}", flush=True)


def sh(*args, check=True, timeout=120):
    return subprocess.run(
        args, check=check, capture_output=True, text=True, timeout=timeout
    )


def wait_for(description, condition, timeout=300, interval=0.5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(interval)
    msg = f"timed out after {timeout}s waiting for {description}"
    raise TimeoutError(msg)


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
        f"RESULT {scenario}: {'PASS' if passed else 'FAIL'} {json.dumps(details, default=str)[:600]}"
    )
    return passed


# ---------------------------------------------------------------- MongoDB topologies


def docker_rm(*names):
    sh("docker", "rm", "-f", "-v", *names, check=False)


def mongosh(container, port, script, check=True):
    return sh(
        "docker", "exec", container, "mongosh", "--quiet", "--port", str(port), "--eval", script,
        check=check,
    )  # fmt: skip


def _initiate(container, port, config):
    for _ in range(90):
        r = mongosh(container, port, f"rs.initiate({json.dumps(config)})", check=False)
        if r.returncode == 0 or "already initialized" in (r.stdout + r.stderr):
            return
        time.sleep(1)
    msg = f"replica set on {container}:{port} did not initiate: {r.stdout} {r.stderr}"
    raise RuntimeError(msg)


def _wait_primary(url, timeout=120):
    client = MongoClient(url, serverSelectionTimeoutMS=2000)

    def primary():
        try:
            return client.admin.command("hello").get("isWritablePrimary")
        except PyMongoError:
            return False

    wait_for(f"a primary at {url}", primary, timeout)
    return client


class Topology:
    def __init__(self, name, url, containers, direct=False):
        self.name = name
        self.url = url
        self.containers = containers
        self.direct = direct
        self.client = None

    def connect(self, **kwargs):
        self.client = _wait_primary(self.url)
        if kwargs:
            return MongoClient(self.url, **kwargs)
        return self.client

    def remove(self):
        docker_rm(*self.containers)


def start_single(
    name=f"{PREFIX}-mongo-single", port=PORT_BASE + 10, oplog_mb=None, args=()
):
    """One mongod as a single-member replica set."""
    docker_rm(name)
    cmd = [
        "docker", "run", "-d", "--name", name, "-p", f"127.0.0.1:{port}:{port}", IMAGE,
        "--replSet", "rs0", "--port", str(port), "--bind_ip_all", *args,
    ]  # fmt: skip
    if oplog_mb:
        cmd += ["--oplogSize", str(oplog_mb)]
    sh(*cmd)
    _initiate(
        name, port, {"_id": "rs0", "members": [{"_id": 0, "host": f"localhost:{port}"}]}
    )
    topology = Topology(
        name, f"mongodb://localhost:{port}/?directConnection=true", [name], direct=True
    )
    topology.port = port
    topology.connect()
    return topology


def start_standalone(name=f"{PREFIX}-mongo-standalone", port=PORT_BASE + 15):
    docker_rm(name)
    sh("docker", "run", "-d", "--name", name, "-p", f"127.0.0.1:{port}:{port}", IMAGE, "--port", str(port), "--bind_ip_all")  # fmt: skip
    topology = Topology(
        name, f"mongodb://localhost:{port}/?directConnection=true", [name], direct=True
    )
    wait_for("standalone", lambda: sh("docker", "exec", name, "mongosh", "--quiet", "--port", str(port), "--eval", "db.runCommand({ping:1}).ok", check=False).returncode == 0, 60)  # fmt: skip
    topology.client = MongoClient(topology.url)
    return topology


def _netns(name, ports):
    """A container that only owns the network namespace, so members reach each other and the host reaches them on localhost."""
    docker_rm(name)
    publish = [arg for p in ports for arg in ("-p", f"127.0.0.1:{p}:{p}")]
    sh(
        "docker",
        "run",
        "-d",
        "--name",
        name,
        *publish,
        "--entrypoint",
        "sleep",
        IMAGE,
        "infinity",
    )


def start_rs3(
    prefix=f"{PREFIX}-rs3",
    ports=(PORT_BASE + 11, PORT_BASE + 12, PORT_BASE + 13),
    args=(),
    read_preference=None,
):
    """Three mongod in one network namespace as replica set rs3."""
    names = [f"{prefix}-{i}" for i in range(3)]
    docker_rm(*names)
    _netns(f"{prefix}-net", ports)
    for name, port in zip(names, ports, strict=True):
        sh(
            "docker", "run", "-d", "--name", name, "--network", f"container:{prefix}-net", IMAGE,
            "--replSet", "rs3", "--port", str(port), "--bind_ip_all", *args,
        )  # fmt: skip
    members = [{"_id": i, "host": f"localhost:{p}"} for i, p in enumerate(ports)]
    _initiate(names[0], ports[0], {"_id": "rs3", "members": members})
    hosts = ",".join(f"localhost:{p}" for p in ports)
    url = f"mongodb://{hosts}/?replicaSet=rs3"
    if read_preference:
        url += f"&readPreference={read_preference}"
    topology = Topology(prefix, url, [*names, f"{prefix}-net"])
    topology.members = dict(zip(names, ports, strict=True))
    topology.write_url = f"mongodb://{hosts}/?replicaSet=rs3"
    topology.client = _wait_primary(topology.write_url)
    return topology


def primary_of(topology):
    """(container, port) of the current primary of an rs3 topology."""
    for name, port in topology.members.items():
        try:
            c = MongoClient(
                f"mongodb://localhost:{port}/?directConnection=true",
                serverSelectionTimeoutMS=1500,
            )
            if c.admin.command("hello").get("isWritablePrimary"):
                return name, port
        except PyMongoError:
            continue
    return None


def start_sharded(prefix=f"{PREFIX}-sh", base=PORT_BASE + 20):
    """Config server, two single-member shards and a mongos in one network namespace."""
    cfg, sha, shb, mongos = base, base + 1, base + 2, base + 3
    names = [f"{prefix}-cfg", f"{prefix}-a", f"{prefix}-b", f"{prefix}-mongos"]
    docker_rm(*names)
    _netns(f"{prefix}-net", (cfg, sha, shb, mongos))
    net = f"container:{prefix}-net"
    sh("docker", "run", "-d", "--name", names[0], "--network", net, IMAGE, "--configsvr", "--replSet", "cfg", "--port", str(cfg), "--bind_ip_all")  # fmt: skip
    sh("docker", "run", "-d", "--name", names[1], "--network", net, IMAGE, "--shardsvr", "--replSet", "shA", "--port", str(sha), "--bind_ip_all")  # fmt: skip
    sh("docker", "run", "-d", "--name", names[2], "--network", net, IMAGE, "--shardsvr", "--replSet", "shB", "--port", str(shb), "--bind_ip_all")  # fmt: skip
    _initiate(
        names[0],
        cfg,
        {
            "_id": "cfg",
            "configsvr": True,
            "members": [{"_id": 0, "host": f"localhost:{cfg}"}],
        },
    )
    _initiate(
        names[1],
        sha,
        {"_id": "shA", "members": [{"_id": 0, "host": f"localhost:{sha}"}]},
    )
    _initiate(
        names[2],
        shb,
        {"_id": "shB", "members": [{"_id": 0, "host": f"localhost:{shb}"}]},
    )
    _wait_primary(f"mongodb://localhost:{cfg}/?directConnection=true")
    _wait_primary(f"mongodb://localhost:{sha}/?directConnection=true")
    _wait_primary(f"mongodb://localhost:{shb}/?directConnection=true")
    sh("docker", "run", "-d", "--name", names[3], "--network", net, "--entrypoint", "mongos", IMAGE, "--configdb", f"cfg/localhost:{cfg}", "--port", str(mongos), "--bind_ip_all")  # fmt: skip
    url = f"mongodb://localhost:{mongos}/"
    client = MongoClient(url, serverSelectionTimeoutMS=2000)

    def up():
        try:
            return client.admin.command("ping")["ok"]
        except PyMongoError:
            return False

    wait_for("mongos", up, 120)
    client.admin.command("addShard", f"shA/localhost:{sha}")
    client.admin.command("addShard", f"shB/localhost:{shb}")
    topology = Topology(prefix, url, [*names, f"{prefix}-net"])
    topology.client = client
    topology.shards = {"shA": (names[1], sha), "shB": (names[2], shb)}
    return topology


# ---------------------------------------------------------------- connector service


class Service:
    """One `elastic-ingest` process serving the given connector ids."""

    def __init__(
        self,
        name,
        connector_ids,
        idling=3,
        checkpoint_interval=3,
        log_level="INFO",
        bulk=None,
        service=None,
        es_url=None,
        env=None,
        patch=None,
    ):
        self.name = name
        # Python statements run in the service process before it starts, to shorten constants a test can't wait for.
        self.patch = patch
        self.config = os.path.join(WORK, "run", f"{name}.yml")
        self.log_path = os.path.join(WORK, "logs", f"{name}.log")
        self.process = None
        self.env = env or {}
        bulk_options = {"checkpoint": {"interval": checkpoint_interval}, **(bulk or {})}
        service_options = {
            "idling": idling,
            "heartbeat": 30,
            "job_cleanup_interval": 30,
            "log_level": log_level,
            **(service or {}),
        }
        if os.environ.get("MDBH_LONG_POLL") == "0":
            service_options["long_poll"] = False
        if IDLE_SECONDS:
            # The idle job cleanup fails the job of a killed worker after 5 minutes, a ladder of kills can't wait that long.
            service_options["idle_job_timeout"] = int(IDLE_SECONDS)
        elasticsearch = {"host": es_url or next(SERVICE_ES), "bulk": bulk_options}
        if SERVICE_API_KEY:
            elasticsearch["api_key"] = SERVICE_API_KEY
        config = {
            "elasticsearch": elasticsearch,
            "service": service_options,
            "connectors": [
                {"connector_id": c, "service_type": "mongodb"} for c in connector_ids
            ],
        }
        with open(self.config, "w") as f:
            json.dump(config, f, indent=1)  # JSON is YAML

    def start(self, truncate_log=False):
        self.log_file = open(self.log_path, "w" if truncate_log else "a")
        if BASE:
            code = "; ".join(
                [p for p in (self.patch, os.environ.get("MDBH_PATCH")) if p]
                + ["from connectors.service_cli import main; main()"]
            )
            command = [
                os.path.join(SERVICE_DIR, ".venv/bin/python"),
                "-c",
                code,
                "-c",
                self.config,
            ]
            cwd = BASE_DIR
        else:
            command = [
                os.path.join(SERVICE_DIR, ".venv/bin/elastic-ingest"),
                "-c",
                self.config,
            ]
            patches = [self.patch, os.environ.get("MDBH_PATCH")]
            patches = [p for p in patches if p]
            if patches:
                code = (
                    "import sys; "
                    + "; ".join(patches)
                    + "; from connectors.service_cli import main; sys.argv[0]='elastic-ingest'; main()"
                )
                command = [
                    os.path.join(SERVICE_DIR, ".venv/bin/python"),
                    "-c",
                    code,
                    "-c",
                    self.config,
                ]
            cwd = SERVICE_DIR
        self.process = subprocess.Popen(
            command,
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
            cwd=cwd,
            env={**os.environ, **self.env},
        )
        return self

    @property
    def pid(self):
        return self.process.pid if self.process else None

    def alive(self):
        return self.process is not None and self.process.poll() is None

    def kill(self):
        if not self.alive():
            log(
                f"service {self.name}: process {self.pid} is not alive at kill, exit code {self.process.returncode if self.process else None}"
            )
        else:
            self.process.send_signal(signal.SIGKILL)
            self.process.wait()
        left = subprocess.run(
            f"ps -axww -o pid,command | grep '{self.config}' | grep -v grep | cut -c1-40",
            shell=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        if left:
            log(f"service {self.name}: still running after kill: {left}")

    def pause(self):
        self.process.send_signal(signal.SIGSTOP)

    def resume(self):
        self.process.send_signal(signal.SIGCONT)

    def stop(self, timeout=90):
        if self.alive():
            self.process.send_signal(signal.SIGINT)
            try:
                self.process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
                return False
        return True

    def rss_mb(self):
        r = sh("ps", "-o", "rss=", "-p", str(self.pid), check=False)
        return int(r.stdout.strip() or 0) / 1024

    def log_count(self, text):
        with open(self.log_path, errors="replace") as f:
            return f.read().count(text)

    def log_grep(self, text, limit=5):
        with open(self.log_path, errors="replace") as f:
            return [line.rstrip()[:400] for line in f if text in line][-limit:]


# ---------------------------------------------------------------- connectors


def api(method, path, body=None, ignore=()):
    client = es.options(ignore_status=list(ignore)) if ignore else es
    for attempt in range(6):
        try:
            return client.perform_request(
                method, path, body=body,
                headers={"accept": "application/json", "content-type": "application/json"},
            ).body  # fmt: skip
        except ConflictError:
            # The connector API updates a document the service writes at the same time.
            if attempt == 5:
                raise
            time.sleep(0.5)


class Conn:
    def __init__(self, connector_id, topology, database, collection):
        self.id = connector_id
        self.index = f"{INDEX_PREFIX}{connector_id}"
        self.topology = topology
        self.database = database
        self.collection_name = collection
        self.stream = f"{database}.{collection}"

    @property
    def coll(self):
        return self.topology.client[self.database][self.collection_name]

    def reset(self):
        """Removes the connector, its jobs and its index, and creates the connector again."""
        for attempt in range(6):
            try:
                api(
                    "DELETE",
                    f"/_connector/{self.id}?delete_sync_jobs=true",
                    ignore=(404,),
                )
                break
            except Exception as e:  # a job document written at the same moment conflicts with the delete
                if attempt == 5:
                    raise
                log(f"retrying delete of {self.id}: {str(e)[:100]}")
                time.sleep(2)
        es.options(ignore_status=404).indices.delete(index=self.index)
        # The delete of the jobs skips one that a service writes at that moment, and a connector with the same id would take it over.
        for _ in range(20):
            if not self.delete_streaming_job():
                break
            time.sleep(0.5)
        api(
            "PUT",
            f"/_connector/{self.id}",
            {"index_name": self.index, "name": self.id, "service_type": "mongodb"},
        )

    def configure(self, wait=True, streaming=False, **values):
        """`streaming` turns streaming on before the first full sync, which is the one the stream starts from."""
        if streaming:
            self.set_keep_alive(True)
        wait_for(
            f"{self.id} configuration schema",
            lambda: self.doc()["status"] == "needs_configuration",
            300,
        )
        api(
            "PUT", f"/_connector/{self.id}/_configuration",
            {"values": {"host": self.topology.url, "database": self.database, "collection": self.collection_name, "direct_connection": self.topology.direct, **values}},
        )  # fmt: skip
        if wait:
            self.wait_connected()

    def wait_connected(self):
        wait_for(
            f"{self.id} to connect", lambda: self.doc()["status"] == "connected", 300
        )

    def doc(self):
        return api("GET", f"/_connector/{self.id}")

    @property
    def streaming_job_id(self):
        return f"{self.id}-streaming"

    def job(self, job_id):
        if STOCK and job_id == self.streaming_job_id:
            # A stock Elasticsearch does not know the streaming job type in its sync job API.
            hit = es.get(index=".elastic-connectors-sync-jobs", id=job_id)
            return {"id": hit["_id"], **hit["_source"]}
        return api("GET", f"/_connector/_sync_job/{job_id}")

    def delete_streaming_job(self):
        """Deletes the streaming job document, through the sync job API where Elasticsearch has the streaming job type. Returns whether there was one."""
        if STOCK:
            gone = es.options(ignore_status=404).delete(
                index=".elastic-connectors-sync-jobs",
                id=self.streaming_job_id,
                refresh=True,
            )
            return gone.get("result") != "not_found"
        gone = api(
            "DELETE",
            f"/_connector/_sync_job/{self.streaming_job_id}?force=true",
            ignore=(404,),
        )
        es.indices.refresh(
            index=".elastic-connectors-sync-jobs", expand_wildcards="all"
        )
        return gone.get("acknowledged") is True

    def streaming_job(self):
        """The streaming job document, `None` while the scheduler has not created it."""
        if not STOCK:
            job = api(
                "GET", f"/_connector/_sync_job/{self.streaming_job_id}", ignore=(404,)
            )
            return job if job.get("id") else None
        hit = es.options(ignore_status=404).get(
            index=".elastic-connectors-sync-jobs", id=self.streaming_job_id
        )
        return {"id": hit["_id"], **hit["_source"]} if hit.get("found") else None

    def jobs(self, job_type=None, size=100):
        if STOCK:
            # A stock Elasticsearch does not know the streaming job type in its sync job API.
            filters = [{"term": {"connector.id": self.id}}]
            if job_type:
                filters.append({"term": {"job_type": job_type}})
            es.indices.refresh(
                index=".elastic-connectors-sync-jobs", expand_wildcards="all"
            )
            hits = es.search(
                index=".elastic-connectors-sync-jobs",
                query={"bool": {"filter": filters}},
                size=size,
                sort=[{"created_at": "desc"}],
            )["hits"]["hits"]
            return [{"id": hit["_id"], **hit["_source"]} for hit in hits]
        path = f"/_connector/_sync_job?connector_id={self.id}&size={size}"
        if job_type:
            path += f"&job_type={job_type}"
        return api("GET", path)["results"]

    def create_job(self, job_type):
        if job_type == "streaming":
            # A connector has one streaming job, which the scheduler creates when streaming is on.
            self.set_keep_alive(True)
            wait_for(f"the streaming job of {self.id}", self.streaming_job, 120)
            return self.streaming_job_id
        return api(
            "POST",
            "/_connector/_sync_job",
            {"id": self.id, "job_type": job_type, "trigger_method": "on_demand"},
        )["id"]

    def wait_job(self, job_id, statuses, timeout=600):
        return wait_for(
            f"job {job_id} of {self.id} to be {statuses}",
            lambda: (lambda j: j if j["status"] in statuses else None)(
                self.job(job_id)
            ),
            timeout,
        )

    def full_sync(self, timeout=900, expect=("completed",)):
        job_id = self.create_job("full")
        job = self.wait_job(job_id, ("completed", "error", "canceled"), timeout)
        if job["status"] not in expect:
            msg = f"full sync of {self.id} ended {job['status']}: {job.get('error')}"
            raise AssertionError(msg)
        return job

    def start_streaming(self, timeout=180):
        """Turns streaming on and waits until the job runs or failed again."""
        before = self.streaming_job() or {}
        failures = (before.get("restart") or {}).get("count") or 0
        was_failed = before.get("status") == "error"
        job_id = self.create_job("streaming")

        def started():
            job = self.streaming_job()
            if job["status"] == "in_progress":
                return job
            if job["status"] == "error" and (
                not was_failed
                or ((job.get("restart") or {}).get("count") or 0) > failures
            ):
                return job
            return None

        wait_for(f"the streaming job of {self.id} to run or fail", started, timeout)
        return job_id

    def cancel(self, job_id):
        api("PUT", f"/_connector/_sync_job/{job_id}/_cancel")

    def position(self):
        cursor = self.doc().get("sync_cursor") or {}
        return (cursor.get("checkpoint") or {}).get("streams")

    def select(self, sync_mode="streaming"):
        es.update(
            index=".elastic-connectors",
            id=self.id,
            doc={"selected_streams": [{"name": self.stream, "sync_mode": sync_mode}]},
            refresh=True,
            retry_on_conflict=8,
        )

    def set_keep_alive(self, enabled=True):
        es.update(
            index=".elastic-connectors",
            id=self.id,
            doc={"scheduling": {"streaming": {"enabled": enabled}}},
            refresh=True,
            # The service writes the connector document at the same time.
            retry_on_conflict=8,
        )

    def set_filtering(self, advanced=None, rules=None):
        """Writes active filtering directly, the way Kibana ends up storing it."""
        default_rule = {"id": "DEFAULT", "policy": "include", "field": "_", "rule": "regex", "value": ".*", "order": 0,
                        "created_at": "2024-01-01T00:00:00Z", "updated_at": "2024-01-01T00:00:00Z"}  # fmt: skip
        body = {
            "advanced_snippet": {
                "value": advanced or {},
                "created_at": "2024-01-01T00:00:00Z",
                "updated_at": "2024-01-01T00:00:00Z",
            },
            "rules": [*(rules or []), default_rule],
            "validation": {"state": "valid", "errors": []},
        }
        es.update(
            index=".elastic-connectors",
            id=self.id,
            doc={"filtering": [{"domain": "DEFAULT", "active": body, "draft": body}]},
            refresh=True,
            retry_on_conflict=8,
        )


# ---------------------------------------------------------------- oracle


def expected_id(value):
    """The Elasticsearch `_id` the connector gives a document, written independently of the connector."""
    import hashlib

    text = _expected_typed_id(value)
    encoded = text.encode()
    if len(encoded) > 512:
        return "hash:" + hashlib.sha256(encoded).hexdigest()
    return text


def _expected_typed_id(value):
    import re

    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, bson.code.Code):
        return "javascript:" + _extjson(value)
    if isinstance(value, str):
        tags = "string int long double decimal bool null date uuid objectId symbol undefined bson object array binData timestamp regex javascript minKey maxKey dbPointer hash".split()
        if (
            value == ""
            or re.fullmatch(r"[0-9a-f]{24}", value)
            or any(value.startswith(t + ":") for t in tags)
        ):
            return "string:" + value
        return value
    if value is True or value is False:
        return "bool:true" if value else "bool:false"
    if isinstance(value, int):
        return f"int:{int(value)}"
    if isinstance(value, float):
        return "double:" + repr(value)
    if isinstance(value, bson.Decimal128):
        return "decimal:" + str(value)
    if value is None:
        return "null:"
    if isinstance(value, dt.datetime):
        return f"date:{bson.datetime_ms._datetime_to_millis(value)}"
    if isinstance(value, bson.datetime_ms.DatetimeMS):
        return f"date:{int(value)}"
    if isinstance(value, uuid.UUID):
        return f"uuid:{value}"
    if isinstance(value, bson.Binary) and value.subtype == 4:
        return f"uuid:{uuid.UUID(bytes=bytes(value))}"
    for types, tag in (
        (dict, "object"),
        ((bson.Binary, bytes), "binData"),
        (bson.Timestamp, "timestamp"),
        (bson.MinKey, "minKey"),
        (bson.MaxKey, "maxKey"),
    ):
        if isinstance(value, types):
            return f"{tag}:" + _extjson(value)
    raise ValueError(f"no expected id for {value!r}")


def _extjson(value):
    from bson import json_util

    return json_util.dumps(
        value,
        json_options=json_util.JSONOptions(
            json_mode=json_util.JSONMode.CANONICAL,
            uuid_representation=4,
            datetime_conversion=bson.codec_options.DatetimeConversion.DATETIME_AUTO,
        ),
        separators=(",", ":"),
        ensure_ascii=False,
    )


def canon(value):
    """An independent rendering of a MongoDB value as the JSON the index should hold."""
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, bson.Decimal128):
        return float(value.to_decimal())
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (bytes, bson.Binary)):
        return base64.b64encode(value).decode()
    if isinstance(value, bson.datetime_ms.DatetimeMS):
        return int(value)
    if isinstance(value, dict):
        return {k: canon(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [canon(v) for v in value]
    return value


def canon_clamped(value):
    """Like `canon` for the default date handling: a date outside the years 1 to 9999 is the nearest date."""
    if isinstance(value, bson.datetime_ms.DatetimeMS):
        return "0001-01-01T00:00:00" if int(value) < 0 else "9999-12-31T23:59:59.999000"
    if isinstance(value, dict):
        return {k: canon_clamped(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [canon_clamped(v) for v in value]
    return canon(value)


def mongo_state(coll, id_of=None, query=None, canon_of=None):
    """id -> list of canonical contents. More than one entry means several documents map to one id."""
    id_of = id_of or expected_id
    docs = {}
    for doc in coll.find(query or {}):
        doc_id = id_of(doc.pop("_id"))
        docs.setdefault(doc_id, []).append((canon_of or canon)(doc))
    return docs


def index_state(index):
    docs = {}
    if not es.indices.exists(index=index):
        return docs
    es.indices.refresh(index=index)
    pit = es.open_point_in_time(index=index, keep_alive="5m")["id"]
    search_after = None
    try:
        while True:
            page = es.search(
                pit={"id": pit, "keep_alive": "5m"}, size=5000, sort=["_shard_doc"],
                search_after=search_after, query={"match_all": {}},
            )["hits"]["hits"]  # fmt: skip
            if not page:
                break
            for hit in page:
                docs[hit["_id"]] = {
                    k: v for k, v in hit["_source"].items() if k not in FRAMEWORK_FIELDS
                }
            search_after = page[-1]["sort"]
    finally:
        es.close_point_in_time(id=pit)
    return docs


class Diff:
    def __init__(self, source, index):
        self.source_count = sum(len(v) for v in source.values())
        self.index_count = len(index)
        self.missing = sorted(source.keys() - index.keys(), key=str)
        self.resurrected = sorted(index.keys() - source.keys(), key=str)
        self.duplicate = sorted((k for k, v in source.items() if len(v) > 1), key=str)
        self.stale = sorted(
            (
                k
                for k in source.keys() & index.keys()
                if len(source[k]) == 1 and source[k][0] != index[k]
            ),
            key=str,
        )

    @property
    def ok(self):
        return not (self.missing or self.resurrected or self.stale or self.duplicate)

    def summary(self):
        return {
            "mongo": self.source_count, "index": self.index_count, "missing": len(self.missing),
            "resurrected": len(self.resurrected), "stale": len(self.stale), "duplicate": len(self.duplicate),
        }  # fmt: skip

    def __str__(self):
        s = self.summary()
        text = " ".join(f"{k} {v}" for k, v in s.items())
        samples = {
            k: getattr(self, k)[:3]
            for k in ("missing", "resurrected", "stale", "duplicate")
            if getattr(self, k)
        }
        return f"{text} -> {'CONVERGED' if self.ok else 'DIFFERENT ' + json.dumps(samples, default=str)[:300]}"


def check(conn, id_of=None, query=None):
    return Diff(mongo_state(conn.coll, id_of, query), index_state(conn.index))


def wait_converged(conn, timeout=120, id_of=None, query=None, label=""):
    """Polls the oracle until the index equals the collection. Returns the last diff either way."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            diff = check(conn, id_of, query)
        except PyMongoError as e:
            log(f"oracle could not read MongoDB: {e}")
            diff = None
        if diff is not None and diff.ok:
            log(f"{conn.id} {label}: {diff}")
            return diff
        if time.monotonic() > deadline:
            log(f"{conn.id} {label}: {diff}")
            return diff
        time.sleep(1)


# ---------------------------------------------------------------- workload


class Writer(threading.Thread):
    """Applies random inserts, updates, replaces and deletes until stopped. Survives failovers."""

    def __init__(self, coll, rate=200, seed=1, mix=(4, 4, 1, 2), payload=0, keep=5000):
        super().__init__(daemon=True)
        self.coll = coll
        self.rate = rate
        self.rng = random.Random(seed)
        self.mix = mix
        self.payload = payload
        self.keep = keep
        self.ids = []
        self.applied = {
            "insert": 0,
            "update": 0,
            "replace": 0,
            "delete": 0,
            "errors": 0,
        }
        self._stop_event = threading.Event()
        self.seq = 0

    def new_doc(self):
        self.seq += 1
        doc = {
            "_id": ObjectId(),
            "name": f"doc {self.seq}",
            "v": 0,
            "tags": [f"t{self.seq % 7}"],
            "nested": {"n": self.seq},
        }
        if self.payload:
            doc["pad"] = "x" * self.payload
        return doc

    def step(self):
        op = self.rng.choices(("insert", "update", "replace", "delete"), self.mix)[0]
        if op == "insert" or len(self.ids) < 10:
            doc = self.new_doc()
            self.coll.insert_one(doc)
            self.ids.append(doc["_id"])
            op = "insert"
        else:
            i = self.rng.randrange(len(self.ids))
            if op == "update":
                self.coll.update_one(
                    {"_id": self.ids[i]},
                    {"$inc": {"v": 1}, "$set": {"name": f"upd {self.seq}"}},
                )
            elif op == "replace":
                self.seq += 1
                self.coll.replace_one(
                    {"_id": self.ids[i]},
                    {"name": f"rep {self.seq}", "v": -1, "replaced": True},
                )
            else:
                self.ids[i], self.ids[-1] = self.ids[-1], self.ids[i]
                self.coll.delete_one({"_id": self.ids.pop()})
        self.applied[op] += 1

    def run(self):
        interval = 1 / self.rate if self.rate else 0
        next_at = time.monotonic()
        while not self._stop_event.is_set():
            try:
                self.step()
            except PyMongoError:
                self.applied["errors"] += 1
                time.sleep(0.2)
            if len(self.ids) > self.keep:
                self.mix = (2, 4, 1, 4)
            elif len(self.ids) < self.keep // 2:
                self.mix = (4, 4, 1, 2)
            next_at += interval
            delay = next_at - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            else:
                next_at = time.monotonic()

    def stop(self):
        self._stop_event.set()
        self.join(timeout=30)
        return self.applied

    @property
    def total(self):
        return sum(v for k, v in self.applied.items() if k != "errors")


def seed(coll, count, payload=0, batch=5000):
    docs = []
    for i in range(count):
        doc = {
            "_id": ObjectId(),
            "name": f"seed {i}",
            "v": 0,
            "tags": [f"t{i % 7}"],
            "nested": {"n": i},
        }
        if payload:
            doc["pad"] = "x" * payload
        docs.append(doc)
        if len(docs) >= batch:
            coll.insert_many(docs, ordered=False)
            docs = []
    if docs:
        coll.insert_many(docs, ordered=False)


def cleanup_es(prefix=PREFIX):
    """Removes every connector, job and index of the harness."""
    for c in api("GET", "/_connector?size=1000", ignore=(404,)).get("results", []):
        if c["id"].startswith(prefix):
            api("DELETE", f"/_connector/{c['id']}?delete_sync_jobs=true", ignore=(404,))
    # Elasticsearch refuses a wildcard in a delete by default.
    for index in es.indices.get(
        index=f"{INDEX_PREFIX}{prefix}*", expand_wildcards="all"
    ):
        es.options(ignore_status=404).indices.delete(index=index)


# ---------------------------------------------------------------- fleet of connectors under load


class Fleet:
    """Several connectors, each on its own collection with its own writer, served by the same services."""

    def __init__(
        self,
        prefix,
        topology,
        database,
        count=4,
        seed_docs=3000,
        rate=150,
        payload=0,
        write_topology=None,
    ):
        self.conns = [
            Conn(f"{prefix}-{i}", topology, database, f"c{i}") for i in range(count)
        ]
        self.seed_docs = seed_docs
        self.rate = rate
        self.payload = payload
        self.writers = []
        self.write_client = (write_topology or topology).client
        self.round = 0

    @property
    def ids(self):
        return [c.id for c in self.conns]

    def wcoll(self, conn):
        return self.write_client[conn.database][conn.collection_name]

    def reset(self):
        for conn in self.conns:
            conn.reset()
            self.wcoll(conn).drop()
            seed(self.wcoll(conn), self.seed_docs, self.payload)

    def setup(self, keep_alive=True, full_timeout=900, **config):
        for conn in self.conns:
            conn.configure(wait=False, **config)
        for conn in self.conns:
            conn.wait_connected()
        if keep_alive:
            # A stream starts from the first full sync that completes while streaming is on.
            for conn in self.conns:
                conn.set_keep_alive(True)
        jobs = {conn.id: conn.create_job("full") for conn in self.conns}
        for conn in self.conns:
            job = conn.wait_job(jobs[conn.id], ("completed", "error"), full_timeout)
            assert job["status"] == "completed", (
                f"{conn.id}: initial full sync {job['status']} {job.get('error')}"
            )
        if keep_alive:
            self.wait_streaming()

    def wait_streaming(self, timeout=240):
        for conn in self.conns:
            wait_for(
                f"{conn.id} streaming",
                lambda c=conn: [
                    j for j in c.jobs("streaming") if j["status"] == "in_progress"
                ],
                timeout,
            )

    def start_writers(self):
        self.round += 1
        self.writers = []
        for n, conn in enumerate(self.conns):
            writer = Writer(
                self.wcoll(conn),
                rate=self.rate,
                seed=self.round * 100 + n,
                payload=self.payload,
            )
            writer.ids = [d["_id"] for d in self.wcoll(conn).find({}, {"_id": 1})]
            writer.start()
            self.writers.append(writer)

    def stop_writers(self):
        applied = [w.stop() for w in self.writers]
        self.writers = []
        return {k: sum(a[k] for a in applied) for k in applied[0]} if applied else {}

    def streaming_errors(self):
        """Streaming jobs that ended in error, per connector."""
        return {
            c.id: [
                (j["id"], (j.get("error") or "")[:160])
                for j in c.jobs("streaming")
                if j["status"] == "error"
            ]
            for c in self.conns
        }

    def converge(self, timeout=240, label=""):
        """Waits for every connector to converge, returns (all ok, summaries, seconds)."""
        started = time.monotonic()
        diffs = {}
        deadline = started + timeout
        for conn in self.conns:
            diffs[conn.id] = wait_converged(
                conn, max(deadline - time.monotonic(), 1), label=label
            )
        ok = all(d is not None and d.ok for d in diffs.values())
        return (
            ok,
            {k: (d.summary() if d else None) for k, d in diffs.items()},
            round(time.monotonic() - started, 1),
        )


# ---------------------------------------------------------------- scale helpers


class BulkWriter(threading.Thread):
    """Applies `rate` operations per second in ordered bulk writes of mixed inserts, updates and deletes."""

    def __init__(self, coll, rate, seed=1, batch=500, id_pool=200_000):
        super().__init__(daemon=True)
        self.coll = coll
        self.rate = rate
        self.batch = min(batch, max(rate // 4, 1))
        self.rng = random.Random(seed)
        self.ids = []
        self.id_pool = id_pool
        self.applied = 0
        self.errors = 0
        self.behind = 0.0
        self._stop_event = threading.Event()

    def run(self):
        from pymongo import DeleteOne, InsertOne, UpdateOne

        interval = self.batch / self.rate
        next_at = time.monotonic()
        seq = 0
        while not self._stop_event.is_set():
            ops = []
            for _ in range(self.batch):
                seq += 1
                roll = self.rng.random()
                if roll < 0.4 or len(self.ids) < 1000:
                    doc_id = ObjectId()
                    self.ids.append(doc_id)
                    ops.append(
                        InsertOne(
                            {
                                "_id": doc_id,
                                "name": f"w {seq}",
                                "v": 0,
                                "tags": ["a"],
                                "nested": {"n": seq},
                            }
                        )
                    )
                elif roll < 0.8 or len(self.ids) < self.id_pool:
                    ops.append(
                        UpdateOne(
                            {"_id": self.rng.choice(self.ids)}, {"$inc": {"v": 1}}
                        )
                    )
                else:
                    i = self.rng.randrange(len(self.ids))
                    self.ids[i], self.ids[-1] = self.ids[-1], self.ids[i]
                    ops.append(DeleteOne({"_id": self.ids.pop()}))
            try:
                self.coll.bulk_write(ops, ordered=True)
                self.applied += len(ops)
            except PyMongoError:
                self.errors += 1
                time.sleep(0.2)
            next_at += interval
            delay = next_at - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            else:
                self.behind = -delay
                next_at = time.monotonic()

    def stop(self):
        self._stop_event.set()
        self.join(timeout=60)
        return self.applied


def check_sorted(conn, fields=("name", "v")):
    """Oracle for collections that do not fit in memory: merges both sides in id order. ObjectId ids only."""
    es.indices.refresh(index=conn.index)
    pit = es.open_point_in_time(index=conn.index, keep_alive="10m")["id"]

    def index_docs():
        search_after = None
        while True:
            page = es.search(pit={"id": pit, "keep_alive": "10m"}, size=10000, sort=[{"id": "asc"}], search_after=search_after,
                             source=list(fields), track_total_hits=False)["hits"]["hits"]  # fmt: skip
            if not page:
                return
            for hit in page:
                yield hit["_id"], tuple(hit["_source"].get(f) for f in fields)
            search_after = page[-1]["sort"]

    def mongo_docs():
        for doc in conn.coll.find({}, dict.fromkeys(fields, 1)).sort("_id", 1):
            yield str(doc["_id"]), tuple(doc.get(f) for f in fields)

    counts = {"mongo": 0, "index": 0, "missing": 0, "resurrected": 0, "stale": 0}
    samples = {}
    a, b = mongo_docs(), index_docs()
    x, y = next(a, None), next(b, None)
    try:
        while x is not None or y is not None:
            if y is None or (x is not None and x[0] < y[0]):
                counts["mongo"] += 1
                counts["missing"] += 1
                samples.setdefault("missing", x[0])
                x = next(a, None)
            elif x is None or y[0] < x[0]:
                counts["index"] += 1
                counts["resurrected"] += 1
                samples.setdefault("resurrected", y[0])
                y = next(b, None)
            else:
                counts["mongo"] += 1
                counts["index"] += 1
                if x[1] != y[1]:
                    counts["stale"] += 1
                    samples.setdefault("stale", (x[0], x[1], y[1]))
                x, y = next(a, None), next(b, None)
    finally:
        es.close_point_in_time(id=pit)
    counts["ok"] = not (counts["missing"] or counts["resurrected"] or counts["stale"])
    if samples:
        counts["samples"] = samples
    return counts
