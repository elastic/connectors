#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Lag reported by the streaming syncs of PostgreSQL, MySQL and SQL Server.

    python f3_sql_lag.py <postgresql|mysql|mssql>

Full sync, streaming, then the `sync_health` of the job while the table is idle, while rows are
written, and while the server is frozen. A probe row measures how long a write takes to be searchable.
"""

import json
import os
import subprocess
import sys
import time

import harness as h

JOBS = ".elastic-connectors-sync-jobs"
CONNECTORS = ".elastic-connectors"
PASSWORD = "Passw0rd!x"

SOURCES = {
    "postgresql": {
        "port": h.port(15),
        "run": [
            "-e",
            f"POSTGRES_PASSWORD={PASSWORD}",
            "-e",
            "POSTGRES_DB=shop",
            "-p",
            f"127.0.0.1:{h.port(15)}:5432",
            "postgres:17",
            "-c",
            "wal_level=logical",
        ],
        "sql": lambda name, statement: [
            "docker",
            "exec",
            name,
            "psql",
            "-U",
            "postgres",
            "-d",
            "shop",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            statement,
        ],
        "ready": "SELECT 1",
        "setup": ["CREATE TABLE orders (id int PRIMARY KEY, name text)"],
        "values": {
            "host": "localhost",
            "port": h.port(15),
            "username": "postgres",
            "password": PASSWORD,
            "database": "shop",
            "schema": "public",
            "tables": "orders",
            "ssl_enabled": False,
        },
    },
    "mysql": {
        "port": h.port(16),
        "run": [
            "-e",
            f"MYSQL_ROOT_PASSWORD={PASSWORD}",
            "-e",
            "MYSQL_DATABASE=shop",
            "-p",
            f"127.0.0.1:{h.port(16)}:3306",
            "mysql:8.4",
        ],
        "sql": lambda name, statement: [
            "docker",
            "exec",
            name,
            "mysql",
            "-uroot",
            f"-p{PASSWORD}",
            "shop",
            "-e",
            statement,
        ],
        "ready": "SELECT 1",
        "setup": ["CREATE TABLE orders (id int PRIMARY KEY, name varchar(200))"],
        "values": {
            "host": "localhost",
            "port": h.port(16),
            "user": "root",
            "password": PASSWORD,
            "database": "shop",
            "tables": "orders",
            "ssl_enabled": False,
        },
    },
    "mssql": {
        "port": h.port(17),
        "run": [
            "--platform",
            "linux/amd64",
            "-e",
            "ACCEPT_EULA=Y",
            "-e",
            f"MSSQL_SA_PASSWORD={PASSWORD}",
            "-e",
            "MSSQL_AGENT_ENABLED=true",
            "-p",
            f"127.0.0.1:{h.port(17)}:1433",
            "mcr.microsoft.com/mssql/server:2022-latest",
        ],
        "sql": lambda name, statement: [
            "docker",
            "exec",
            name,
            "/opt/mssql-tools18/bin/sqlcmd",
            "-C",
            "-S",
            "localhost",
            "-U",
            "sa",
            "-P",
            PASSWORD,
            "-b",
            *(
                []
                if statement in ("SELECT 1", "CREATE DATABASE shop")
                else ["-d", "shop"]
            ),
            "-Q",
            statement,
        ],
        "ready": "SELECT 1",
        "setup": [
            "CREATE DATABASE shop",
            "EXEC sys.sp_cdc_enable_db",
            "CREATE TABLE dbo.orders (id int PRIMARY KEY, name nvarchar(200))",
            "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', @role_name = NULL",
        ],
        "values": {
            "host": "localhost",
            "port": h.port(17),
            "username": "sa",
            "password": PASSWORD,
            "database": "shop",
            "schema": "dbo",
            "tables": "orders",
            "ssl_enabled": False,
            "validate_host": False,
        },
    },
}


def health(doc):
    return doc.get("sync_health") or {}


def main():
    kind = sys.argv[1]
    source = SOURCES[kind]
    container = f"{h.PREFIX}-{kind}"
    connector_id = f"{h.PREFIX}-f3-{kind}"
    index = f"search-{connector_id}"

    def sql(statement, check=True):
        return h.sh(*source["sql"](container, statement), check=check)

    h.docker_rm(container)
    h.sh("docker", "run", "-d", "--name", container, *source["run"])
    h.wait_for(
        f"{kind} to answer",
        lambda: sql(source["ready"], check=False).returncode == 0,
        420,
        3,
    )
    time.sleep(5)
    for statement in source["setup"]:
        h.wait_for(
            statement[:40],
            lambda s=statement: sql(s, check=False).returncode == 0,
            120,
            3,
        )
    for start in range(0, 200, 50):
        rows = ", ".join(f"({i}, 'seed {i}')" for i in range(start, start + 50))
        sql(f"INSERT INTO orders (id, name) VALUES {rows}")

    h.api("DELETE", f"/_connector/{connector_id}?delete_sync_jobs=true", ignore=(404,))
    h.es.options(ignore_status=404).indices.delete(index=index)
    h.api(
        "PUT",
        f"/_connector/{connector_id}",
        {"index_name": index, "name": connector_id, "service_type": kind},
    )
    config = os.path.join(h.WORK, "run", f"f3-{kind}.yml")
    with open(config, "w") as f:
        json.dump({
            "elasticsearch": {"host": h.ES_URL, "bulk": {"checkpoint": {"interval": 1}}},
            "service": {"idling": 2, "heartbeat": 30, "log_level": "INFO", "streaming_lag_warning_threshold": 15},
            "connectors": [{"connector_id": connector_id, "service_type": kind}],
        }, f)  # fmt: skip
    log_path = os.path.join(h.WORK, "logs", f"f3-{kind}.log")
    service = subprocess.Popen(
        [os.path.join(h.SERVICE_DIR, ".venv/bin/elastic-ingest"), "-c", config],
        stdout=open(log_path, "w"), stderr=subprocess.STDOUT, cwd=h.SERVICE_DIR, env={**os.environ},
    )  # fmt: skip
    conn = h.Conn(connector_id, None, None, None)
    try:
        h.wait_for(
            "configuration schema",
            lambda: conn.doc()["status"] == "needs_configuration",
            300,
        )
        h.api(
            "PUT",
            f"/_connector/{connector_id}/_configuration",
            {"values": source["values"]},
        )
        conn.wait_connected()
        stream = {
            "postgresql": "table:public.orders",
            "mysql": "table:orders",
            "mssql": "table:dbo.orders",
        }[kind]
        h.es.update(
            index=CONNECTORS,
            id=connector_id,
            doc={"selected_streams": [{"name": stream, "sync_mode": "streaming"}]},
            refresh=True,
        )
        full = conn.wait_job(
            conn.create_job("full"), ("completed", "error", "canceled"), 600
        )
        assert full["status"] == "completed", full.get("error")
        conn.set_keep_alive(True)
        job_id = h.wait_for(
            "a streaming job",
            lambda: [j for j in conn.jobs("streaming") if j["status"] == "in_progress"],
            240,
        )[0]["id"]

        def job_health():
            return health(h.es.get(index=JOBS, id=job_id)["_source"])

        def sample(seconds, every=1.0, work=None):
            rows = []
            until = time.monotonic() + seconds
            while time.monotonic() < until:
                if work:
                    work()
                rows.append(job_health())
                time.sleep(every)
            lag = [
                r.get("lag_seconds") for r in rows if r.get("lag_seconds") is not None
            ]
            return {"samples": len(rows), "with_lag": len(lag), "min": min(lag, default=None), "max": max(lag, default=None),
                    "issues": sorted({i for r in rows for i in r.get("issues") or []})}  # fmt: skip

        time.sleep(15)
        idle = sample(30)
        h.record(
            f"f3.{kind}.idle",
            idle["max"] is not None and idle["max"] < 15 and not idle["issues"],
            **idle,
        )

        counter = [1000]

        def write():
            for _ in range(5):
                counter[0] += 1
                sql(
                    f"INSERT INTO orders (id, name) VALUES ({counter[0]}, 'row {counter[0]}')"
                )

        busy = sample(30, work=write)
        h.record(
            f"f3.{kind}.writing",
            busy["max"] is not None and busy["max"] < 15,
            written=counter[0] - 1000,
            **busy,
        )

        # How long a write takes to be searchable, next to the lag the job reports.
        latencies = []
        for n in range(5):
            token = f"probe-{n}-{int(time.time())}"
            counter[0] += 1
            started = time.monotonic()
            sql(f"INSERT INTO orders (id, name) VALUES ({counter[0]}, '{token}')")

            def found(token=token):
                h.es.indices.refresh(index=index)
                return h.es.count(
                    index=index, query={"query_string": {"query": f'"{token}"'}}
                )["count"]

            h.wait_for("the probe row", found, 60, 0.1)
            latencies.append(round(time.monotonic() - started, 2))
            time.sleep(2)
        h.record(
            f"f3.{kind}.probe",
            max(latencies) < 15,
            seconds_until_searchable=latencies,
            reported=job_health().get("lag_seconds"),
        )

        h.sh("docker", "pause", container)
        frozen = sample(40, every=2)
        h.sh("docker", "unpause", container)
        time.sleep(25)
        after = sample(15)
        h.record(
            f"f3.{kind}.frozen", frozen["max"] is not None and frozen["max"] > 15 and bool(frozen["issues"]) and not after["issues"],
            frozen=frozen, after=after, connector=health(h.es.get(index=CONNECTORS, id=connector_id)["_source"]).get("status"),
            jobs=[j["status"] for j in conn.jobs("streaming")],
        )  # fmt: skip
    finally:
        service.send_signal(2)
        try:
            service.wait(timeout=60)
        except subprocess.TimeoutExpired:
            service.kill()
        h.sh("docker", "unpause", container, check=False)
        h.docker_rm(container)


if __name__ == "__main__":
    main()
