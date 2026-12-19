#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Smoke run of the streaming syncs of MySQL and SQL Server through the service.

    python f5_sql_smoke.py <mysql|mssql>

Full sync, then inserts, updates, deletes and a rolled-back transaction while streaming, a clean stop and a
SIGKILL of the service with writes while it is down. After every step the index has to equal the table.
"""

import json
import os
import subprocess
import sys
import time

import harness as h
from f3_sql_lag import SOURCES

CONNECTORS = ".elastic-connectors"
STREAMS = {"mysql": "table:orders", "mssql": "table:dbo.orders"}
BEGIN = {"mysql": "START TRANSACTION", "mssql": "BEGIN TRANSACTION"}


def main():
    kind = sys.argv[1]
    source = SOURCES[kind]
    container = f"{h.PREFIX}-{kind}"
    connector_id = f"{h.PREFIX}-f5-{kind}"
    index = f"search-{connector_id}"

    def sql(statement, check=True):
        return h.sh(*source["sql"](container, statement), check=check)

    def rows():
        if kind == "mysql":
            out = sql("SELECT id, name FROM orders ORDER BY id").stdout
            lines = out.splitlines()[1:]
            return {int(line.split("\t")[0]): line.split("\t")[1] for line in lines}
        query = "SET NOCOUNT ON; SELECT id, name FROM orders"
        command = source["sql"](container, query)[:-2]
        out = h.sh(*command, "-h", "-1", "-W", "-s", "|", "-Q", query).stdout
        return {
            int(line.split("|")[0]): line.split("|")[1]
            for line in out.splitlines()
            if "|" in line
        }

    def documents():
        h.es.indices.refresh(index=index)
        found = {}
        hits = h.es.search(index=index, size=10000, query={"match_all": {}})
        for hit in hits["hits"]["hits"]:
            # The framework field `id` replaces the column of that name, so the key is read from the document id.
            key = int(hit["_id"].rsplit("_", 1)[1])
            name = next(
                v
                for k, v in hit["_source"].items()
                if k == "name" or k.endswith("_name")
            )
            found.setdefault(key, []).append(name)
        return found

    def difference():
        expected, found = rows(), documents()
        return {
            "rows": len(expected),
            "documents": sum(len(v) for v in found.values()),
            "missing": sorted(set(expected) - set(found))[:5],
            "extra": sorted(set(found) - set(expected))[:5],
            "stale": sorted(
                i for i in expected if i in found and found[i] != [expected[i]]
            )[:5],
        }

    def equal(step, timeout=120):
        deadline = time.monotonic() + timeout
        while True:
            diff = difference()
            clean = not (diff["missing"] or diff["extra"] or diff["stale"])
            if clean or time.monotonic() > deadline:
                return h.record(f"f5.{kind}.{step}", clean, **diff)
            time.sleep(1)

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
    for start in range(0, 2000, 500):
        values = ", ".join(f"({i}, 'seed {i}')" for i in range(start, start + 500))
        sql(f"INSERT INTO orders (id, name) VALUES {values}")

    h.api("DELETE", f"/_connector/{connector_id}?delete_sync_jobs=true", ignore=(404,))
    h.es.options(ignore_status=404).indices.delete(index=index)
    h.api(
        "PUT",
        f"/_connector/{connector_id}",
        {"index_name": index, "name": connector_id, "service_type": kind},
    )
    config = os.path.join(h.WORK, "run", f"f5-{kind}.yml")
    with open(config, "w") as f:
        json.dump({
            "elasticsearch": {"host": h.ES_URL, "bulk": {"checkpoint": {"interval": 1}}},
            "service": {"idling": 2, "heartbeat": 30, "log_level": "INFO"},
            "connectors": [{"connector_id": connector_id, "service_type": kind}],
        }, f)  # fmt: skip
    log_path = os.path.join(h.WORK, "logs", f"f5-{kind}.log")

    def start():
        return subprocess.Popen(
            [os.path.join(h.SERVICE_DIR, ".venv/bin/elastic-ingest"), "-c", config],
            stdout=open(log_path, "a"), stderr=subprocess.STDOUT, cwd=h.SERVICE_DIR, env={**os.environ},
        )  # fmt: skip

    counter = [10000]

    def changes(label):
        first = counter[0]
        counter[0] += 60
        values = ", ".join(f"({i}, '{label} {i}')" for i in range(first, first + 60))
        sql(f"INSERT INTO orders (id, name) VALUES {values}")
        sql(
            f"UPDATE orders SET name = '{label} updated' WHERE id >= {first} AND id < {first + 20}"
        )
        sql(f"DELETE FROM orders WHERE id >= {first + 20} AND id < {first + 30}")
        sql(f"UPDATE orders SET name = '{label} seed' WHERE id % 97 = {first % 97}")
        sql(
            f"{BEGIN[kind]}; INSERT INTO orders (id, name) VALUES ({first + 5000}, 'rolled back'); "
            f"UPDATE orders SET name = 'rolled back' WHERE id = {first}; DELETE FROM orders WHERE id = {first + 1}; ROLLBACK"
        )

    service = start()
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
        h.es.update(
            index=CONNECTORS,
            id=connector_id,
            doc={
                "selected_streams": [{"name": STREAMS[kind], "sync_mode": "streaming"}]
            },
            refresh=True,
        )
        full = conn.wait_job(
            conn.create_job("full"), ("completed", "error", "canceled"), 600
        )
        assert full["status"] == "completed", full.get("error")
        equal("full_sync")
        conn.set_keep_alive(True)
        h.wait_for(
            "a streaming job",
            lambda: [j for j in conn.jobs("streaming") if j["status"] == "in_progress"],
            240,
        )
        for n in range(3):
            changes(f"live{n}")
        equal("streaming")

        service.send_signal(2)
        service.wait(timeout=90)
        changes("stopped")
        service = start()
        equal("after_clean_stop", 240)

        changes("before_kill")
        service.kill()
        service.wait()
        changes("killed")
        service = start()
        equal("after_kill", 300)

        jobs = conn.jobs("full")
        h.record(f"f5.{kind}.no_second_full_sync", len(jobs) == 1, full_jobs=len(jobs))
        errors = [j.get("error") for j in conn.jobs("streaming") if j.get("error")]
        h.record(f"f5.{kind}.streaming_errors", not errors, errors=errors)
    finally:
        service.send_signal(2)
        try:
            service.wait(timeout=60)
        except subprocess.TimeoutExpired:
            service.kill()
        h.docker_rm(container)


if __name__ == "__main__":
    main()
