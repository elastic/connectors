# Streaming hardening harness: write fence, rejected documents, lag

Live scenarios for the parts of streaming syncs that every source shares: a worker that lost its job and comes back, documents Elasticsearch rejects, and `sync_health`. Real MongoDB, PostgreSQL, MySQL and SQL Server in Docker, a real Elasticsearch and the real connector service. The results of the last runs are in [docs/cdc/operations.md](../../../../../../../docs/cdc/operations.md), sections "Proof" and "Rerun".

`harness.py` loads the harness of the [MongoDB hardening scenarios](../../mongodb/hardening/README.md) (topologies, service, connectors, writers, oracle) with its own defaults. `esproxy.py` of that directory is the fault proxy between a service and Elasticsearch.

## Setup

Docker, the image `mongo:7`, and for `f3_sql_lag.py` `postgres:17`, `mysql:8.4` and `mcr.microsoft.com/mssql/server:2022-latest`. Python 3.11.

```sh
cd app/connectors_service
make .venv/bin/elastic-ingest .venv/bin/pytest

docker run -d --name sfen-es -p 127.0.0.1:19551:9200 -e discovery.type=single-node -e xpack.security.enabled=false \
  -e xpack.license.self_generated.type=trial -e ES_JAVA_OPTS="-Xms1g -Xmx1g" docker.elastic.co/elasticsearch/elasticsearch:9.6.0
export MDBH_STOCK=1 ALLOW_ES_VERSION_MISMATCH=true

cd tests/sources/fixtures/streaming/hardening
PY=../../../../../.venv/bin/python
```

The scenarios start and remove their database containers themselves.

Environment: the variables of the MongoDB harness, with other defaults: `MDBH_PREFIX` is `sfen`, `MDBH_PORT_BASE` is `19550`, `MDBH_ES_URL` is `http://localhost:<MDBH_PORT_BASE + 1>`. Leave `MDBH_STOCK` unset for an Elasticsearch with the streaming job type. `MDBH_BASE=1 MDBH_BASE_DIR=<checkout>/app/connectors_service` runs the service code of another checkout, such as the commit before the fence.

## Scenarios

One at a time: they share ports.

| Command | What it runs | Minutes | Backs |
| --- | --- | --- | --- |
| `$PY f1_fence.py freeze 12 --takeover 10` | Service A holds a queue of operations and is frozen with `SIGSTOP` past the takeover timeout. B takes the job over and converges, A continues | 5 for 8 | Proof, rows "A is frozen" |
| `$PY f1_fence.py partition 12 --takeover 10` | Every request of A hangs in the proxy, B takes over and converges, then the requests arrive | 5 for 8 | Proof, rows "Every request of A hangs" |
| `$PY f1_fence.py partition 3 --takeover 10 --hold 90` | The same, delivered 90 seconds after B converged. `--gc-deletes 10m` sets `index.gc_deletes` | 8 | Proof |
| `$PY f4_idle.py 3 --idle 60` | A runs a full sync and is frozen until the job cleanup of B failed the job | 6 | Proof, row "A runs a full sync" |
| `$PY f3_sql_lag.py postgresql` | `sync_health` of a PostgreSQL stream while idle, under writes and with the server frozen. Also `mysql`, `mssql` | 2 to 4 | Lag |
| `$PY f5_sql_smoke.py mysql` | Full sync, then inserts, updates, deletes and a rolled-back transaction while streaming, a clean stop and a kill of the service with writes meanwhile: the index equals the table after every step. Also `mssql` | 2 to 3 | Smoke runs in mysql.md and mssql.md |
| `$PY f2_health.py poison` | Documents Elasticsearch rejects in a stream and in a full sync | 1 | Rejected documents |
| `$PY f2_health.py breaker` | Only rejected documents with low thresholds: the job fails | 1 | Rejected documents |
| `$PY f2_health.py blocked` | The index refuses writes: the job fails without moving its position | 1 | Rejected documents |
| `PYTHONPATH=. .venv/bin/python tests/sources/fixtures/streaming/hardening/endpoints.py http://localhost:9200 [user password \| api_key]`, run from `app/connectors_service`. Several URLs separated by commas are the nodes of one cluster | The same 73 requests to the streaming job endpoints of a live Elasticsearch and to their emulation in the unit tests, with the answers and the stored job compared after every step. Needs an Elasticsearch with the endpoints | 1 | [Endpoint store test report](../../../../../../../docs/cdc/endpoint-store-test-report.md) |
| `$PY f2_health.py lag` | Lag while idle, with a slow Elasticsearch, with MongoDB frozen | 5 | Lag |

## Output

`RESULT <name>: PASS|FAIL {details}` per iteration, appended to `results.jsonl`, and a `SUMMARY` line. Service logs are in `logs/`.

```
[   37.5s] hp-f1 #0 before A returns: mongo 1931 index 1931 missing 0 resurrected 0 stale 0 duplicate 0 -> CONVERGED
[   44.1s] RESULT f1.freeze: PASS {"iteration": 0, "takeover": 10, "converged_before": true, "a_noticed_after": 0.5, ..., "after": {"mongo": 1931, "index": 1931, "missing": 0, "resurrected": 0, "stale": 0, "duplicate": 0}}
[   46.4s] SUMMARY f1.freeze: 1 of 1 passed
```

`f1_fence.py` and `f4_idle.py` run the oracle when B converged and again after A came back. Nothing writes to MongoDB in between, so every difference of the second run was written by A.

## Cleanup

```sh
docker rm -fv $(docker ps -aq --filter name=sfen-)
$PY -c "import harness as h; h.cleanup_es()"
```
