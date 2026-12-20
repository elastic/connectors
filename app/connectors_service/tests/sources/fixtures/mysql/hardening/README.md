# MySQL hardening harness

Live scenarios for the streaming syncs of the MySQL connector: a real MySQL in Docker, a real Elasticsearch and the real connector service (`elastic-ingest`). The results of the last runs are in [docs/cdc/mysql-test-report.md](../../../../../../../docs/cdc/mysql-test-report.md).

The scenarios use the harness of the [PostgreSQL scenarios](../../postgresql/hardening/README.md) for the service, the connector and the oracle, through [`sqlh.py`](../../streaming/hardening/sqlh.py), which adds what MySQL and SQL Server need. The scenarios both databases share are in [`sqlscn.py`](../../streaming/hardening/sqlscn.py), and the [SQL Server scenarios](../../mssql/hardening/README.md) call the same ones.

Every scenario ends with the oracle (`Connector.oracle`). Test tables have a column `rid` that identifies a row whatever its key and a column `v` with its content. The oracle reads every row and every document of a stream and reports rows without a document (missing), documents without a row (resurrected), documents with old content (stale), rows with two documents (duplicate) and documents under another id than the one built from the key (wrong id). A monitor counts the documents of a table that never changes every 0.4 seconds: none may ever be missing.

The tables: `items` (integer key), `orders` (composite key of text and integer), `tags` (text key with `_`, `%` and spaces), `blobs` (`binary(16)` key) and `fixed` (never changes). The writers insert, update, delete and change keys in all four in one transaction.

## Setup

```sh
cd app/connectors_service
make .venv/bin/elastic-ingest && .venv/bin/pip install --no-deps -e ../../libs/connectors_sdk

docker run -d --name ms-es -p 127.0.0.1:19700:9200 -e discovery.type=single-node -e xpack.security.enabled=false \
  -e xpack.license.self_generated.type=trial -e ES_JAVA_OPTS="-Xms1g -Xmx1g" docker.elastic.co/elasticsearch/elasticsearch:9.6.0
docker run -d --name ms-mysql84 -e MYSQL_ROOT_PASSWORD='Passw0rd!x' -p 127.0.0.1:19706:3306 mysql:8.4 \
  --gtid-mode=ON --enforce-gtid-consistency=ON --binlog-row-metadata=FULL --max-connections=300

cd tests/sources/fixtures/mysql/hardening
PY=../../../../../.venv/bin/python
```

Without the GTID options the positions are file positions. The Elasticsearch is a stock 9.6.0: the harness sets `ALLOW_ES_VERSION_MISMATCH=true` and the service writes the streaming job itself.

Environment: `MSH_ES` (Elasticsearch URL, `http://localhost:19700`), `MSH_ES_CONTAINER` (the container `s6.py` and `s9.py` restart), `MSH_MYSQL_PORT` (19706) and `MSH_MYSQL_CONTAINER` (`ms-mysql84`, which `s5.py`, `s8.py` and `s9.py` stop, kill and pause), `MSH_LOGS` (service logs, configuration files and `results.jsonl`), `MSH_SUFFIX` (appended to connector ids, so runs against several servers can share an Elasticsearch), `MSH_SERVICE_DIR`, `MSH_PROXY_PORT` (the fault proxy of `s6.py` and `s9.py`).

## Scenarios

`s5.py`, `s6.py`, `s8.py` and `s9.py` one at a time per server: they change global settings and privileges, stop and freeze the server and restart Elasticsearch. The others can run next to each other, and `s10.py held` reads the history list of the whole server.

| Command | What it runs | Minutes |
| --- | --- | --- |
| `$PY s1.py` | 35 column types (integers and their unsigned forms, decimals, float, double, bit, dates and times with fractions, timestamps in a zone with daylight saving, year, text, binary, enum, set, json, point) and the four key types: full sync, every row written again by the stream, changed values, deletes and key changes, a full sync after the stream. The document of the stream has to equal the one of the full sync, column by column | 8 |
| `$PY s2.py 3` | Kill ladder: SIGKILL and SIGINT of the service during a full sync, between its end and the first saved position, mid-stream under load, and SIGKILL at the points named in [`sqlkill.py`](../../streaming/hardening/sqlkill.py), three times each | 45 |
| `$PY s3.py` | Transactions: 16,500 rows in one, rollbacks, savepoints, XA (one phase, prepared and committed, rolled back, across a kill of the service and across binary log files), sessions that overlap, a MyISAM table, and one above `binlog_max_transaction_rows` | 8 |
| `$PY s4.py` | Schema changes while streaming: columns added, dropped, renamed, retyped, also while the service is stopped. A table added to the selection and one taken out. `TRUNCATE`, `RENAME TABLE`, a changed primary key, `DROP TABLE` | 12 |
| `$PY s5.py` | Server failures: stopped, killed and frozen, the binlog connection and all connections killed, new binary log files and a purge of read ones, `binlog_format` and `binlog_row_image` the stream refuses, a session that overrides them, `REPLICATION SLAVE` and `SELECT` revoked, binary logs purged past the position | 20 |
| `$PY s5.py mariadb` | Against a MariaDB server: the full sync works, streaming is refused | 2 |
| `$PY s6.py` | Through the fault proxy: 429 for bulk requests and operations, 503, slow requests, Elasticsearch restarted, 61 documents rejected with 400, every operation failed with 500 | 15 |
| `$PY s7.py` | The streaming job: turned off and on, canceled, three full syncs under load, a second service and four takeovers, the job document deleted | 15 |
| `$PY s8.py` | `sync_health`: idle, written to, server frozen, an open transaction, writes to another database | 6 |
| `$PY s8.py replica` | The source is a replica that stops applying (`MSH_MYSQL_SOURCE_PORT` is its source) | 4 |
| `$PY s10.py [held] [kill] [between] [incremental]` | The transaction a sync reads a table in: the transactions of the connector and the history list of InnoDB during a full sync under writers, what a killed, stopped or frozen service leaves open, changes committed between the binlog position of a full sync and the transaction of their table, incremental syncs next to writers and the stream | 12 |
| `$PY s9.py 90 4` | Soak: minutes of three writers through the fault proxy, a fault every 4 minutes, a schema change every 4, a full sync every 30, the oracle every 5 | 95 |

A scenario prints `ok` or `FAIL` per check, the failed checks again at its end, and `RESULT <name>: PASS|FAIL {"checks": .., "failed": .., "kills": .., "minutes": ..}`, which it also appends to `results.jsonl`. A killed full sync is marked as failed by the harness (`Rig.abandon_content_jobs`), which is what the job cleanup of the service does after five minutes.

## Cleanup

```sh
docker rm -fv ms-mysql84 ms-es
```
