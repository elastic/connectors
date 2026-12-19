# SQL Server hardening harness

Live scenarios for the streaming syncs of the Microsoft SQL Server connector: a real SQL Server with change data capture in Docker, a real Elasticsearch and the real connector service (`elastic-ingest`). The results of the last runs are in [docs/cdc/mssql-test-report.md](../../../../../../../docs/cdc/mssql-test-report.md).

The scenarios use the harness of the [PostgreSQL scenarios](../../postgresql/hardening/README.md) for the service, the connector and the oracle, through [`sqlh.py`](../../streaming/hardening/sqlh.py), which adds what MySQL and SQL Server need. The scenarios both databases share are in [`sqlscn.py`](../../streaming/hardening/sqlscn.py), and the [MySQL scenarios](../../mysql/hardening/README.md) call the same ones.

Every scenario ends with the oracle (`Connector.oracle`). Test tables have a column `rid` that identifies a row whatever its key and a column `v` with its content. The oracle reads every row and every document of a stream and reports rows without a document (missing), documents without a row (resurrected), documents with old content (stale), rows with two documents (duplicate) and documents under another id than the one built from the key (wrong id). A monitor counts the documents of a table that never changes every 0.4 seconds: none may ever be missing.

The tables: `items` (integer key), `orders` (composite key of text and integer), `tags` (text key with `_`, `%` and spaces), `blobs` (`uniqueidentifier` key) and `fixed` (never changes), each with a capture instance. The writers insert, update, delete and change keys in all four in one transaction. The connector connects as a login that is a member of `db_datareader` and has `VIEW DATABASE STATE`.

## Setup

```sh
cd app/connectors_service
make .venv/bin/elastic-ingest && .venv/bin/pip install --no-deps -e ../../libs/connectors_sdk

docker run -d --name ms-es2 -p 127.0.0.1:19701:9200 -e discovery.type=single-node -e xpack.security.enabled=false \
  -e xpack.license.self_generated.type=trial -e ES_JAVA_OPTS="-Xms1g -Xmx1g" docker.elastic.co/elasticsearch/elasticsearch:9.6.0
docker run -d --name ms-mssql22 --platform linux/amd64 -e ACCEPT_EULA=Y -e 'MSSQL_SA_PASSWORD=Passw0rd!x' \
  -e MSSQL_AGENT_ENABLED=true -e MSSQL_PID=Developer -p 127.0.0.1:19707:1433 mcr.microsoft.com/mssql/server:2022-latest

cd tests/sources/fixtures/mssql/hardening
export MSH_ES=http://localhost:19701 MSH_ES_CONTAINER=ms-es2
PY=../../../../../.venv/bin/python
```

The image is amd64. On an arm64 machine it runs under emulation and is several times slower, which is why the tables are smaller than those of the MySQL scenarios (4,000 rows in `items`) and the writers pause longer.

Environment: `MSH_ES`, `MSH_ES_CONTAINER` (the container `s6.py` and `s9.py` restart), `MSH_MSSQL_PORT` (19707) and `MSH_MSSQL_CONTAINER` (`ms-mssql22`, which `s5.py`, `s8.py` and `s9.py` stop, kill and pause), `MSH_LOGS`, `MSH_SUFFIX`, `MSH_SERVICE_DIR`, `MSH_PROXY_PORT`, as for MySQL.

## Scenarios

| Command | What it runs | Minutes |
| --- | --- | --- |
| `$PY s1.py` | 36 column types (integers, bit, decimal and numeric, money, float and real, dates and times with seven decimals, datetimeoffset, text of every kind, binary, image, uniqueidentifier, xml, hierarchyid, sql_variant, rowversion, a computed column) and the four key types: full sync, every row written again by the stream, changed values, deletes and key changes, a full sync after the stream. The document of the stream has to equal the one of the full sync, column by column | 10 |
| `$PY s2.py 3` | Kill ladder: SIGKILL and SIGINT of the service during a full sync, between its end and the first saved position, mid-stream under load, and SIGKILL at the points named in [`sqlkill.py`](../../streaming/hardening/sqlkill.py), three times each | 60 |
| `$PY s3.py` | Transactions and the capture job: 6,500 changes in one transaction, the service killed inside one, rollbacks, savepoints, sessions that overlap, a transaction open over several polls, the capture job stopped and scanning every 40 seconds, the cleanup removing unread changes, capture disabled and enabled again, a second capture instance after a column was added | 25 |
| `$PY s4.py` | Schema changes while streaming: a column added (and a second capture instance for it), dropped and retyped. A rename, which SQL Server refuses for a captured column, done with capture disabled and enabled again. A table added to the selection and one taken out. A streamed table dropped | 20 |
| `$PY s5.py` | Server failures: stopped, killed and frozen, the sessions of the connector killed, `SELECT` on a table and on the `cdc` schema denied, nothing captured for 80 seconds with the capture job stopped. `s5.py agent_off` restarts SQL Server with SQL Server Agent turned off, which needs a container that was started without `MSSQL_AGENT_ENABLED` | 25 |
| `$PY s6.py` | Through the fault proxy: 429 for bulk requests and operations, 503, slow requests, Elasticsearch restarted, 61 documents rejected with 400, every operation failed with 500 | 20 |
| `$PY s7.py` | The streaming job: turned off and on, canceled, three full syncs under load, a second service and four takeovers, the job document deleted | 25 |
| `$PY s8.py` | `sync_health`: idle, written to, server frozen, the capture job stopped, and the same for a user without `VIEW DATABASE STATE` | 10 |
| `$PY s9.py 90 4` | Soak: minutes of three writers through the fault proxy, a fault every 4 minutes, a schema change every 4, a full sync every 30, the oracle every 5 | 100 |

A scenario prints `ok` or `FAIL` per check, the failed checks again at its end, and `RESULT <name>: PASS|FAIL {"checks": .., "failed": .., "kills": .., "minutes": ..}`, which it also appends to `results.jsonl`.

## Cleanup

```sh
docker rm -fv ms-mssql22 ms-es2
```
