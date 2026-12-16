# PostgreSQL hardening harness

Live scenarios for the PostgreSQL connector: real PostgreSQL in Docker, a real Elasticsearch and the real connector service (`elastic-ingest`). The results of the last runs are in [docs/cdc/postgresql-test-report.md](../../../../../../../docs/cdc/postgresql-test-report.md).

Every scenario ends with the oracle in `h.py` (`Connector.oracle`). Test tables have a column `rid` that identifies a row whatever its key and a column `v` with its content. The oracle reads every row and every document of a stream and reports rows without a document (missing), documents without a row (resurrected), documents with old content (stale), rows with two documents (duplicate) and documents under another id than the one built from the key (wrong id).

The scenarios of `f.py` also run a monitor: tables that never change must have all their documents at every moment, whatever fails. That is the check for deletes a failed or partial read must not cause.

## Setup

```sh
cd app/connectors_service
make .venv/bin/elastic-ingest && .venv/bin/pip install --no-deps -e ../../libs/connectors_sdk

# An Elasticsearch with the streaming job type on localhost:19500 (PGH_ES), and PostgreSQL containers
docker run -d --name pgh-pg17 -e POSTGRES_PASSWORD=changeme -p 127.0.0.1:19517:5432 postgres:17 \
  -c wal_level=logical -c max_slot_wal_keep_size=2GB -c max_replication_slots=60 -c max_wal_senders=60 -c max_prepared_transactions=20
docker run -d --name pgh-pgf -e POSTGRES_PASSWORD=changeme -p 127.0.0.1:19518:5432 postgres:17 \
  -c wal_level=logical -c max_slot_wal_keep_size=1GB -c max_replication_slots=20 -c max_wal_senders=20 -c max_prepared_transactions=10

cd tests/sources/fixtures/postgresql/hardening
PY=../../../../../.venv/bin/python
```

Environment: `PGH_ES` (Elasticsearch URL), `PGH_PG_PORT` (port of the server of `s1` to `s4`, `s6`), `PGH_FAULT_PORT` and `PGH_FAULT_CONTAINER` (server of the `s5` scenarios and `s7`, which restart and pause it), `PGH_LOGS` (service logs and configuration files), `PGH_SERVICE_DIR`.

## Scenarios

| Command | What it runs |
| --- | --- |
| `$PY probe_types.py` | In process: 88 column values of every type through the source and the JSON serializer |
| `$PY s1.py types` | 51 tables: 38 key types, composite keys, replica identities, tables without key. Full syncs in pages of 3 rows, incremental syncs, streaming, each with inserts, updates, key updates, deletes and equal keys in another form |
| `$PY s1.py names` | Table and column names with quotes, colons, dots, spaces, unicode, reserved words |
| `$PY s1.py coll` | Two tables whose document ids can collide: refused in every sync mode, synced by two connectors into two indices |
| `$PY s2.py` | Partitions, sub-partitions, inheritance, views, materialized views, foreign and unlogged tables, row-level security, column privileges, generated and identity columns, partition detach and attach while streaming |
| `$PY s3.py` | Change semantics while streaming: update storm, changes of one row in one transaction, key swaps, rollbacks, savepoints, more than 64 subtransactions, prepared transactions, 200,000-row transactions, COPY, TRUNCATE CASCADE and RESTART IDENTITY, a wrapping sequence, DDL, VACUUM FULL, CLUSTER, REINDEX, dropped, renamed, rekeyed and recreated tables, random concurrent writers on 40 keys |
| `$PY s4.py` | Incremental syncs: cursor ties, late commits, numeric, text and date cursors, NULL and backwards cursors, values in the future, infinity, NaN, time zone and date style changes, a changed cursor column, advanced rules |
| `$PY s5a.py 3` | SIGKILL of the service during the snapshot, at the handoff, mid-stream, during slot creation, during an incremental sync, three times each |
| `$PY s5b.py 2` | Walsender and snapshot connections terminated, PostgreSQL restarted (fast and immediate) and paused, low timeouts on the role, no free connection, password rotated, slot and publication dropped, table taken out of the publication, SELECT revoked |
| `$PY s5c.py` | Through `esproxy.py`: bulk requests and operations rejected with 429, slow bulk requests, 503, rejected documents. `$PY s5c.py freeze kill_es` stops the Elasticsearch whose pid is in `es.pid` |
| `$PY s5d.py` | Two services on one connector, configuration changed while jobs run, stream selection changed, streaming turned off and on |
| `$PY s6.py` | Basic and advanced sync rules with full, incremental and streaming syncs |
| `$PY s7.py 3` | A full sync that is killed must not end the stream |

A scenario prints `ok` or `FAIL` per check and ends with `ALL CHECKS PASSED` or the list of failed checks. A killed full or incremental job is marked as failed by the harness (`Rig.abandon_content_jobs`), which is what the job cleanup of the service does after five minutes.

## Topology

`topology/` has the scenarios that need more than one server: failover to a standby with and without a synchronized slot (`t1_failover.py`), logical decoding on a standby (`t2_standby.py`), pgbouncer in transaction mode (`t3_pgbouncer.py`), stock Elasticsearch (`t4_stock.py`), authentication and TLS of both connections (`t5_auth.py`) and uvloop (`t6_uvloop.py`). `topology/README.txt` says how to start the servers and run them. They use their own copy of `h.py` with other ports.

## Scale

`scale/` has the scenarios with 12 million rows, 600 tables, wide rows, a write load ramp, a full sync that overlaps key moves, and the soak. `scale/README.txt` says how to run them.
