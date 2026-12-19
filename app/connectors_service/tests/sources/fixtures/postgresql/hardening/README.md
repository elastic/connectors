# PostgreSQL hardening harness

Live scenarios for the PostgreSQL connector: real PostgreSQL in Docker, a real Elasticsearch and the real connector service (`elastic-ingest`). The results of the last runs are in [docs/cdc/postgresql-test-report.md](../../../../../../../docs/cdc/postgresql-test-report.md).

Every scenario ends with the oracle in `h.py` (`Connector.oracle`). Test tables have a column `rid` that identifies a row whatever its key and a column `v` with its content. The oracle reads every row and every document of a stream and reports rows without a document (missing), documents without a row (resurrected), documents with old content (stale), rows with two documents (duplicate) and documents under another id than the one built from the key (wrong id).

The scenarios of `f.py` also run a monitor: tables that never change must have all their documents at every moment, whatever fails. That is the check for deletes a failed or partial read must not cause.

## Setup

```sh
cd app/connectors_service
make .venv/bin/elastic-ingest && .venv/bin/pip install --no-deps -e ../../libs/connectors_sdk

# An Elasticsearch on localhost:19500 (PGH_ES): one with the streaming job type, or a stock 9.6.0 with ALLOW_ES_VERSION_MISMATCH=true
# in the environment of the scenarios, where the service writes the streaming job itself. And PostgreSQL containers
docker run -d --name pgh-pg17 -e POSTGRES_PASSWORD=changeme -p 127.0.0.1:19517:5432 postgres:17 \
  -c wal_level=logical -c max_slot_wal_keep_size=2GB -c max_replication_slots=60 -c max_wal_senders=60 -c max_prepared_transactions=20
docker run -d --name pgh-pgf -e POSTGRES_PASSWORD=changeme -p 127.0.0.1:19518:5432 postgres:17 \
  -c wal_level=logical -c max_slot_wal_keep_size=1GB -c max_replication_slots=20 -c max_wal_senders=20 -c max_prepared_transactions=10

cd tests/sources/fixtures/postgresql/hardening
PY=../../../../../.venv/bin/python
```

Environment: `PGH_SUFFIX` (appended to connector ids, so runs against several servers can share an Elasticsearch), `PGH_ES` (Elasticsearch URL), `PGH_PG_PORT` (port of the server of `s1` to `s4`, `s6`), `PGH_FAULT_PORT` and `PGH_FAULT_CONTAINER` (server of the `s5` scenarios and `s7`, which restart and pause it), `PGH_LOGS` (service logs and configuration files), `PGH_SERVICE_DIR`. `PGH_DECONFLICTED=1` gives the connectors of a run deconflicted document ids, which is what `s1.py types` needs to compare every row of its tables with two text key columns. `PGH_SERVICE_EXTRA` adds lines to the `service` section of every service, separated by `;`, such as `"  long_poll: false"`. `PGH_JOB_API=1` is for an Elasticsearch with the streaming job endpoints, where the service uses them by itself: the harness then reads and deletes sync jobs through the `_connector` API too. `PGH_ES_CONTAINER` names the container of the Elasticsearch for the steps that freeze, kill or restart it (`s5c.py`, `s13.py`, `scale/x5.py`).

For a secured Elasticsearch: `PGH_ES_API_KEY` is the API key of the harness's own requests (one of a superuser) and `PGH_SERVICE_API_KEY` the key the services get, such as one with the privileges of the agentless connector key. That key can write to `content-*` only, so set `PGH_INDEX_PREFIX=content-`. For a cluster of several nodes: `PGH_ES` takes the URLs of the nodes separated by commas, `PGH_SERVICE_ES` lists the URLs the services of a run take in turn, so two services of a scenario talk to two nodes, and `esproxy.py <port> <url>,<url>,<url>` sends every request to the next node. `s21.py` stops and starts nodes: `PGH_ES_NODES` (the URLs in the order of the node numbers), `PGH_ES_NODE_PID` (the pid file of node `{n}`) and `PGH_ES_NODE_START` (the command that starts node `{n}`).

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
| `$PY s8.py 2` | Through `netproxy.py`: the replication connection, the query connections, the snapshot connection or all of them stay open and deliver nothing, during streaming, full and incremental syncs. Every stall has to be noticed within a bound |
| `$PY s8b.py 2` | The same with packets dropped by `iptables`: the service runs in a Linux container (`PGH_SVC_CONTAINER`, with `NET_ADMIN`) next to PostgreSQL |
| `$PY s9.py` | Full syncs of streamed tables while a transaction of another user, of the connector user or a prepared transaction is open |
| `$PY s10.py 10 [point ...]` | SIGKILL of the service at the points named in `killpoint.py`: after the slot is created, after the last page, before a position is saved, before and after the slot is told, before and after the slot of the previous full sync is dropped, before a full sync writes its final state |
| `$PY s11.py zombie [takeover seconds] [n]` | The worker of the streaming job is frozen (SIGSTOP) past the takeover time, another service takes over, the first one wakes up. With `PGH_JOB_API=1` the scenario also sends what the frozen worker would send, which Elasticsearch has to refuse. `rejected`: documents the mapping rejects in a stream and in a full sync, and the count and record of them after a SIGKILL of the service. `lag`: `sync_health` idle, under load and with PostgreSQL frozen. `epochs`: document versions across job types, deletes and inserts of the same keys |
| `$PY s12.py 2` | The slot is invalidated at `max_slot_wal_keep_size` while the service is frozen and during a full sync. Needs a server with a small limit, such as 64MB |
| `$PY s13.py 240 [7]` | Soak: minutes of mixed writes through `netproxy.py`, a schema change every 4 minutes, a fault every 7 (the second argument), incremental and full syncs, an oracle check every 5 minutes. With `PGH_ES_CONTAINER` the faults include restarts of that Elasticsearch container |
| `$PY s14.py 3` | Full syncs of streamed, incremental and full tables while rows are written, each followed by an incremental sync, with `cursor_overlap` 0 |
| `$PY s15.py [default] [collide] [schemas] [switch] [upgrade] [released]` | Document ids: the value of "Deconflicted document ids" for new connectors, connectors that exist and partial configurations. Tables whose released ids collide through full, incremental and streaming syncs with the setting on, refused with it off. Two schemas whose names and tables join to the same text. The setting turned on and off again on a connector with data while it streams. `upgrade`: a connector that streams is handed from a service without the setting (`PGH_OLD_SERVICE_DIR`, a checkout from before it with its own `.venv`) to this one. `released`: the same with a checkout of the release and one table per key type, where no id may change |
| `$PY s16.py ladder 30` | The one streaming job of a connector: SIGKILL of the service at random moments under write load. `two 6`: two services, one reader at a time, takeover within the timeout. `changes`: configuration fields that keep and that clear the position, a table added, rekeyed and removed. `pause`: cancel, resume before and after the deadline, changes and a service restart while stopped. `deleted`: the job document is deleted. `full 5`: full syncs next to streamed updates. `dead 3`: the job is canceled while its worker is dead |
| `$PY s18.py [offset seconds] [takeover seconds]` | Two services on one connector, one with a clock that is 300 seconds ahead and then behind (`skewed.py` runs it under `freezegun`): the owner keeps the job, and after it is killed the other one takes over when the lease ends by the clock of Elasticsearch. Needs the streaming job endpoints |
| `$PY s19.py [rows] [megabytes of WAL a second]` | A full sync of a streamed table of 2 million rows through a slow sink while another database writes 1 MB of WAL a second. Needs a server with `max_slot_wal_keep_size=64MB` and `checkpoint_timeout=30s`. The full sync warns at its start, names `replication_slot_at_risk` in its health and fails within 75 seconds of the slot being lost. The next full sync, without the load, completes |
| `$PY s20.py wal\|churn\|kill\|add\|existing\|quiet\|blocked` | The streaming job takes the snapshot of a table itself, without a full sync. `wal`: 2 million rows on the server with `max_slot_wal_keep_size=64MB` while another table and database write 1 MB of WAL a second, the slot must never be lost. `churn`: inserts, updates, deletes and key changes in both directions on the table while it is read. `kill 8`: SIGKILL of the service at random moments of the snapshot, which continues after the last saved key. `add`: a second table is selected while the first one streams, with the delay of the first stream. `existing`: streaming is turned on for a table a full sync read before, and documents of rows deleted meanwhile go. `quiet`: nobody writes. `blocked`: a transaction is open when the first snapshot starts and when a table joins a stream |
| `$PY s21.py [service-node] [master] [primary] [rolling] [pause]` | Nodes of an Elasticsearch cluster fail under a stream with two services: SIGKILL of the node the streaming service talks to, of the master and of the node with the primary of the sync jobs index, a rolling restart, SIGSTOP of a node past the lease. A row written at the fault gets its document, no full sync, one reader of the slot, write epochs only go up |
| `$PY s17.py [brief] [long]` | SELECT on a streamed table is taken away and given back around a discovery of the catalog, once for one discovery and once until the table left the catalog. The table stays selected, its stream keeps its definition and its position, and the changes made meanwhile arrive without a full sync |

`h.py` reads the state of a stream from its job document, `.elastic-connectors-sync-jobs/_doc/<connector id>-streaming` (`Connector.streaming_job`, `positions`, `health`), and `Connector.one_streaming_job` checks that a connector has exactly that one streaming job. `Connector.stop_streaming` turns streaming off with `scheduling.streaming.pause_retention: 0`, so the position and the slot are released at once.

A scenario prints `ok` or `FAIL` per check and ends with `ALL CHECKS PASSED` or the list of failed checks. A killed full or incremental job is marked as failed by the harness (`Rig.abandon_content_jobs`), which is what the job cleanup of the service does after five minutes.

## Topology

`topology/` has the scenarios that need more than one server: failover to a standby with and without a synchronized slot (`t1_failover.py`), logical decoding on a standby (`t2_standby.py`), pgbouncer in transaction mode (`t3_pgbouncer.py`), stock Elasticsearch (`t4_stock.py`), authentication and TLS of both connections (`t5_auth.py`) uvloop (`t6_uvloop.py`) and a slot on a standby that a recovery conflict invalidates (`t7_conflict.py`). `t1_failover.py` also takes `manual-slot`, `lagging-standby` and `write-past`: a standby that is behind the connector when it is promoted, and that writes past the stored position afterwards. `failover-slot held-back` is the one failover after which the stream has to continue, and `no-standby` with it leaves the promoted server without a reader of the slot it waits for at first. The connector of `t1_failover.py` connects through a proxy whose address stays and leads to the new primary after the failover. With `repoint` the port in its configuration is changed, which clears the position of the streaming job. `topology/README.txt` says how to start the servers and run them. `mkpair.sh` builds a primary and a standby, `PGH_T_PREFIX` prefixes their names.

## Scale

`scale/` has the scenarios with 12 million rows, 600 tables, wide rows, a write load ramp, a full sync that overlaps key moves, the WAL two slots retain during a full sync (`x8.py`), and the soak. `scale/README.txt` says how to run them.
