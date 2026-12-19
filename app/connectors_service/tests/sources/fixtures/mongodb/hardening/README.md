# MongoDB hardening harness

Live scenarios for the MongoDB connector: real MongoDB in Docker, a real Elasticsearch and the real connector service (`elastic-ingest`). The results of the last runs are in [docs/cdc/mongodb-test-report.md](../../../../../../../docs/cdc/mongodb-test-report.md).

Every scenario ends with the oracle in `harness.py` (`check`, `wait_converged`). It reads every document of the collection and of the index and reports documents without an index document (missing), index documents without a document (resurrected), index documents with old content (stale) and documents that map to one id (duplicate). The expected ids and contents are built in the harness, without code of the connector.

The scenarios for fencing, rejected documents and lag are in [`../../streaming/hardening`](../../streaming/hardening/README.md) and use this harness.

## Setup

Docker, the images `mongo:6.0`, `mongo:7` and `mongo:8.0`, Python 3.11 and `openssl`.

```sh
cd app/connectors_service
make .venv/bin/elastic-ingest .venv/bin/pytest

# A stock Elasticsearch. The first three rounds of the report used a prototype build with the streaming job type on the same port.
docker run -d --name mdbh-es -p 127.0.0.1:19750:9200 -e discovery.type=single-node -e xpack.security.enabled=false \
  -e xpack.license.self_generated.type=trial -e ES_JAVA_OPTS="-Xms2g -Xmx2g" docker.elastic.co/elasticsearch/elasticsearch:9.6.0
export MDBH_STOCK=1 ALLOW_ES_VERSION_MISMATCH=true

cd tests/sources/fixtures/mongodb/hardening
PY=../../../../../.venv/bin/python
```

The scenarios start and remove their MongoDB containers themselves: single-member and three-member replica sets, sharded clusters, servers with `--auth` and with TLS.

Every scenario runs on a stock Elasticsearch. A connector has one streaming job, the document `<connector id>-streaming`, which the scheduler creates when `scheduling.streaming.enabled` is set. `Conn.create_job("streaming")` and `Conn.start_streaming()` set the flag and wait for that document. `bench_live.py` and `bench_backlog.py` were not run on this design.

A stream starts from a full sync that completes while streaming is on, or that ran with the stream selected with the sync mode `streaming`. A full sync that ran before the flag was set starts nothing: the job waits as `pending` with `snapshot: pending` until the next full sync. So the scenarios turn streaming on first (`Conn.configure(streaming=True)`, `Fleet.setup()`), or select the stream, and then run the full sync. A failed job is started again by the scheduler, so the status `error` only shows during the delay: `streamjob.py` reads failures from the events of the job.

Environment:

| Variable | Default | Meaning |
| --- | --- | --- |
| `MDBH_PORT_BASE` | `19750` | Every port is this plus an offset below 100 |
| `MDBH_ES_URL` | `http://localhost:<MDBH_PORT_BASE>` | Elasticsearch. Several URLs separated by commas are the nodes of one cluster |
| `MDBH_ES_API_KEY`, `MDBH_SERVICE_API_KEY` | unset | For a secured Elasticsearch: the API key of the harness's own requests and the key the services get |
| `MDBH_SERVICE_ES` | `MDBH_ES_URL` | The URLs the services of a run take in turn |
| `MDBH_INDEX_PREFIX` | `search-` | Prefix of the content indices, `content-` for a key with the privileges of the agentless connector key |
| `MDBH_PREFIX` | `mdbh` | Prefix of container names, connector ids and indices |
| `MDBH_MONGO_IMAGE` | `mongo:7` | MongoDB image |
| `MDBH_STOCK` | unset | Set for an Elasticsearch without the streaming job type: jobs are listed, read and deleted in the index. Without it the harness uses the sync job API for all three |
| `MDBH_IDLE` | unset | `service.idle_job_timeout` in seconds. The kill scenarios use 60, the default of the service is 300 |
| `MDBH_LONG_POLL` | unset | `0` sets `service.long_poll: false`, so the services poll every `idling` seconds |
| `MDBH_SERVICE_DIR` | this checkout | `app/connectors_service` with the `.venv` that runs the service |
| `MDBH_BASE`, `MDBH_BASE_DIR` | unset | Run the service code of another checkout (its `app/connectors_service`) with the same `.venv` |
| `MDBH_PATCH` | unset | Python statements run in the service process before it starts |
| `MDBH_WORK` | the directory of the scenario | Where `logs/`, `run/` and `results.jsonl` go |

## Scenarios

Runtimes are from the last runs on a 14 core machine with the arguments shown.

| Command | What it runs | Minutes | Report section |
| --- | --- | --- | --- |
| `$PY s1_shapes.py` | 32 collections of data shapes: full sync, streaming, oracle per shape | 12 | 1. Data shapes |
| `$PY s2_semantics.py` | Change stream semantics, transactions, capped and time series collections, views, invalidations, TTL | 25 | 2. Change stream semantics |
| `$PY s3_kill.py 16 stream double term handoff snapshot --docs 30000 --payload 2000` | `SIGKILL` and clean stops of the service while streaming and around full syncs | 18 for 10 | 3. Failure injection |
| `$PY s3_compete.py 10` | Two service instances on the same connectors | 13 | 3. Failure injection |
| `$PY s4_rs3.py failover 12 --docs 30000 --payload 2000` | Three-member replica set: step-down, primary killed or frozen, secondary frozen, step-down during a full sync | 11 | 4. Topology |
| `$PY s4_rs3.py secondary_lag` | Full sync from a secondary that is behind | 2 | 4. Topology |
| `$PY s5_sharded.py` | Sharded cluster: chunk moves while streaming and during full syncs with and without the change stream, shard frozen or killed, `mongos` restart | 18 | 4. Topology, Remaining scenarios of the second round |
| `$PY s6_es_faults.py 16` | Elasticsearch faults through `esproxy.py`: 429, 502 after applying, lost answers, slow bulk, 503, hanging | 20 for 10 | 3. Failure injection |
| `$PY s7_scale.py load --docs 2000000` | Full sync of a large collection, streaming at four write rates | 9 for 1,000,000 | 5. Scale |
| `$PY s7_scale.py soak --minutes 60` | Streaming at a steady rate with the oracle every 10 minutes | 60 | 5. Scale |
| `$PY s8_misc.py` | Lost oplog history, rules, configuration change, incremental job, standalone server, failed read | 22 | 3. Failure injection, Open limits |
| `$PY r1_resume.py --docs 3000000 --kills 12 --payload 100 --rate 300 --action mix --checkpoint 30 --gap 60` | Resumable full sync: kills and stops at random points under writes. `--tail` selects the stream, so the full sync reads the change stream. `--action mongo` restarts `mongod` instead. `--zoo` uses ids of every type | 11 for 1,000,000 and 8 kills | Resumable full sync, Full sync without the oplog constraint |
| `$PY r2_brackets.py <url> --direct [--collation\|--clustered\|--big --chunk 4]` | In process, no Elasticsearch: resume at every position, ids of every BSON type. Needs a running server, see below | 1 | Ids and values |
| `$PY r3_oplog.py` | Oplog shorter than a full sync: warning, lost position, restart | 15 | Oplog window |
| `$PY r4_security.py auth` | Users with exactly the needed actions, users that miss one, revokes | 7 | Authentication and TLS |
| `$PY r4_security.py tls` | `mongod` that requires TLS with a private CA | 4 | Authentication and TLS |
| `$PY r5_srv.py` | `mongodb+srv://` with a DNS server in the script | 2 | Authentication and TLS |
| `$PY r6_rules.py` | Advanced rules and resuming | 9 | Resumable full sync |
| `$PY r7_tail.py legacy tail kills lost --docs 2500000 --rate 600` | Full sync that reads the change stream while the oplog rolls. With fewer documents the full sync is over before the oplog rolled three times | 27 | Full sync without the oplog constraint |
| `$PY r8_secondary.py --rate 600 --docs 20000 [--broken]` | Reads from a secondary that is 4 seconds behind. `--broken` takes the fix out to show that the oracle sees it | 10 | Full sync without the oplog constraint |
| `$PY r11_resume_twice.py 6 --docs 200000 [--select]` | A full sync next to streaming is killed, continued, killed again and continued under writes. The oracle runs while the full sync is unfinished and after it completed | 28 | |
| `$PY r10_natural.py --docs 1500000` | Collection larger than the memory of the server: `read_order` `_id` and `natural`, natural with a kill | 20 | A collection that does not fit into the memory of the server |
| `$PY bench_live.py <label>`, `$PY bench_backlog.py <label>` | Throughput of repeated writes to one id, plain streaming, full sync, catch-up after downtime. Needs a running server, see below | 4 each | Repeated writes to one id |
| `$PY soak3.py --hours 3` | Three connectors on a three-member replica set, one fault per round, oracle per round | 193 | Soak |
| `./versions.sh 12` | `s4_rs3.py` on 6.0, 8.0 and 7.0, output in `logs/` | 40 | Failure injection on 6.0, 7.0 and 8.0 |
| `./kills.sh 10` | `s3_kill.py` on 6.0, 8.0 and 7.0 | 55 | Failure injection on 6.0, 7.0 and 8.0 |
| `./sharded_all.sh` | `r2_brackets.py` through `mongos`, then `s5_sharded.py` | 20 | Resumable full sync, 4. Topology |
| `$PY s9_job.py ladder 12`, `two 6`, `pause`, `pause_lost`, `cancel`, `dead 4`, `deleted`, `changes`, `destination` | The streaming job: claims after stops and kills, two services, pause before and after the deadline and with a lost position, cancel with a live and a dead worker, deleted job document, changed settings and selection, changed destination index. `--select` selects the stream first | 1 to 7 each | |
| `$PY t1_typed_ids.py` | The setting `typed_document_ids`: a connector of the released code keeps its ids and does not stream, a new connector streams ids of every type and over 512 bytes, the setting turned on, off and on again, with kills. Needs `MDBH_OLD_DIR`, see `upgrade/`. `released_ids.py` is its oracle for released ids | 15 | Fourth round |
| `./final_pass.sh [stage ...]` | Every scenario above and of `misc6/`, `upgrade/`, `../../streaming/hardening` and `../../dead_letter/hardening` once, on 6.0, 7.0 and 8.0 where the report says so, and one kill ladder without long polling. Output in `$MDBH_FINAL`. Ends with `final_table.py` | about 15 hours | Final pass |

`./run.sh <label> <script> [args]` runs one scenario with output in `logs/<label>.out`.

`r2_brackets.py`, `bench_live.py` and `bench_backlog.py` use a server that is already running:

```sh
$PY -c "import harness as h; h.start_single(f'{h.PREFIX}-r2-mongo', h.port(16))"
$PY r2_brackets.py "mongodb://localhost:19766/?directConnection=true" --direct
$PY -c "import harness as h; h.start_single(f'{h.PREFIX}-exp', h.port(10))"
$PY bench_live.py current
MDBH_BASE=1 MDBH_BASE_DIR=<other checkout>/app/connectors_service $PY bench_live.py other
```

### `misc6/`: paused reads, rollback, certificates, held connections

Backs "Remaining scenarios of the second round". Run from `misc6/` with `PY=../../../../../../.venv/bin/python`. `tcpproxy.py` holds TCP connections without closing them.

| Command | What it runs | Minutes |
| --- | --- | --- |
| `$PY m6_idle.py` | Full sync and stream held up for 300 s by a hanging Elasticsearch and by `SIGSTOP`, on a server with short cursor and session timeouts. `killAllSessions`, `killCursors` | 32 |
| `$PY m6_rollback.py` | Writes that only the old primary had are read and rolled back. Default read concern, `majority`, streaming | 12 |
| `$PY m6_tls.py` | x.509 client certificates, server certificate rotated, expired, replaced by one of another CA | 15 |
| `$PY m6_blackhole.py stream full fulltail --hold 45 --hold 150` | Connection to MongoDB held in both directions | 19 |
| `$PY m6_blackhole.py stream full fulltail --hold 300 --mode c2s` | Only the direction to the server held | 20 |
| `$PY m6_blackhole.py variants` | One direction held, slow link | 9 |
| `$PY m6_esblackhole.py 4` | Connection of one service to Elasticsearch held past the takeover timeout, second service running | 5 |

### `upgrade/`: an index written by the released connector

Backs "Upgrade from the released connector". The released code runs from another checkout with its own virtual environment:

```sh
git worktree add <dir> main && (cd <dir>/app/connectors_service && make .venv/bin/elastic-ingest)
export MDBH_OLD_DIR=<dir>/app/connectors_service
cd upgrade && PY=../../../../../../.venv/bin/python
$PY u1.py old zoo plain window kill block foreign   # 12 minutes
$PY u1.py old_mstop2 mstop                          # 11 minutes
$PY u2.py                                           # 1 minute, after u1.py
$PY u3.py old sweepkill collide                     # 6 minutes
```

`old` syncs with the released code and writes `run/old_state.json`, the other steps run the code of this checkout, or of `MDBH_NEW_DIR`, on the same connectors.

### `bigcoll/`: reads at the server

Backs the tables of "A collection that does not fit into the memory of the server" that are measured without Elasticsearch. They print measurements and check nothing, except `m5_resume_source.py`.

```sh
docker run -d --name mdbh-big-mongo --memory 640m -p 127.0.0.1:19790:27017 mongo:7 --wiredTigerCacheSizeGB 0.25
U="mongodb://localhost:19790/?directConnection=true"; PY=../../../../../../.venv/bin/python
$PY seed.py "$U" 5830000                                  # big.rand and big.oid
$PY m1_read.py "$U" rand natural|cursor|chunks --seconds 300 --label small-cache
docker update --memory 2g --memory-swap 2g mdbh-big-mongo   # the files fit into the page cache
$PY m3_recordid.py "$U"                                   # can natural order be resumed
$PY m4_natural.py "$U" 5                                  # is natural order complete under writes
$PY m5_resume_source.py "$U" 600000 6                     # resume on random ids, at the source
```

## Output

A scenario logs `RESULT <name>: PASS|FAIL {details}` per check and appends the same to `results.jsonl`. Service logs are in `logs/<service>.log`, service configurations in `run/`.

```
[   85.3s] hp-s3-3 #0 stream: mongo 3306 index 3306 missing 0 resurrected 0 stale 0 duplicate 0 -> CONVERGED
[   85.3s] RESULT s3.kill.stream: PASS {"iteration": 0, "converge_seconds": 51.6, "applied": 7472, "streaming_errors": {}, "diffs": null}
```

`$PY summary.py [since] [prefix]` counts passes per scenario from `results.jsonl`, `$PY final_table.py` from the outputs in `logs/`. Some checks fail by design, the report lists them: documents over the size cap, and streaming for views and time series collections in `s1_shapes.py` and `s2_semantics.py`.

## Cleanup

```sh
docker rm -fv $(docker ps -aq --filter name=mdbh-)
$PY -c "import harness as h; h.cleanup_es()"    # connectors, jobs and indices with the prefix
```

## Differences from the runs of the report

- The three rounds used three copies of the harness with their own ports and container prefixes (`mdbh-`, `mdbr-`, `mdb3-`). This is the last copy, with `MDBH_PREFIX` and `MDBH_PORT_BASE`. `misc6/harness.py` keeps the retries its scenarios ran with.
- `s5_sharded.py` is the version of the third round, which adds the step `migrate_full_legacy`.
- `esproxy.py` takes its control file as an argument.
- `final_pass.sh` replaces the chains of scripts that waited for each other. `final_table.py` reads every output under `logs/`.
- The report's runs against older code used copies of those commits. Use `MDBH_BASE=1 MDBH_BASE_DIR=<worktree of the commit>/app/connectors_service`.
- Left out: one-off probes and experiments (`x_*.py`, `exp_*.py`, `profile_full.py`), and the full syncs through the connector on the `bigcoll` server, which `r10_natural.py` replaced.
