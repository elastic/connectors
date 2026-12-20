# MongoDB connector: hardening test report

Full, checkpointed and streaming syncs of the MongoDB connector were run against real MongoDB and real Elasticsearch, with failures injected, to find defects before the streaming sync is used in production. This report lists what was run, what broke, what was fixed and what is still open. The design and its limits are in [mongodb.md](mongodb.md).

## Summary

- 15 defects were found and fixed, 8 in the MongoDB source and 7 in the sync framework. Three of them lost changes or never indexed documents without an error (2, 3 and 7 below), one hung a full sync forever (1).
- After the fixes every scenario below ends with an index that equals the collection, except where a documented limit applies.
- Streaming is not production ready yet. The blockers are listed in [Verdict](#verdict).

- **Changed after these runs, on 18 December 2026, and rerun in the [sixth round](#sixth-round-after-the-fixes-of-18-december-2026-12-18-and-2026-12-19):** every full sync read uses majority read concern, so the rollback rows below describe the default of before. A full sync no longer deletes documents without `_sync_snapshot`, which changes the upgrade scenarios (`upgrade/u1.py`, `upgrade/u3.py`, the upgrade part of `t1_typed_ids.py`): old ids a released version wrote stay until they are deleted by hand. See [mongodb.md](mongodb.md) and [CHECKPOINTS.md](../CHECKPOINTS.md).

## Setup

| Part | Version |
| --- | --- |
| MongoDB | 7.0 (`mongo:7`) in Docker: single-member replica set, three-member replica set, sharded cluster with `mongos`, a config server and two shards, standalone server. Section 2 also ran on 6.0 and 8.0 with the same results |
| Elasticsearch | 9.7.0-SNAPSHOT prototype build with the streaming job type and the checkpoint endpoint |
| Connector service | `elastic-ingest` from this branch, one or two processes, `service.idling` 3, `elasticsearch.bulk.checkpoint.interval` 1 to 3 seconds. The scale runs use the default 30 seconds |
| Machine | macOS, 14 cores, 48 GB, shared with other test workloads |

Every scenario ends with the oracle: it reads the whole collection and the whole index and reports documents that are missing from the index, in the index but not in the collection (resurrected), in both with different content (stale), and ids that several documents share (duplicate). Writers apply random inserts, updates, replaces and deletes at 150 operations per second per collection unless noted.

Failures are injected with `SIGKILL`, `SIGSTOP` and `SIGINT` on the service, `docker pause`, `kill` and `restart` on MongoDB containers, `rs.stepDown`, the `rsSyncApplyStop` fail point, and an HTTP proxy in front of Elasticsearch that answers 429, 502 and 503, drops answers, delays and hangs requests.

## Scenarios

"Before" is the code the branch started from, "after" the code of this branch. Iterations count runs with a randomized moment and duration of the failure. A cell with a number is the count of runs that ended converged with no failed streaming job.

### 1. Data shapes

One collection per shape: full sync, then the same shapes inserted, updated and deleted while streaming. "Converged" means every document is in the index. Where the connector changes a value on purpose (see [What is indexed](mongodb.md#what-is-indexed)) the oracle reports the document as different, which was checked by hand.

| Shape | Before | After |
| --- | --- | --- |
| Strings, numbers, arrays, nested documents, unicode and 300 character field names, Int64 limits | Converged | Converged |
| Decimal128, including values beyond a double | Document with `1E+400` missing | Converged, value `null` |
| Decimal128 and double NaN and Infinity | Documents missing | Converged, values `null` |
| Regular expression, MinKey, MaxKey | Full sync fails, nothing indexed | Converged |
| JavaScript code, Timestamp, DBRef, binary subtypes 0, 3, 4, 5, 128 | Converged | Converged |
| Dates outside years 1 to 9999, default `datetime_conversion` | Full sync fails | Full sync fails, streaming stalls on the event (limit) |
| Same with `DATETIME_AUTO` | Converged | Converged |
| `_id` of type int, long, double, date, binary, UUID, decimal, timestamp, embedded document, 600 character string | Converged | Converged |
| `_id` 0, `false`, `null` | Documents missing | Converged |
| `_id` `""` | Document missing | Document missing (limit) |
| `_id` values with the same text: 1 and "1", ObjectId and its hex string, `true` and "True", a date and its ISO text, an embedded document and its text | 11 documents become 6 | Same (limit) |
| Field names with dots and dollars | Indexed, Elasticsearch reads a dot as a path into an object | Same |
| `a.b` in one document, `a` as a value in another | Second document rejected | Same (limit) |
| Empty field name, top-level `_source`, `_routing`, `_index` | Rejected by Elasticsearch | Same (limit) |
| Top-level `id`, `_sync_stream` | Overwritten by the framework | Same (limit) |
| Top-level `_timestamp` that is no date | Rejected | Same (limit) |
| A field that is a number, a string and an object in three documents | Two rejected | Same (limit) |
| Arrays that mix values and objects, 60 levels of nesting | Rejected | Same (limit) |
| 5 MB and 16 MB documents | Dropped by `max_text_document_size` | Same (limit), the stream goes on |
| 39 documents in a row that Elasticsearch rejects, in a full sync | **The sync hangs forever** | The sync fails with the error monitor message |
| Same while streaming | The job fails on every attempt, a new job every scheduler pass | The job fails on every attempt with a growing delay (limit) |

### 2. Change stream semantics

| Scenario | Before | After |
| --- | --- | --- |
| 20,000 updates of one document, then `updateMany` on 5,000 | Converged in 5 s | Converged |
| 3,000 documents inserted, updated and deleted in one ordered bulk | Converged | Converged |
| 200 ids deleted and inserted again 40 times | Converged | Converged |
| 2,000 replaces, then `$unset` and `$rename` | Converged | Converged |
| Transaction with inserts, updates, deletes and two changes of one document; aborted transaction; transaction of 40 MB | Converged | Converged |
| Update of a 16 MB document | Stream goes on, the document is over the size cap | Same |
| Update whose event is 24 MB (8 MB changed in a 16 MB document) | **Stream fails for good** | Stream goes on |
| Capped collection that removes 300 documents | Converged | Converged |
| TTL index removes 500 documents | Converged | Converged |
| Time series collection, view | Full sync works. Streaming fails with a server error on every attempt | Full sync works and stores no position, the catalog offers no streaming, a streaming job fails once with a clear message |
| Collection renamed, dropped, database dropped, another collection renamed onto it | Job fails with "Run a full sync", position removed, no new job; full sync recovers and streaming restarts | Same |
| Collection dropped and recreated while the service is down | Same | Same |

Pre- and post-images are not used by the connector, so their absence has no effect.

### 3. Failure injection

| Scenario | Iterations | Before | After |
| --- | --- | --- | --- |
| `SIGKILL` while streaming under load, restart after 0 to 6 s | 9 | 7 of 7 | 2 of 2 |
| `SIGKILL`, restart, `SIGKILL` again before the takeover | 5 | 1 of 1 | 4 of 4 |
| `SIGINT`, restart | 4 | 2 of 2 | 2 of 2 |
| Full sync under load, `SIGKILL` around its end | 11 | 2 of 2, with documents so small that the read was over within two batches | 5 of 9. In the other 4 a full sync was still running at the kill and the test only waited 4 minutes, see the next row |
| Full sync of 60 MB under load, `SIGKILL` while it runs | 5 | not run | 5 of 5, converged about 300 s after the restart, when the idle job cleanup had failed the full sync |
| Two service instances: both started at once, one killed, jobs canceled, one frozen for 65 to 100 s | 3 before, 10 after | 1 of 3: two streaming jobs per connector, jobs failed with `ConnectorJobNotRunningError` | 10 of 10, and 5 of 5 on a stock Elasticsearch 8.19 |
| Primary step-down, primary killed, primary frozen, secondary frozen, step-down during a full sync, all members frozen for 40 to 80 s | 28 | not run | 28 of 28 |
| Full sync reads from a secondary that is behind (300 changes not applied yet) | 1 | **100 missing, 100 resurrected, 200 stale for good** | Converged, the full sync waits for the secondary |
| mongod restarted under a full sync of 150,000 documents | 5 | not run | 5 failed full syncs, nothing deleted, converged |
| Elasticsearch: 429 on items and on requests, lost answers, 502 after applying, slow bulk, 503 and hanging for 10 to 150 s, with and without a full sync at the same time | 25 | not run | 25 of 25. Outages over 60 s end in a takeover of the job by the same service |
| Oplog rolled over the saved resume token while the service was down | 1 | not run | Job fails with "Run a full sync", position removed, one job; full sync recovers, streaming restarts |
| Advanced sync rule (`find` filter) with the streaming flag set | 1 | A failed job every scheduler pass | No job, the full sync stores no position |
| Basic rule: documents start and stop matching while streaming | 1 | Converged | Converged |
| Basic rule removed while streaming | 1 | **Ignored by the running job** | The job ends, the next one applies it |
| Collection of the connector changed while streaming | 1 | **The old collection keeps streaming into the index** | The job ends, a full sync is needed, converged after it |
| Incremental job on a MongoDB connector | 1 | Fails with "does not support incremental sync", streaming resumes | Same |
| Standalone server | 1 | not run | Full sync works, streaming fails once with a clear message |

### 4. Topology

| Scenario | Iterations | After |
| --- | --- | --- |
| Sharded cluster, hashed and range shard key, streaming under load | 3 | 3 of 3 |
| Chunks moved between the shards while streaming, documents change shards | 3 | 3 of 3 |
| Chunks moved while a full sync runs under load | 6 | 6 of 6 |
| A shard frozen for 20 and 90 s, killed for 20 s while streaming | 11 | 9 of 9 with the retry. Before it a killed shard failed the job |
| Full sync with a shard down | 3 | Fails, nothing deleted. Streaming and full syncs recover when the shard is back |
| `mongos` restarted while streaming | 1 | 1 of 1 |

On the sharded cluster the index converged 12 to 22 seconds after the last write, on replica sets 1 to 5 seconds.

### 5. Scale

Default bulk and checkpoint settings, one connector, documents of about 100 bytes.

| Run | Result |
| --- | --- |
| Full sync of 2,000,000 documents | 254 s, 7,900 documents per second, service memory (RSS) 258 MB, index equal to the collection |
| Full sync of 500,000 documents | 58 s, 8,700 documents per second, RSS 267 MB |
| Streaming at 460 to 3,200 mixed operations per second for 60 to 90 s per rate, on the 2,000,000 documents | A probe insert was searchable 0.05 to 0.6 s after the write at every rate, RSS 174 to 250 MB without growth. Afterwards 2,100,505 documents equal |
| Burst: 1,000,000 inserts in 10 s (100,000 per second) while streaming | The stream applied 5,500 documents per second and had caught up after 181 s. RSS stayed at 197 MB, peak 217 MB. 1,100,000 documents equal |
| Soak: 61 minutes at about 400 operations per second, 1.5 million operations | One streaming job, no failure. The oracle ran every 10 minutes: 6 of 6 equal, up to 494,517 documents. RSS went from 176 MB to 93 MB |

The writers could not push the MongoDB container beyond 3,200 mixed operations per second, so sustained backpressure was only reached with the insert burst. Under backpressure the stream reads the change stream as fast as Elasticsearch takes the writes, nothing queues up in the service.

## Defects

Severity: critical loses data or blocks syncing without an error, high needs manual repair, medium recovers by itself or is noisy.

| # | Severity | Where | Defect | Root cause | Fix |
| --- | --- | --- | --- | --- | --- |
| 1 | Critical | `es/sink.py` | A full sync of a checkpointing source hangs forever when a bulk request fails near its end, for example when the error monitor trips. The job keeps reporting. | Before it deletes stale documents the extractor waits for the sink to settle. The failed batch stays unresolved, the sink waits for the next queue item, nobody looks at the failed request. | The sink fails the waiters of a failed batch and checks for failed requests after every checkpoint. |
| 2 | Critical | MongoDB source | With `readPreference=secondary` a full sync reads a snapshot that is older than the position it stores for the stream. Changes in between are lost for good. | The position is the primary's `operationTime`, the read went to a secondary without waiting for it. | Position and read share a causally consistent session. |
| 3 | Critical | MongoDB source | Documents with `_id` 0, `false` or `null` are never indexed. | The framework only turns truthy ids into text and the sink skips falsy ids. | The source turns every id into text. |
| 4 | High | MongoDB source | One document with a regular expression, MinKey or MaxKey fails every full sync. | The values reach the bulk request unserialized. | Serialized as pattern and `null`, unknown types as text. |
| 5 | High | MongoDB source | An update event over 16 MB fails the change stream on every attempt. | The event carries the changed fields and the looked up document. | The stream projects the three fields it uses. |
| 6 | High | Runner, protocol | With two service instances a connector gets two streaming jobs and both instances run them. A worker that was frozen for more than 60 s suspends the job under the worker that took it over, which then fails. | Jobs are claimed unconditionally, the scheduler's check and create are not atomic, a worker never checks that the job is still its own. | Claim conditional on the sequence number, `worker_id` on the job, the earlier job of a connector wins. |
| 7 | High | Runner | A streaming job uses the configuration, sync rules and pipeline it was created with forever, also after a suspend. A changed collection keeps the old one streaming into the index. | The job carries a copy and nothing compares it. | The job ends when the copy differs from the connector. |
| 8 | Medium | MongoDB source | A document with NaN or Infinity (double or Decimal128) is rejected by Elasticsearch. | Serialized as the JSON literal `NaN`. | Indexed as `null`. |
| 9 | Medium | MongoDB source | A streaming job on a view or time series collection fails with a server error on every attempt, and the catalog offers streaming for them. | Nothing checks the collection type. | A full sync stores no position for them, discovery offers full only. |
| 10 | Medium | MongoDB source | With advanced sync rules a streaming job fails on every attempt, and a full sync with rules stores a position a stream would continue from. | The stream can't apply the rule. | No position with advanced rules, a streaming job that finds them removes the position. |
| 11 | Medium | MongoDB source | A shard or `mongos` outage, or an election longer than server selection, fails the streaming job. A job started on demand stays failed. | The driver resumes once. | The source opens the stream again where it stopped for up to 5 minutes. |
| 12 | Medium | Scheduler | A failed streaming job is created again on every scheduler pass, without end for a permanent error. | No delay. | 15 seconds, doubled per failure in the last hour, up to 15 minutes. |
| 13 | Medium | Scheduler | After a failed full sync a failed streaming job is not started again until a full sync completes. | The keep-alive required `last_sync_status: completed`. | A stored position is enough. |
| 14 | Medium | Runner | A waiting full sync stays pending for as long as the source of the streaming job hangs, for example while a shard is down. | The streaming job only stops at a checkpoint of its source. | After 30 seconds the job is suspended at its last acknowledged checkpoint. |
| 15 | Low | `catalog.py`, MongoDB source | A first discovery that fails runs again on every scheduler pass with a stack trace. MongoDB discovery fails on a date the configured conversion refuses. | A connector without a catalog was always due. | It waits for the interval, discovery reads dates leniently. |

Two of the fixes had bugs of their own that the scenarios caught on the next run: the restart delay raised on its first failed job, and the retry raised when a stream could not be opened again. Both are fixed and have a unit test.

Each fix has a unit test in `tests/sources/test_mongo.py`, `tests/test_streaming.py`, `tests/test_checkpointing.py`, `tests/protocol/test_connectors.py`, `tests/services/test_job_scheduling.py` or `tests/test_catalog.py`.

Shared framework files changed: `connectors/es/sink.py`, `connectors/sync_job_runner.py`, `connectors/protocol/connectors.py`, `connectors/services/job_scheduling.py`, `connectors/catalog.py`.

## Open limits, with evidence

| Limit | Evidence |
| --- | --- |
| Ids with the same text share a document | Data shapes: 11 documents become 6, a delete of `2` removes the document of `"2"` |
| A full sync is not resumable and recovery after a killed worker takes 5 minutes | Kill during a full sync: the job stays `in_progress` until the idle job cleanup fails it, streaming and new full syncs wait that long, the next full sync starts from the first document |
| A frozen worker can write up to 5 seconds of old changes after its job was taken over | Not observed in 5 runs with one instance frozen for 65 to 100 s. It follows from the code: the worker checks its job every 5 seconds and bulk requests in flight are not fenced |
| Rejected documents are skipped | Data shapes: mapping conflicts, depth, metadata field names |
| A burst of rejected documents and an out-of-range date stall the stream | Streaming fails on every attempt: 3 jobs in 90 seconds with the growing delay. It continued within one delay after `datetime_conversion` was changed |
| The oplog has to cover a full sync and its replay | Lost history is detected after the fact, see the oplog scenario |
| Changes on a sharded cluster arrive up to 10 seconds later than on a replica set | Convergence times above |
| A basic rule change does not reach documents that are already indexed | By design, until the next full sync |
| The possible gap between `operationTime` and the first read | Not reproduced: 300 rounds of 32 writers on 200 documents with a snapshot and a stream from the `operationTime` of a `ping` lost no write |

## Not tested

- MongoDB versions before 6.0. On 6.0 and 8.0 only the change stream semantics ran, on a single-member replica set.
- MongoDB Atlas, authentication, TLS, SRV connection strings.
- A network partition between members with packet loss. Members were frozen, killed and restarted instead.
- Elasticsearch under real load. 429 and slow answers came from the proxy.
- Stock Elasticsearch without the streaming job type and the checkpoint endpoint, except for the two-instance scenario on 8.19.14.
- Whole bulk requests answered with 429 ran once. Item failures, lost answers, 502 and 503 ran several times each.
- The Kibana UI. Jobs were started and canceled through the connector API, which is what the UI calls.
- The agent component, which does not start the streaming service.
- Collections larger than 2 million documents, and a soak longer than the one above.
- Several connectors on one collection, and one connector per collection for hundreds of collections.

## Verdict

This is the verdict of the first round. [Status of the blockers of the first round](#status-of-the-blockers-of-the-first-round) says what the second round changed.

Full syncs of the MongoDB connector are in better shape than before this work: the hang, the skipped ids and the failing BSON types are fixed and a failed read never deleted a document in any run.

Streaming is not ready for production:

1. Fencing stops at the job document. A worker that hangs and continues can still write old changes for a few seconds. Closing this needs a check on the write path in Elasticsearch or a lease that the worker verifies before every bulk request.
2. Recovery times are constants: 60 seconds after a crash while streaming, 5 minutes after a crash during a full sync.
3. Full syncs are not resumable, and streaming depends on one that completes within the oplog window. Large collections on busy clusters can't get started.
4. One poison event stalls a stream until someone changes the data, the mapping or a setting. There is no dead letter path and no alert besides failed jobs.
5. Lag is not measured, so nothing tells an operator that a stream is behind.
6. Failures and topologies were only tested on MongoDB 7.0 without authentication, on a prototype Elasticsearch.
7. Id collisions between `_id` values of different types are silent.

Since this report the framework changed for items 1, 2, 4 and 5, see [operations.md](operations.md) for the design and the runs:

- 1: a worker that lost its job sends no bulk request, a request that was already on its way is rejected by Elasticsearch through the version of the documents, and positions are tied to the claim. What is left is an old index operation that arrives more than `index.gc_deletes`, which jobs raise to 30 minutes, after the new worker deleted the document.
- 2: `service.streaming_takeover_timeout` and `service.idle_job_timeout` replace the constants.
- 4: a document Elasticsearch rejects is skipped and recorded on the job, and the thresholds count over time. An event the source itself can't read, like a date outside the range of the configured conversion, still stops the stream.
- 5: `sync_health` on the job and the connector has the lag.

The rows above about a frozen worker and about rejected documents describe the code as it was tested here.

## Rerun

The harness is in [`app/connectors_service/tests/sources/fixtures/mongodb/hardening`](../../app/connectors_service/tests/sources/fixtures/mongodb/hardening/README.md): `harness.py` (topologies, service, connectors, writers, oracle), one script per ladder step and `esproxy.py`. It needs Docker, the `mongo:7` image, an Elasticsearch with the streaming job type on `localhost:19750` (`MDBH_ES_URL`) and the virtual environment of this repository. Containers are named `mdbh-*` (`MDBH_PREFIX`) and use ports 19750 to 19849 (`MDBH_PORT_BASE`). The README has the setup, every command and what runs on a stock Elasticsearch.

```sh
cd app/connectors_service/tests/sources/fixtures/mongodb/hardening
PY=../../../../../.venv/bin/python
./run.sh shapes s1_shapes.py                      # 1. data shapes, output in logs/shapes.out
./run.sh semantics s2_semantics.py                # 2. change stream semantics
./run.sh kill s3_kill.py 16 stream double term handoff snapshot --docs 30000 --payload 2000
./run.sh compete s3_compete.py 10                 # two service instances
./run.sh failover s4_rs3.py failover 12 --docs 30000 --payload 2000
./run.sh lag s4_rs3.py secondary_lag
./run.sh sharded s5_sharded.py
./run.sh es s6_es_faults.py 16
./run.sh scale s7_scale.py load --docs 2000000
./run.sh soak s7_scale.py soak --minutes 60
./run.sh misc s8_misc.py                          # rules, configuration change, failed reads, standalone, oplog
$PY summary.py                                    # pass and fail counts from results.jsonl
```

`MDBH_BASE=1 MDBH_BASE_DIR=<worktree>/app/connectors_service` runs a script against the code of another commit, such as the one the branch started from.

## Second round: resumable full sync, oplog window, ids, poison values, security

This round closes the blockers of the first round that belong to the MongoDB source: full syncs that start again from zero, an oplog nobody checks, ids that collide, values that stop a sync, and the untested authentication, TLS and server versions. Fencing, the rejected-document policy and the lag metric are framework work on another branch and are not part of it.

### Setup

| Part | Version |
| --- | --- |
| MongoDB | 6.0.28, 7.0.50 and 8.0.40 in Docker: single-member and three-member replica sets, a sharded cluster (7.0), a replica set with `--auth` and a key file, a `mongod` with `--tlsMode requireTLS` and a private CA. The order of mixed-type ids was also checked on 8.3.18 |
| Elasticsearch | The same 9.7.0-SNAPSHOT prototype build |
| Connector service | `elastic-ingest` from this branch. Kill scenarios run with the idle job threshold at 20 seconds, where the product waits 5 minutes before it fails the job of a dead worker. The oplog scenarios check the oplog every 5 seconds, where the product checks once a minute |

The oracle is the one of the first round. Its expected ids are written independently of the connector.

### Scenarios

#### Resumable full sync

| Scenario | Runs | Result |
| --- | --- | --- |
| A collection with 64 ids of every BSON type an `_id` can have (MinKey, null, NaN and infinities, int, long, double, decimal, strings, embedded documents, binary subtypes 0, 3, 4, 5 and 128, ObjectIds, booleans, dates inside and outside the years 1 to 9999, timestamps, JavaScript, MaxKey). The source is driven directly, with a checkpoint after every document: a sync is cut after every checkpoint and continued from it | 636 resumes: 64 positions on 6.0, 7.0 and 8.3, each also on a collection with a case-insensitive default collation (62 ids) and on a clustered collection, and through `mongos` on a collection sharded by hashed `_id` | Every resume gives the documents of the collection once and in its order. Before the fixes of defects 16 and 18: 6 of 16 runs failed |
| 150,000 ObjectIds and 3,050 ids of other types (numbers, strings, embedded documents and the colliding groups), writes at 150 operations per second, 4 `SIGKILL`s of the service, streaming afterwards | 1 | Converged, 157,139 documents, no id twice. Position of the first attempt kept |
| Ladder: 3,000,000 documents on 7.0, writes at 300 operations per second all over the `_id` range, 12 interruptions at random moments: 6 times the service (`SIGKILL` or `SIGINT`), 6 times `mongod` restarted without notice | 1 | Equal: 3,014,725 documents, none missing, resurrected or stale. One snapshot, one position, 6 resumes. `mongod` restarts did not fail the job. 219,152 documents read twice (7.3%), 49,267 at most per interruption. 747 s, an uninterrupted sync of this collection takes about 500 s |
| Ladder: 3,000,000 documents on 8.0, 12 `SIGKILL`s | 1 | Equal: 3,018,023 documents. 11 resumes, one position. 410,090 documents read twice (13.7%), 55,021 at most per kill |
| Ladder: 2,000,000 documents on 6.0, 8 interruptions (5 `SIGKILL`, 2 `SIGINT`, 1 `mongod` restart) | 1 | Equal: 2,031,192 documents. A clean stop saves the position (752 and 827 documents read twice) and the job is resumed as `suspended`. The script started a new full sync after each clean stop, so this run holds three snapshots, each with one position. 69,253 documents at most read twice per kill |
| Advanced rules, 150,000 documents, `SIGKILL` in the middle of a full sync after 15,000 documents were deleted: `find` with a projection, `find` with a filter, `aggregate` | 3 | The projection is continued after the saved `_id` (37,000 documents in). The filter and the pipeline start again. All three end equal to what the rule selects, the deleted documents are gone, no position is stored |

What is read twice after a kill is bounded by the checkpoint settings: the position is saved every `elasticsearch.bulk.checkpoint.interval` seconds (30) or `max_docs` documents (50,000), checked every 5 seconds. At 6,000 to 8,000 documents per second that is 50,000 to 90,000 documents, whatever the size of the collection.

#### Oplog window

A second collection is written and deleted at 60 MB per second, which leaves an oplog of 17 to 33 seconds on 7.0. 500,000 documents on 7.0, where an uninterrupted full sync takes about 70 seconds, and 2,000,000 documents on 6.0 and 8.0 (330 to 360 seconds), where the oplog kept up to 54 seconds while a sync ran. The first run on 7.0 predates the merge of the framework work, the others ran on the merged code.

With 500,000 documents on 6.0 and 8.0 the position was still in the oplog when the sync ended: the sync logged the warning three times, completed with a position, and streaming started. The estimate says "likely", the server decides.

| Scenario | Runs | Result |
| --- | --- | --- |
| Nobody streams | 3 on 7.0, 1 each on 6.0 and 8.0. The first run on 7.0 is recorded as failed because the script checked the streaming job too early | 25 seconds into the sync the warning: "The oplog covers 33 s ... This full sync of 'r3.big' started 25 s ago, has read 186000 of about 500000 documents and needs about 43 s more. Its start position is likely to leave the oplog ... Make the oplog cover at least ...". Then "The oplog no longer has the position ... This sync goes on and stores no position". The sync completes, the index equals the collection, no position, a streaming job fails with "Run a full sync" |
| Stream selected for streaming | 3 on 7.0, 1 each on 6.0 and 8.0 | The sync fails after 34 to 64 seconds with the message and `replSetResizeOplog`. 100 documents deleted before it stay in the index, the snapshot is dropped. With the oplog left alone the next full sync starts from the beginning, completes, streaming starts and converges |
| Position lost while the worker is down | 3 on 7.0, 1 each on 6.0 and 8.0 | The resumed sync fails 9 seconds after it started. The next one starts over, completes and converges |
| Stream lost its resume token (first round scenario) | 1 | Unchanged: the job fails once, the next full sync stores a position, streaming restarts |

No other scenario of this round logged a lost position or a warning about the oplog.

#### Ids and values

| Shape | Result |
| --- | --- |
| The colliding ids of the first round: 1 and "1", an ObjectId and its hex string, an embedded document, the same fields in another order and the text of its representation, `true` and "True", a date and its ISO text | 14 documents are 14 documents, in the full sync and in the stream. Before: 11 became 6 |
| 29 more: null, "None" and "null:", `false`, "False" and "bool:false", 0, "0" and "int:0", "" and "string:", a UUID and its text, binary and its base64 text, a date outside the supported range, its milliseconds as number and as text, an embedded document and the text of its new id, decimals and doubles with their text, a timestamp and its text | 32 documents are 32 documents. In the stream 3, "3" and "int:3" are three documents and deleting one leaves the others |
| `_id` 0, `false`, `null`, `""` | Indexed. `""` was skipped before |
| `_id` of every type, 600 character strings | Converged |
| Dates outside the years 1 to 9999, default `datetime_conversion` | Full sync completes, the stream goes on. Indexed as the nearest date, one warning per document. Before: every full sync failed and the stream stalled |
| The same with `DATETIME_AUTO` | The two documents with the number are indexed, the one with a date in range is rejected: the number came first in `_id` order and Elasticsearch mapped the field as `long`. In the first round the order was the other way around. A limit of this setting, see [Values](mongodb.md#values) |
| A string that is no UTF-8 | Indexed with U+FFFD, in the full sync and in the stream. Unit test for the driver option, since the failing read could not be shown through the service before the change |
| The other shapes of the first round | Same results as in the first round |

#### Authentication and TLS

A single-member replica set with `--auth` and a key file, run on 6.0, 7.0 (twice) and 8.0. Roles are custom roles with exactly the actions named.

| User | Result |
| --- | --- |
| `find` on the collection | Full sync completes and stores a position. The oplog can't be read and no change stream can be opened, both are logged once at `INFO`. A streaming job fails after 9 seconds, once: "The user 'full_only' is not allowed to open a change stream on 'r4.docs'. Streaming needs the 'find' and 'changeStream' actions on the collection ...". The index keeps its 5,000 documents |
| `find` and `changeStream` on the collection | Full sync and streaming converge under writes |
| The same and `find` on `local.oplog.rs` | The same, and the full sync logs the oplog window |
| Built-in `read` on the database | Full sync and streaming converge |
| `changeStream` and `find` revoked while streaming | The job fails with the message above. The index keeps its documents. After the grant the scheduler starts a job and the index converges |
| `find` revoked between two full syncs, after 50 documents were deleted | The full sync fails: "Database 'r4' does not exist or user 'revoked_full' has no privilege on it: a sync needs the 'find' action on the collection". Nothing is deleted |
| No privilege on the database | The connector goes to `error` with the same message, a full sync fails, the index stays empty |
| Wrong password | The connector goes to `error`: "... is not accessible by user 'streamer' ... (Authentication failed. ...)" |

A `mongod` with `--tlsMode requireTLS` and a certificate of a private CA, on 6.0, 7.0 and 8.0:

| Configuration | Result |
| --- | --- |
| `ssl_enabled` with the CA in `ssl_ca`, as PEM and as one line | Full sync and streaming converge |
| `ssl_enabled` without the CA | The sync fails with `CERTIFICATE_VERIFY_FAILED`, nothing is deleted |
| `ssl_enabled` off | The sync fails with "connection closed", nothing is deleted |
| `tls_insecure` | Full sync completes |

`mongodb+srv://`, emulated: a DNS server in the test answers the SRV and TXT records of `cluster.mdbr.test` for a three-member replica set, and the service resolves through it. Full sync, streaming under writes and a step-down converge. This shows that the connector hands an SRV string to the driver and that `ssl_enabled` decides about TLS for it. It is not a test of Atlas.

#### Failure injection on 6.0, 7.0 and 8.0

| Scenario | Iterations | Result |
| --- | --- | --- |
| Three-member replica set: step-down, primary killed, primary frozen, secondary frozen, step-down during a full sync | 12 each on 6.0, 7.0 and 8.0 | 36 of 36 converged, no failed streaming job |
| Full sync reads from a secondary that is behind | 1 each on 6.0, 7.0 and 8.0 | 3 of 3: the full sync waits for the secondary |
| Service: `SIGKILL` while streaming, twice in a row, `SIGINT`, `SIGKILL` around the end of a full sync, `SIGKILL` during a full sync with streaming resumed in between | 10 each on 6.0, 7.0 and 8.0 | 30 of 30 converged. The 10 kills during a full sync converged about 35 s after the restart, with the idle job threshold at 20 s |
| Change stream semantics of the first round | 1 each on 6.0, 7.0 and 8.0 | Same results as in the first round |
| `mongod` restarted under a full sync of 150,000 documents | 5 | 5 full syncs completed, converged. In the first round they failed and the next one started again |
| Sharded cluster (7.0): streaming, chunk moves while streaming and during 3 full syncs, a shard frozen or killed, full sync with a shard down, `mongos` restarted | 11 | 11 of 11. The full sync reads in `_id` order through `mongos`. A full sync with a shard down fails and deletes nothing |
| Elasticsearch faults behind the proxy: 502 after applying, item 429, lost answers, slow bulk, down for 136 s, with and without a full sync | 8 | 8 of 8 |
| Sync rules, configuration change, incremental job, standalone server | 7 | 7 of 7, as in the first round |

#### On the merged code

The framework work (write fencing with an epoch as external document version, the record of rejected documents, lag reporting, configurable timeouts) was merged into this branch after the runs above. A resumed full sync is a new claim with a higher write epoch. These ran again on the merged code, with `service.idle_job_timeout` at 20 seconds:

| Scenario | Result |
| --- | --- |
| Ladder: 3,000,000 documents on 7.0, 12 interruptions (5 `SIGKILL`, 4 `SIGINT`, 3 `mongod` restarts), writes at 300 operations per second, streaming afterwards | Equal: 3,051,232 documents. The last attempt chain was killed 5 times and resumed with one position. Documents written by earlier attempts and earlier snapshots were overwritten, and the sweep at the end deleted 15,590 documents that were deleted in the collection. The script started a new full sync after each clean stop, so the run holds four snapshots and is recorded as failed by its check that one position is kept. 67,750 documents at most read twice per kill |
| 150,000 ObjectIds and 3,050 ids of other types, 4 `SIGKILL`s, streaming afterwards | Converged, 160,932 documents, no id twice, one position |
| Data shapes: the id cases, dates, strings that are no UTF-8 | Same results. With `DATETIME_AUTO` the document that Elasticsearch rejects is recorded on the job with its id and the reason, in the full sync and in the stream, and `sync_health` lists `rejected_documents`. With the default nothing is rejected |
| Change stream semantics: 20,000 updates of one document, insert, update and delete in one bulk, 200 ids deleted and inserted again 40 times, replaces, transactions | Converged |
| Service kills: 4 during a full sync with streaming resumed in between, 2 around the end of a full sync, 2 while streaming | 8 of 8 converged, 59 to 76 seconds after the restart |
| Oplog window: all three scenarios on 6.0, 7.0 and 8.0 | As in the table above |
| Advanced rules with a kill | The projection is continued, filter and pipeline start again, all equal |
| Authentication | 13 of 13 checks |

Cost of the ordered read, one run each on a quiet machine, 2,000,000 documents of about 100 bytes with ObjectIds, no writes: 350 seconds (5,700 documents per second) with the code before this work and 391 seconds (5,100 per second) with it, both on the merged framework. The read along the `_id` index with its checkpoints is about 12% slower.

Changes to the same ids are applied slower on the merged framework than in the first round, on a quiet machine: 3,000 documents inserted, updated and deleted in one bulk converge after 39 to 51 seconds (first round: 15), and 200 ids deleted and inserted again 40 times after 104 to 147 seconds (first round: 21). The lower numbers are the merged framework without this work, the higher ones with it, one run each. The cause was not investigated, it is in the write path of the framework.

Not run again on the merged code: the failover ladder, the sharded cluster, TLS, the SRV emulation, the Elasticsearch faults and the ladders on 6.0 and 8.0.

### Defects

Numbers continue the list of the first round. Each fix has a unit test in `tests/sources/test_mongo.py` or `tests/test_checkpointing.py`.

| # | Severity | Where | Defect | Found by | Fix |
| --- | --- | --- | --- | --- | --- |
| 16 | Critical, in the new code | MongoDB source | The saved position of an embedded document used as `_id` held the serialized values: a date as text. The next attempt continued at another place of the order and read documents twice or not at all. | Resume after every document | `serialize` changes embedded documents in place, the position is copied first. |
| 17 | High, in the new code | MongoDB source | The first resume failed with "Expected field min to be of type object". | Kill during a full sync | The bound is a document. |
| 18 | Low, in the new code | MongoDB source | On a clustered collection a resumed sync read the MaxKey document twice. | Resume after every document | The scan of a clustered collection includes it, the scan of the `_id` index ends before it and is followed by one lookup. |
| 19 | High | MongoDB source | A streaming job of a user without `changeStream` was retried for 5 minutes and failed with the answer of the server. | Review while writing the authentication scenario | It fails at once and names the actions. A full sync without `find` does the same. |
| 20 | Medium | MongoDB source | For a user without privileges the validation said "Database 'r4' does not exist. Existing databases: ". A wrong password was reported as "not accessible" without the answer of the server. | Authentication scenario | The messages name the missing privilege and pass the answer on. |
| 21 | Medium | MongoDB source | An election during a check of the oplog switched the check off for the rest of the full sync. | Review | Only an answer of the server that the oplog can't be read does that. |
| 22 | Design | MongoDB source | A scan of the `_id` index from a lower bound ends before a document with the `_id` MaxKey, and `$gt` only compares within one BSON type. A resume built on either would skip documents. | Experiment before the implementation | `min` on the hinted index and one lookup of the MaxKey document. |

Not a defect of the connector but a change in behaviour: `DATETIME_AUTO` now rejects other documents than before, because the read order changed (see the shapes table).

One framework change was needed: `SnapshotRestartRequired` in `connectors_sdk/source.py`, `SyncCheckpoints.discard_snapshot` in `connectors/checkpoints.py` and three lines in `connectors/sync_job_runner.py`. Without it a full sync that lost its position could only read on under the same snapshot, and the documents its first attempt wrote and that were deleted since would stay until the full sync after the next.

### Open limits, with evidence

| Limit | Evidence |
| --- | --- |
| The oplog still has to cover a full sync, its interruptions and the replay | Oplog scenarios. The constraint is detected early and stated with numbers, it is not removed |
| No estimate of the oplog window through `mongos` or without `find` on `local.oplog.rs` | Sharded and authentication scenarios: the check whether the position is still there runs, the estimate does not |
| A full sync only fails fast when it knows that streaming is in use | Oplog scenario "nobody streams": completes without a position and logs a warning |
| Numbers, dates, UUIDs, binary and embedded documents as `_id` get new Elasticsearch ids on upgrade | By design, see [Upgrading](mongodb.md#upgrading). Not run as an upgrade test against an index of the released version |
| A collection with random ids that is much larger than the cache of the server is read slower along the `_id` index | Not measured. All collections of this round fit into the cache |
| `DATETIME_AUTO` and `DATETIME_MS` can make Elasticsearch reject documents with dates in range | Shapes table |
| Recovery from a killed full sync waits for the idle job cleanup, 5 minutes | Unchanged, framework. The scenarios shortened it to 20 seconds |

### Not tested

- MongoDB Atlas, real DNS for `mongodb+srv://`, x.509 client certificates, LDAP and Kerberos, key rotation, a certificate that expires while a job runs.
- MongoDB before 6.0. The sharded cluster only on 7.0.
- A cursor that the server removes after its idle time (unit test only), and a session that expires because Elasticsearch stalls for 30 minutes.
- A rollback of writes a full sync already read.
- A network partition with packet loss.
- Collections over 3 million documents, documents larger than a few hundred bytes in the ladders, a collection that does not fit into the cache.
- An upgrade of an index written by the released connector.
- Legacy `uuidRepresentation` options, `_id` strings that are no UTF-8 (documented limits, warnings covered by unit tests).

### Status of the blockers of the first round

| # | Blocker | Status |
| --- | --- | --- |
| 1 | Fencing stops at the job document | Open, framework |
| 2 | Recovery times are constants | Open, framework. A killed full sync now continues where it was once the job is failed |
| 3 | Full syncs are not resumable and depend on the oplog window | Resumable: closed. Oplog window: narrowed, it is checked before and during the sync and a lost position fails fast, the window itself is still required |
| 4 | One poison event stalls a stream | Closed for values of the source (dates, strings that are no UTF-8, missing privileges fail at once). Documents that Elasticsearch rejects are framework work |
| 5 | Lag is not measured | Open, framework |
| 6 | Failures only tested on 7.0 without authentication | Closed for 6.0, 7.0, 8.0, SCRAM users with least privilege and TLS with a private CA. Atlas is not tested |
| 7 | Id collisions | Closed |

### Verdict after the second round

Full syncs are resumable, no value of the source stops them, and no failure of this round deleted a document. Before a release:

1. The new ids need a decision and a release note. Collections whose `_id` is a number, a date, a UUID or an embedded document get new Elasticsearch ids, and the first full sync after the upgrade shows their documents twice until it ends.
2. An upgrade against an index written by the released connector has to be run.
3. A collection with random ids that is larger than the cache of the server has to be measured.

Streaming: the blockers that belong to the MongoDB source are closed or narrowed. It is not ready for production while blockers 1, 2 and 5 and the policy for documents that Elasticsearch rejects are open, and the oplog still has to cover a full sync.

### Rerun

The scripts are in [`app/connectors_service/tests/sources/fixtures/mongodb/hardening`](../../app/connectors_service/tests/sources/fixtures/mongodb/hardening/README.md), with the harness of the first round.

```sh
cd app/connectors_service/tests/sources/fixtures/mongodb/hardening
PY=../../../../../.venv/bin/python
$PY -c "import harness as h; h.start_single(f'{h.PREFIX}-r2-mongo', h.port(16))"
$PY r2_brackets.py "mongodb://localhost:19766/?directConnection=true" --direct [--collation|--clustered]
MDBH_IDLE=20 ./run.sh ladder r1_resume.py --docs 3000000 --kills 12 --payload 100 --rate 300 --action mix --checkpoint 30 --gap 60
MDBH_IDLE=20 ./run.sh zoo r1_resume.py --docs 150000 --kills 4 --zoo
MDBH_IDLE=20 ./run.sh oplog r3_oplog.py
./run.sh auth r4_security.py auth
./run.sh tls r4_security.py tls
./run.sh srv r5_srv.py
MDBH_IDLE=20 ./run.sh rules r6_rules.py
./versions.sh 12                                           # failover on 6.0, 8.0 and 7.0
./kills.sh 10                                              # service kills on 6.0, 8.0 and 7.0
./sharded_all.sh                                           # resume through mongos, sharded ladder
```

`MDBH_MONGO_IMAGE` selects the image, `MDBH_IDLE` the idle job threshold in seconds.

## Third round: write path, change stream during a full sync, upgrade, large collections, remaining scenarios

This round answers what the second round left open: the slow convergence of repeated writes to one id, the oplog that had to cover a full sync, the upgrade of an index written by the released connector, a collection that does not fit into the cache of the server, and the failures that had only been unit tested. It ends with one pass over every scenario of the three rounds and a soak.

### Setup

| Part | Version |
| --- | --- |
| MongoDB | 6.0.28, 7.0.50 and 8.0.40 in Docker: single-member and three-member replica sets, sharded clusters, `--auth`, TLS with a private CA and with client certificates |
| Elasticsearch | The 9.7.0-SNAPSHOT prototype build, and 8.19.14 for the fencing proof |
| Connector service | `elastic-ingest` from this branch. `service.idle_job_timeout` is at its minimum of 60 seconds in the kill scenarios |
| Machine | The one of the first round, shared with another test workload during all of this round: load average 10 to 20 on 14 cores. Throughput numbers of one code state vary by 20% between runs, so runs of different code states were interleaved |

### Repeated writes to one id

The second round measured that 3,000 documents inserted, updated and deleted in one bulk converge after 39 to 51 seconds and 200 ids deleted and inserted again 40 times after 104 to 147 seconds, against 15 and 21 seconds in the first round, and suspected the write path of the merged framework.

**The time is spent in the writer of the test.** The driver sends an ordered bulk as one command per run of the same operation type, so a bulk that alternates deletes and inserts is one command per operation. Each command waits for the journal with the default write concern, and a journal flush in the Docker VM took between 0.3 and 7 milliseconds depending on what else wrote to its disk.

| Measurement | Result |
| --- | --- |
| 200 ids deleted and inserted again 40 times, streaming | Writes done after 100.2 s, index equal to the collection after 101.8 s |
| The same 4,000 writes with no connector and no change stream | 29 s |
| 1,200 of these writes with the default write concern, with `w: 1` | 9.1 s, 0.58 s |
| 1,200 inserts in one command, default write concern | 0.02 s |
| Change stream while the writes run | One `getMore` per write, each returns one event: the stream is waiting for the writer |

With `w: 1` writes the four code states converge alike. "After the last write" is the time from the end of the writes to an index that equals the collection. Two runs each, all on the same MongoDB and Elasticsearch:

| Code | 200 ids flapped 40 times, after the last write | 3,000 insert, update, delete, after the last write | 50,000 inserts while streaming |
| --- | --- | --- | --- |
| Before the first round | 1.7 s, 3.5 s | 0.1 s, 3.2 s | 3,368 and 2,729 per second |
| Before the fencing work | 1.1 s, 3.8 s | 1.2 s, 2.0 s | 2,001 and 3,222 per second |
| Merged framework, start of this round | 0.8 s, 3.1 s | 1.9 s, 2.1 s | 3,272 and 3,202 per second |
| This round | 1.9 s, 2.2 s | 1.8 s, 1.6 s | 3,639 and 3,774 per second |

**A stall in the write path was found on the way and fixed (defect 23).** `MemQueue.put` waited for its timeout task after it got a free slot. That task sleeps `queue_refresh_interval` (1 second) between its checks, so every put that found the queue full cost up to a second, also when the sink freed a slot at once. The queue fills when the source is faster than the sink: a backlog after a pause, a full sync of a fast source, and since the ordering fix every burst of changes to the same ids, because the sink holds a batch back while an earlier batch works on one of its ids. The ordering, one version per bulk request, the lease check and the client retries were measured and are not the cause.

`scripts/bench_write_path.py` feeds the extractor, the queue and the sink from memory and writes to a real Elasticsearch with a write fence:

| Scenario | Before the fix | After |
| --- | --- | --- |
| 200 ids deleted and indexed again 40 times, streaming | 1,591 operations per second, 9.0 of 10.0 s waiting in `put` | 4,761 |
| 3,000 ids indexed and deleted, streaming | 1,783, 3.0 of 3.4 s waiting | 4,826 |
| 50,000 different ids, streaming | 6,804, 4.0 of 7.4 s waiting | 10,902 |
| 200,000 different ids, full sync with checkpoints | 6,725, 14.0 of 29.7 s waiting | 10,252 |

Operations on one id still go to Elasticsearch one request after the other, which is what keeps their order. That is why the first two rows stay below the others.

With MongoDB as the source the gain is smaller, because the change stream with `updateLookup` and the read of the collection are slower than the sink. Catching up after the service was down, two runs each:

| Code | 60,200 changes to 200 ids | 150,000 inserts |
| --- | --- | --- |
| Before the first round | 3,705 and 2,909 per second | 2,475 and 2,895 |
| Before the fencing work | 3,205 and 3,768 | 2,584 and 2,681 |
| Merged framework, start of this round | 3,663 and 4,473 | 3,085 and 2,974 |
| This round | 4,705 and 4,305 | 3,578 and 3,407 |

Full sync of 300,000 documents of 100 bytes, three interleaved runs each:

| Code | Documents per second |
| --- | --- |
| Before the first round | 4,036, 4,838, 4,301 |
| Before the fencing work | 4,645, 5,240, 3,346 |
| Merged framework, start of this round | 3,893, 4,589, 3,988 |
| This round, read in chunks | 3,611, 5,008, 4,126 |

No code state is slower than another beyond the spread of the runs. A CPU profile of the service is the same before the first round and now: a quarter of the time measures the size of each document for the queue (`get_size`), a tenth writes the progress line every 100 documents, the read of the collection is 2%.

**The 12% of the ordered read is not inherent.** Reading the 300,000 documents from the server takes 1.1 to 1.4 seconds in natural order, with one cursor along the `_id` index and in chunks along the `_id` index, three rounds each, with no order between them. The 350 and 391 seconds of the second round were one run each and within the spread measured here.

### Full sync without the oplog constraint

When streaming is in use a full sync now reads the change stream between the chunks of its read and stores a resume token, see [Change stream during a full sync](mongodb.md#change-stream-during-a-full-sync). The scenarios run 1,000,000 documents of 100 bytes on a single-member replica set whose oplog a second collection keeps rolling: 60 MB per second for an oplog of 20 to 56 seconds, 5 MB per second for one of 160 to 260 seconds. Writers change the synced collection at 600 operations per second with `w: 1` (on 7.0 with the default write concern, which the journal of the test machine held at 25 per second).

| Scenario | 6.0 | 7.0 | 8.0 |
| --- | --- | --- | --- |
| Stream not selected, oplog of 39 to 47 s, full sync of 261 s | not run | The start position leaves the oplog 46 s into the sync, the sync completes and stores no position: the constraint as it was | not run |
| Stream selected, oplog of 31 to 56 s, two clean stops and restarts | Completed in 319 s with a resume token, 175,600 writes during the sync. Streaming continued from the token, index equal: 1,031,654 documents | Completed in 324 s, 7,900 writes, equal: 1,001,192 | Completed in 369 s, 163,200 writes, equal: 1,029,146 |
| Stream selected, oplog of 160 to 260 s, four `SIGKILL`s. The oplog has to cover the 60 to 100 s until a killed job is failed and continued | Completed in 723 s, one snapshot, 6 resumes, 410,400 writes, equal: 1,105,871 | Completed in 567 s, one snapshot, 6 resumes, equal: 1,004,814 | Completed in 681 s, one snapshot, 4 resumes, 394,800 writes, equal: 1,071,400. A first run failed, see below |
| Killed, and down until the saved token left the oplog | The continued sync fails after 10 s: "The oplog no longer has the position up to which this full sync ... read the change stream". Nothing deleted, snapshot dropped. The next full sync starts from the beginning, completes, streaming converges | The same after 13 s | The same after 11 s |

Other scenarios of this mechanism:

| Scenario | Runs | Result |
| --- | --- | --- |
| 150,000 documents, 300 writes per second, 3 interruptions (`SIGINT`, 2 `SIGKILL`), 7.0 | 1 | Converged, 153,580 documents, one snapshot, a token in every saved state |
| Reads from secondaries, one of which stops applying the oplog for two of every three seconds. Elasticsearch slowed down so that chunks wait in the queue. 400 to 800 writes per second, 7.0 | 5 | Converged in 5 of 5, nothing stale. One run with a secondary delayed by 4 s, four with a secondary that stops applying: 1,880 to 2,970 reads per run, half of them answered by the lagging member, 190,000 to 315,000 writes during a full sync of 6 to 10 minutes |
| The same with the change stream opened outside the session of the read (a change to the code for this test) | 4 | 1 of 4 runs left 13 documents in the index that were deleted in the collection: a chunk from the lagging member wrote an older copy over a delete the stream had already delivered. Whether it happens depends on which member the stream is opened on. This is what the shared session prevents |
| Resume after every document of a collection with ids of every BSON type, read in chunks: plain, with a case-insensitive collation, clustered, 7.0 | 190 resumes | Every resume gives the documents of the collection once and in its order |
| The same with six documents of 9 MB among them, chunks of 1, 4 and 1000 documents | 97 resumes | The same. Two of these documents do not fit into one answer of the server, which is what defect 24 hung on |

### Upgrade from the released connector

The released code (`main`) synced a collection into an index, with its own service and virtual environment. Then the service of this branch was started on the same connector documents and indices. MongoDB 7.0, single-member replica set.

| Scenario | Runs | Result |
| --- | --- | --- |
| Released code: full sync of 28 id shapes plus 3,000 ObjectId and plain-string ids | 1 | 3,020 of 3,028 indexed. `0`, `false`, `null` and `""` are never indexed. An ObjectId and its hex string, `7` and `"7"`, a date and its ISO text, a UUID and its text share one document each. `sync_cursor` is null, the index has no `_sync_snapshot` and `_sync_stream` |
| New code started on that connector | 1 | The connector stays `connected`, `sync_cursor: null` is accepted. Only `features` changes, it gains `streaming_sync.enabled` |
| Streaming before the first full sync of the new code: a job on demand, then `scheduling.streaming.enabled` for 45 s, while documents with changed ids are updated, deleted and inserted | 1 | The job on demand fails at once: "no full sync stored a change stream position ... Run a full sync". The scheduler creates no job. The index is unchanged: ids, versions and sources |
| Incremental job | 1 | Fails with "does not support incremental sync", index untouched |
| First full sync of the new code, the id shapes | 1 | Index equals the collection, 3,028 documents. 3,006 ids kept, 13 changed, 8 documents indexed for the first time, 11 documents with old ids deleted, none left. A position is stored |
| Streaming after it: updates and deletes of documents whose id changed, one insert | 1 | Converged. Writes go to the new ids, no old id comes back. Deleting the number `7` leaves the string `"7"` |
| Only ObjectIds and plain strings, 3,000 documents | 1 | The same ids before and after, nothing deleted, every document rewritten in place |
| First full sync polled every 0.5 s: 45,000 documents of which 42,000 change their id, bulk requests slowed down | 39 polls | At every poll every document is in the index under its old or its new id. The old ids only go when all 45,000 new ones are there |
| `SIGKILL` twice during the first full sync, after 9,600 and 16,900 new ids | 1 | No old id missing at either kill, 2 resumes, nothing missing at any poll. Ends equal, 42,000 old ids deleted |
| `SIGKILL` while the old ids are deleted, 37,100 left | 1 | Nothing missing. The next full sync reads 1,000 documents again and deletes the remaining 37,100 |
| First full sync fails on `index.blocks.write` | 1 | Fails with "can't be written", the ids are unchanged. The next full sync ends equal, 7,000 old ids deleted |
| MongoDB stopped during the read and kept down, 60,000 documents of 1 KB | 1 | The sync fails after 350 s, nothing deleted, no old id missing, 16,050 new ids written. A streaming job then fails without writing. The next full sync continues and ends equal |
| A document that no sync wrote, put into the index | 1 each | Deleted by the full sync of the released code and by the one of the new code |
| Scheduled full sync on the upgraded connector | 1 | Completed, equal |
| A job the released service left `suspended` at shutdown | 1 | The new code continued it as a full sync |
| A string `_id` that equals the new id of another document: `"int:1"` next to `1`, `"null:"` next to null, `"double:1.5"` next to 1.5, in 30,000 documents | 53 polls | Ends equal. The three string documents were missing in 13 to 14 polls, see [Upgrading](mongodb.md#upgrading) |

After this round the id scheme became a setting that is off for connectors that exist, see [Fourth round](#fourth-round-typed-ids-as-a-setting). With it off streaming is refused, and the collisions and the four ids that are never indexed stay.

### A collection that does not fit into the memory of the server

5,830,000 documents of 183 bytes with random 28 character hex strings as `_id`, inserted in random order: 1,021 MB of data (321 MB on disk) and a 700 MB `_id` index, against a WiredTiger cache of 256 MB, MongoDB 7.0. The container had 640 MB, which leaves no room for the files in the page cache of the operating system, or 2 GB, which holds them. Measured at the server with the reads the connector does, not through Elasticsearch.

| Read of the 5,830,000 documents | Documents per second | Whole collection | Server |
| --- | --- | --- | --- |
| Natural order, 640 MB | 198,000 | 29 s | 44 MB per second read into the cache, 410 pages per second evicted |
| One cursor along `_id`, 640 MB | 302 | 5.4 h, extrapolated from 585 s | 14 MB per second read from disk, 444 pages per second evicted |
| Chunks along `_id` as the connector reads, 640 MB | 205 | 7.9 h, extrapolated from 303 s | 10 MB per second read from disk, 235 pages per second evicted |
| Natural order, 2 GB | 104,000 | 56 s | 23 MB per second into the cache |
| One cursor along `_id`, 2 GB | 6,070, then 17,700 with a warm page cache | 16 min, then 5.5 min | 0.6 to 1.6 GB per second into the cache, 5,400 to 15,000 pages per second evicted |
| Chunks along `_id`, 2 GB | 12,500 | 7.8 min | 1.15 GB per second into the cache, 10,500 pages per second evicted, application threads evict |

| Control, everything in the cache | Natural | Cursor along `_id` | Chunks along `_id` |
| --- | --- | --- | --- |
| 2,000,000 ObjectIds, three alternating rounds | 209,000 to 242,000 | 218,000 to 245,000 | 145,000 to 174,000 |
| 2,000,000 random ids, three rounds | 193,000 to 239,000 | 108,000 to 121,000 | 84,000 to 86,000 |
| 5,830,000 ObjectIds, cache 256 MB, 640 MB, one run | 167,000 | 119,000 | 83,000 |

- With random ids the order of the `_id` index is a random order in the files. When the files are not in memory every document costs a read from disk: the read along `_id` is 650 to 970 times slower than natural order, about 200 documents per second on the test machine. A full sync of this collection would take hours where the natural order needs a minute to read it.
- When the files fit into the memory of the machine and only the WiredTiger cache is too small, the read along `_id` is 6 to 17 times slower than natural order and still faster than the 4,000 to 5,000 documents per second the sync writes. It turns the cache over completely: gigabytes per second read into it, client operations take part in the eviction.
- ObjectIds and other ids that grow with time are not affected: the order of the index is the order of the files.
- In the cache, chunks cost 2 to 3 microseconds per document more than one cursor, of the 200 to 250 microseconds a document takes through the sync.
- The latency of 40 point reads and updates per second next to the read was measured and says nothing: that workload was bound by the disk also without the read.
- Resume on random ids, at the source: 600,000 documents cut six times in the middle of a chunk and continued from the saved state give the order of the `_id` index, none missing, none twice.

Natural order as the alternative:

| Question | Result |
| --- | --- |
| Is a scan in natural order complete while documents change? | 5 scans of 200,000 documents in slow batches on 6.0, 7.0 and 8.0, while a writer updates, grows documents by up to 20 KB, deletes and inserts: no document that existed throughout was missed, none was seen twice |
| Can it continue after an interruption? | No. `min` can't be combined with `$natural`, and `$recordId` is no query operator, on 6.0, 7.0 and 8.0. The internal `$_resumeAfter` option fails once the record it points to is deleted |

Through the connector, on 1,500,000 documents of 460 bytes that do not compress (689 MB, `_id` index 84 MB), cache 256 MB, container 640 MB:

| Full sync | Result |
| --- | --- |
| `read_order: _id` (default), measured for 4 minutes, two runs | 221 and 712 documents per second, depending on what else used the disk. The whole collection would take 0.6 to 1.9 hours |
| `read_order: natural`, 100 writes per second, streaming afterwards, two runs | 3,839 and 3,432 documents per second. Index equal to the collection, 1,507,020 and 1,507,738 documents |
| `read_order: natural`, `SIGKILL` after 40 s, two runs | No progress saved, the next full sync starts again: 5,181 and 3,927 documents per second, index equal |

The connector got the setting `read_order` for this case, see [Read order](mongodb.md#read-order). A full sync in natural order is not resumable and does not read the change stream. Not measured: reading from a secondary, and how large the cache has to be for the read along `_id` to stay fast.

### Remaining scenarios of the second round

MongoDB 7.0 unless noted. "Both modes" means a full sync that reads the change stream and one that does not.

| Scenario | Runs | Result |
| --- | --- | --- |
| Full sync held up for 300 s, by a hanging Elasticsearch and by `SIGSTOP`, on a server with `cursorTimeoutMillis` 10 s and sessions that expire after 2 minutes. Both modes | 4 | Completed, converged. The server ended the sessions of the connector during the pause. No cursor is open between two chunks, no error, no retry. The change stream of the full sync was gone after the pause and the driver opened it again, nothing was lost |
| Streaming job, Elasticsearch hanging for 300 s under 150 writes per second | 1 | One job, no error, converged |
| Streaming job, `killAllSessions` twice and `killCursors` once under writes | 3 | Converged, no failed job |
| Rollback: a full sync with the default read concern read 50 inserts, 50 updates and 50 deletes that only the old primary had. Both modes | 2 | After the rollback 50 documents too many, 50 stale, 50 missing. Streaming changed none of them. The next full sync corrected all |
| The same with `readConcernLevel=majority` | 1 | The full sync waits while the primary has no majority, completes after the failover and never read the writes. Equal |
| Streaming job during the same partition | 1 | None of the 150 writes reached the index. Converged after the failover |
| x.509 client certificate (`MONGODB-X509`, user in `$external`): full sync in both modes, streaming | 1 | Converged. Through options of the host only, see [Server requirements](mongodb.md#server-requirements) |
| x.509 certificate whose subject is no user | 1 | The connector goes to `error`, the full sync fails, the index is unchanged |
| Server certificate rotated to a new one of the same CA while streaming (`rotateCertificates`, restart) | 2 | Converged, no failed job |
| Server certificate expires while a full sync of 230,000 documents and a streaming job run | 1 | The running full sync completed. Every job that opens a connection afterwards fails with `CERTIFICATE_VERIFY_FAILED ... certificate has expired`. Index unchanged. Converged after a new certificate |
| Server certificate replaced by one of another CA | 1 | The full sync fails, the connector goes to `error`, index unchanged. After `ssl_ca` was updated: full sync completes, streaming restarts, converged |
| Sharded cluster on 6.0: streaming, chunk moves while streaming and during full syncs in both modes, a shard frozen for 20 and 90 s and killed for 20 s, full sync with a shard down, `mongos` restarted | 13 | 13 of 13. The full sync with a shard down fails and deletes nothing |
| The same on 8.0 | 13 | 13 of 13 |
| TCP connection to MongoDB held in both directions without closing it, while streaming, for 45, 150 and 420 s | 3 | 45 s: nothing happens. 150 s: the stream fails after 60 s, is opened again, same job, converged. 420 s: the job fails after 5 minutes of retries, converged after the restart |
| The same during a full sync, 45 and 400 s, both modes | 4 | 45 s: completes. 400 s: the read fails after 51 s, is retried 7 times, the job fails after 5 minutes. Nothing deleted, the next full sync continues, converged |
| Only the direction to the connector held for 100 s. 0.3 s delay per packet for 60 s. Full sync with change stream at 0.05 s per packet | 3 | The stream fails after 53 s and recovers. Slow link: lag 4 s, converged. The slow full sync completes |
| Only the direction to the server held for 420 s: streaming, full sync in both modes | 3 | **Never noticed** (defect 25): no log line, the job stays `in_progress`, `sync_health` says `stalled` after 300 s. With the fix: noticed after 120 s in 3 of 3 runs, retried, same job, converged |
| Connection of one service to Elasticsearch held for longer than the takeover timeout, second service running, the held requests delivered after the second one converged | 4 | Nothing stale, nothing resurrected. The first service noticed 0.5 s after its requests went through, Elasticsearch rejected its late operations by version |

### Defects of the third round

Numbers continue the list of the second round.

| # | Severity | Where | Defect | Found by | Fix |
| --- | --- | --- | --- | --- | --- |
| 23 | Medium | `connectors/utils.py` | A put on the queue between source and sink that finds the queue full takes up to a second longer than the queue is full. A backlog after a pause, a full sync of a fast source and bursts of changes to the same ids ran at 1,600 to 6,800 operations per second where the sink could take 4,800 to 10,900. | Measurement of the write path, after the slow same-id scenarios of the second round turned out to be slow in their writer | `MemQueue.put` cancels its timeout task once it has its slot. Test: `test_mem_queue_put_continues_when_a_slot_is_free` |
| 24 | High, in the new code | MongoDB source | A full sync that continues at a document which fills an answer of the server alone (the next one does not fit into 16 MB, or an advanced rule sets `batch_size` 1) read the same chunk again without end. | Unit test for a chunk the server cut short, before any run | The chunk reads answers until one holds a document after the saved one. Test: `test_chunk_is_read_on_when_the_first_answer_only_holds_the_saved_document`. Live: resume at every position with 9 MB documents |
| 25 | Medium | MongoDB source | A connection on which the requests of the connector no longer arrive is never noticed: a change stream or a full sync waits without end with its job `in_progress`. The driver only watches what the server sends. | TCP proxy that holds one direction for 420 s | Every read of the change stream and of a full sync runs in `pymongo.timeout` with 120 seconds, then the existing retries take over. Tests: `test_every_read_of_a_full_sync_has_a_time_limit`, `test_every_read_of_a_change_stream_has_a_time_limit`. Live: noticed after 120 s in 3 of 3 runs |
| 26 | Performance | MongoDB source | A full sync of a collection with random ids that does not fit into the memory of the server reads 221 to 712 documents per second along the `_id` index. | Measurement with a 256 MB cache | Setting `read_order: natural`, 3,400 to 3,800 documents per second on the same collection. Not resumable, see [Read order](mongodb.md#read-order). Tests: `test_natural_order_*` |
| 28 | High | `connectors/es/index.py` | After the job cleanup failed an idle full sync, the connector kept `last_sync_status: in_progress` and no content sync of it started again: every pending job was skipped as "still syncing content". The update of the connector by the cleanup had failed with a 409, because a streaming job wrote the connector document at the same moment, and nothing comes back to a job that is no longer idle. | Final pass, the frozen full sync next to a second service: the second iteration waited in vain for its full sync | Partial updates without a sequence number pass `retry_on_conflict`, so Elasticsearch applies them again. Test: `test_partial_update_is_applied_again_when_another_writer_changed_the_document`. Rerun: 10 of 10 iterations of that scenario, 6 of 6 with a frozen and 6 of 6 with a partitioned streaming worker |
| 29 | Medium | MongoDB source | A `mongod` that restarts during a full sync could fail the sync with "Sessions are not supported by this MongoDB deployment". With a direct connection the driver connects to the server while it is still starting, decides at that handshake that the connection supports no sessions and keeps the connection, so every read in the session of the full sync fails on it, also after the server is primary again. | Final pass, ladders on 6.0 and 7.0 with `mongod` restarts during a full sync that reads the change stream. Retrying on the same client, the first fix, failed after 5 minutes | The chunk read and the change stream of a full sync continue with a new client and a session that is advanced to the times of the old one. Tests: `test_read_on_a_connection_without_sessions_continues_with_a_new_client`, `test_change_stream_on_a_connection_without_sessions_continues_with_a_new_client`. Rerun: ladders with `mongod` restarts on 6.0, 7.0 and 8.0, in which the service log shows the reconnect and the sync completes |
| 30 | Medium, in the new code | MongoDB source | After the upgrade a sync job that was created before the service added the new `read_order` field to its connector failed with "Connector has missing configuration fields: read_order": a job carries the configuration its connector had when the job was created. | Final pass, upgrade scenarios, which request a full sync right after the new service starts | The source accepts a configuration without the fields that were added later and uses their defaults. Test: `test_job_from_before_the_read_order_setting_runs_with_the_default`. Rerun: 17 of 17 upgrade scenarios |
| 27 | Low, documented | MongoDB source | During the first full sync after the upgrade a string `_id` that equals the new id of another document (`"int:1"` next to the number 1) is missing from the index until the read reaches the strings. | Upgrade run polled every 0.5 s | None. The old ids of strings are arbitrary text, see [Upgrading](mongodb.md#upgrading) |

Not defects of the connector:

- The ladder of the second round recorded a failure when a clean stop was followed by a new snapshot. The script created a new full sync where the service was about to continue the suspended one. It now waits for the suspended job.
- One run of the kill scenario on 8.0 ended with its full sync failed as idle ("The job has not seen any update for some time") and an index that did not match. In those minutes the disk of the test machine was 98% full and the test Elasticsearch refused merges and answered counts with 503. The rerun passed.
- A `SIGINT` that arrives after a job wrote `completed` makes the released code write `suspended` over it, and the job runs again. Seen once with the service of `main` during the upgrade runs. On this branch a job with a write fence leaves a job alone that is no longer running.

Shared framework files changed in this round: `connectors/utils.py` (defect 23), `connectors/es/index.py` (defect 28), `connectors/sync_job_runner.py` and `connectors/es/sink.py` (a full sync may yield changes with their operation, and a change that stops matching the basic rules deletes its document), `scripts/bench_write_path.py` (new), `docs/CHECKPOINTS.md`, `docs/STREAMING.md`, and the tests `tests/test_utils.py`, `tests/es/test_index.py`, `tests/test_checkpointing.py`, `tests/test_connectors_cli.py`.

### Final pass

Every scenario of the three rounds ran once more. The pass was not clean at first: it found defects 28, 29 and 30, each was fixed with a unit test, and the scenarios it affects ran again. The numbers below are from runs that started after the fix of defect 29, the last change to how a sync runs. The upgrade scenarios ran again after the fix of defect 30, which only touches how the configuration is checked.

| Scenarios | Versions | Result on the final code |
| --- | --- | --- |
| Data shapes, 32 collections | 7.0 | The same result per shape as in the first two rounds, with the documented limits. 4 streaming jobs of this run were failed as idle by the cleanup of another test service, see below |
| Change stream semantics, special collections, invalidations, TTL | 6.0, 7.0, 8.0 | 15 of 19 on each version, the same result per step as in the first two rounds: the four others are the documented limits (documents over the size cap, no streaming for views and time series) |
| Replica set failover: step-down, primary killed or frozen, secondary frozen, step-down during a full sync | 6.0, 7.0, 8.0 | 36 of 36 converged, no failed streaming job. Full sync from a secondary that is behind: 3 of 3 |
| Service kills while streaming, twice in a row, clean stop, around and during a full sync | 6.0, 7.0, 8.0 | 30 of 30 |
| Two service instances | 7.0 | 9 of 10. In one iteration the check ran 4 s after jobs were canceled and saw two streaming jobs in progress for three connectors, of which the later one ends as canceled. The indices were equal, the next iteration saw one job each |
| Sharded cluster: streaming, chunk moves while streaming and during full syncs in both modes, shard frozen or killed, full sync with a shard down, `mongos` restart. Resume at every position through `mongos` | 6.0, 7.0, 8.0 | 37 of 37 |
| Elasticsearch faults through the proxy: 502 after applying, item 429, lost answers, slow bulk, 503 for 136 and 143 s, with and without a full sync | 7.0 | 10 of 10 converged. During the long outages streaming jobs fail with the 503 after their retries and the scheduler starts them again, which is the policy of the merged framework, see [operations.md](operations.md#rejected-documents). The check of the second round counted that as a failure and was changed |
| Rules, configuration change, incremental job, standalone server, failed read, lost resume token, poison date | 7.0 | 10 of 10. Advanced rules with a kill: 3 of 3 after the script waits for a saved position before it kills |
| Authentication with least privilege, TLS with a private CA, emulated SRV | 6.0, 7.0, 8.0 (TLS), 7.0 | 13 of 13, 15 of 15, 1 of 1 |
| Resumable full sync ladders of 1,000,000 documents with 8 interruptions, with and without the change stream. 150,000 documents with ids of every type and 4 kills, both modes | 6.0, 7.0, 8.0 | 5 of 5 equal, one snapshot each |
| `mongod` restarted every 6 to 10 s under a full sync of 400,000 documents, both modes | 6.0, 7.0, 8.0 | 4 of 7 completed and equal. In 3 the restart hit the first commands of the sync, which are not retried: the job failed before it read a document, nothing was deleted. See [Failure modes](mongodb.md#failure-modes) |
| Resume at every position, ids of every type, 9 MB documents, collation, clustered | 6.0, 7.0, 8.0 | 15 of 15 |
| Full sync with a rolling oplog: stream not selected, selected with clean stops, with kills, token lost | 6.0, 7.0, 8.0 | 9 of 9. One more run on 7.0 failed as designed: the oplog had shrunk to 18 s and the restart after a clean stop took 20 s |
| Reads from a lagging secondary with the change stream | 7.0 | 1 of 1 on the final code, 5 of 5 before |
| Larger than memory: `_id` order, natural order, natural order with a kill | 7.0 | 3 of 3 |
| Upgrade from the released code: all scenarios of the upgrade table | 7.0 | 17 of 17 after defect 30 |
| Paused reads, rollback, x.509, certificate expiry and rotation, held TCP connections in both and in one direction, held connection to Elasticsearch | 7.0 | 28 of 28 |
| Fencing proof and health: frozen and partitioned worker, late requests, frozen full sync, rejected documents, error thresholds, write block, lag | 7.0, Elasticsearch 8.19.14 | 32 of 32 |
| Scale: full sync of 1,000,000 documents, streaming at four rates | 7.0 | 6 of 6 |

New defects in the final pass: three (28, 29, 30), all fixed. After the last fix no rerun scenario found another one. Not every scenario ran again after the last two fixes: defect 29 changed the read of a full sync and everything listed above ran after it, defect 30 changed the check of the configuration and only the upgrade scenarios, the natural order runs and the soak ran after it.

Seen in the final pass and not fixed, in framework code this work did not change: the job cleanup lists the connectors in pages of 100 without a sort order, and fails every running job whose connector it did not see as orphaned. With 117 connectors in the test Elasticsearch and connectors created and deleted all the time, the cleanup of one test service failed 4 streaming jobs of another one with "The job has not seen any update for some time". The data was not affected.

### Soak

Three connectors on a three-member replica set (7.0), one service that reaches Elasticsearch through the fault proxy, 450 writes per second in total, one connector with its stream selected. It ran next to the last chains of the final pass. Each round: the writers run, one fault is injected, the writers stop, the oracle compares every index with its collection.

| | |
| --- | --- |
| Duration | 193 minutes, 110 rounds |
| Writes | 1,905,716 |
| Faults | 10 `SIGKILL` and 6 `SIGINT` of the service, 1 `SIGKILL` during a full sync, 7 step-downs and 8 step-downs during a full sync, 9 primaries killed, 6 primaries and 6 secondaries frozen, Elasticsearch hanging 9 times and 7 times during a full sync, answering 503 10 times, 429 5 times, slow 8 times, 9 full syncs next to streaming, 9 rounds without a fault |
| Oracle | 110 of 110 rounds equal, no failed streaming job left at a check. Half of the rounds converged within 4.2 s of the last write, the slowest took 106 s |
| Full syncs | 75 requested, 75 completed |
| Memory of the service | 51 to 140 MB, no growth |

The script failed in its last line, the summary record, after the last round. The numbers are from the round records.

### Open limits, with evidence

| Limit | Evidence |
| --- | --- |
| A full sync only reads the change stream when it knows that streaming is in use. The first full sync of a connector whose stream is not selected with the sync mode `streaming` still needs an oplog that covers it | Oplog scenario "stream not selected": the position is lost 46 s into the sync |
| A full sync that reads the change stream needs an oplog that covers the time it can be interrupted for: 60 to 100 s for a killed worker with `service.idle_job_timeout` at its minimum, more than 5 minutes with the default | Kill scenario with an oplog of 160 to 260 s, and the scenario where the token leaves the oplog |
| The stream applies 3,000 to 5,000 changes per second. A collection that changes faster falls behind, in a streaming sync and in a full sync that reads the change stream | Catch-up and streaming throughput in [Repeated writes to one id](#repeated-writes-to-one-id) |
| A full sync writes 4,000 to 5,000 documents per second of 100 bytes whatever the read costs. A quarter of the service's time measures document sizes for the queue, a tenth writes a progress line every 100 documents | Profile of a full sync |
| Collections with random ids that do not fit into memory need `read_order: natural`, which is not resumable, does not read the change stream and needs an oplog that covers the full sync | Larger-than-memory runs |
| Writes that are rolled back after a full sync read them stay in the index until the next full sync, with and without the change stream | Rollback scenario |
| Client certificates only through options of the host, with the key file on the machine of the service | x.509 scenario |
| A string `_id` that equals the new id of another document is missing during part of the first full sync after the upgrade | Upgrade scenario with 53 polls |
| Recovery from a killed full sync waits for the idle job cleanup: `service.idle_job_timeout` (minimum 60 s) plus `service.job_cleanup_interval` | Kill scenarios: 60 to 100 s between kill and continuation |

### Not tested

- MongoDB Atlas, real DNS for `mongodb+srv://`, LDAP and Kerberos, MongoDB before 6.0.
- A network partition between replica set members with both sides alive. All members of a test replica set share one network namespace, so the rollback was produced by killing the secondaries. A start position or resume token taken from a primary that is about to be replaced was therefore not exercised either.
- Random packet loss. The TCP proxy holds or delays, it does not drop.
- A collection of 10 million documents or more. The larger-than-memory runs stopped at 5.8 million at the server and 1.5 million through the connector, for disk space. How large the cache has to be for the read along `_id`, reading from a secondary, and the effect of that read on the latency of other clients are not measured.
- x.509 on 6.0, 8.0 and sharded clusters, certificate rotation through `mongos`, a connection to Elasticsearch that is held in one direction only.
- The upgrade with sharded or authenticated sources, with an index that holds documents filtered by sync rules, against a stock Elasticsearch, and more than one run per upgrade scenario.
- `read_order: natural` under an election. A lost cursor fails the sync by design, only the kill was run.
- The Kibana UI. The new setting is a configuration field and was set through the connector API.
- Most scenarios of the remaining-scenarios table ran once.

### Verdict after the third round

Full syncs. Resumable, bounded reads, no value or failure of the source that stops them or deletes wrongly in any run of the three rounds, on 6.0, 7.0 and 8.0, replica sets and sharded clusters, with authentication, TLS and client certificates. What is left before a release:

1. The id change is a breaking change and needs a release decision. The release note is in [Upgrading](mongodb.md#upgrading). The upgrade itself was run: nothing is missing during the first full sync except for strings that equal a new typed id, a failed first full sync deletes nothing.
2. Collections with random ids that do not fit into the memory of the server need `read_order: natural`, which gives up resuming. Nothing detects that case, the operator has to know it.
3. Every upgrade scenario and most scenarios of this round ran once. Atlas was not tested.
4. The shared framework changed with it: checkpoints, the write fence, the queue, the partial updates. Those changes need review on their own, also for the other sources.

Streaming. The blockers of the first two rounds that belong to the MongoDB source and to the framework are closed or narrowed: fencing, the record of rejected documents, lag, resumable full syncs, id collisions, and now the oplog, which no longer has to cover a full sync when streaming is in use. It is not ready for production:

1. Streaming is turned on by writing `scheduling.streaming.enabled` and the selection of the stream into `.elastic-connectors`. There is no API and no UI for it, and Kibana shows neither `sync_health` nor the rejected documents. The first full sync only reads the change stream when the stream was selected before it.
2. The job type and the checkpoint endpoint exist in a prototype of Elasticsearch. On a stock Elasticsearch the jobs are written to the index directly.
3. One stream applies 3,000 to 5,000 changes per second, one collection per connector. A collection that changes faster than that for longer than the oplog covers loses its position and needs a full sync.
4. Recovery waits for timeouts: 60 seconds for a streaming job, `idle_job_timeout` plus the cleanup interval for a full sync, during which the oplog has to keep the position.
5. A streaming job that fails is only started again with `scheduling.streaming.enabled`. A long outage of Elasticsearch fails the job, and the restart delay grows to 15 minutes.
6. Writes that are rolled back after a full sync read them, and documents Elasticsearch rejects, stay wrong until the next full sync. Full syncs have to stay scheduled next to streaming.
7. Not tested: Atlas, a partition between replica set members with both sides alive, packet loss, a soak longer than the one below.

### Rerun

The scripts of this round are in [`app/connectors_service/tests/sources/fixtures/mongodb/hardening`](../../app/connectors_service/tests/sources/fixtures/mongodb/hardening/README.md), with the harness and the scenarios of the first two rounds. `upgrade/`, `bigcoll/` and `misc6/` hold the upgrade, large collection and remaining-scenario scripts with their own results files. The fencing scripts are in [`app/connectors_service/tests/sources/fixtures/streaming/hardening`](../../app/connectors_service/tests/sources/fixtures/streaming/hardening/README.md).

```sh
cd app/connectors_service/tests/sources/fixtures/mongodb/hardening
PY=$PWD/../../../../../.venv/bin/python
$PY ../../../../../scripts/bench_write_path.py --host http://localhost:19750
$PY bench_live.py <label>; $PY bench_backlog.py <label>       # MDBH_BASE=1 MDBH_BASE_DIR=<dir> runs other code
MDBH_IDLE=60 $PY r7_tail.py legacy tail kills lost            # full sync with a rolling oplog
MDBH_IDLE=60 $PY r1_resume.py --docs 1000000 --kills 8 --action mix --tail
MDBH_IDLE=60 $PY r1_resume.py --docs 400000 --kills 8 --action mongo --gap 6 --tail
$PY r8_secondary.py [--broken]                                # reads from a lagging secondary
$PY r10_natural.py                                            # larger than memory, read order
$PY r2_brackets.py <url> --direct --big --chunk 4             # resume at every position, 9 MB documents
(cd upgrade && $PY u1.py old zoo plain window kill block foreign && $PY u3.py old sweepkill collide)   # MDBH_OLD_DIR=<checkout of main>/app/connectors_service
(cd misc6 && $PY m6_idle.py && $PY m6_rollback.py && $PY m6_tls.py && $PY m6_blackhole.py --mode c2s --hold 300)
(cd ../../streaming/hardening && MDBH_STOCK=1 $PY f1_fence.py freeze 8 --takeover 10 && MDBH_STOCK=1 $PY f4_idle.py 6 --idle 60)
$PY soak3.py --hours 3
./final_pass.sh                                               # every scenario once, then final_table.py: results per run
```

## Fourth round: typed ids as a setting

The typed ids are now selected by the setting `typed_document_ids`: on for new connectors, off for connectors that exist, see [Document ids](mongodb.md#document-ids). This round tests the setting, both directions of changing it, and ids over 512 bytes.

### Setup

MongoDB 7.0 as a single-member replica set and a stock Elasticsearch 8.19.14, both in Docker. Existing connectors were made by the released code (`main`) with its own service and virtual environment, as in the third round. A stock Elasticsearch has no streaming job type in its API, so streaming jobs were started by the scheduler or written to the job index.

### Scenarios

| Scenario | Runs | Result |
| --- | --- | --- |
| Released code: full sync of 31 id shapes plus 3,000 ObjectId and plain-string ids, of 3,000 ObjectId and plain-string ids, and two collections of 45,000 documents of which 42,000 have numbers and dates as `_id`. A fifth connector is configured and never synced | 1 | 3,023 of 3,031, 3,000, 45,000 and 45,000 documents indexed. An oracle for the released ids that was written for this test agrees with every id |
| New code started on these five connectors | 1 | All get `typed_document_ids: false` within a second, the status stays `connected` |
| A full sync job that was created before the new service started, so its configuration has no such field, on the 31 id shapes | 1 | Completed. The same 3,023 ids before and after, none added, none removed, nothing deleted. No position stored |
| Second full sync of it, full sync of the plain collection | 1 each | The same ids, nothing deleted, the plain collection with the same content in all 3,000 documents |
| Streaming with the setting off: a job on demand and `scheduling.streaming.enabled` for 48 s, while documents are inserted, updated and deleted | 2 connectors | Both jobs fail with "streaming needs the setting 'Document ids with the BSON type', which is off". The scheduler creates no job. Both indices are unchanged: ids, versions and sources |
| Full sync after those changes | 2 connectors | Equal to the collection under the released ids. The string `"7"` keeps its document after the number `7` was deleted |
| First full sync of the connector that never synced | 1 | 7,000 documents with released ids (`1`, `10`, `100` ...) |
| New connector, created with `PUT _connector`: 19,600 documents with the numbers 1 to 6,000 next to the strings `"1"` to `"6000"`, 2,000 strings `"int:<n>"`, doubles, ObjectIds and 24 other id shapes | 1 | The service fills in the configuration with `typed_document_ids: true`. The stored field has no property beyond the usual ones |
| Its full sync with the stream selected for streaming and 2,880 writes while it runs, then streaming | 1 | Index equals the collection, 19,617 documents, the position is a resume token |
| Streaming on it: delete `1`, delete `"2"`, replace `3`, update `"3"` and `"int:5"`, delete `"int:6"`, insert `1.0` and `"double:1.0"`, delete `0` and `""`, update null | 1 | Converged in 2 s. `1` stays when `int:1` goes, `int:2` stays when `2` goes, `int:6` stays when `string:int:6` goes, `1.0` is `double:1.0` next to `string:double:1.0` |
| Setting turned on for a connector with 45,000 documents of the released code. Before the full sync: a streaming job on demand and scheduled streaming for 35 s while two documents change | 1 | The job fails with "no full sync stored a change stream position ... Run a full sync". The index is unchanged |
| The full sync after turning it on, polled every 0.5 s | 21 polls | At every poll every document is in the index under its old or its new id. The old ids only start to go when all 44,999 new ones are there. Ends equal, 42,000 old ids deleted, none left |
| Streaming after it | 1 | Starts by itself. An insert of `777777` and of `"777777"`, an update and two deletes converge to the typed ids |
| The same switch with the service killed twice during the read, after 8,000 and 15,000 new ids. The read was slowed down by half a second per chunk for this | 1 | No old id missing at either kill, saved positions at 7,000 and 15,000 documents, 2 resumes, nothing missing in 44 polls. Ends equal, 42,000 old ids deleted |
| A string `_id` of 513 bytes, the string of its MD5, the string that equals its typed id and a string of 257 two-byte characters, inserted, updated and deleted under streaming | 1 | Four different ids: `hash:<SHA-256>`, the MD5 text, `string:hash:<SHA-256>`. Deleting the long one leaves the document of the MD5 string |
| Setting turned off on that connector while it streams | 1 | The streaming job is canceled, the next one fails with the message above and the position is removed. The index still has the typed ids, nothing was written |
| Full sync with the setting off | 1 | 13,612 documents under released ids, equal to the collection for every id, 6,001 ids shared by two documents (among them the long string and its MD5), 9,016 documents deleted, no typed id left, no position |
| Setting turned on again: 25 s without a full sync, then a full sync, then streaming | 1 | No streaming job before the full sync and the index untouched. After it the index equals the collection, 19,615 documents, 3,013 released ids deleted, and streaming converges |

### Defects

| # | Severity | Component | Defect | Found by | Fix |
| --- | --- | --- | --- | --- | --- |
| 31 | High, in the new code | MongoDB source | A string `_id` over 512 bytes and the string of its MD5 got the same Elasticsearch id, because the framework replaces an id that long with its MD5. Deleting one deleted the document of the other, also with typed ids. | Review, confirmed by a unit test | The typed scheme hashes an id over 512 bytes itself to `hash:<SHA-256>` and escapes strings that start with `hash:`. The framework never sees a typed id that is too long. With the setting off the released ids keep this collision and streaming is refused. Tests: `test_typed_id_of_an_overlong_string_differs_from_the_string_of_its_digest`, `test_typed_ids_of_different_values_differ_at_every_length` |
| 32 | Low, in a test | Unit test | `test_change_stream_that_keeps_failing_fails_the_sync` replaced `time.monotonic` for the whole process, so the event loop used up ticks of the fake clock and the number of retries depended on load. | Known flake | The test replaces the `time` module of the source only |

Not a defect of this change, seen on the way: a boolean configuration value that is stored as the text `"false"` without `"type": "bool"` is read as true by `DataSourceConfiguration`. Kibana and the service store booleans with their type.

### Not tested

- A connector that Kibana creates as a native connector with its own copy of the configuration schema. Such a configuration has no `typed_document_ids` until Kibana knows the field, so the connector gets the setting off.
- Sharded and authenticated sources, MongoDB 6.0 and 8.0, the prototype Elasticsearch with the streaming job type.
- The switch in either direction under writes to the documents whose ids change while the full sync runs. Writes ran during the full sync of the new connector only.
- Turning the setting off and on again with an interrupted full sync in between and no streaming job while it was off, see [Limits](mongodb.md#limits).
- A kill while the old ids are deleted after turning the setting on. The third round ran it for the same code path.
- More than two runs per scenario. Every scenario ran once while the change was made and once more on the final code, the numbers above are from the first complete run of each.

### Rerun

The script of this round is not checked in yet. It drives the scenarios above through the harness in [`tests/sources/fixtures/mongodb/hardening`](../../app/connectors_service/tests/sources/fixtures/mongodb/hardening/README.md) and needs a checkout of the released code with its own virtual environment, as the upgrade scenarios of the third round do.

```sh
docker run -d --name mid-es -p 127.0.0.1:19960:9200 -e discovery.type=single-node -e xpack.security.enabled=false -e xpack.license.self_generated.type=trial docker.elastic.co/elasticsearch/elasticsearch:8.19.14
PY=<repository>/app/connectors_service/.venv/bin/python
$PY live.py old a b c d e
```

## Fifth round: PyMongo's asynchronous client, Elasticsearch 9.6.0 (2026-12-17 and 2026-12-18)

The MongoDB source no longer uses Motor. It uses `AsyncMongoClient` of PyMongo. This round measures the change stream before and after that change and runs every scenario of the harness once more on the new code, on the released Elasticsearch 9.6.0 where the earlier rounds used 8.19.14.

### Setup

| | |
| --- | --- |
| Code | Pass 1: `poc/hardening-harnesses` at 66a13fed. Pass 2: 6aaebe57, which is 66a13fed plus the fix of defect 33 |
| Driver | PyMongo 4.18.3, `AsyncMongoClient`. Motor is not installed |
| Elasticsearch | 9.6.0 in Docker, one node, 1 GB heap, security off. The dead letter scenarios use a second 9.6.0 node with security on |
| Job storage | Written directly to `.elastic-connectors-sync-jobs` (`MDBH_STOCK=1`): 9.6.0 has no streaming job endpoints. The service is 9.7.0 and refuses 9.6.0 at startup without `ALLOW_ES_VERSION_MISMATCH=true` |
| MongoDB | 6.0, 7.0 and 8.0 in Docker: single-member and three-member replica sets, sharded clusters, servers with `--auth` and with TLS |
| Released code for the upgrade and typed id scenarios | `main` at 2f306bd3 with its own virtual environment |

One topology ran at a time. The state of the Elasticsearch container was read after every scenario: it was never killed for memory.

### Change stream throughput before and after

Before is 8d44e84b with Motor 3.7.1 on PyMongo 4.18.3, after is 66a13fed. Both ran on Elasticsearch 8.19.14 and MongoDB 7.0, so the two differ by the code only. Two workloads, written while nothing reads, so every run is a catch-up: 150,000 inserts of 100-byte documents, and 60,000 updates spread over 200 ids. Every operation is one change event. Three runs each.

At the source: `get_docs_streaming()` of the connector in a process of its own, with nothing behind it. Time from before the stream is opened until the last change was yielded.

| Workload | Code | Changes per second | CPU user, s | CPU system, s | Context switches |
| --- | --- | --- | --- | --- | --- |
| Inserts | Motor | 19,051, 16,808, 19,006 | 4.2 to 4.9 | 1.5 to 3.1 | 458,000 to 935,000 |
| Inserts | PyMongo async | 74,687, 75,327, 75,479 | 1.2 | 0.1 | 3,200 |
| Updates | Motor | 16,088, 16,042, 15,827 | 1.8 | 0.6 | 184,000 |
| Updates | PyMongo async | 42,990, 39,225, 43,530 | 0.6 | 0.1 | 1,800 |

Through the service into Elasticsearch: time from the claim of the streaming job until a marker document written after the workload is in the index. CPU, memory and context switches are of the whole service process.

| Workload | Code | Elasticsearch | Changes per second | CPU user, s | CPU system, s | Largest memory, MB | Context switches |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Inserts | Motor | 8.19.14 | 7,141, 7,104, 7,148 | 14.7 to 15.0 | 3.8 | 193 | 1,170,000 to 1,190,000 |
| Inserts | PyMongo async | 8.19.14 | 12,396, 12,551, 12,431 | 8.9 to 9.1 | 0.5 | 189 | 155,000 |
| Inserts | PyMongo async | 9.6.0 | 12,076, 12,572, 12,610 | 8.8 to 9.2 | 0.5 | 189 | 155,000 |
| Updates | Motor | 8.19.14 | 6,400, 6,541, 6,581 | 6.0 to 6.1 | 1.5 to 1.6 | 193 to 196 | 438,000 to 471,000 |
| Updates | PyMongo async | 8.19.14 | 10,488, 10,685, 10,666 | 3.7 | 0.3 | 193 to 198 | 63,000 |
| Updates | PyMongo async | 9.6.0 | 10,060, 10,083, 10,254 | 3.9 to 4.0 | 0.3 | 191 to 197 | 63,000 to 65,000 |

Motor handed every change event to a thread: 3 context switches per event at the source, 8 in the service. With the asynchronous client the source alone reads 2.7 to 4 times as many changes per second and the service applies 1.6 to 1.75 times as many, with a seventh of the system time. The write path still sets the rate: the source reads 40,000 to 75,000 changes per second, the service applies 10,000 to 12,600. The service numbers after the change include the other commits between the two revisions, among them the polling changes of the service. A start of the service with nothing to read costs 0.4 s of CPU and 95 to 99 MB on both.

The scale scenario of the final pass agrees: a full sync of 1,000,000 documents ran at 12,281 documents per second, and streaming followed 500, 2,000 and 4,337 writes per second with a lag under a second, and 6,551 with 1.2 s.

### Pass 1, on 66a13fed

Stopped after its first defect. The streaming job scenarios (82 of 83 checks), the fencing and health scenarios (37 of 37) and the kill scenario without long polling (10 of 10) had run.

| # | Severity | Where | Defect | Found by | Fix |
| --- | --- | --- | --- | --- | --- |
| 33 | Low | Scheduler, `StreamingJob.take` | After the streaming job document was deleted, the first full sync could fail once with "Elasticsearch rejected the write of document ... because a later claim of the connector wrote it". The scheduler wrote the new document with write epoch 1, so the full sync found an epoch on the job and did not look up the highest version in the index, which [Deleted job document](../STREAMING.md#deleted-job-document) promises. It then took an epoch below the one of the deleted job whenever that job had been claimed more than once since the last content sync. The job raised its counter and the next full sync completed, no document was lost or wrong. | `s9_job.py deleted --select`: the stream had epoch 5, the full sync took 4 | 43b708d9: the scheduler writes through `StreamingJob.manage`, which raises the epoch only to end the claim of a worker. A job no worker claimed has no epoch. Rerun in pass 2: 4 of 4 with and without `--select` |

The rest of pass 1 is void: its runner was not stopped when pass 2 started, and for half an hour the cleanup of each removed the containers and connectors of the other. The second-round scenarios of pass 1 that ran in that time, and the first start of pass 2, are not counted.

### Pass 2, on 6aaebe57

Every scenario of the harness once. A cell is passed checks of all checks, "-" means the scenario runs on 7.0 only.

| Scenarios | Script | 6.0 | 7.0 | 8.0 |
| --- | --- | --- | --- | --- |
| Data shapes, 32 collections | `s1_shapes.py` | - | 32/32 | - |
| Change stream semantics, capped and time series collections, views, invalidations, TTL | `s2_semantics.py` | 19/19 | 19/19 | 19/19 |
| Service killed while streaming, twice in a row, clean stop, at the handoff, during a full sync | `s3_kill.py` | 10/10 | 10/10 | 10/10 |
| The same without long polling | `s3_kill.py`, `MDBH_LONG_POLL=0` | - | 10/10 | - |
| Two service instances | `s3_compete.py` | - | 10/10 | - |
| Replica set failover: step-down, primary killed or frozen, secondary frozen, step-down during a full sync | `s4_rs3.py failover` | 12/12 | 12/12 | 12/12 |
| Full sync from a secondary that is behind | `s4_rs3.py secondary_lag` | 1/1 | 1/1 | 1/1 |
| Sharded cluster: chunk moves while streaming and during full syncs in both modes, shard frozen or killed, `mongos` restart | `s5_sharded.py` | 13/13 | 13/13 | 13/13 |
| Elasticsearch faults through the proxy | `s6_es_faults.py` | - | 10/10 | - |
| Scale: full sync of 1,000,000 documents, streaming at four rates | `s7_scale.py load` | - | 6/6 | - |
| Rules, configuration change, incremental job, standalone server, failed read, lost oplog history, poison date | `s8_misc.py` | - | 10/10 | - |
| The streaming job: claims after stops and kills, two services, pause, cancel, dead worker, deleted document, changed settings, changed destination, 13 runs | `s9_job.py` | - | 92/92 | - |
| Resumable full sync of 1,000,000 documents under writes, kills and stops, without and with the change stream | `r1_resume.py --action mix` | 1/1 | 2/2 | 1/1 |
| The same with ids of every type, 150,000 documents, both modes | `r1_resume.py --zoo` | - | 2/2 | - |
| `mongod` restarted every 6 to 10 s under a full sync of 400,000 documents, both modes | `r1_resume.py --action mongo` | 2/2 | 2/2 | 2/2 |
| Resume at every position: plain, collation, clustered, 9 MB documents with two chunk sizes | `r2_brackets.py` | 5/5 | 5/5 | 5/5 |
| The same through `mongos` | `r2_brackets.py --sharded` | - | 1/1 | - |
| Oplog shorter than a full sync | `r3_oplog.py` | - | 3/3 | - |
| Users with exactly the needed actions, users that miss one, revokes | `r4_security.py auth` | - | 13/13 | - |
| TLS with a private CA | `r4_security.py tls` | 5/5 | 5/5 | 5/5 |
| `mongodb+srv://` with a DNS server in the script | `r5_srv.py` | - | 1/1, second run | - |
| Advanced rules and resuming | `r6_rules.py` | - | 3/3 | - |
| Full sync that reads the change stream while the oplog rolls: clean stops, kills, token lost. On 7.0 also with the stream not selected | `r7_tail.py` | 3/3 | 4/4, second run | 3/3 |
| Reads from a secondary that is 4 seconds behind | `r8_secondary.py` | - | 1/1 | - |
| Larger than memory: `_id` order, natural order, natural order with a kill | `r10_natural.py` | - | 3/3 | - |
| A full sync next to streaming is killed, continued, killed again and continued | `r11_resume_twice.py`, without and with `--select` | 12/12, second run | 12/12, second run | 12/12, second run |
| Paused reads with short cursor and session timeouts, `killAllSessions`, `killCursors` | `misc6/m6_idle.py` | - | 6/6 | - |
| Rollback | `misc6/m6_rollback.py` | - | 4/4 | - |
| x.509 client certificates, server certificate rotated, expired, replaced by one of another CA | `misc6/m6_tls.py` | - | 5/5 | - |
| Connection to MongoDB held in both directions, in one direction, slow link | `misc6/m6_blackhole.py`, 3 runs | - | 13/13 | - |
| Connection to Elasticsearch held past the takeover timeout | `misc6/m6_esblackhole.py` | - | 4/4 | - |
| Typed ids as a setting | `t1_typed_ids.py` | - | 27/27 | - |
| Upgrade from the released code | `upgrade/u1.py`, `u2.py`, `u3.py`, 4 runs | - | 27/27 | - |
| Fencing: frozen worker, partitioned worker, requests delivered 90 s late, frozen full sync | `f1_fence.py`, `f4_idle.py` | - | 30/30 | - |
| Rejected documents, error thresholds, write block, lag | `f2_health.py` | - | 8/8 | - |
| Dead letter data stream with MongoDB as the source | `dead_letter/hardening/m1` to `m4` | - | 51/51 | - |

93 scenario runs, 623 checks, all passed. Eight more runs are not in the table because a second run replaced them: the first runs of `r5_srv.py`, of `r7_tail.py` on 7.0 and of the six `r11_resume_twice.py` runs, see [Harness defects](#harness-defects).

Not one check failed on the product. Two scenarios failed on their first run because of the harness and passed on the second, and a third passed without doing what it is for and was run again.

The two TLS scenarios that did not finish in the last campaign ran: private CA on all three versions, client certificates and certificate rotation on 7.0.

What the conversion changed was in these scenarios in particular. A change stream that is refused when it is opened: `r4_security.py auth` and the views and time series collections of `s2_semantics.py`. The temporary CA file that lives as long as the client: `r4_security.py tls`, `m6_tls.py`. `close()` and a job that is canceled while it waits for the server: the kill, takeover and fencing scenarios. The time limit around every read: `m6_blackhole.py`. A `mongod` that restarts under a full sync: the three `--action mongo` runs per version completed, and none of them met the case "Sessions are not supported", so the reconnect of defect 29 did not run in this pass.

Kills and stops of the service in pass 2: 52 in the four kill scenarios, 18 in the job ladders, 31 in the resumable full sync and rolling oplog scenarios, 72 in the scenario that kills a full sync twice, and those of the takeover, dead worker, dead letter, upgrade and typed id scenarios. The resumable full syncs of 1,000,000 documents with the change stream were interrupted 1, 2 and 3 times where the script plans 8: the full sync was over after 169 to 252 s.

Seen and not a failed check: every time a full sync is requested next to a running stream, the service logs an error with a traceback, "The streaming sync of connector ... has to stop before a full sync can start", and the full sync starts at the next poll, 25 to 30 s later.

### Soak

Three connectors on a three-member replica set (7.0), one service that reaches Elasticsearch 9.6.0 through the fault proxy, one connector with its stream selected. It ran alone, after the scenarios.

| | |
| --- | --- |
| Duration | 241 minutes, 122 rounds |
| Writes | 5,560,904 |
| Faults | 11 `SIGKILL` and 11 `SIGINT` of the service, 12 `SIGKILL` during a full sync, 4 step-downs and 10 step-downs during a full sync, 8 primaries killed, 6 primaries and 1 secondary frozen, Elasticsearch hanging 5 times and 7 times during a full sync, answering 503 9 times, 429 9 times, slow 11 times, 10 full syncs next to streaming, 8 rounds without a fault |
| Oracle | 122 of 122 rounds equal, no failed streaming job at a check, no restart of a streaming job counted. Half of the rounds converged within 1.4 s of the last write, nine in ten within 10.4 s, the slowest took 47.7 s |
| Full syncs | 117 completed, none failed |
| Clean stops | 11 of 11, in 2.1 to 7.5 s |
| Memory of the service | 67 to 213 MB, see below |

The memory is the resident set size of the service process that is running at the end of a round, read with `ps`. The soak stopped or killed the service 34 times, so no process was older than 7 rounds, about 14 minutes, and the series cannot show a slow leak. Per round, in MB:

```
122 109 119 119 135 135 125 127 155 164 155 159 132 157 157 178 150 143 109 157 107 114 114 154 146 131  94 113 118 130 213
146 135 135 136 125 129 153 104 116 115 161 131 134 134 137 111 110 111 141 165  97 108 112 140 148 135 136 136 156 147 129
 98 144 104  67 101 115 115 109 116 120 122 134 134 117 128 127 139 119 119 118 106 111 111 108 104  99 111 118 173 141 115
105 153 135 134 161 166 126 110 112 129 130 134 129 133 178 158 155 142 158 115 135 164 190 183 181 179 180 172 171
```

Mean per quarter of the run: 134, 133, 116, 146 MB. A straight line through the series rises by 3 MB per hour. By rounds since the process started, 0 to 7: 128, 133, 137, 139, 133, 142, 132, 134 MB. By fault: 170 MB after rounds in which Elasticsearch answered 503, 154 and 142 MB after rounds in which it hung, 99 to 140 MB after the others. The summary of the script compares the first five rounds (109 to 135 MB) with the last five (171 to 181 MB), which reads as growth of 55 MB. The last seven rounds are the highest stretch of the run and nothing like them comes before, so the series does not rule growth out either. The soak of the third round, with Motor, on Elasticsearch 8.19.14 and with a third of the writes, measured 51 to 140 MB.

Two runs after the soak looked for a leak, each with one service process that was never restarted and with `tracemalloc` snapshots after 3, 30 and 59 minutes, on 70b85fae, whose MongoDB and framework code is that of 6aaebe57.

| Run | Python heap at 3, 30, 59 minutes | Objects the collector tracks | Resident set size |
| --- | --- | --- | --- |
| 61 minutes of streaming at 300 writes per second, no fault, 6 of 6 checks equal | 58.7, 64.3, 63.1 MB | 108,913, 119,604, 110,241 | 185 to 197 MB in the first 20 minutes, then steps between about 225 and 450 MB in both directions |
| 61 minutes of replica set faults, 31 rounds (8 step-downs, 8 primaries killed, 8 primaries and 7 secondaries frozen), 31 of 31 equal | 64.4, 67.9, 66.4 MB | 117,475, 141,898, 117,427 | 293 to 498 MB, the first five rounds 372 to 378, the last five 293 to 476 |

The Python heap and the number of objects do not grow, with or without reconnects: no client, task or buffer is kept. The resident set size is higher than in the soak because `tracemalloc` is on, and it moves in steps of about 200 MB up and down (442, 320, 226 MB within one check of the first run), which is memory the allocator holds and gives back, and the snapshots themselves raise it (traced peak 98.7 and 104.2 MB). What these runs do not show is the resident set size of an untraced process over hours: that needs a soak that does not restart the service, which no scenario does. It stays an open observation, and no defect is counted for it.

The line "soak: 0 rounds passed, 0 failed" in the log of the campaign is a mistake of the campaign script, which counted records named `soak.round`. The records are named after the fault of the round. The soak counted 122 rounds, each with one oracle check per connector, 5,560,904 writes and the 34 kills and stops of the service listed above.

### Harness defects

- `r5_srv.py` failed on its first run: the connector never connected, "The DNS query name does not exist: _mongodb._tcp.cluster.mdbr.test.". The script points the resolver of the service process at its own DNS server, and it set `dns.resolver.default_resolver` only. The asynchronous client resolves through `dns.asyncresolver`, which has a default resolver of its own. The script now sets both.
- `r7_tail.py` on 7.0 failed its step `tail` on the first run. The index was equal to the collection and no job failed. The condition that failed is `seconds > 3 * max(covers)`: the full sync has to take more than three times as long as the oplog covers, so that the run shows a full sync the oplog does not cover. The full sync took 160 s and the oplog covered at most 55 s, and 160 is not more than 165. The full sync has become faster, the oplog has not. `final_pass.sh` now runs the scenario with 2,500,000 documents, where it ran with 1,500,000: the second run on 7.0 took 259 s against 58 s, and 6.0 and 8.0 ran with the larger collection from the start.
- `r11_resume_twice.py` ran 6 rounds per run and only the first of them did anything: in the others the full sync of 60,000 documents ended after 6 s, before the script saw a saved position to kill it at. The first position of a full sync is saved about 5 s after it starts. `final_pass.sh` now runs the scenario with 200,000 documents. The second runs did all 6 rounds on every version, 36 rounds with two kills each, every index equal while the full sync was unfinished and after it completed.
- `final_pass.sh` takes `MDBH_ES_CONTAINER`, writes the state of that container after every scenario and stops when it is gone.
- The setup of the MongoDB, streaming and dead letter harnesses starts Elasticsearch 9.6.0.

### Elasticsearch 9.6.0

Nothing in the harness or in the connector worked on 8.19.14 only. The job documents, the mappings of the job index, the write fence with external versions, `index.gc_deletes`, the dead letter data stream with its template and API keys, and the fault proxy behaved the same.

### Not run

- The prototype Elasticsearch with the streaming job endpoints (9.7.0-SNAPSHOT). It runs with security on and the MongoDB harness has no credentials, so this pass has no run against the API job store.
- `bench_live.py` and `bench_backlog.py`. The measurements above replace them for this round.
- `bigcoll/` ran, and its numbers do not repeat the third round. With a 256 MB cache and a container of 640 MB the read of 5,830,000 documents along `_id` ran at 19,500 to 20,700 documents per second, where the third round measured 221 to 712: the collection of this run fitted into the page cache of the container. Natural order read 426,644 documents per second. `m5_resume_source.py`, the one script there that checks something, passed: 600,000 documents in 7 attempts, none missing, none twice.
- The cases of "Not tested" of the earlier rounds are still not tested.
- Most scenarios ran once.

### PostgreSQL scenario `s17` and the SQL sources

`s17.py` of the PostgreSQL harness ran next to this pass, on PostgreSQL 17 and Elasticsearch 9.6.0 with direct job storage. It takes `SELECT` on a streamed table away while the catalog is discovered, once for one discovery and once for more than three. It is not a MongoDB scenario and its fix changes no MongoDB or framework code: `git diff --stat 6aaebe57 70b85fae` lists `connectors/sources/postgresql/datasource.py`, `connectors/sources/mssql/datasource.py`, `connectors/sources/mysql/binlog.py`, their four test files and one row in each of `docs/cdc/postgresql.md`, `mssql.md` and `mysql.md`. Pass 2 of the MongoDB scenarios therefore stands on 6aaebe57.

- On 6aaebe57: 20 of 23 checks. The phase with one discovery passed, 8 of 8. The long phase failed 3 checks: the streaming job was claimed again while `SELECT` was revoked, the source raised `StreamingResyncRequired` ("table 'orders' does not exist anymore or user 'pghc' may not read it"), the stream went back to `snapshot: pending` without a position, and after the grant 1 row was missing and 172 were stale until a full sync. Severity medium: a stream loses its position, and the changes made meanwhile arrive only with the next full sync.
- Fix 1b0f4c7b on the PostgreSQL piece: a table that still exists and that the user may not read fails the claim with a setup error and keeps the position. A table that no longer exists still asks for a full sync.
- On 70b85fae: 23 of 23. The claim inside the revoke happened again and failed with "User 'pghc' may not read table 'orders', which is streamed. Grant it SELECT on the table, streaming then continues from its position". The position was kept and the index was equal to the tables 2 s after the grant, without a full sync.

The other sources were read for the same path. SQL Server had it while streaming: the list of capture instances joins `sys.tables`, which leaves out a table the user has no privilege on, and a table without an instance asked for a full sync (fixed in 124117e7). MySQL had it in two places of the binary log reader, which ask `INFORMATION_SCHEMA` whether a table still exists (fixed in db395e6c). Both have unit tests and no run against a server. MongoDB does not have it: a revoked `find` or `changeStream` is error 13, which fails the job with the missing privilege and keeps the position, as `r4_security.py auth` shows.

### Rerun

```sh
docker run -d --name mdbh-es -p 127.0.0.1:19750:9200 -e discovery.type=single-node -e xpack.security.enabled=false \
  -e xpack.license.self_generated.type=trial -e ES_JAVA_OPTS="-Xms1g -Xmx1g" docker.elastic.co/elasticsearch/elasticsearch:9.6.0
export MDBH_STOCK=1 ALLOW_ES_VERSION_MISMATCH=true MDBH_ES_CONTAINER=mdbh-es
export MDBH_OLD_DIR=<checkout of main>/app/connectors_service
cd app/connectors_service/tests/sources/fixtures/mongodb/hardening
./final_pass.sh job fence nolongpoll misc6 typed upgrade single v7 v6.0 v8.0
DLQ_ES_URL=<Elasticsearch 9.6.0 with security> ./final_pass.sh deadletter
MDBH_IDLE=60 ../../../../../.venv/bin/python soak3.py --hours 4
```

## Sixth round: after the fixes of 18 December (2026-12-18 and 2026-12-19)

Every scenario of the harness once more, on the code with the fixes of 18 December: majority read concern on every full sync read, the sweep that only deletes marked documents after a completed stream, bulk item errors, lag 0 when caught up, the jobs index created before the first direct job write.

In short: no defect in the MongoDB source. One framework defect came out of the PostgreSQL scenarios that ran next to this round and was fixed (the release for a deleted streaming job, see below). One scenario asserted behaviour that was changed on purpose and was changed. The upgrade scenarios fail as expected and are left failing.

### Setup

| | |
| --- | --- |
| Code | `poc/hardening-harnesses` at `56f64263` for the scenarios. `9e5d17aa` for the soak and for the scheduler scenarios again: it adds a fix in the scheduler (`05d0bff2`) and one in the PostgreSQL source, and changes no MongoDB code |
| Elasticsearch | 9.6.0 in Docker, one node per lane, 1 GB heap, security off, jobs written directly (`MDBH_STOCK=1`, `ALLOW_ES_VERSION_MISMATCH=true`). A second 9.6.0 node with security on for the dead letter scenarios |
| MongoDB | 6.0, 7.0 and 8.0 in Docker |
| Released code for the upgrade and typed id scenarios | `main` at `5d613473` with its own virtual environment |
| Lanes | Three at a time, each with its own prefix, ports and Elasticsearch, next to the PostgreSQL campaign. Load average 6 to 15 on 14 cores |

### Scenarios

A cell is passed checks of all checks, "-" means the scenario runs on 7.0 only.

| Scenarios | Script | 6.0 | 7.0 | 8.0 |
| --- | --- | --- | --- | --- |
| Data shapes | `s1_shapes.py` | - | 32/32 | - |
| Change stream semantics | `s2_semantics.py` | 19/19 | 19/19 | 19/19 |
| Service killed while streaming, twice, clean stop, at the handoff, during a full sync | `s3_kill.py` | 10/10 | 10/10 | 10/10 |
| The same without long polling | `s3_kill.py`, `MDBH_LONG_POLL=0` | - | 10/10 | - |
| Two service instances | `s3_compete.py` | - | 10/10 | - |
| Replica set failover | `s4_rs3.py failover` | 12/12 | 12/12 | 12/12 |
| Full sync from a secondary that is behind | `s4_rs3.py secondary_lag` | 1/1 | 1/1 | 1/1 |
| Sharded cluster | `s5_sharded.py` | 13/13 | 13/13 | 13/13 |
| Elasticsearch faults | `s6_es_faults.py` | - | 10/10 | - |
| Scale | `s7_scale.py load` | - | 6/6 | - |
| Rules, configuration change, incremental job, standalone server, failed read, lost oplog history | `s8_misc.py` | - | 10/10 | - |
| The streaming job, 13 runs | `s9_job.py` | - | 92/92 | - |
| Resumable full sync of 1,000,000 documents, without and with the change stream | `r1_resume.py --action mix` | 1/1 | 2/2 | 1/1 |
| The same with ids of every type | `r1_resume.py --zoo` | - | 2/2 | - |
| `mongod` restarted under a full sync, both modes | `r1_resume.py --action mongo` | 2/2 | 2/2 | 2/2 |
| Resume at every position | `r2_brackets.py` | 5/5 | 5/5 | 5/5 |
| The same through `mongos` | `r2_brackets.py --sharded` | - | 1/1 | - |
| Oplog shorter than a full sync | `r3_oplog.py` | - | 3/3 | - |
| Users with exactly the needed actions | `r4_security.py auth` | - | 13/13 | - |
| TLS with a private CA | `r4_security.py tls` | 5/5 | 5/5 | 5/5 |
| `mongodb+srv://` | `r5_srv.py` | - | 1/1 | - |
| Advanced rules and resuming | `r6_rules.py` | - | 3/3 | - |
| Full sync that reads the change stream while the oplog rolls | `r7_tail.py` | 3/3 | 4/4, second run | 3/3 |
| Reads from a secondary that is 4 seconds behind | `r8_secondary.py` | - | 1/1 | - |
| Larger than memory | `r10_natural.py` | - | 3/3 | - |
| A full sync next to streaming is killed twice and continued | `r11_resume_twice.py`, without and with `--select` | 12/12 | 12/12 | 12/12 |
| Paused reads, `killAllSessions`, `killCursors` | `misc6/m6_idle.py` | - | 6/6 | - |
| Rollback | `misc6/m6_rollback.py` | 4/4 | 4/4, after the change below | 4/4 |
| x.509 client certificates, certificate rotation | `misc6/m6_tls.py` | - | 5/5 | - |
| Held connections to MongoDB, 3 runs | `misc6/m6_blackhole.py` | - | 13/13 | - |
| Held connection to Elasticsearch | `misc6/m6_esblackhole.py` | - | 4/4 | - |
| Fencing | `f1_fence.py`, `f4_idle.py` | - | 30/30 | - |
| Rejected documents, error thresholds, write block, lag | `f2_health.py` | - | 8/8 | - |
| Dead letter data stream with MongoDB | `dead_letter/hardening/m1` to `m4` | - | 51/51 | - |
| Typed ids as a setting | `t1_typed_ids.py` | - | 23/27 | - |
| Upgrade from the released code | `upgrade/u1.py`, `u2.py`, `u3.py`, 4 runs | - | 17/25, one run stopped | - |

Outside the typed id and upgrade scenarios: 90 scenario runs, 577 checks, all passed, and one more run that stopped on a check that had to change (the rollback scenario). `s3_kill.py` and `s4_rs3.py failover` ran with the same arguments as in the fifth round, the full version stage ran on all of 6.0, 7.0 and 8.0.

On `9e5d17aa`: `s9_job.py deleted`, `deleted --select`, `ladder 6` and `changes` again, 25 of 25.

### Rollback with majority read concern

`m6_rollback.py` kills both secondaries, writes 50 inserts, 50 updates and 50 deletes to the primary alone, lets the connector sync, and then lets the other members elect a primary so that the writes are rolled back. Up to the fifth round a full sync with the default read concern read those writes, and the index had 50 documents too many, 50 stale and 50 missing until the next full sync.

With majority read concern the full sync on the primary without a majority waits. The first run of this round stopped there: the steps `legacy` and `tail` waited 170 seconds for that full sync to complete. The scenario now starts the full sync, fails over and expects it to complete afterwards, in every step.

| MongoDB | Steps | Read before the rollback | After the rollback, before another full sync |
| --- | --- | --- | --- |
| 6.0, 7.0, 8.0 | full sync without and with the change stream, with `readConcernLevel=majority` in the connection string, stream only | 0 inserted, 0 updated, 0 deleted of the writes that were rolled back, in all 12 steps | Index equal to the collection in all 12: 0 missing, 0 stale, 0 extra |

The full sync completed after the failover every time. The replica set failover scenarios (`s4_rs3.py`, 12 of 12 on each version) and the full sync from a lagging secondary passed with majority reads.

### Soak

`soak3.py --hours 2` on `9e5d17aa`: three connectors on a three-member replica set (7.0), Elasticsearch 9.6.0 through the fault proxy.

| | |
| --- | --- |
| Duration | 2.01 hours, 58 rounds |
| Faults | 6 `SIGKILL` and 4 `SIGINT` of the service, 9 `SIGKILL` during a full sync, 1 step-down and 5 during a full sync, 2 primaries killed, 3 frozen, Elasticsearch hanging 2 times and 3 times during a full sync, down 4 times, answering 429 4 times, slow 5 times, 6 full syncs next to streaming, 4 rounds without a fault |
| Oracle | 58 of 58 rounds equal |
| Clean stops | 4 of 4, in 2.1 to 2.3 s |
| Memory of the service | 106 to 122 MB in the first five rounds, 110 to 148 MB in the last five, 200 MB at most |

### Upgrade scenarios

They assume that the first full sync of the new code deletes the documents the released code wrote, which carry no `_sync_snapshot`. Since 18 December a full sync keeps documents without the marker. Whether the old behaviour comes back is undecided, so nothing was changed for it, in the product or in the scenarios. What fails:

| Check | What it saw |
| --- | --- |
| `t1.sw.full_sync`, `t1.sw.streaming`, `t1.swk.full_sync`, `t1.swk.streaming` (the setting turned on for a connector of the released code, without and with kills) | The full syncs completed and wrote the 21,000 typed ids. The 21,000 documents under released ids stayed: index 43,334 for 22,334 documents |
| `up.zoo.full_sync_keeps_released_ids`, `up.zoo.first_full_sync`, `up.zoo.streaming_after_full_sync` | One document of a deleted source document stayed, under its released id |
| `up.window`, `up.kill` | 42,000 documents under released ids stayed next to the 45,000 new ones |
| `up.block` | 7,000 documents under released ids stayed |
| `up.foreign` | The document another writer put into the index was not deleted by the full sync: 5,502 documents for 5,500 |
| `up.mstop` | 60,000 documents under released ids stayed next to 60,000 new ones |
| `u3.py sweepkill` | Stopped after 600 seconds of waiting for the sweep to delete the old ids. `collide` did not run |

In every one of them nothing was missing and nothing was stale: the differences are documents that stay. The other 23 checks of `t1_typed_ids.py` and 17 of the upgrade scenarios passed, among them `u2.py`.

### Framework defect found next to this round

| # | Severity | Where | Defect | Found by | Fix |
| --- | --- | --- | --- | --- | --- |
| 34 | Low | Scheduler | After the document of a streaming job was deleted, the scheduler created it again and asked the source once to release what the lost position held. A release that failed at that moment was not tried again. With PostgreSQL it fails whenever the worker of the deleted job still reads the slot, since a slot that is read is no longer dropped, and the slot stayed until the next full sync. The MongoDB source holds nothing on the server, so its scenarios did not show it | `s16.py deleted` of the PostgreSQL harness | `05d0bff2`: the scheduler asks again on its next passes until the release worked or a full sync is waiting, running or has prepared the streams. Rerun: the PostgreSQL scenario 19 of 19, `s9_job.py deleted` 4 of 4 with and without `--select` |

### Harness changes

- `misc6/m6_rollback.py`: see above. A check that asserted the behaviour from before 18 December.
- `r7_tail.py` on 7.0 counts from a second run. The first was void: the Elasticsearch container of its lane was killed for memory while five Elasticsearch nodes ran on the machine, `final_pass.sh` stopped as it is meant to, and the scenario ran again after a restart of the node.
- `streaming/hardening/f5_sql_smoke.py` is new, see [mysql.md](mysql.md#smoke-run-through-the-service) and [mssql.md](mssql.md#smoke-run-through-the-service).

### Not run

- The prototype Elasticsearch with the streaming job endpoints, `bench_live.py`, `bench_backlog.py`, `bigcoll/`.
- The whole pass again on `9e5d17aa`. The scheduler scenarios and the soak ran there, the rest ran on `56f64263`, which has the same MongoDB code.
- The soak ran for 2 hours where the fifth round ran 4.
- The cases of "Not tested" of the earlier rounds.

## Seventh round: after `main` was merged in, with the framework changes of 19 December (2026-12-19)

The stack took in `main` (PyMongo 4.20.3 among the dependency bumps), the framework keeps the snapshot state of a stream the catalog lists for the first time (`0a678185`), and the PostgreSQL snapshot taken by the streaming job added framework hooks. None of this had run against MongoDB.

In short: no defect in the MongoDB source or the framework. One harness defect, fixed.

### Setup

| | |
| --- | --- |
| Code | `poc/postgresql-snapshot-while-streaming` at `e003eb63` |
| Elasticsearch | 9.6.0 in Docker, one node, 1 GB heap, security off, jobs written directly (`MDBH_STOCK=1`, `ALLOW_ES_VERSION_MISMATCH=true`) |
| MongoDB | 7.0 in Docker |
| Lanes | One, the scenarios one after the other |

### Scenarios

| Stage of `final_pass.sh` | Runs | Checks passed |
| --- | --- | --- |
| `job`: `s9_job.py` | 13 | 92 of 92 |
| `fence`: `f1_fence.py`, `f4_idle.py`, `f2_health.py` | 8 | 38 of 38 |
| `single`: `s1`, `s3_compete`, `s6`, `s7 load`, `s8`, `r3`, `r6`, `r4 auth`, `r5`, `r8`, `r10`, `r1` three times, `r7`, `r2` through `mongos` | 16 | 100 of 100 |
| `misc6`: `m6_idle`, `m6_rollback`, `m6_tls`, `m6_blackhole` three times, `m6_esblackhole` | 7 | 32 of 32 |
| `s3_kill.py 10 stream double term handoff snapshot --docs 30000 --payload 2000` | 1 | 10 of 10 |

45 runs, 272 checks, all passed. `m6_rollback.py` passed its 4 steps: with majority reads nothing of the writes that were rolled back reached the index.

Kills: the 10 iterations of `s3_kill.py` (5 during a full sync, 2 while streaming, 2 clean stops, 1 at the handoff), 13 kills and stops in the three `r1_resume.py` runs, and those of `s3_compete.py`, `r7_tail.py`, `r10_natural.py`, `s9_job.py` and `f1_fence.py` inside their scenarios. Every run converged.

### Soak

`soak3.py --hours 1`: three connectors on a three-member replica set, Elasticsearch through the fault proxy.

| | |
| --- | --- |
| Duration | 1.05 hours, 27 rounds |
| Faults | 1 `SIGKILL` and 2 `SIGINT` of the service, 6 `SIGKILL` during a full sync, 1 step-down and 3 during a full sync, 1 primary killed, Elasticsearch hanging once and 3 times during a full sync, down 2 times, answering 429 2 times, 1 full sync next to streaming, 4 rounds without a fault |
| Oracle | 27 of 27 rounds equal |
| Clean stops | 2 of 2, in 6.1 and 2.1 s |
| Memory of the service | 97 to 110 MB in the first five rounds, 132 to 161 MB in the last five, 161 MB at most |

### Harness defect

`f1_fence.py`, `f4_idle.py` and the lag scenario of `f2_health.py` start their Elasticsearch proxy before the setup. A setup step that failed left the proxy on its port, and the next run of the scenario connected its service to that proxy. This showed when the first run of the `fence` stage had no `MDBH_ES_URL` and pointed at a port without Elasticsearch: the stage is in the directory of the streaming harness, whose default is one port above `MDBH_PORT_BASE`. All 8 runs of that stage crashed in the setup, and after `MDBH_ES_URL` was set the 5 that use the proxy crashed again on the proxies left behind. The scenarios now stop their proxy whenever they exit. The table counts the runs after that.

### Not run

- The stages `upgrade` and `typed`, which fail by the open decision of the sixth round, and `v6.0`, `v8.0`, `v7`, `nolongpoll` and `deadletter`.
- MongoDB 6.0 and 8.0.
- The three commits that are on the branch after `e003eb63`. They change the harness for secured clusters and one line of `s9_job.py`, and no code of the connector.
- The soak ran for 1 hour.

## Eighth round: MongoDB 6.0 and 8.0 on the final stack (2026-12-20)

The seventh round covered MongoDB 7.0 only. This round ran the job, fencing, single-server and `misc6` stages on MongoDB 6.0 and 8.0 after the framework fix that waits for an old in-process run of a deleted streaming job before claiming the recreated job (`4b532a2e`, `poc/streaming-framework`) and the SQL Server key-count unit test (`91d8128a`) were merged across the stack.

In short: no product defect. One harness defect in `f2_health.py breaker`, fixed. 78 scenario runs, 490 checks on the final code, 0 failed.

### Setup

| | |
| --- | --- |
| Code | `poc/postgresql-snapshot-while-streaming` at `5f0cdaee` for both full passes; `10e5eda4` for the rerun of `f2_health.py breaker` on 8.0 |
| Elasticsearch | 9.6.0 in Docker, one node, 1 GB heap, security off, jobs written directly (`MDBH_STOCK=1`, `ALLOW_ES_VERSION_MISMATCH=true`) |
| MongoDB | 6.0.28 and 8.0.40 in Docker |
| Lanes | One MongoDB lane next to one SQL lane on a separate Elasticsearch node |

### Scenarios

| Stage | Scripts | Runs | 6.0.28 | 8.0.40 |
| --- | --- | --- | --- | --- |
| `job` | `s9_job.py` (`ladder`, `two`, `pause`, `pause_lost`, `cancel`, `dead`, `deleted`, `changes`, `destination`, with and without `--select`) | 13 | 92 of 92 | 92 of 92 |
| `fence` | `f1_fence.py` (`freeze`, `partition`, `partition --hold 90`), `f4_idle.py`, `f2_health.py` (`poison`, `breaker`, `blocked`, `lag`) | 8 | 38 of 38 | 38 of 38 (`breaker` rerun on `10e5eda4`) |
| `single` (subset) | `s1_shapes.py`, `s3_compete.py 10`, `s6_es_faults.py 10`, `s7_scale.py load`, `r3_oplog.py`, `r6_rules.py`, `r4_security.py auth`, `r10_natural.py`, `r1_resume.py` (`mix`, `zoo`, `zoo --tail`), `r7_tail.py` | 12 | 87 of 87 | 87 of 87 |
| `misc6` (without rollback) | `m6_idle.py`, `m6_tls.py`, `m6_blackhole.py` (3 runs), `m6_esblackhole.py` | 6 | 28 of 28 | 28 of 28 |
| **Total** | | **39 each** | **245 of 245** | **245 of 245** |

Kills per version: 18 in `s9_job.py ladder`, 6 in `s9_job.py two`, 4 in `s9_job.py dead`, 10 in `s3_compete.py`, 16 across the three `r1_resume.py` runs, and the kills and stops inside `f1_fence.py`, `r7_tail.py` and `r10_natural.py`. `s9_job.py deleted` and `deleted --select` passed on both 6.0 and 8.0 with `4b532a2e`.

### Harness defect

On MongoDB 8.0 (`5f0cdaee`), `f2_health.py breaker` timed out after 120 s waiting for the streaming job to fail on the error-rate breaker: the stream applied the 500 seeded documents again when it started inside the same 60 s error window, so 300 of 800 operations were rejected (below the 50% threshold). Fixed in `10e5eda4` by letting the 60 s window pass before writing the rejected documents. Rerun on 8.0 passed (`TooManyErrors: Elasticsearch rejected 51 of 51 operations in the last 60 seconds, more than 50 and more than 50%`).

### Not run

- MongoDB 7.0 (covered in the seventh round) and `soak3.py`.
- `s2_semantics.py`, `s3_kill.py`, `s4_rs3.py`, `s5_sharded.py`, `s8_misc.py`, `r2_brackets.py`, `r4_security.py tls`, `r5_srv.py`, `r8_secondary.py`, `r11_resume_twice.py`, `m6_rollback.py`.
- The stages `upgrade`, `typed`, `deadletter` and `nolongpoll`.

