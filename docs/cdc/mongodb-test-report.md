# MongoDB connector: hardening test report

Full, checkpointed and streaming syncs of the MongoDB connector were run against real MongoDB and real Elasticsearch, with failures injected, to find defects before the streaming sync is used in production. This report lists what was run, what broke, what was fixed and what is still open. The design and its limits are in [mongodb.md](mongodb.md).

## Summary

- 15 defects were found and fixed, 8 in the MongoDB source and 7 in the sync framework. Three of them lost changes or never indexed documents without an error (2, 3 and 7 below), one hung a full sync forever (1).
- After the fixes every scenario below ends with an index that equals the collection, except where a documented limit applies.
- Streaming is not production ready yet. The blockers are listed in [Verdict](#verdict).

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

The harness is not part of the repository. It lives in `/private/tmp/claude-501/s/770614471971/scratchpad/mongodb-hardening/`: `harness.py` (topologies, service, connectors, writers, oracle), one script per ladder step and `esproxy.py`. It needs Docker, the `mongo:7` image, an Elasticsearch with the streaming job type on `localhost:19450` (`start_es.sh`) and the virtual environment of this repository. Containers are named `mdbh-*` and use ports 19450 to 19499.

```sh
cd /private/tmp/claude-501/s/770614471971/scratchpad/mongodb-hardening
./start_es.sh &                                   # prototype Elasticsearch on 19450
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
python summary.py                                 # pass and fail counts from results.jsonl
```

`runbase.sh` runs a script against the code of the commit the branch started from, extracted to `base/`.
