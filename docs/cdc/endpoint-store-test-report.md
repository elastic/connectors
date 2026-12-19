# Streaming job on the `_connector` endpoints: test report

What was run on 19 December 2026 to check that a streaming sync works when the service stores its streaming job through the `_connector` API of Elasticsearch, where until then it had only run with direct writes to the jobs index. The two ways to store the job are described in [STREAMING.md](../STREAMING.md#how-the-job-is-stored).

In short: the scenarios below pass on the endpoints, after the three changes to the endpoints and to the store that the loss and recovery review asked for, and after six more differences between the two stores were removed that reading the code and these runs found. Seven remain, none of them changes what a sync does.

## What changed first

The endpoints are a prototype in the Elasticsearch repository that is not merged. Three things had to change in them and in `ApiStreamingJobStore` before these runs:

| Finding | Before | Now |
| --- | --- | --- |
| The record of rejected documents was lost | The store left `rejected_document_count` and `rejected_documents` out of the checkpoint, the endpoint would have refused them, and the position was saved anyway | Both are part of the checkpoint that saves the position. Elasticsearch stores the position and the record, or neither. At most 100 entries of at most 8192 bytes each, more is a 400 |
| The server did not enforce the lease | The store wrote `lease_expires_at` from the clock of its host, and a claim compared it with the clock of the claiming host. The endpoint accepted any worker with a higher epoch | The store sends `lease_duration`. Elasticsearch sets the end of the lease from its own clock, refuses another worker with a 409 while the job runs and the lease has not ended, and says in the read of the job whether the lease has ended |
| `release_at` and `error` could not be cleared | The endpoint answered 400 to a null | A null removes `position`, `checkpointed_at`, `error`, `release_at` and `dead_letter_error` |

## Setup

- Elasticsearch 9.7.0-SNAPSHOT built from the prototype branch, one node, trial license, security off. The harnesses pass no credentials to Elasticsearch, and running the node without security was the smaller change than adding credentials to both.
- The real connector service (`elastic-ingest`) with `service.idling: 2` and `elasticsearch.bulk.checkpoint.interval: 2`. It chose the API store by itself from `GET _capabilities`.
- PostgreSQL 17 and MongoDB 7 in Docker.
- `PGH_JOB_API=1`: the PostgreSQL harness reads the streaming job, lists jobs and deletes the streaming job through the `_connector` API. The MongoDB harness does the same whenever `MDBH_STOCK` is not set.
- The jobs these runs left behind have `trigger_method: on_demand`, `lease_timeout`, `events` with a time in milliseconds and a `lease_expires_at` that ends in `Z`: all four are written by Elasticsearch, none by the direct store.

## The emulation in the unit tests

The unit tests of the job run against an emulation of the endpoints (`FakeJobsServer` in `tests/test_checkpointing.py`). `tests/sources/fixtures/streaming/hardening/endpoints.py` sends the same 73 requests to the emulation and to a live Elasticsearch and compares the status, the kind of 409 and the stored job after every step: creation, a claim with a lease and an event, another worker during the lease and after it, a stale sequence number, the record of rejected documents with counters and dead letter fields, 16 requests the endpoint refuses (unknown fields, the end of a lease from the client, a lease above 24 hours, nulls where none is allowed, 101 rejected documents, entries above 8192 bytes, status changes that are not allowed), nulls that remove fields, a takeover, the old owner afterwards, cancel, restart, 22 events, and a restart while streaming is off.

Result: 0 differences in 73 requests on the final build of the endpoints. The first runs found two differences, both in the emulation and both fixed: it created a job without the counters and times the endpoint sets, and it removed the error of a job before it refused a status change.

## PostgreSQL scenarios

Every scenario ends with the oracle of the harness: every row and every document of the streamed tables are compared. Checks are assertions of the harness.

| Scenario | What it does | Checks | Result |
| --- | --- | --- | --- |
| Kill ladder (`s16.py ladder 8`, and `4` on the final build) | Full sync, then streaming under three writers that insert, update, delete and move keys. SIGKILL of the service at random moments, restart after 0 to 3 seconds | 9 and 9 | pass. 12 kills, every claim with a higher write epoch (3 to 19), the same generation, one job document, one replication slot, index equal to PostgreSQL afterwards (167,465 rows after 5,985 transactions) |
| Two services (`s16.py two 4`, and `3` on the final build) | Two services on one connector, the one that streams is killed | 20 and 17 | pass, see "Takeover" |
| Frozen worker (`s11.py zombie`, 60 s, 3 rounds, and `zombie 30 2` with the probe) | SIGSTOP past the takeover timeout, see below | 26 and 20 | pass |
| Rejected documents (`s11.py rejected`) | 61 rows the mapping rejects in a stream, a SIGKILL of the service, 30 rows in a full sync | 14 | pass, see below |
| Job document deleted (`s16.py deleted`) | The streaming job is deleted with `DELETE _connector/_sync_job/{id}?force=true` while it streams and while the service is down | 19 | pass: created again without a position, the slot of the lost position released, streaming again after a full sync |
| Streaming off and on (`s16.py pause`) | Off and on before the deadline, configuration and selection changed while off, service restarted while off, off past the deadline, on again | 28 | pass on the final build. Before the restart endpoint refreshed a paused job, 1 of 28 failed: the job did not have the changed configuration while off, and its write epoch went from 23 to 61 in a minute (difference 11) |
| Changes while streaming (`s16.py changes`) | Configuration fields that keep and that clear the position, a table added, rekeyed and removed | 34 | pass |
| Canceled while the worker is dead (`s16.py dead 2`) | The job is canceled through the API while its service is killed | 20 | pass |
| Two services, configuration, selection (`s5d.py`) | A second service under load with a full and an incremental sync, `fetch_size` changed mid-stream and during a full sync, a table moved between sync modes, streaming turned off and on | 38 | pass |
| Clock skew (`s18.py 300 30`) | See below | 31 | pass |

### Takeover

`s16.py two`, takeover timeout 10 seconds, poll every 2 seconds: the service that streams is killed under write load.

| Round | Seconds from the kill to the other service holding the job | Write epoch |
| --- | --- | --- |
| 1 | 9.1 | 3 to 5 |
| 2 | 9.1 | 5 to 7 |
| 3 | 10.1 | 7 to 9 |
| 4 | 9.6 | 9 to 11 |
| Final build, 3 rounds | 9.0, 11.0, 11.6 | |

The owner renews its lease with every report, so at the kill the lease has between 8 and 10 seconds left, and the other service asks every 2 seconds.

The replication slot never had more than one reader in 556 samples.

### A worker that is frozen and wakes up

`s11.py zombie`: the service that streams is stopped with SIGSTOP under write load for longer than the takeover timeout, the other service takes over, 300 rows are deleted and 600 updated, then the first service continues.

| Takeover timeout | Round | The other service streams after | The frozen service continues after | When it wakes up |
| --- | --- | --- | --- | --- |
| 60 s | 1 | 61 s | 90 s | Its next report is answered with a 409, it logs "This worker no longer runs the sync job, stopping without saving positions or job state" and stops |
| 60 s | 2 | 58 s | 93 s | The same |
| 60 s | 3 | 60 s | 96 s | The same |
| 30 s | 1 | 31 s | 52 s | The same |
| 30 s | 2 | 31 s | 54 s | The same |

In the two rounds with 30 seconds the harness also sent, while the worker was frozen and after the takeover, what that worker would send with its `worker_id` and `write_epoch`: a position, a report with a `lease_duration` and a status. Elasticsearch answered 409 `status_exception` to all six requests and the job kept the position of its new worker.

After every round the index was equal to PostgreSQL: nothing stale and nothing resurrected from the 300 deleted and 600 updated rows the frozen worker still held old versions of.

### Rejected documents after a restart

`s11.py rejected`: a column changes its type and 61 rows get values the mapping rejects.

| Check | Result |
| --- | --- |
| The 61 rejected rows keep their old documents, the others are current | pass |
| The job has `rejected_document_count` 61 and names the documents and their stream | pass |
| The position moved past the rejected rows | pass, `0/7C491848` to `0/7DACFBF8` |
| After SIGKILL and restart of the service, with a new worker on the job: the same count and the same 61 recorded documents, and the position | pass |
| The repaired rows are indexed, a full sync with 30 rejected rows keeps their old documents, the stream continues | pass |

A first version of the restart check failed with a count of 0, for a reason that has nothing to do with the store: the scenario created its table after the first discovery, the restarted service discovered its key, the definition of the stream changed and a new generation started, which counts from zero. The scenario now waits for the catalog to have the table before it streams it.

### A service whose clock is wrong

`s18.py 300 30`: two services on one connector, one of them with a clock that is 300 seconds ahead or behind (`skewed.py` runs the service under `freezegun` with a ticking clock). Takeover timeout 30 seconds. Each round first lets the owner stream for 80 seconds next to the other service, then kills the owner.

| Round | Clock of the owner | Clock of the other service | The owner kept the job for 80 s | Claims sent while the owner reported | Lease left at the kill, by the clock of Elasticsearch | Takeover after the kill |
| --- | --- | --- | --- | --- | --- | --- |
| ahead | right | +300 s | yes | 0 | 30.0 s | 31.1 s |
| behind | right | -300 s | yes | 0 | 29.9 s | 31.7 s |
| owner-ahead | +300 s | right | yes | 0 | 29.9 s | 30.2 s |
| owner-behind | -300 s | right | yes | 0 | 25.4 s | 25.7 s |

The log of the service that ran 300 seconds ahead has its claim at 07:03:08 when the claim reached Elasticsearch at 06:58, and the job has `lease_expires_at` and its events in the time of Elasticsearch throughout.

A takeover that followed the clock of the service would come at once or about 300 seconds late.

## MongoDB scenarios

`s9_job.py` and `s3_kill.py` against a single-member replica set of MongoDB 7, takeover timeout 10 seconds.

| Scenario | Result |
| --- | --- |
| `s9_job.py ladder 6`: clean stop and SIGKILL in turn under writes | pass, 6 of 6 claims, write epochs 3 to 15, index equal to MongoDB |
| `s9_job.py two 4`: two services, the one that streams is killed | pass, takeovers after 8.9, 8.9, 11.6 and 11.1 s, at most one change stream reader in 425 samples |
| `s9_job.py deleted`: the job document is deleted while it streams and while the service is down | pass, 4 of 4 |
| `s9_job.py pause`: off and on before the deadline, off past it, on again | pass, 5 of 5, also on the final build |
| `s9_job.py cancel`: canceled through the sync job API while its worker runs | pass, 2 of 2 |
| `s9_job.py dead 2`: canceled while its worker is dead | pass, 5 of 5 |
| `s9_job.py changes`: configuration, sync rules, pipeline and selection changed while streaming | pass, 10 of 10, and again on the final build. The first run stopped in the harness, which expected pipeline settings in the copy of the connector (difference 13) |
| `s3_kill.py 6 stream double term handoff --docs 5000` | pass, 6 of 6: 4 kills while streaming, 1 clean stop, 1 kill around the end of a full sync, converged 48 to 56 s after the restart |

## The direct store on stock Elasticsearch

The same code against a stock Elasticsearch 9.6.0 in Docker, where `GET _capabilities` reports no streaming job endpoint and the service writes the job document itself. The jobs of these runs have `trigger_method: scheduled`, which only the direct store writes.

| Scenario | Checks | Result |
| --- | --- | --- |
| `s16.py ladder 3` | 9 | pass |
| `s11.py rejected`, with the restart | 14 | pass: 61 rejected documents counted and recorded, the same after the restart |
| `s16.py pause` | 28 | pass |
| `s11.py zombie 30 1` | 10 | pass, the other service streams 29 s after the freeze |

## Differences between the two stores

Found by reading both stores and by these runs. "Fixed" means both stores now behave the same.

| # | Difference | State |
| --- | --- | --- |
| 1 | The API store wrote the end of the lease from the clock of its host and checked a claim against it | Fixed: Elasticsearch sets and enforces the lease |
| 2 | The API store left the record of rejected documents and the dead letter counts out | Fixed |
| 3 | The API store could not clear `error`, `release_at`, `checkpointed_at` | Fixed: nulls |
| 4 | The API store left out `events`, the counters of the job, `started_at`, `completed_at`, `canceled_at`, `worker_hostname` | Fixed: the endpoint takes them. `lease_timeout` is written by Elasticsearch from the duration |
| 5 | A read through the API had no sequence number, so the first write after a read was not tied to what was read | Fixed: `GET _connector/_sync_job/{id}` returns `_seq_no` and `_primary_term` |
| 6 | The endpoint refused to cancel a job from `in_progress` and from `error`, which the framework does when streaming is turned off. The unit tests did not notice because the emulation checked no status changes | Fixed in the endpoint, and the emulation checks status changes now |
| 7 | A claim that was refused had already called the restart endpoint, which changed the generation and the copy of the connector on the job of the worker that held it | Fixed: a claim calls restart after Elasticsearch accepted the worker |
| 8 | The API store logged a warning for every 404 and 409, also for a job that does not exist yet, at every poll | Fixed |
| 9 | Elasticsearch refuses every other worker while the lease runs. The direct store refuses only writes that are marked as a claim | Kept. The framework marks every write to a running job of another worker as a claim |
| 10 | `generation` is counted by Elasticsearch at every restart, the direct store writes the number the framework computed | Kept. The numbers differ, both only go up. The harness checks compare generations of one store |
| 11 | Elasticsearch refused a restart while streaming was off, so a paused job kept its old copy of the connector. The scheduler found the same difference at every pass and wrote the job each time, which raised the write epoch and filled the events | Fixed: the restart endpoint refreshes the copy of a paused job and leaves its status. No unit test is for the direct store only anymore |
| 12 | A field the direct store sets to null is removed by the endpoint, and a job created by the endpoint has no `position`, `streams` and `events` until they are written | Kept. The framework reads both the same way. The harness read `job["position"]` and failed, it now reads a missing field as null |
| 13 | The copy of the connector on a job created by the endpoint is the connector document. The direct store writes the defaults of the framework for a connector without pipeline settings | Kept. The framework applies the defaults when it reads the copy |
| 14 | A claim that also refreshes the copy of the connector is two requests with the API store and one write with the direct store | Kept, see [STREAMING.md](../STREAMING.md#what-the-connector-api-store-guarantees) |
| 15 | The endpoint refuses a claim from `error`. The direct store accepts it | Kept. A service only claims a job that is `pending` or `suspended`, three unit tests claimed from `error` and now go through `pending` |
| 16 | Times that Elasticsearch sets have milliseconds and end in `Z`, the ones the direct store sets have microseconds and `+00:00` | Kept, both are parsed |

Also found, not a difference between the stores: `DELETE _connector/{id}?delete_sync_jobs=true` answers 500 with a version conflict when the streaming job was written since the last refresh of the jobs index.

## Not run

More than one Elasticsearch node and a secured Elasticsearch were not part of these runs. They are in [the next section](#secured-cluster-of-three-nodes).

- MySQL and SQL Server on the endpoints.
- The scenarios of the PostgreSQL harness other than the ones above (data shapes, PostgreSQL failures, Elasticsearch failures, soak).
- The clock skew scenario against the direct store. A service that waits to take a job over compares `lease_expires_at` with its own clock there before it tries.

## Secured cluster of three nodes

Run on 19 December 2026, after the runs above, to check the two things they left out: more than one Elasticsearch node, and security.

In short: every scenario of the runs above passes on a secured cluster of three nodes with the service on an API key of the agentless connector kind, and the stream survives the loss, the restart and the freeze of any node without a full sync. Two things were found. A key with only `manage_connector` cannot start the service, and what a real agentless key has on top of it is what the service needs. And the lease followed the clock of whichever node got the request, so a node whose clock is a minute ahead took a job from a worker that was alive. The prototype now runs every lease request on one node.

### Setup

- Three processes of the prototype build (Elasticsearch 9.7.0-SNAPSHOT) on one machine, 1 GB heap each, one cluster: `discovery.seed_hosts` and `cluster.initial_master_nodes` name the three, security on with a file realm superuser, a trial license, no TLS (the nodes listen on loopback only), `cluster.routing.allocation.disk.threshold_enabled: false` because the disk of the machine is above the high watermark.
- Replicas: nothing had to be set. The template of the connector indices has `auto_expand_replicas: 0-1`, so `.elastic-connectors-v1` and `.elastic-connectors-sync-jobs-v1` have one replica on a cluster of more than one node, and the content indices have the default of one. A superuser can change the setting of the two connector indices (they are hidden indices, not system indices), the key of the service cannot (403).
- The service uses an API key. The harness uses a second key of the superuser for its own requests: it creates connectors, reads content indices and writes to the connector indices directly.
- `PGH_SERVICE_ES` gives the services of a run the nodes in turn. In every scenario with two services they talk to two different nodes (2 and 3), and the harness to a third (1) or to all three.
- PostgreSQL 17 and MongoDB 7 in Docker, the same service settings as above.

New in the harnesses for this: `PGH_ES_API_KEY`, `PGH_SERVICE_API_KEY`, `PGH_SERVICE_ES`, `PGH_INDEX_PREFIX`, several URLs in `PGH_ES`, the same five for MongoDB as `MDBH_*`, `esproxy.py` with several nodes behind it, an API key and several nodes for `endpoints.py`, and `s21.py` for the node faults.

### The API key

The agentless connector key that Fleet creates has two role descriptors: the one of the connector package (cluster `manage_connector`; `read`, `write`, `monitor`, `create_index`, `auto_configure`, `maintenance`, `view_index_metadata` on `.elastic-connectors*`, `content-*` and `.search-acl-filter-*`) and `_elastic_agent_checks` with cluster `monitor`, which Fleet adds to the key of every agent.

| Key | What happens |
| --- | --- |
| The connector descriptor alone | The service does not start. Its preflight check asks `GET /`, which is `cluster:monitor/main`, gets a 403 and tries again with a growing delay. `GET _capabilities` (`cluster:monitor/nodes/capabilities`), `GET _license` and `GET _xpack` are refused too. This is so on every release, it has nothing to do with the endpoints |
| Both descriptors | Everything below ran on this key. `GET _capabilities` answers on every node, and the service chose the API store: the jobs have `trigger_method: on_demand`, `lease_timeout` and events with the time of Elasticsearch, which only the endpoints write |

Refused with both descriptors, in every run: `PUT <content index>/_settings`. A job that fences its writes raises `index.gc_deletes` of its content index to 30 minutes, the key has no `manage` on `content-*`, the service logs `Could not raise index.gc_deletes` and goes on. The index then forgets the version of a deleted document after the default of 60 seconds, so the one case the fence leaves open (an old write of a worker that lost the job, arriving after the new worker deleted the document) is open after 60 seconds, not after 30 minutes. See [operations.md](operations.md). The key needs `manage` on `content-*`, or the service has to set the value when it creates the index, which `create_index` allows.

Two details: the store reads a 403 from `GET _capabilities` as "no endpoints" and writes the job document directly, while the long poll reads the same 403 as "ask the endpoint". And the client retries the 403 of the settings request once.

### The emulation again

`endpoints.py` with the service key, its 73 requests spread over the three nodes in turn: 0 differences, on the build before and after the change of the lease clock below.

### PostgreSQL scenarios

PostgreSQL 17, takeover timeout 10 seconds unless said otherwise, two services on nodes 2 and 3 where a scenario has two.

| Scenario | Checks | Result |
| --- | --- | --- |
| Kill ladder (`s16.py ladder 8`) | 9 | pass. 8 kills, write epochs 3 to 19, one generation, index equal to PostgreSQL (158,883 rows after 5,546 transactions) |
| Two services (`s16.py two 4`) | 20 | pass. Takeovers 10.6, 10.1, 10.0 and 9.6 s after the kill, at most one reader of the slot in 574 samples |
| Frozen worker (`s11.py zombie 30 2`) | 21 | pass. The other service streams 31 and 30 s after the SIGSTOP. The frozen service continues after 57 and 61 s, its next report gets a 409 and it stops without saving anything. The three requests the harness sends in its name (a position, a heartbeat, a status) get 409 `status_exception` in both rounds. Nothing stale or resurrected |
| Rejected documents (`s11.py rejected`) | 14 | pass. 61 rejected documents counted and recorded, the same count and record after SIGKILL and restart of the service |
| Job document deleted (`s16.py deleted`) | 19 | pass after the change to the scenario below. Created again without a position, the slot of the lost position dropped, the job reads its tables again. In the round where the worker was running, the first run of the new job failed once (restart count 1), see "Found" |
| Streaming off and on (`s16.py pause`) | 28 | pass after the change to the scenario below |
| Changes while streaming (`s16.py changes`) | 34 | pass after the change to the scenario below |
| Clock of the service off by 300 s (`s18.py 300 30`) | 31 | pass. The owner kept the job for 80 s in all four rounds, takeovers 31.2, 28.6, 27.2 and 27.2 s after the kill with 29.2, 27.4, 26.4 and 26.7 s of lease left |
| Again on the build with the change of the lease clock: `s16.py two 3`, `s11.py zombie 30 1` | 17, 11 | pass. Takeovers after 12.1, 11.6 and 10.0 s. The other service streams 32 s after the SIGSTOP, the frozen one continues after 82 s and stops |
| One service behind a proxy that sends every request to the next node (`esproxy.py`, then `s16.py ladder 4`, `s20.py churn`, `s16.py two 2`) | 9, 3, 14 | pass. 10,242 requests, 3,414 to each node. Takeovers after 9.1 and 9.6 s |

`s16.py deleted`, `pause` and `changes` each failed first, for a reason in the scenarios: they were written when a stream without a position waited for a full sync. Since the streaming job takes that snapshot itself, a job whose document was deleted, or that is turned on after its position was released, is `in_progress` and reads its tables, and the slot of the old position is dropped and created again within a second, so "no slot exists" is never seen. Two checks now expect `in_progress`, and two waits read the `Dropped replication slot` line of the service. The scenarios had not been run since that change.

### The snapshot taken by the streaming job

`s20.py` had only run against the emulation of the endpoints. The state of a snapshot in progress is stored in `start_position.snapshot` of the stream, through the job-level checkpoint.

| Scenario | Checks | Result |
| --- | --- | --- |
| `wal`: 2,000,000 rows on a server that keeps 64 MB of WAL for a slot | 9 | pass. Snapshot of 196 s, 407 MB of WAL written meanwhile, the slot never retained more than 24.5 MB, no full sync |
| `churn`: the table changes everywhere while it is read | 3 | pass. 11,389 transactions during a snapshot of 104 s, 461,243 rows equal |
| `kill`: SIGKILL at random moments of the snapshot | 8 | pass. 8 kills, one snapshot from the first chunk to the last, the key saved in the job only moved forward (42,547 to 563,211), the slot was created once, 637,700 rows equal |
| `add`: a second table is selected while the first one streams | 4 | pass. The first stream was at most 1.7 s behind, one slot for both tables, 620,000 rows equal |
| `existing`: streaming is turned on for a table a full sync read before | 8 | pass. The end of the snapshot deleted the 2,000 documents whose rows were gone, one full sync in all |

After a snapshot the job has `snapshot: done` and `start_position.snapshot: null` for the stream: the endpoint stores the null inside `start_position` as the direct store does.

### MongoDB scenarios

MongoDB 7, a replica set of one member, `MDBH_*` settings as for PostgreSQL.

| Scenario | Result |
| --- | --- |
| `s9_job.py ladder 6` | pass, 6 of 6 claims, write epochs 3 to 15, index equal to MongoDB |
| `s9_job.py two 4` | pass, takeovers after 11.3, 9.8, 10.7 and 8.9 s, at most one change stream reader in 433 samples |
| `s9_job.py deleted` | pass, 4 of 4 |
| `s3_kill.py 6 stream double term handoff --docs 5000` | pass, 6 of 6, converged 1.3 to 55.9 s after the restart |

### Node faults

`s21.py`: two services on one connector, on nodes 2 and 3, three writers (about 60 transactions a second), takeover timeout 10 seconds. The harness asks all three nodes. At every fault a row is written, and the time until its document exists is the time the stream needed to continue. After every step: no full sync and no new generation, no stream with a new snapshot, at most one reader of the replication slot, every change of worker with a higher write epoch, a lease that has not ended, index equal to PostgreSQL.

First run, on the build before the change of the lease clock, 76 checks, all pass:

| Fault | Service that streams on | Row at the fault indexed after | Worker | Green again after the node is back |
| --- | --- | --- | --- | --- |
| SIGKILL of node 2, the node of the service that streams | node 2 | 12.7 s | taken over by the service on node 3, epoch 3 to 5 | 23.7 s |
| SIGKILL of node 3, the elected master | node 3 | 11.8 s | taken over, 5 to 7 | 8.0 s |
| SIGKILL of node 2, with the primary of the sync jobs index | node 2 | 11.6 s | taken over, 7 to 9 | 16.6 s |
| SIGKILL of node 1, the master, which no service talks to | node 3 | 2.7 s | kept | 9.6 s |
| Restart of node 1 | node 3 | 0.5 s | kept | 15.3 s |
| Restart of node 2 | node 3 | 0.5 s | kept | 15.6 s |
| Restart of node 3, with the primary of the sync jobs index | node 3 | 12.3 s | taken over, 9 to 11 | 9.6 s |
| SIGSTOP of node 2 for 30 s, the node of the service that streams and of the primary | node 2 | 30.6 s | kept | at once |
| The same again | node 2 | 30.5 s | kept | at once |

Second run, on the build with the change, 76 checks, all pass:

| Fault | Service that streams on | Row at the fault indexed after | Worker | Green again after the node is back |
| --- | --- | --- | --- | --- |
| SIGKILL of node 2, the node of the service that streams | node 2 | 12.7 s | taken over, epoch 3 to 5 | 14.6 s |
| SIGKILL of node 3, the elected master | node 3 | 11.7 s | taken over, 5 to 7 | 15.6 s |
| SIGKILL of node 1, with the primary of the sync jobs index | node 2 | 1.2 s | kept | 8.1 s |
| SIGKILL of node 1, which no service talks to | node 2 | 0.5 s | kept | 8.0 s |
| Restart of node 1 | node 2 | 0.5 s | kept | 9.0 s |
| Restart of node 2, with the primary of the sync jobs index | node 2 | 11.1 s | taken over, 7 to 9 | 9.5 s |
| Restart of node 3 | node 3 | 9.6 s | taken over, 9 to 11 | 11.1 s |
| SIGSTOP of node 2 for 30 s, the node of the service that streams | node 2 | 30.6 s | kept | at once |
| SIGSTOP of node 1 for 30 s, with the primary of the sync jobs index | node 2 | 3.5 s | kept | at once |
| SIGSTOP of node 2 for 90 s, the node of the service that streams | node 2 | 38.1 s | taken over, 3 to 5 | 21.1 s |
| SIGSTOP of node 1 for 90 s, with the primary of the sync jobs index | node 3 | 0.5 s | kept | at once |

The two stops of 90 seconds are a run of their own (`PGH_ES_NODE_PAUSE=90`, 20 checks, all pass).

What the rows say:

- A service whose node is gone does not move to another node: its configuration has one host. Its requests fail, the other service takes the job when the lease has ended, 10 seconds after the last report, and the first service finds a job it no longer holds when its node is back. A deployment with one service needs a load balancer in front of the nodes, which the run behind `esproxy.py` stands for.
- The loss of a node no service talks to costs the stream 2.7 seconds when it was the master, and nothing that the probe can see when it was not.
- The loss of the node with the primary of the sync jobs index, with the service on another node, cost 1.2 seconds: the replica became the primary and the next report of the worker was accepted with the sequence number it had. A stop of that node, with the documents on other nodes, left the stream writing: only its reports waited.
- A node that is stopped for 30 seconds is still a member of the cluster: Elasticsearch takes a node out after about 30 seconds without an answer. Until then every write to an index with a copy on that node waits, the bulk requests of the stream and the checkpoint of a service that wants to take the job over alike. So nothing was taken over, the stream stood still for the 30 seconds and the owner went on. With a stop of 90 seconds Elasticsearch took the node out: the other service logged its takeover 14 seconds after the stop, its claim was answered after 36 seconds, and the row written at the stop had its document after 38.1 seconds. The service on the stopped node got a 409 ten seconds after its node continued and stopped without saving.
- 1,783 and 1,705 samples of the slot never had two readers, and the write epochs of the job only went up, 3 to 11 in both runs.
- A first version of the run had the harness ask node 1 only, and reported 196 seconds for the kill of that node, which was the time until the harness could ask again. The stream had gone on (lag 0.2 to 0.8 seconds in the service log).

### Node clocks

The lease was set and compared with the clock of the node that received the request. To see what a difference between node clocks does, node 3 ran with a wall clock 60 seconds ahead: a library loaded into its JVM adds 60 seconds to `clock_gettime(CLOCK_REALTIME)`, and node stats showed the node at +60.0 seconds. The scenario is `s18.py 0 30`: the clocks of the services are right, the lease is 30 seconds, the services take the nodes in turn.

Before the change, owner on node 2, other service on node 3:

| Time | What happened |
| --- | --- |
| 15:52:14 | The owner claims the job through node 2 with write epoch 5 and streams. Its lease ends at 15:52:44 by the clock of node 2 |
| 15:52:15 | The other service reads the job through node 3, which answers `_lease_expired: true`: it is 15:53:15 there. It logs "Taking over a streaming sync that stopped reporting", claims with write epoch 7, which node 3 accepts, and ends the replication session of the owner |
| 15:52:19 | The next report of the owner gets a 409. It logs "This worker no longer runs the sync job, stopping without saving positions or job state" and stops |

So with node clocks that differ by more than the lease, two workers can hold the job at once in their own view: here for 4 seconds, in general until the next report of the worker that was robbed, a few seconds. In that window the write epoch does what it is for. The position of the old worker is refused, and its index and delete operations carry the lower epoch as document version, so Elasticsearch rejects them on every document the new worker wrote. The replication slot had one reader throughout. The index was equal to PostgreSQL afterwards (140,574 rows). What is wrong is the takeover itself: a job that changes hands whenever a service on the node that is ahead looks at it, and the other way around a service on a node with the right clock that waits a minute longer for a job whose worker is dead.

The change in the prototype: the checkpoint and the read of a job run on the node with the primary of the sync jobs index, whichever node receives the request, so one clock sets and compares every lease. After it, on the same cluster with node 3 still 60 seconds ahead and the primary on node 1, 31 checks, all pass:

| Owner on | Other service on | The owner kept the job for 80 s | Claims sent meanwhile | Takeover after the kill | Lease left at the kill |
| --- | --- | --- | --- | --- | --- |
| node 2 | node 3 (ahead) | yes | 0 | 27.3 s | 25.9 s |
| node 1 | node 2 | yes | 0 | 27.3 s | 26.3 s |
| node 3 (ahead) | node 1 | yes | 0 | 27.7 s | 25.9 s |
| node 2 | node 3 (ahead) | yes | 0 | 27.3 s | 26.0 s |

What is left: when the primary moves to a node with another clock, a lease that is running is compared with the new clock once, so that one takeover comes earlier or later by the difference. With node clocks kept together by NTP that is milliseconds.

With node clocks that agree, the lease behaved in every run of this section: takeovers 9.1 to 12.7 seconds after a kill with a lease of 10 seconds, also when the node with the primary of the sync jobs index was the one that died, and of two workers never both.

### Found

| # | Where | Severity | Finding | State |
| --- | --- | --- | --- | --- |
| 1 | Elasticsearch prototype | medium | The lease followed the clock of the node that received the request. A node clock that is ahead by more than the lease takes the job from a live worker, one that is behind delays a takeover | Fixed in the prototype, local commit `b3cb6a0b8dc8` "Run the lease requests of a streaming connector sync job on one node" |
| 2 | Connector service, with the agentless key | low | `index.gc_deletes` of the content index cannot be raised: 403 on `PUT _settings`. The fence then protects a deleted document for 60 seconds, not 30 minutes | Open. Belongs to the branch that added the fence, `poc/streaming-framework`: set it when the index is created, or give the key `manage` on `content-*` |
| 3 | Connector service | low | A 403 on `GET _capabilities` makes the store write the job document directly, on a cluster that has the endpoints. A key that can start the service has `monitor`, so this needs a role that allows `GET /` and refuses `GET _capabilities` | Open, `poc/streaming-framework` |
| 4 | Connector service | low | A streaming job whose document was deleted while its worker ran is created and claimed again at once. Its first run can fail with `SlotInUseError`, because it drops the slot of the lost position while the old run of the same service still reads it. The scheduler starts the job again after the restart delay, 27 seconds here, and the index is equal afterwards | Open. New with the snapshot taken by the streaming job, `poc/postgresql-snapshot-while-streaming`: before it, the job waited for a full sync at this point |
| 5 | Harness | | `s16.py deleted`, `pause` and `changes` expected a job that waits for a full sync and a moment without a slot | Fixed here, see above |
| 6 | Harness | | `endpoints.py` could not be started as its documentation said: it needs `PYTHONPATH=.` | Fixed in the documentation |

### Not run

- TLS between the nodes and on HTTP.
- A node clock that is off on the build before the change with the owner on that node. The unit test of the prototype covers it: the other worker is refused for 90 seconds with a lease of 30.
- The primary of the sync jobs index moving between nodes with different clocks.
- A node stopped for longer than a few minutes, a network partition, a full disk.
- MySQL and SQL Server.
- `yamlRestCompatTest` of the plugin after the change.
