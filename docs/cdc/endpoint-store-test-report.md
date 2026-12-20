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

- More than one Elasticsearch node. The lease is set and compared by the node that receives the request.
- A secured Elasticsearch with these harnesses.
- MySQL and SQL Server on the endpoints.
- The scenarios of the PostgreSQL harness other than the ones above (data shapes, PostgreSQL failures, Elasticsearch failures, soak).
- The clock skew scenario against the direct store. A service that waits to take a job over compares `lease_expires_at` with its own clock there before it tries.
