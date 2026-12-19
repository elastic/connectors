# Operating streaming syncs

What keeps a streaming sync correct and visible when workers hang, Elasticsearch rejects documents or the stream falls behind: the design, the settings, and what an operator sees and does. It applies to every source that streams, and where noted to full and incremental syncs of sources that save checkpoints.

- [STREAMING.md](../STREAMING.md) describes the job type, [CHECKPOINTS.md](../CHECKPOINTS.md) the positions, [README.md](README.md) the contract for sources.
- Everything here works on an Elasticsearch without the streaming job endpoints, where the framework writes the job document directly. The proof runs used Elasticsearch 8.19.14, and the 9.7 prototype where noted.

## Summary

| Situation | What happens | How long |
| --- | --- | --- |
| The worker of a streaming job dies | Another service takes the job over | `service.streaming_takeover_timeout` (60 s) plus one poll (`service.idling`) |
| A worker hangs and comes back after its job was taken over | It sends no bulk request, saves no position, leaves the job alone | It stops at its first write or report |
| A bulk request of that worker was already on its way | Elasticsearch rejects every operation on a document the new worker wrote or deleted | For 30 minutes after a delete, see [What remains](#what-remains) |
| The worker of a full or incremental sync dies | The job cleanup fails the job, the next sync continues it | `service.idle_job_timeout` (300 s) plus `service.job_cleanup_interval` (300 s) |
| Elasticsearch rejects a document | It is skipped, recorded on the job, counted, and the position moves on. With `dead_letter_enabled` the document is also appended to a data stream, see [Dead letter data stream](#dead-letter-data-stream) | Immediately |
| Elasticsearch rejects most documents | The job fails, the position stays before the last ones | More than 1000 and more than 15% of the operations of 5 minutes |
| The index can't be written | The job fails, the position does not move | Immediately, retried with the restart delay |
| A streaming job fails | It ends as `error`, the scheduler moves the same job back to `pending` | At `restart.next_attempt_at`: 15 seconds after the failure, doubled per failure in a row, up to 15 minutes |
| Streaming is turned off or the job is canceled | The job ends as `canceled` and keeps its position and what the source holds | Until `release_at`: `service.streaming_pause_retention` (24 hours) |
| The stream falls behind or stops moving | `sync_health` on the job says `degraded`, a warning is logged | `service.streaming_lag_warning_threshold` (300 s) |

## Write-path fencing

### The problem

One worker runs the streaming job of a connector. Ownership is on the job document: a worker claims the job with the sequence number it read and writes its `worker_id`. A job whose worker did not report for the takeover timeout is taken over by another service.

That decides who owns the job. It did not decide who may write. A worker that hung (a stopped process, a long garbage collection, a suspended virtual machine, a network partition) still holds operations: in its queue, in bulk requests it built, in requests on the wire. When it continues it sends them, and only its next look at the job document, up to 5 seconds later, stops it. The new worker started from the last saved position and applied the same changes and later ones. An old index operation that lands after it brings back an old version of a document, or a document that was deleted since. Nothing repairs that: the stream has moved past it.

Measured on the code before this change, MongoDB with 600 writes per second on 2,000 documents, the worker frozen for the takeover timeout, the other worker converged before the first continues:

| Run | Result |
| --- | --- |
| Worker frozen with `SIGSTOP`, 4 iterations | 4 of 4 left the index wrong: 6 to 20 stale and 10 to 23 resurrected documents each |
| Requests of the worker held in the network, 3 iterations | 3 of 3 left the index wrong: 11 to 52 stale and 11 to 88 resurrected documents each |

### Options

Elasticsearch has no fencing token for writes, and a connector has an API key with all privileges on its content index, `monitor` and `manage_connector` on the cluster, and nothing else. That rules out most of what a storage system would offer.

| Option | Stops | Does not stop | Verdict |
| --- | --- | --- | --- |
| Lease: the worker only starts a bulk request within half the takeover timeout of its last report | Everything the worker still holds when it continues | A request that left before the lease ended and arrives late | Used, covers the common case |
| Write epoch as external document version: every claim gets a higher epoch, written as `version` with `version_type: external_gte` | Any old write on a document the new worker wrote, also when it arrives late. Checked by Elasticsearch | An old index operation on a document the new worker deleted more than `index.gc_deletes` ago | Used with a longer `index.gc_deletes`, covers requests in flight |
| Source position as external version | The same, and it would order writes of concurrent readers | Same gap. Needs a total order as a 63 bit number from every source (SQL Server LSNs have 80 bits, MySQL GTID sets have none), a version for every row of a full sync, and rejects every write of a full sync that is older than what the stream wrote | Rejected: a per-source contract for no more protection |
| `if_seq_no` per document | Old writes on documents that changed | Needs a read before every write, and has the same gap for deleted documents | Rejected |
| A write alias per claim with `require_alias`, swapped at takeover | Every late request, also on deleted documents | Needs the privilege to manage an alias name, which the API key of a connector does not have | Rejected for now, the strongest option if the key could be widened |
| An ingest pipeline that fails old epochs | Index operations | Deletes do not run through pipelines, and it needs `manage_pipeline` | Rejected |
| An API key per claim, invalidated at takeover | Everything | An API key can't create or invalidate API keys | Rejected |
| A sweep that deletes documents written by an older epoch after the takeover | Would repair resurrected documents | Any other writer that updates a document (update by query, an application) looks the same and would have its documents deleted | Rejected as unsafe |

### What was built

Three parts. Each closes what the one before leaves open. Streaming jobs have them, and so do full and incremental jobs of sources that save checkpoints: for those the timeout is `service.idle_job_timeout` and the job cleanup is what ends a silent job.

**1. Lease.** A job with a fence reports to its job document every sixth of its timeout, at most every 10 seconds. The worker notes its own monotonic clock before it sends the report. Right before every bulk request, also before every retry, the sink checks that the last successful report is less than half the timeout ago. If not, it reports first and waits for the answer. If the answer says the job is no longer its own, the sink fails and the job ends without writing positions or job state. If Elasticsearch does not answer, writes are held back.

- The streaming job: every report is a write to the job document with `if_seq_no` and `if_primary_term`, which sets `last_seen` and `lease_expires_at` on the clock of Elasticsearch. A claim is a write of the same kind that Elasticsearch refuses while the job is running and `lease_expires_at` is in the future. So a job is taken over a full timeout after its last report at the earliest, whatever the clock of the service that wants it says.
- Full and incremental jobs: the report is a scripted update that only applies while the document still has the `worker_id` of the job and a running status, and that sets `last_seen` from the clock of Elasticsearch. The job cleanup fails a job that is silent for the timeout.

Why half: a takeover needs the last report to be a full timeout old on the clock of Elasticsearch, and that report was stamped after the worker noted its time. So every bulk request starts at least half a timeout before anyone can take the job over. That half covers the time a request needs to arrive and the drift between the clocks of the worker and Elasticsearch over one timeout. The clocks do not have to agree on the time of day. A clock that stands still while a host is suspended is covered by checking the wall clock too.

**2. Write epoch.** Every claim gets a higher epoch than every earlier claim of the connector. Every index and delete operation of the job carries the version `epoch * 2^38 + milliseconds since the claim` with `version_type: external_gte`. Elasticsearch rejects an operation whose version is lower than the version of the document with a 409, and keeps the version of a deleted document for `index.gc_deletes`.

- The streaming job counts on its own document, in `write_epoch`. A claim takes the next odd number above it and above the counter of the connector, and writes it in the claim itself. The claim only applies to the document as it was read, so two workers never get the same epoch, and the counter never moves between documents.
- Full and incremental syncs of sources that save checkpoints reserve an epoch as well, so a stream that comes back can't overwrite what a full sync wrote in the meantime, and the other way around. They count on the connector document, in `write_epoch_counter`, with a scripted update. They take even numbers and start above the epoch of the streaming job, so the two never hand out the same epoch. The scheduler takes an odd epoch too when it moves a streaming job that no worker holds, so every writer of that document has a higher epoch than the one before.
- Every write of the worker of a streaming job names its `worker_id` and the epoch of its claim, and Elasticsearch only applies it to a document that has both. The sequence number alone does not say who writes: it starts again when the index is replaced.
- A streaming job without an epoch, and a full or incremental sync that finds none on the streaming job, read the highest version of the content index first and start above it. That is the case after the streaming job document was deleted.
- The operations of one bulk request share one version, so a retry of one of them is never older than the others.
- The milliseconds keep the versions of a claim ahead of other writers. A plain index request or an update by query adds one to the version, the next write of the job is later by more than that.
- A 409 for a version ends the job. If its job document names another worker, it stops silently. If not, the counter was lost: the streaming job document was deleted, or the connector was created again on an index it wrote before. The job raises its counter above the version Elasticsearch reported and fails, and the next job writes with a higher epoch.
- `update` operations have no external version in Elasticsearch and are not versioned. The sources that stream do not use them.
- Elasticsearch forgets the version of a deleted document after `index.gc_deletes`, 60 seconds by default. A job with a fence raises the setting of its content index to `elasticsearch.bulk.fence_gc_deletes` (30 minutes). It never lowers it, and logs a warning and goes on if it can't change it.

**3. Positions.** A worker that lost the job must not move the position, forward or back.

- The streaming job saves its position with the same kind of write as its reports: to its own job document, with `if_seq_no` and `if_primary_term`. Position, lease and epoch are on one document, so one compare-and-set covers all three. A worker that gets a 409 reads the document again. If it no longer names the worker, the job is no longer running or the job has another generation, the worker stops and saves nothing. The check is made on the copy the write is sent with, under the lock of the write: a second task of the same worker can't send a save with a sequence number that another task read after a takeover. No script checks an epoch, and the connector document is not written.
- Full and incremental syncs keep their position in `sync_cursor` on the connector. The owner registers its epoch on the connector document as `write_epoch`, with a scripted update that only raises it, and sync cursors are saved with a scripted update that only applies while `write_epoch` is the epoch of the job. The order at a claim is: reserve an epoch, claim the job, register the epoch, read the positions.

Why positions matter: a worker that was frozen between reading its state and writing the position would store a position that is ahead of what the new worker applied. After another restart the stream would continue from there and skip changes that the new worker had written in their older state.

The takeover timeout a worker uses decides `lease_expires_at` and is stored on the job as `lease_timeout`. A service with a shorter timeout leaves the job alone until that time has passed, so services with different settings do not take jobs from workers that still hold their lease.

### Why an old write is harmless

Let A be the worker that lost the job and B the one that took it over at position P, the last position A saved. Every operation A still holds belongs to a change after P: positions are only saved when everything before them has an outcome. B reads everything after P, so B applies every change A holds, and the changes after it.

| When the operation of A arrives | Result |
| --- | --- |
| A did not send it yet | The lease has ended, it is never sent |
| Before B wrote the document | It is applied, B writes the document later with a higher version |
| After B indexed the document | Rejected by Elasticsearch, the version of B is higher |
| After B deleted the document, within `index.gc_deletes` (30 minutes) | Rejected, the delete kept its version |
| After B deleted the document, later than that | A delete does nothing. An index operation brings the document back. See below |

### What remains

- **An index operation that arrives more than `index.gc_deletes` after the new worker deleted the document.** The request must have left the old worker before its lease ended and reach Elasticsearch more than 30 minutes after the delete. TCP gives up on a request after about 15 minutes with the defaults of Linux, so a partition does not do this. A process that was frozen in the middle of sending a request larger than its socket buffer, and continues that much later on a connection that is still open, does. With the 60 seconds Elasticsearch uses by default it was easy to reach: requests held for 90 seconds after the new worker had caught up brought back 4, 13 and 4 documents in 3 runs. With `index.gc_deletes` at 30 minutes, as jobs set it now, 6 such runs left the index equal to the collection. The price is memory: Elasticsearch keeps the id and version of every delete on the heap for that long, about 100 bytes each. 30 minutes of 100 deletes per second are about 20 MB, of 5,000 per second 1 GB. Lower `elasticsearch.bulk.fence_gc_deletes` for a source that deletes that much.
- **Other writers.** A document that something else rewrites more than 1000 times a second gets a version the job can't reach within its epoch. The job then fails with the 409 and the next one continues.
- **The size of the counter.** A version has room for 33 million epochs. The streaming job takes the odd ones and the content syncs the even ones, so one claim of the streaming job every 15 seconds uses them up in 8 years.
- **Clocks that run at different speeds.** The margin is half the takeover timeout. With the minimum of 5 seconds that is 2.5 seconds for a request to arrive and for drift.
- **The source.** Fencing is about Elasticsearch. Two workers can read the source at the same time for a few seconds, as before.

### Proof

The tables of this section were measured on the layout before the fixed-id streaming job, with a new job per restart and the position on the connector document. The reruns on the fixed-id job are in [Reruns on the fixed-id job](#reruns-on-the-fixed-id-job).

MongoDB 7, 2,000 documents, 600 inserts, updates, replaces and deletes per second, two services. Service A reaches Elasticsearch through a proxy that delays bulk requests by 0.3 seconds, so it always holds queued operations. Each iteration: A loses the job, B takes it over, the writer stops, B converges (oracle: index equals collection), then A comes back, and the oracle runs again. Nothing writes to MongoDB between the two oracle runs, so every difference was written by A.

| Scenario | Code | Takeover timeout | Iterations | Stale or resurrected after A came back |
| --- | --- | --- | --- | --- |
| A is frozen with `SIGSTOP` for longer than the timeout | Before | 60 s | 4 | 4 of 4 wrong: 6 to 20 stale, 10 to 23 resurrected |
| The same | This change | 10 s | 28 | None. A sent no bulk request after it continued |
| The same | This change | 60 s | 4 | None |
| The same, Elasticsearch 9.7 prototype | This change | 10 s | 6 | None |
| Every request of A hangs in the proxy for longer than the timeout and is delivered after B converged | Before | 60 s | 3 | 3 of 3 wrong: 11 to 52 stale, 11 to 88 resurrected |
| The same | This change | 10 s | 18 | None. 35 bulk requests of A arrived late, Elasticsearch rejected their operations by version |
| The same, Elasticsearch 9.7 prototype | This change | 10 s | 6 | None, 10 late bulk requests rejected |
| The same, delivered 90 seconds after B converged | This change with `index.gc_deletes` at its default of 60 s | 10 s | 3 | 3 of 3 wrong: 4 to 13 resurrected, none stale |
| The same | This change, `index.gc_deletes` 30 minutes as the job sets it | 10 s | 6 | None |
| A runs a full sync and is frozen until the job cleanup failed the job, B continues streaming, A comes back with the rows it had read | Before | 300 s (`idle_job_timeout`) | 1 | Wrong: 16 stale, 10 resurrected |
| The same | This change | 60 s (`idle_job_timeout`) | 3 | None. The job stayed failed |

Apart from the 3 runs at the default `index.gc_deletes`, which led to the longer setting, the 71 iterations with this change left no stale or resurrected document, over about 330,000 writes to MongoDB. The runs at 10 seconds are also the check that a low takeover timeout is safe.

The proof ran again after the queue between source and sink stopped holding a put back for up to a second (see the [MongoDB test report](mongodb-test-report.md#repeated-writes-to-one-id)), which changes how much a worker holds when it hangs:

| Scenario | Elasticsearch | Takeover timeout | Iterations | Stale or resurrected after A came back |
| --- | --- | --- | --- | --- |
| A is frozen with `SIGSTOP` | 8.19.14 | 10 s | 14 | None |
| The same | 8.19.14 | 60 s | 3 | None |
| The same | 9.7 prototype | 10 s | 6 | None |
| Every request of A hangs in the proxy and is delivered after B converged | 8.19.14 | 10 s | 14 | None |
| The same, delivered 90 seconds after B converged | 8.19.14 | 10 s | 3 | None |
| The same | 9.7 prototype | 10 s | 6 | None |
| A runs a full sync and is frozen until the job cleanup failed the job | 8.19.14 | 60 s (`idle_job_timeout`) | 3 | None |

49 iterations, 44 late bulk requests of A rejected by version.

`f1_fence.py` and `f4_idle.py` in the harness directory run these, see [Rerun](#rerun).

Unit tests in `tests/test_fencing.py`, `tests/test_streaming.py` and `tests/test_streaming_job.py` cover what the live runs do not reach reliably: a lease that ended on the wall clock only, a worker that comes back with a position to save after another one claimed the job, two tasks of one worker that write at the same moment, the retry of one operation of a bulk request, the lost counter, and a job the cleanup failed.

### Reruns on the fixed-id job

Stock Elasticsearch 8.19.14, so the job is written directly (see [How the job is stored](../STREAMING.md#how-the-job-is-stored)), PostgreSQL 17 and a MongoDB 7 replica set. Takeover timeout 10 seconds unless stated. Every row ended with the index equal to the source and one streaming job document for the connector.

| Scenario | Source | Rounds | Result |
| --- | --- | --- | --- |
| SIGKILL of the service at random moments under write load | PostgreSQL | 32 kills | 550,463 rows equal. Write epochs 3 to 67 over 33 claims, generation unchanged, one replication slot |
| The same | MongoDB | 32 kills | 163,657 writes, 3,744 documents equal, nothing stale or resurrected |
| Two services, the one that streams is killed | PostgreSQL | 6 | The other one streams 9.0 to 11.6 s after the kill. Never two readers of the slot in 770 samples |
| The worker is frozen with `SIGSTOP` past the timeout, the other service takes over, the worker continues | PostgreSQL | 3 | Takeover 11 s after the freeze. Nothing stale or resurrected |
| The same, timeout 60 s (before the last merge of the base branch) | PostgreSQL | 2 | Takeover after 59 and 61 s. Nothing stale or resurrected |
| The same | MongoDB | 6 | The frozen worker sent no bulk request after it continued |
| Every request of the worker hangs in a proxy and arrives after the other service converged | MongoDB | 6 | 12 late bulk requests, 13 operations rejected by version |
| A full sync is frozen until the job cleanup failed it, streaming continues | MongoDB | 2 | The full sync worker stops as stale when it comes back |
| The job is canceled while its worker is dead | PostgreSQL | 3 | `canceled` 10.6 to 12.1 s after the kill, by the other service and, in one round, by a service that started afterwards. Flag off, position and slot kept |
| Canceled and turned on again before the deadline | PostgreSQL, MongoDB | 1 each | Same position, same slot, no full sync |
| Canceled with a deadline of seconds | PostgreSQL | 1 | Slot and publication gone, position cleared, streams wait for a snapshot. A full sync and the flag start it again |
| Configuration, sync rules and selection changed while canceled, service restarted | PostgreSQL | 1 | The job has the changes and stays `canceled` |
| `fetch_size` changed; `tables` changed; a table selected, rekeyed, deselected | PostgreSQL | 1 | Position kept; position cleared and every stream waits; only the changed table waits for its snapshot |
| The job document is deleted while streaming and while suspended | PostgreSQL | 2 | Created again without a position, the slot of the lost position released, streaming again after a full sync |
| Rows updated right before and while a full sync starts | PostgreSQL | 5 | No update overwritten by an older snapshot row, up to 211,908 rows |
| 61 rows the mapping rejects in one transaction | PostgreSQL | 1 | The job keeps running, counts and names them, `sync_health` degraded |
| Document versions across full, streaming and incremental syncs | PostgreSQL | 1 | The content syncs take even write epochs and the streaming job odd ones, both only go up |

A 60 minute soak with a fault every 4 minutes (restarts of Elasticsearch and PostgreSQL, killed services, terminated walsenders, DDL) ran on the layout before the snapshots moved to the claim, and 40 minutes on the layout after it: 1,439,844 and 1,098,848 streamed rows equal at the end, one job document, one slot.

Not run: SQL Server and MySQL against a server, and the `_connector` endpoints for the streaming job against an Elasticsearch that has them.

## Rejected documents

A document Elasticsearch does not accept used to count against the error monitor of the sync: more than 10 in a row, more than 15% of the last 100, or 1000 in total failed the job. A streaming job has no end, so the total was a matter of time, and a failed job continued from its last position into the same documents: 39 rejected documents in a row failed a streaming job on every attempt and every full sync at the same rows.

The policy for streaming syncs and for full and incremental syncs of sources that save checkpoints:

| Elasticsearch answers | Meaning | The sync |
| --- | --- | --- |
| 400 that is not listed below (mapping conflict, value out of range, malformed, immense term) | This document can't be indexed | Skips it, records it, counts it, moves on |
| Dropped before sending: over `elasticsearch.bulk.max_text_document_size` | Too large | The same, with the type `document_too_large` |
| 429, 500, 502, 503 or 504 that is still the answer after `elasticsearch.bulk.max_retries` retries | Elasticsearch is overloaded | Fails. The position stays before the operation. These operations were dropped before |
| Any other status with an error, such as a 409 that is no version conflict of the fence, 413 or another 5xx, that is still the answer after the retries | Not known to be the document's fault | Fails with the status and the last error. The position stays before the operation. It is never recorded as a rejected document |
| 401, 403, 404 without a retry, or the error types `index_closed_exception`, `index_not_found_exception`, `security_exception`, `cluster_block_exception`, or "pipeline with id [...] does not exist" (write block, missing privilege, index gone or closed, missing ingest pipeline) | The destination can't be written, whatever the document | Fails. The position stays before the operation |
| "Limit of total fields" | Every document with a new field is rejected | Fails, as before |
| 409 for the version | A later claim wrote the document | Ends, see fencing |

**The record.** The job document gets `rejected_document_count` and `rejected_documents`, the last 100 with `id`, `stream`, `operation`, `status`, `type`, `reason` (500 characters) and `at`. For a streaming sync that is the streaming job document, and the record counts per generation: it continues when the job is suspended, taken over or restarted, and starts over when the job gets a new generation. `streams.<stream>.rejected_document_count` has the count per stream. The log has a warning per rejected document, at most 10 per minute and a count of the rest.

```
GET .elastic-connectors-sync-jobs/_doc/<connector id>-streaming?_source=rejected_document_count,rejected_documents
```

The record is on the job document because that is what a connector's API key can write on any Elasticsearch. It holds the last 100: with more rejected documents the older ones are only in the log, unless the connector keeps them in its [dead letter data stream](#dead-letter-data-stream). The fields are not mapped, so they can be read and not searched.

**The position moves on deliberately.** A position that covers a rejected document is saved in the same write as the record with that document. If that write fails, neither is stored.

**The thresholds.** For these syncs the error monitor counts over time: the job fails when more than `max_total_errors` (1000) operations were rejected within `error_window_seconds` (300) and they are more than `max_error_rate` (15%) of the operations in that time. Both have to hold, so a transaction of 500 bad rows in an idle stream passes, and so does one bad row in a thousand forever. `max_consecutive_errors` and `error_window_size` do not apply. With `enabled: false` nothing fails the job.

When the thresholds fail a job, the position up to the last recorded document is saved. The scheduler moves the job back to `pending` after its restart delay, and it continues from there. If Elasticsearch still rejects most documents it fails again, with a delay that grows to 15 minutes. That is the intended stop for a mapping that no longer fits the source.

**The signal.** `sync_health.status` is `degraded` with the issue `rejected_documents` while documents were rejected within the last `error_window_seconds`, and `rejected_document_count` grows within a generation.

The line between a document and the destination is drawn from the bulk item: its status, its `error.type`, and for a missing ingest pipeline its reason, because Elasticsearch answers that with the same 400 and `illegal_argument_exception` as a processor that fails on one document. Before, a connector whose pipeline did not exist had every document recorded as rejected and its full sync ended as completed with nothing indexed.

A full sync that tried to write documents and wrote none of them deletes nothing: with every document rejected, what is in the index says nothing about what is stale.

What a skipped document means for the index: an index operation that was rejected leaves the previous version of the document in place, which is then stale until the document changes again or a full sync runs. A full sync keeps the previous copy of a document it could not write.

Measured with MongoDB documents whose field has another type than the mapping. The first two runs gave the same result on the 9.7 prototype:

| Run | Before | After |
| --- | --- | --- |
| 60 rejected documents in a row while streaming, with other changes before and after | The job fails with "Exceeded maximum consecutive errors - saw 11 errors in a row", and so does every attempt the scheduler starts after it | One job, still `in_progress`. All 60 are in `rejected_documents` with id, stream and reason, `sync_health` is `degraded` with `rejected_documents`, every other change is in the index |
| A full sync over the same collection | Fails with the same error | Completes with the 60 documents recorded on its job, streaming continues |
| 300 rejected documents and nothing else, with `max_total_errors` 50, `max_error_rate` 0.5 and a window of 60 seconds | | The job fails: "Elasticsearch rejected 51 of 52 operations in the last 60 seconds, more than 50 and more than 50%" |
| `index.blocks.write` on the content index while 50 documents are written | | The job fails with "Index ... can't be written", nothing is recorded as rejected. After the block is removed the next job applies the 50 documents |

### Dead letter data stream

Off by default. When a connector turns it on, every rejected document is also appended to a data stream, with the document itself. The count and the last 100 on the job stay as they are, whatever happens to the data stream.

#### Settings

They are configuration fields of the connector, added by the framework to every source that records rejected documents (the sources that save checkpoints). The connector API sets them, and Kibana renders the configuration fields it finds on a connector (they are marked as advanced; this was not tried in Kibana):

```
PUT _connector/<connector id>/_configuration
{ "values": { "dead_letter_enabled": true, "dead_letter_retention": "30d" } }
```

| Field | Default | Meaning |
| --- | --- | --- |
| `dead_letter_enabled` | `false` | Append rejected documents to the data stream |
| `dead_letter_data_stream` | empty | Name of the data stream. Empty means the name of the content index followed by `-dlq`: the connector of `orders` writes to `orders-dlq` |
| `dead_letter_retention` | `7d` | How long entries are kept, an Elasticsearch time value. Applied as `data_retention` of the data stream lifecycle |
| `dead_letter_max_document_size` | `100000` | Bytes of a rejected document that are stored. A larger one is cut |

They are configuration fields because that is the one place Kibana and the connector API can write today for any source, and a job gets a copy of the configuration when it is created. A change restarts the reader of the streaming job, like every other configuration change. A dedicated object on the connector document can't be set through the connector API, and a setting of the service can't be set by someone who only has Kibana.

A connector that existed before gets the fields the next time its service starts, with the log line "missing configuration" that every new field causes.

The service has `elasticsearch.dead_letter` for the queue itself: `queue_max_mem_size` (10 MiB waiting to be written), `batch_size` (500 entries per request), `batch_max_mem_size` (5 MiB per request), `max_retries` (3), `retry_interval` (2 seconds, doubled per retry), `request_timeout` (10 seconds) and `close_timeout` (30 seconds to write what is left when a job ends).

#### The name

- The default follows the content index: `<index name>-dlq`. If the connector gets another content index, the default follows it, and the old data stream stays until someone removes it.
- A configured name has to be a valid data stream name (lower case, none of `\ / * ? " < > | , # :` or space, not starting with `-`, `_` or `+`), must not be the content index, and must not start with a dot. That keeps it out of `.elastic-connectors*`, `.search-acl-filter-*` and every other system or hidden pattern, so nothing is stored where the key of every connector can read.
- A name that an index or an alias already has can't become a data stream. Elasticsearch refuses it and the job reports it.
- Two connectors may be configured with the same name. Entries carry `connector_id` and `index_name`, so they can be told apart, and one stream for a group of connectors is a reasonable thing to want. Refusing it would need every job to read the configuration of all other connectors. Whoever can read the stream reads the rejected documents of both, and each job sets its own retention on it, so give them the same `dead_letter_retention`.

A name that fails these rules does not fail the sync: the job reports it in `dead_letter_error` and counts the entries it could not write.

#### What the framework creates

When a job needs a data stream that does not exist, it:

1. Installs the composable index template `connectors-dlq-<data stream name>`. Its `index_patterns` is exactly the one name, without a wildcard, so it never decides how any other index or data stream is created. No pattern template is installed. Priority 1000, `data_stream: {"hidden": true}`, `allow_auto_create: false`, `dynamic: false` mappings and a lifecycle with 7 days.
2. Creates the data stream with `PUT _data_stream/<name>`. A document that is written never creates it: the template refuses that, and every bulk request has `require_data_stream`.
3. Sets `dead_letter_retention` with `PUT _data_stream/<name>/_lifecycle` if it differs.

The data stream is a regular, visible data stream. A search over a pattern that matches its name, such as `search-*` for `search-orders-dlq`, returns rejected documents next to the content. Configure another name when searches use such a pattern.

The template has to stay while the data stream exists: Elasticsearch creates every new backing index from it at rollover, and refuses to delete it ("unable to remove composable templates [connectors-dlq-search-w-dlq] as they are in use by a data streams [search-w-dlq]", on 8.19.14). A job that finds the template with an older version, other patterns or another priority installs it again, if it may. If another template matches the name with a higher priority, the job reports that and creates nothing. A data stream of the name that was created from another template is left alone and reported.

Turning the feature off, or deleting the connector, removes nothing: the framework has no hook for either, and the entries are what an operator still wants to read. The data stream keeps expiring its entries. To remove it:

```
DELETE _data_stream/orders-dlq
DELETE _index_template/connectors-dlq-orders-dlq
```

Installing the template from the template registry of the Elasticsearch plugin instead would take the cluster privilege out of the picture. It would have to be a pattern, which the names of content indices do not allow, so it is not what was built.

#### Privileges

The API key Kibana and the connectors CLI create for a connector has this role descriptor, and nothing in it covers the data stream:

```json
{
  "cluster": ["monitor", "manage_connector"],
  "index": [
    { "names": ["orders", ".search-acl-filter-orders", ".elastic-connectors*"], "privileges": ["all"] }
  ]
}
```

The names are exact, so `orders-dlq` is not `orders`. Checked on 8.19.14 with `_security/user/_has_privileges`: such a key has none of `create_doc`, `create_index`, `auto_configure`, `view_index_metadata`, `manage_data_stream_lifecycle`, `read` on `orders-dlq`, and not `manage_index_templates`. `PUT _data_stream/orders-dlq` and `PUT _index_template/...` answer 403.

The framework does not widen anything. An operator who turns the feature on adds this to the role descriptor of the connector's API key (a new key, or `PUT _security/api_key/<id>` with the full role descriptor):

```json
{
  "cluster": ["monitor", "manage_connector"],
  "index": [
    { "names": ["orders", ".search-acl-filter-orders", ".elastic-connectors*"], "privileges": ["all"] },
    { "names": ["orders-dlq"], "privileges": ["create_doc", "view_index_metadata", "create_index", "manage_data_stream_lifecycle"] }
  ]
}
```

| Privilege on the data stream | Needed for | Without it |
| --- | --- | --- |
| `create_doc` | Appending entries | Nothing is written, reported |
| `view_index_metadata` | Seeing whether the data stream exists, and its template and retention | Nothing is written, reported |
| `create_index` | `PUT _data_stream`, once | Nothing is written until someone creates the data stream, reported |
| `manage_data_stream_lifecycle` | Setting `dead_letter_retention` | Entries are written, the retention stays what it is, reported |

The template needs the cluster privilege `manage_index_templates`, which covers every index template of the cluster. Two ways, the operator chooses:

- An administrator installs the template once per data stream, and the key stays as above. This is the narrower way. The body is in `index_template()` in `connectors/dead_letter.py`:

```
PUT _index_template/connectors-dlq-orders-dlq
{
  "index_patterns": ["orders-dlq"],
  "priority": 1000,
  "version": 2,
  "data_stream": {},
  "allow_auto_create": false,
  "template": {
    "settings": { "number_of_shards": 1, "auto_expand_replicas": "0-1" },
    "lifecycle": { "data_retention": "7d" },
    "mappings": {
      "dynamic": false,
      "properties": {
        "@timestamp": { "type": "date" },
        "connector_id": { "type": "keyword" },
        "sync_job_id": { "type": "keyword" },
        "index_name": { "type": "keyword" },
        "stream": { "type": "keyword" },
        "document_id": { "type": "keyword" },
        "operation": { "type": "keyword" },
        "status": { "type": "short" },
        "reason_type": { "type": "keyword" },
        "reason": { "type": "text" },
        "write_epoch": { "type": "long" },
        "dedupe_key": { "type": "keyword" },
        "document_size": { "type": "long" },
        "document_truncated": { "type": "boolean" },
        "document_withheld": { "type": "keyword" },
        "_allow_access_control": { "type": "keyword", "fields": { "keyword": { "type": "keyword" } } },
        "document": { "type": "object", "enabled": false }
      }
    }
  }
}
```

- Or `"manage_index_templates"` is added to `"cluster"` of the key, and the job installs the template itself.

The `fleet-server` service account of Elasticsearch 9 has `read`, `write`, `monitor`, `create_index`, `auto_configure`, `maintenance` and `view_index_metadata` on `content-*`, so it covers `content-<name>-dlq`. It can't install the template and can't set the retention: with the template installed by an administrator it writes entries that are kept for the 7 days of the template. The account of 8.19.14 has no privileges for connectors at all.

A job checks its privileges with `_security/user/_has_privileges` when it starts, before any document is rejected, and again whenever a write is refused. What is missing is in `dead_letter_error` on the job document and in the log, with the lines to add:

```
The dead letter data stream 'orders-dlq' can't be used: The credentials of the connector lack 'create_doc', 'view_index_metadata' on it. Add to the role descriptor of its API key: "index": [{"names": ["orders-dlq"], "privileges": ["create_doc", "view_index_metadata", "create_index", "manage_data_stream_lifecycle"]}]
```

#### Who can read it

| | Content index `orders` | Dead letter data stream `orders-dlq` |
| --- | --- | --- |
| API key of the connector | Reads and writes | Appends only. It can't search, overwrite or delete entries |
| API key of another connector | No access | No access |
| A role with `read` on the exact name `orders` | Reads | No access, until `orders-dlq` is granted too |
| A role with `read` on a pattern such as `orders*` or `search-*` | Reads | Reads, also through a search over the pattern |
| `kibana_system`, the `fleet-server` account | As before | Only what their patterns cover: `content-*` for `fleet-server` on Elasticsearch 9 |

So an entry is readable by whoever was granted the name, which for pattern grants is who reads the content index, and never by another connector. To let the readers of an exactly named content index read its rejected documents, add `{"names": ["orders-dlq"], "privileges": ["read"]}` to their role.

Document level security. The rule: an entry is readable by an identity only if that identity could read the rejected document, and when that is not known it is readable only by readers without document level security.

- `_allow_access_control` is the one access control field of the framework: the query that restricts a role or API key on the content index shows a document when the field is missing or one of its values is an identity of the reader. No source has a deny list. An entry has the field of the rejected document as an indexed field, so the same query gives the same answer on the data stream. Give roles that are restricted on the content index the same query on the data stream.
- The identities are never cut and never counted against `dead_letter_max_document_size`. They are stored whole, on the entry and in `document`, or the document is not stored at all.
- They can't be stored whole when one identity is longer than 32,766 bytes (Elasticsearch refuses a longer keyword value, and the whole entry with it), when they add up to more than 1 MiB (a fifth of a bulk request of the queue), or when the field is not a string or a list of strings. Then the entry fails closed: no `document`, no `reason`, `document_withheld` is `access_control_too_large` or `access_control_invalid`, and `_allow_access_control` is the one value `dead_letter:withheld`, which no source uses as an identity. The job counts it in `dead_letter_withheld_count` and logs a warning.
- An entry without a document (a rejected delete, or an `update`) has no access control to take over. It is stored the same way, with `document_withheld: no_document`: id, stream, operation, status and `reason_type`, for readers without document level security only.
- A withheld entry has no `reason`: the text of Elasticsearch can quote values of the document ("Preview of field's value"). `reason_type` and `status` stay. An entry that has its document keeps the reason, up to 2000 characters: whoever reads it may read the document.
- A document without `_allow_access_control`, or with an empty list, is shown to every reader of the data stream, as it is on the content index.
- `connector_id`, `sync_job_id`, `index_name`, `stream`, `document_id` and `dedupe_key` are never cut. In `document`, a string value that crosses the size limit is cut and the fields after it are left out. A field name is never cut.

The record on the job document is not part of this: it has the first 500 characters of the reason for every rejection, as before, and is readable by whoever reads `.elastic-connectors-sync-jobs`.

#### An entry

```json
{
  "@timestamp": "2026-12-16T15:24:17.513+00:00",
  "connector_id": "dlq-main",
  "sync_job_id": "ryV0f6IBMeSr-UmD3U0n",
  "index_name": "search-dlq-main",
  "stream": "table:public.items",
  "document_id": "dlqmain_public_items_1",
  "operation": "index",
  "status": 400,
  "reason_type": "document_parsing_exception",
  "reason": "[1:218] failed to parse field [public_items_n] of type [integer] in document with id 'dlqmain_public_items_1'. Preview of field's value: 'bad-1': For input string: \"bad-1\"",
  "write_epoch": 3,
  "dedupe_key": "4fefcbdcc06129ebcfae5ff8226722870fe70d79cc7697f7a53e742667605dec",
  "document_size": 312,
  "document_truncated": false,
  "document": { "public_items_id": 1, "public_items_n": "bad-1", "_sync_stream": "table:public.items", "id": "dlqmain_public_items_1" }
}
```

- `operation` is `index`, `update` or `delete`. `status` is empty and `reason_type` is `document_too_large` for a document the sync did not send.
- `document` is stored and not indexed. It is missing when `document_withheld` says why: `no_document` for a rejected delete or `update`, `access_control_too_large` or `access_control_invalid` when the identities could not be stored whole.
- `document_size` is the number of characters of the keys and values of the whole document. `document_truncated` says that `document` is not all of it: the document is copied field by field until `dead_letter_max_document_size` bytes are used, the string that crosses the limit is cut and the fields after it are left out. A 1.5 MB row was stored as 95,007 bytes with the default.
- `write_epoch` is the claim of the job that wrote the entry. The framework has no position of a single document, so there is none.
- `dedupe_key` is a hash of the job id, the operation, the document id and the stored document without `_timestamp`. The same change read again gets the same key.

```
GET orders-dlq/_search
{
  "query": { "bool": { "filter": [
    { "term": { "sync_job_id": "<job id>" } },
    { "range": { "@timestamp": { "gte": "now-1d" } } }
  ] } },
  "collapse": { "field": "dedupe_key" },
  "sort": [{ "@timestamp": "desc" }]
}

GET orders-dlq/_search
{ "size": 0, "aggs": { "reasons": { "terms": { "field": "reason_type" } }, "streams": { "terms": { "field": "stream" } } } }
```

#### Delivery

Entries are serialized when the document is rejected, kept in a queue of at most 10 MiB, and written by one background task per job in bulk requests of up to 500 entries, one request at a time, over a connection pool of its own. The sink never waits for it: the bulk requests of the sync, their order and the positions are the same with the feature on and off.

At least once, with gaps that are counted:

- **The order.** A rejection is recorded on the job, its entry is put in the queue, the entry is settled, and only then a position that covers the document is saved. Settled means Elasticsearch acknowledged the entry, or the entry was given up and the job document has it in `dead_letter_failed_count`. In code: `_record_rejections` in `sync_job_runner.py` writes the record, waits for the queue (`DeadLetterQueue.drain`), and writes the counters again before the cursor is saved. If the job document can't be written the position is not saved, as with any other failed report.
- **No time limit, and still bounded.** The wait ends when the entries offered before it are settled. An entry is given up after the retries of its request, and after a request was given up the queue fails every entry at once for 60 seconds before it tries the data stream again. Measured with the defaults (`s7_hold.py`): a position waited 57.6 seconds for a data stream that accepts connections and never answers (four attempts of 10 seconds and 2, 4 and 8 seconds between them), 14.0 seconds for one that answers 503, and less than 0.01 seconds for one that refuses the write (403) and for every position in the minute after a request was given up. Setting the data stream up at the start of a job can add its own requests of at most 10 seconds each.
- **What waits.** Only the saving of positions, and the checks that run in the same loop (a canceled job, changed settings) by the same time. The bulk requests of the sync go on, the job keeps reporting from a task of its own, which is what renews the lease of a streaming job and keeps the job cleanup away. A position that is saved later means more changes are read again after a crash, nothing else. Memory does not grow: the queue holds 10 MiB and counts what does not fit, and positions are one per stream.
- **Duplicates.** A job that is killed after an entry was written and before the position behind it was saved reads the change again, and writes the entry again with the same `dedupe_key`. The job counter counts it twice as well. Collapse on `dedupe_key` when reading.
- **Missing entries.** None without a count. Everything that could not be written is in `dead_letter_failed_count` on the job document before a position moves past it. A service that is killed before that reads the changes again.
- Two rejections of the same document with the same content in one job have one `dedupe_key`.

#### When the data stream can't be written

| What happens | The sync | The entry |
| --- | --- | --- |
| Missing privilege, missing template, invalid or taken name, a template of someone else wins | Continues. `dead_letter_error` on the job says what to do, an error is logged. Checked again every 60 seconds | Counted in `dead_letter_failed_count`, recorded on the job as always |
| 401, 403 or 404 for a write (write block, privilege removed, data stream deleted) | Continues | Not retried, counted. The next write sets the data stream up again, and creates it again if it is gone |
| 429, 500, 502, 503, 504, timeout, connection error | Continues, positions wait for the retries | Retried `max_retries` (3) times with 2, 4 and 8 seconds between, then counted. The entries after it are counted at once for 60 seconds |
| Entries arrive faster than they are written, more than 10 MiB wait | Continues | New entries are counted and dropped |
| The job ends | Waits up to `close_timeout` (30 seconds) for the queue | What is left is counted |

The job document has `dead_letter_data_stream`, `dead_letter_document_count`, `dead_letter_failed_count`, `dead_letter_withheld_count` and `dead_letter_error`. `rejected_document_count` is `dead_letter_document_count` plus `dead_letter_failed_count` once the queue is empty. The ids of entries that failed are among the last 100 rejected documents on the job, not marked as such. The log has one warning per minute with the number of entries that could not be written and why. A streaming job has no state per document: the queue, four counters and one message.

#### Measured

PostgreSQL 17 and Elasticsearch 8.19.14 with security, the service with an API key that has the role descriptor above. The scenarios are in the harness directory, see [Rerun](#rerun).

| Run | Result |
| --- | --- |
| Feature off: full sync of 300 rows, 31 rejected (10 mapping conflicts, 10 immense terms, 10 failures of a `convert` processor, 1 row of 1.5 MB above `max_text_document_size`) | 31 on the job, no data stream, no template, no `dead_letter` field |
| Feature on, key as Kibana creates it | The sync completes with the same counts. `dead_letter_failed_count` 31, `dead_letter_error` names `create_doc` and `view_index_metadata` and the lines to add. No data stream, no index |
| Feature on, key with the four index privileges, no template | The same, `dead_letter_error` names the template and `manage_index_templates` |
| Template installed by an administrator | 31 entries, `dead_letter_document_count` 31, 31 different `dedupe_key`, lifecycle `data_retention: 7d`. Indexed and rejected counts equal to the run with the feature off |
| `dead_letter_retention: 3d` and `dead_letter_max_document_size: 2000` through the connector API | `GET _data_stream` shows `data_retention: 3d`. The 11 large documents are stored with at most 2000 bytes and their first fields |
| Streaming: 20 rejected inserts, then a rejected update of one of them and of an indexed row | 22 on the job, 22 entries, both versions of the row that was rejected twice, the indexed row keeps its previous version |
| Write block on the data stream while streaming, 15 rejected and 15 good rows | The job stays `in_progress`, the 15 good rows are indexed, `rejected_document_count` rises by 15, `dead_letter_failed_count` is 15, one warning. After the block is removed the next 5 are written |
| Feature turned off while streaming | The next job writes no entry and has no `dead_letter` field. The data stream stays |
| Full sync of 80,000 rows of which every eighth is rejected (10,000), three times with the feature off and on in turn | Job duration 11.11, 11.10, 11.11 seconds off and 11.13, 11.11, 11.15 seconds on, with positions waiting for the queue. Seen from the client that started the job: median 13.90 and 14.02 seconds. 10,000 entries per run, `dead_letter_failed_count` 0 |
| Full sync of 10,000 rows that are all rejected, error monitor off, three times each | Job duration 6.08, 6.13, 6.08 seconds off and 6.11, 6.10, 6.08 seconds on. 10,000 entries per run, none failed. 30,000 entries take 10.1 MB in the data stream |
| Streaming, 3,000 rejected rows written in 2 seconds, the service killed with `SIGKILL` once 800 entries are in the data stream, then started again. Twice | After the first kill: 3,000 on the job, 4,000 entries, 3,000 different `dedupe_key`, 1,000 of them twice. After the second: 6,000 on the job, 7,000 entries, 1,000 keys twice. No rejected row without an entry. Before positions waited for the queue the same run left 1,050 of 3,000 rows without an entry and without a count |
| The same with a write block on the data stream for 20 seconds before the kill, three times (`s6_kill_blocked.py 3 block`) | After each kill every rejected row has an entry or is in `dead_letter_failed_count` on the job: 600 entries and 2,400 counted of 3,000, 1,200 and 4,800 of 6,000, 1,800 and 7,200 of 9,000. No row without both |
| The same with Elasticsearch paused for 20 seconds and the service killed 8 seconds into the pause, three times (`s6_kill_blocked.py 3 pause`) | Every rejected row has an entry: 3,000 of 3,000, 6,000 of 6,000, 9,000 of 9,000, none counted as failed. 600, 1,100 and 1,700 rows have a second entry with the same `dedupe_key`, from changes read again |
| How long a position waits with the defaults, 2,000 entries queued (`s7_hold.py`) | 57.6 seconds for a data stream that never answers, 14.0 seconds for one that answers 503, 0.0 seconds for one that answers 403. The next position within the minute after: under 0.01 seconds. All entries counted as failed |
| The ingest pipeline of the connector does not exist, full sync over an index with 50 documents of which 10 are gone from the source | The job fails: "Index 'search-dlq-pipe' can't be written ... pipeline with id [dlq-missing] does not exist". Nothing recorded as rejected, nothing deleted, the positions of the last completed sync unchanged. With the pipeline back the next full sync leaves 40 documents |
| The same while streaming, 10 rows inserted | The streaming job fails with the same error, no document written. With the pipeline back the next job applies the 10 rows |
| Two API keys, each with what its connector needs: A on the data stream of B | Search, count, `GET _data_stream`, append and delete answer 403. Searches over `search-*-dlq`, `.ds-search-b-dlq-*` and `*` with hidden indices expanded return no entry of B. A can't search or delete its own data stream either |
| A user with `read` on `search-*`, and one with `read` on `search-a` | The first reads `search-a-dlq` by name and gets its entries in a search over `search-*`, the second gets 403 |
| A key that also has `manage_index_templates` | Installs the template (pattern `["search-w-dlq"]`, priority 1000), creates the data stream, sets the retention |
| The data stream is deleted while a job writes | The write that finds it gone fails and is counted, no write creates it, the queue creates it again for the next one |
| A template of a user with priority 2000 matches the name | Reported ("another index template matches the name with a higher priority"), no data stream created |
| The name is an index, an alias, the content index, starts with a dot | Reported, nothing written, the sync is not affected |
| Two connectors with the same `dead_letter_data_stream` | Both append, a terms aggregation on `connector_id` tells them apart |
| Seven entries written with a 20 byte size limit: for `user:alice` with a 500 KB body, for a 44 character identity and a group, for `user:bob`, one with an identity of 40,000 characters, one with 1,101 identities of 1.1 MB, one without access control, one rejected delete. Read by keys restricted to 8 identities with the access control query of the content index, among them `user:al`, `user:alice-with` and `group:engineering-`, which are the starts of stored identities | Identities stored whole. Each key sees the entries of its identity and the one without access control. None sees the two entries withheld for their access control or the delete, by search or by `document_id`. A reader without document level security sees all seven, the three withheld ones without document and without reason |
| A key with the privileges of the `fleet-server` account of Elasticsearch 9, template installed by an administrator | Appends to `content-x-dlq`. `dead_letter_error` says the retention stays at 7d |

Defects and limits found on the way:

- A document that a `fail` processor of the ingest pipeline refuses is answered with status 500. By the policy above that is "Elasticsearch is overloaded": the job retries and fails, and the document never reaches the record or the data stream. A pipeline failure with status 400, such as a `convert` processor that can't convert, is recorded.
- The reason of the record on the job is cut to 500 characters, and Elasticsearch puts a preview of the value first. For an immense term the cause was cut off. The data stream keeps the cause.
- Several changes of one row that arrive in one batch reach Elasticsearch as one operation, so there is one entry for them.
- An `update` operation is recorded without its document and without its stream, on the job as well. The sources that stream do not use updates.

## Lag and health

### The contract for a source

A streaming source sets `source_time` on its positions:

```python
yield StreamPosition(state, source_time=commit_time)
```

`source_time` is how far the source was read when the position is yielded: the commit time of the last change before it, or the current time of the backend when nothing is left to read. It is a timezone-aware `datetime` or seconds since the epoch, it is not stored, and it does not change what a position is equal to. A position without it keeps the last value.

A source must take the time from the backend and only say "nothing left to read" when the backend said so. Then a source that lost its connection stops moving the time, and the lag grows.

A source that knows the backend has nothing newer than a position also sets `caught_up` on it:

```python
yield StreamPosition(state, source_time=server_clock, caught_up=True)
```

It may say so when it read everything it was sent and the backend's own position is not ahead of the one it yields. `source_time` is then when the backend was last heard from.

| Source | Commit time | Nothing left to read |
| --- | --- | --- |
| MongoDB | The cluster time in the resume token of the last event | The resume token of an empty batch, which is the newest oplog entry the server scanned. A replica set writes one at least every 10 seconds. Such a position has `caught_up` |
| PostgreSQL | The timestamp of the commit message | The clock in a keepalive message, which the server sends when it has sent everything. The stream asks for one every 10 seconds. A position that follows a keepalive without anything after it has `caught_up`, unless the server has had WAL after the keepalive for 20 seconds |
| SQL Server | The commit time of the last captured LSN (`sys.fn_cdc_map_lsn_to_time`) | When a table is at the last captured LSN: the time the capture job last ended a log scan that found nothing to capture (`sys.dm_cdc_log_scan_sessions`), and not before the commit time of the last captured LSN. The position has the time of the table that is furthest behind, and none until every table was at the last captured LSN once. A position has `caught_up` while every table is at the last captured LSN of the last poll and the last scan of the capture job found nothing to capture, less than 20 seconds ago. So a capture job that is stopped or behind shows as lag. Without `VIEW DATABASE STATE` the stream can't see the capture job: the time is then the clock of the server and the capture job is taken to have captured everything |
| MySQL | The timestamp of the row event, and of the event that commits a transaction, also one that changes no followed table | The time a heartbeat event arrived, which the server sends every 2 seconds when it has nothing else. If the server is a replica that is behind its source (`SHOW REPLICA STATUS`), that time minus `Seconds_Behind_Source`, and no new time while the replica does not receive or apply. A position has `caught_up` while a heartbeat is the last thing the server sent and the server is not such a replica |

### What the framework publishes

Lag is 0 while the stream is caught up: the last position the source yielded has `caught_up`, it is acknowledged and the source yielded nothing after it. A stream that is caught up but whose `source_time` is older than `service.streaming_lag_warning_threshold` counts as behind again, because its source went silent.

Otherwise lag is the time now minus the `source_time` of the last acknowledged position. A position is acknowledged when everything before it has an outcome in Elasticsearch, so the lag includes the time Elasticsearch takes. The clocks of the backend and the service both count: a clock that is off by 2 seconds shifts the lag by 2 seconds. Negative values are reported as 0.

`sync_health` is written to the job document with every report. The connector document does not have it:

```
GET .elastic-connectors-sync-jobs/_doc/<connector id>-streaming?_source=sync_health
```


| Field | Meaning |
| --- | --- |
| `status` | `healthy`, `degraded` (see `issues`) or `stopped` (the job ended, see `job_status`) |
| `issues` | `lagging`: lag above the threshold. `stalled`: no position acknowledged for longer than the threshold. `rejected_documents`: documents were rejected in the last `error_window_seconds`. A source can add its own: PostgreSQL names `replication_slot_at_risk` while the slot of a running full sync is about to be invalidated |
| `lag_seconds` | `null` until a position with a `source_time` was acknowledged, 0 while the stream is caught up |
| `caught_up` | The source read everything its backend has and all of it is in Elasticsearch |
| `source_time` | Every change the source committed up to this time is in Elasticsearch. For a stream that is caught up this is when the backend was last heard from |
| `last_checkpoint_at`, `last_checkpoint_age_seconds` | When a position was last acknowledged. Sources yield one every few seconds when idle, so this is the liveness of source and Elasticsearch together |
| `rejected_document_count`, `recently_rejected_document_count` | In this generation of the job, and within the last `error_window_seconds` |
| `job_id`, `job_type`, `job_status`, `write_epoch`, `updated_at` | Which job and claim wrote it, and when. `updated_at` is at most one report old while a job runs |

On Elasticsearch 8.19 the fields of the job are read from the `.elastic-connectors-sync-jobs` index, as above. The fields are not mapped, so they can be shown and not searched. Full and incremental syncs of sources that save checkpoints write `sync_health` to their job document, without lag.

The log has one line a minute (`Streaming sync health: lag 1.2 seconds, last checkpoint 0.8 seconds ago, rejected documents 0 (0 recently)`), a warning when the job becomes `lagging` or `stalled` and every 5 minutes while it stays so, and a line when it has caught up.

Measured, each source against its own server in Docker:

| Run | Reported |
| --- | --- |
| MongoDB, idle | 8.8 to 8.9 seconds. The server writes an oplog entry every 10 seconds and the job reports every 10 seconds, so the value depends on how the two fall together |
| MongoDB, 100 writes per second | 5.0 to 8.9 seconds. Checkpoints are 500 changes apart |
| MongoDB, Elasticsearch slowed down to 33 operations per second against 400 written, threshold 10 seconds | The lag grew to 38 seconds. `lagging` and `stalled` in `sync_health`, one warning. A minute after Elasticsearch was fast again: 9 seconds, "caught up" in the log, index equal to the collection |
| MongoDB frozen for 30 seconds | Last checkpoint up to 26 seconds old, lag up to 29.5 seconds, `lagging` and `stalled`, `healthy` afterwards |
| MySQL, idle and with 5 inserts per second | 1.9 to 2.1 and 0.9 to 2.1 seconds. A probe row was searchable 0.1 to 1.7 seconds after its insert |
| MySQL frozen for 40 seconds, threshold 15 seconds | The lag grew to 32 seconds, `lagging`, `healthy` afterwards |
| PostgreSQL, idle and with 5 inserts per second | 1.2 to 10.1 and 0.4 to 10.1 seconds. A probe row was searchable 0.1 to 0.3 seconds after its insert |
| PostgreSQL frozen for 40 seconds, threshold 15 seconds | The lag grew to 36 seconds, `lagging`, `healthy` afterwards |
| SQL Server, idle and with 5 inserts per second | 0.0 to 2.0 and 0.0 to 0.1 seconds. A probe row was searchable 2.1 to 4.1 seconds after its insert: the capture job needs that long, and the lag does not count it |
| SQL Server frozen for 40 seconds, threshold 15 seconds | The lag grew to 29 seconds, `lagging` and `stalled`, `healthy` afterwards |

For MongoDB, PostgreSQL and MySQL the lag is an upper bound. It moves when a position is acknowledged, so it includes the distance between two positions, and when the stream is idle it is as old as the last sign of life of the backend: up to 10 seconds for MongoDB and PostgreSQL, 2 for MySQL. Documents are searchable sooner than the lag says. For SQL Server it is the lag behind the change tables, which the capture job fills a few seconds after a commit. Set the warning threshold well above these values.

## Settings

| Setting | Default | Minimum | What it decides |
| --- | --- | --- | --- |
| `service.streaming_takeover_timeout` | 60 | 5 | Seconds without a report before a streaming job is taken over. Reports go out every sixth of it, at most every 10 seconds. Writes stop half of it after the last report |
| `service.idle_job_timeout` | 300 | 60 | The same for full, incremental and access control syncs, which the job cleanup fails |
| `service.job_cleanup_interval` | 300 | | How often the cleanup looks. A crashed full sync is failed after `idle_job_timeout` plus up to this |
| `service.streaming_pause_retention` | 86400 | | Seconds a streaming job that was turned off or canceled keeps its position and what the source holds for it. `scheduling.streaming.pause_retention` on the connector document overrides it for that connector. See [Turning streaming off](../STREAMING.md#turning-streaming-off) |
| `service.streaming_lag_warning_threshold` | 300 | | Seconds of lag, or without a position, before a streaming job is `degraded`. 0 turns it off |
| `elasticsearch.bulk.error_monitor.error_window_seconds` | 300 | | The time the thresholds for rejected documents count over |
| `elasticsearch.bulk.error_monitor.max_total_errors`, `max_error_rate` | 1000, 0.15 | | See [Rejected documents](#rejected-documents) |
| `dead_letter_enabled`, `dead_letter_data_stream`, `dead_letter_retention`, `dead_letter_max_document_size` in the configuration of a connector | `false`, `<index>-dlq`, `7d`, 100000 | | See [Dead letter data stream](#dead-letter-data-stream) |
| `elasticsearch.bulk.fence_gc_deletes` | 1800 | | Seconds the content index keeps the version of a deleted document (`index.gc_deletes`), which is how long Elasticsearch rejects an old index operation on it. Only raised. 0 leaves the index alone |

### Lowering the timeouts

A lower `streaming_takeover_timeout` recovers sooner after a crash. The fence makes it safe for the index: whatever the timeout, a worker that lost the job does not write. What a low value costs:

- An outage of Elasticsearch, a long garbage collection or a slow report longer than half the timeout holds writes back. One longer than the timeout hands the job to another service, which reads the source again from the last saved position. With several services this can go back and forth while Elasticsearch is slow.
- Two workers read the source for a moment at every takeover. A backend that allows one reader per position, like a PostgreSQL replication slot, refuses the second until the first is gone.
- One write to the job document every sixth of the timeout.
- The margin for clock drift and for a request on its way is half the timeout.
- Use the same value in all services of a connector. A service with a lower value waits for the lease the owner wrote, so a mix is safe and as slow as the highest value.

10 seconds was used for most of the proof runs. 60 stays the default because a takeover is not free for the source.

`idle_job_timeout` also applies to syncs of sources without checkpoints, which have no fence. Their jobs report every 10 seconds, so 60 is safe for a healthy service, and a job that is failed while its worker still runs keeps writing until it notices, as before. Keep the default unless every connector of the service saves checkpoints.

## What an operator sees and does

| Sign | Meaning | Do |
| --- | --- | --- |
| `sync_health.issues` has `lagging` | Elasticsearch takes writes slower than the source produces them, or the stream is catching up after a pause | Look at `lag_seconds` over time. If it falls, wait. If it grows, look at bulk latency and rejections in Elasticsearch, and at `elasticsearch.bulk.*` |
| `stalled` | No position for the threshold: the source does not answer, or Elasticsearch does not acknowledge writes | Check the log of the job for the source's retries and for "Holding back writes" |
| `replication_slot_at_risk` on a full sync of PostgreSQL, or a full sync that fails with "Replication slot ... was invalidated" | The server writes more WAL while the full sync reads than `max_slot_wal_keep_size` lets its slot keep | Raise `max_slot_wal_keep_size` for the time of the first full sync or reduce the other write load, then run the full sync again ([postgresql.md](postgresql.md)) |
| `rejected_documents`, a growing `rejected_document_count` | Documents are skipped | Read `rejected_documents` on the job. Fix the mapping or the data, then run a full sync to index what was skipped |
| `dead_letter_error` on a job, a growing `dead_letter_failed_count` | Rejected documents are not kept in the data stream | Do what the message says: grant the privileges, install the template or change the name. The sync is not affected |
| A PostgreSQL streaming job that fails again and again with "was invalidated (wal_removed)" | The server writes more WAL in the 20 to 40 seconds a slot trails than `max_slot_wal_keep_size` keeps. Every attempt creates a new slot, reads its tables from the start and loses the slot again. The attempts are 15 seconds to 15 minutes apart. The error still ends with "Run a full sync", which would lose its slot the same way | Raise `max_slot_wal_keep_size` to several minutes of peak WAL. Measured: 7 MB of WAL a second against 64 MB on PostgreSQL 18, which has data checksums on by default |
| A PostgreSQL stream with `snapshot: pending` and `start_position.own_snapshot` | The streaming job is taking the snapshot of the table itself. `own_snapshot.state.pk` is the last key that is saved | Wait. Documents appear in key order. A full sync is not needed and would replace the snapshot |
| "The snapshot of ... has been waiting ... for transactions" or a job that fails with "could not start within" | A transaction that was open when the table joined the publication is still open | End the transaction the message names, or raise "Wait for open transactions". The job tries again by itself |
| A streaming job in `error` with "Elasticsearch rejected ... operations" | Most documents were rejected | The same. The scheduler tries again with a growing delay |
| `error` with "can't be written" | Write block, privileges, index deleted | Fix the index. The next attempt continues from the same position |
| `error` with "a later claim of the connector wrote it" once | The epoch counter was lost: the streaming job document was deleted, or the connector was created again on an index it wrote before | Nothing. The job raised its counter, the next attempt has a higher epoch |
| Log: "This worker no longer runs the sync job" | A worker came back after a takeover and stopped | Find out why it hung. If it happens under load, raise the takeover timeout |
| Log: "Holding back writes" | The worker can't report to its job, so it does not write | Check Elasticsearch |
| `sync_health.status` is `stopped` | The streaming job is not running | See `status`, `error`, `restart` and the last `events` of the job. `error`: the scheduler starts it again at `restart.next_attempt_at`. `suspended`: the next service that polls continues it, unless a full or incremental sync runs. `canceled`: streaming is off, see `release_at` |
| Every stream has `snapshot: pending` and the job stays `pending`, `suspended` or `error` | The stream has nothing to start from: no full sync ran yet, the position was lost, the configuration changed, the pause ended or the job document was created again | Run a full sync. A PostgreSQL connector needs none: its streaming job reads the streams itself at its next start, unless a full sync is unfinished |
| `status` is `canceled` with a `release_at` | Streaming was turned off or the job was canceled | Set `scheduling.streaming.enabled` before `release_at` to continue from the position. After it the source's resources are released and a full sync is needed |

## Reading the state of a stream

The streaming job of a connector is one document with a fixed id:

```
GET .elastic-connectors-sync-jobs/_doc/<connector id>-streaming
```

| Field | What to look at |
| --- | --- |
| `status` | `in_progress` while a worker streams. `suspended` and `pending` wait for a service, `error` for the restart delay, `canceled` for streaming to be turned on |
| `position`, `checkpointed_at` | Where the reader is and when that was last saved. `position` is `null` after a full sync until the first save, and after the position was lost |
| `streams.<name>.snapshot` | `done` for a stream that is streamed, `pending` for one that waits for a full sync |
| `streams.<name>.start_position`, counters | Where the full sync read the stream, and what was written for it in this generation |
| `restart` | `count` failures in a row, `next_attempt_at`, `last_error` and `last_error_at` |
| `release_at` | Until when a job that was turned off keeps its position |
| `events` | The last 20 status changes with `at`, `generation`, `from`, `to` and `reason` |
| `worker_id`, `write_epoch`, `last_seen`, `lease_expires_at` | Which claim holds the job and until when |
| `sync_health`, `rejected_document_count`, `rejected_documents` | See above |

[STREAMING.md](../STREAMING.md#the-streaming-job) has the whole document.

## Decisions

- **One streaming job per connector with a fixed id.** The document `<connector id>-streaming` holds the position, the lease, the write epoch, the restart state and the history of the stream. Before, every restart created a job and the position was on the connector document.
- **Canceling is a pause with a deadline.** The intent is `scheduling.streaming.enabled` on the connector. A canceled job clears the flag and keeps its position until `release_at`. Before, a canceled job was replaced by the scheduler unless the flag was cleared first.
- **A failed job is restarted in place.** The delay is on the job document and survives a restart of the services. Before, it was derived from the failed jobs of the last hour.
- **Transient failures are not dropped.** A bulk item that still fails with 429 or 5xx after the retries used to be dropped and counted. For syncs with checkpoints the job fails instead, because the position would move past a change that was never applied.
- **The error monitor of other connectors is unchanged.** Sources without checkpoints keep the thresholds per sync.
- **Log noise.** A streaming job logged its counters every 100 documents, it logs them once a minute. Rejected documents are logged at most 10 times a minute.
- **Rejected documents per stream.** The streaming job counts them for every stream. A full or incremental job still only fills `streams.<stream>.rejected_document_count` when it has one stream. The record has the stream of every document.
- **Counters.** The counters of the streaming job count per generation and stop at 2,147,483,647, which is what their fields hold.

## Decided changes

Decided on 16 December 2026 and not done on this branch:

- **Counters.** The document counters of a sync job become `long`, on existing indices too, once the upgrade is shown to work without breakage. Until then a streaming job counts per generation and stays within the integer range.
- **Through the connector API.** Health, lag and rejected documents become typed fields that `PUT _connector/_sync_job/{id}/_stats` accepts and `GET _connector/_sync_job/{id}` returns. Reading them from the `.elastic-connectors-sync-jobs` index, as the examples in this document do, is the bridge for an Elasticsearch without those fields.

## Not covered

- Kibana does not show the dead letter data stream, its counters or `dead_letter_error`. It shows the settings as configuration fields.
- Sources without checkpoints have no record of rejected documents and no dead letter data stream.
- Nothing removes a dead letter data stream or its template.
- An alert. `sync_health` is a field to build one on.
- `update` operations and sources without checkpoints are not fenced.
- The document that comes back after 30 minutes, described in [What remains](#what-remains).

## Rerun

The harness is in [`app/connectors_service/tests/sources/fixtures/streaming/hardening`](../../app/connectors_service/tests/sources/fixtures/streaming/hardening/README.md): the scenarios `f1_fence.py`, `f2_health.py`, `f3_sql_lag.py` and `f4_idle.py`, on `harness.py` and `esproxy.py` of the [MongoDB hardening](../../app/connectors_service/tests/sources/fixtures/mongodb/hardening/README.md). It needs Docker, the `mongo:7` image, an Elasticsearch on `localhost:19551` (`MDBH_ES_URL`) and the virtual environment of this repository. Containers are named `sfen-*` (`MDBH_PREFIX`) and use ports 19550 to 19599 (`MDBH_PORT_BASE`).

The scenarios of the dead letter data stream are in [`app/connectors_service/tests/sources/fixtures/dead_letter/hardening`](../../app/connectors_service/tests/sources/fixtures/dead_letter/hardening/README.md). They need an Elasticsearch 8.19.14 with security and a PostgreSQL 17.

```sh
cd app/connectors_service/tests/sources/fixtures/streaming/hardening
export MDBH_STOCK=1 ALLOW_ES_VERSION_MISMATCH=true
PY=../../../../../.venv/bin/python
$PY f1_fence.py freeze 12 --takeover 10            # a frozen worker comes back
$PY f1_fence.py partition 12 --takeover 10         # requests in flight arrive late
$PY f1_fence.py partition 3 --takeover 10 --hold 90   # 90 seconds after the new worker caught up
$PY f4_idle.py 3 --idle 60                         # a frozen full sync comes back
$PY f3_sql_lag.py postgresql                       # lag, also mysql and mssql
MDBH_BASE=1 MDBH_BASE_DIR=<worktree>/app/connectors_service $PY f1_fence.py freeze 4 --takeover 60    # the code before this change
$PY f2_health.py poison                            # rejected documents
$PY f2_health.py breaker
$PY f2_health.py blocked
$PY f2_health.py lag
```

Results are appended to `results.jsonl`.
