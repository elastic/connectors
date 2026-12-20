# Streaming syncs

A streaming sync is a sync job that does not end. It applies the changes of the source as they happen and saves its position on its job document. This is a proof of concept, implemented for MongoDB change streams, PostgreSQL logical replication, SQL Server change data capture and the MySQL binary log.

[cdc/README.md](cdc/README.md) has the contract for sources in full: what they yield, how they learn which position is saved, and how what they leave on the backend is cleaned up. [cdc/postgresql.md](cdc/postgresql.md) describes PostgreSQL. [cdc/operations.md](cdc/operations.md) describes what keeps a worker that lost its job from writing, what happens to documents Elasticsearch rejects, the lag and health a job reports, and the settings.

## The streaming job

A connector has one streaming job. It is the document `<connector id>-streaming` in the sync jobs index, created once and kept for the life of the connector. The `sync_streaming` service runs it.

```
GET .elastic-connectors-sync-jobs/_doc/<connector id>-streaming
```

```json
{
  "job_type": "streaming",
  "status": "in_progress",
  "connector": { "id": "...", "configuration": {}, "filtering": {}, "pipeline": {}, "selected_streams": [] },
  "generation": 7,
  "worker_id": "f3a1...",
  "write_epoch": 41,
  "lease_timeout": 60,
  "lease_expires_at": "2026-12-16T10:00:45Z",
  "last_seen": "2026-12-16T10:00:15Z",
  "position": { "lsn": "0/5A3F2B8", "timeline": 1, "slot": "elastic_..." },
  "checkpointed_at": "2026-12-16T10:00:14Z",
  "streams": {
    "table:public.orders": {
      "definition": "<hash>",
      "snapshot": "done",
      "start_position": { "snapshot": "<id of the full sync>", "state": { "lsn": "0/4F00A10", "slot": "elastic_..." }, "destination": "search-orders/<index uuid>" },
      "status": "in_progress",
      "indexed_document_count": 120000,
      "deleted_document_count": 310,
      "rejected_document_count": 2
    },
    "table:public.invoices": { "definition": "<hash>", "snapshot": "pending", "status": "pending" }
  },
  "sync_health": { "status": "healthy", "lag_seconds": 3 },
  "restart": { "count": 2, "next_attempt_at": null, "last_error": "...", "last_error_at": "..." },
  "release_at": null,
  "events": [ { "at": "...", "generation": 7, "from": "error", "to": "pending", "reason": "..." } ]
}
```

| Field | Meaning |
| --- | --- |
| `position` | Where the reader is in the change log of the source. One value for all streams. `null` after a full sync until the first save: the reader then starts from the `start_position` of its streams |
| `checkpointed_at` | When `position` was last saved |
| `streams.<name>.definition` | A hash of the stream's name, primary key (from the catalog), cursor field and sync mode |
| `streams.<name>.snapshot` | `done` once a full sync read the stream, or the streaming job did. `pending` while it waits for a full sync, or while the streaming job takes its snapshot |
| `streams.<name>.start_position` | `snapshot` is the id of the full sync that read the stream, `state` the state that full sync completed the stream with, which is where its snapshot was taken, `destination` the index that full sync wrote to, see [Another index](#another-index). A stream that waits has the id of the full sync it does not start from. While the streaming job takes the snapshot of the stream itself, `own_snapshot` has its progress, see [Snapshots the streaming job takes](#snapshots-the-streaming-job-takes) |
| `generation` | Goes up when the job leaves `error` or `canceled`, when its settings or streams change and when a full sync took new snapshots. Counters count per generation |
| `worker_id`, `write_epoch`, `lease_expires_at`, `last_seen` | The worker that holds the job, see [Write-path fencing](cdc/operations.md#write-path-fencing) |
| `restart` | How often the job failed in a row, when the scheduler starts it again and the last error |
| `release_at` | Until when a job that was turned off keeps its position, see [Turning streaming off](#turning-streaming-off) |
| `events` | The last 20 status changes with their reason |
| `sync_health`, `rejected_document_count`, `rejected_documents` | See [operations.md](cdc/operations.md) |

The job does not change `last_sync_status`, `sync_cursor` or any other field of the connector document. Full and incremental syncs keep their position in `sync_cursor` on the connector.

### Status

No status is final for a streaming job, and it is never `completed`.

| From | To | When |
| --- | --- | --- |
| `pending`, `suspended` | `in_progress` | A service claims the job. It only does while streaming is on, no full or incremental sync is waiting or running, and a stream has a snapshot or the source takes snapshots itself |
| `in_progress` | `in_progress` | Another service claims a job whose lease ran out: `service.streaming_takeover_timeout` (60 seconds) after its last report |
| `in_progress` | `suspended` | The service shuts down, a full or incremental sync waits, or the settings or the selection of the connector changed. The next claim continues from `position` |
| `in_progress` | `error` | The sync failed. `restart.count` goes up and `restart.next_attempt_at` is 15 seconds later, doubled for every failure in a row up to 15 minutes. A job that ran for 15 minutes counts from zero again |
| `error` | `pending` | By the scheduler when `restart.next_attempt_at` has passed and a stream has a snapshot. The delay is on the document, so it survives a restart of the services |
| `in_progress`, `canceling` | `canceled` | Streaming was turned off or the job was canceled |
| `canceled` | `pending` | By the scheduler when streaming is turned on again |

The idle job cleanup leaves the streaming job alone. A job that is deleted is created again without a position, see [Deleted job document](#deleted-job-document).

### Turning streaming on

Streaming is on while `scheduling.streaming.enabled` is `true` on the connector document and, if the connector has selected streams, one of them has the sync mode `streaming`. The scheduler then creates the job. A stream starts once a full sync read it:

1. Select the streams and set the flag.
2. Run a full sync. It reads every stream at a position the source chooses. When it completes it leaves the state of every stream in `sync_cursor.checkpoint.streams` on the connector, as every full sync does, with its id in `sync_cursor.checkpoint.completed_snapshot`.
3. The streaming service claims the job. A claim that finds a full sync the job has not seen takes its snapshots: `snapshot: done` and `start_position` for every stream it read, and no `position`. The reader starts from there.

A source with `streaming_snapshot_enabled` needs no full sync: steps 1 and 3 are enough, and the streaming job reads the streams itself, see [Snapshots the streaming job takes](#snapshots-the-streaming-job-takes). PostgreSQL is such a source.

Only the worker that holds the streaming job and the scheduler write it. A full sync creates the job if it is missing and writes nothing else to it.

A full sync that runs before the flag is set prepares the selected streams the same way. The job then waits as `canceled`, and what the full sync prepared is kept until `release_at` like for a stream that was turned off. Without selected streams the flag has to be set before the full sync.

```
POST .elastic-connectors/_update/<connector id>
{ "doc": { "scheduling": { "streaming": { "enabled": true } } } }
```

### Turning streaming off

The intent is on the connector: clear `scheduling.streaming.enabled`. Canceling the job (`PUT _connector/_sync_job/<connector id>-streaming/_cancel`, or the cancel button of Kibana) does the same: the worker clears the flag and ends the job as `canceled`.

- A job that is canceled while its worker is dead stays `canceling` until the lease of that worker ends, `service.streaming_takeover_timeout` seconds after its last report. Then any service takes the job over to end it: it clears the flag, sets the job to `canceled` and sets `release_at`. It does not wait for a running full or incremental sync.
- The job stays `canceled` through restarts of the services and through changes of configuration, sync rules, pipeline and selection. Such a change only updates the copy under `connector` and the stream entries.
- It is a pause with a deadline. The position and what the source holds for it, such as a PostgreSQL replication slot, are kept until `release_at`: `service.streaming_pause_retention` seconds after the job stopped, 24 hours by default, or `scheduling.streaming.pause_retention` seconds if the connector document has it.
- Setting the flag again before the deadline moves the job to `pending` with a new generation, and it continues from `position`. If the source lost the position meanwhile, the job fails as described under [Lost position](#lost-position).
- When the deadline has passed, the scheduler clears `position`, sets every stream to `snapshot: pending`, records the event, logs a warning and asks the source to release what it holds (`release_streaming_resources`). A service that was not running at the deadline does this on its first pass. Turning streaming on after that needs a full sync.
- Removing every stream with the sync mode `streaming` from the selection releases at once.

A paused stream keeps history on the backend. On PostgreSQL the slot retains WAL for as long as the pause lasts.

## Decided changes

Decided on 16 December 2026 and not done on this branch:

- **Deletion.** Elasticsearch refuses to delete the streaming job through the job API unless forced. That is a change to Elasticsearch. The service creates a missing document again with no position, see [Deleted job document](#deleted-job-document).
- **Through the connector API.** The streaming job is read and written through `_connector` endpoints when Elasticsearch has them, see [How the job is stored](#how-the-job-is-stored). The stream selection and the positions of full and incremental syncs are still written to `.elastic-connectors` directly.

## Changed settings

A running job checks the connector every 5 seconds.

| Changed | What happens |
| --- | --- |
| Sync rules, pipeline, or a configuration field the source lists as safe for the position (such as a batch size or a password) | The reader is suspended at its position. The next claim copies the settings to `connector` on the job, starts a new generation and continues from `position` |
| Any other configuration field (such as host, database, schema or tables) | The same, and the position is no longer valid: `position` is cleared, every stream is `snapshot: pending`, and the source releases what it held with the configuration the position was read with. The next full sync takes new snapshots |
| A stream is selected for streaming | It gets an entry with `snapshot: pending` and is streamed after the next full sync, or after the streaming job read it if the source takes snapshots itself. The other streams continue, `position` does not move |
| The definition of a stream changed (primary key, cursor field) | Its entry goes back to `snapshot: pending` and it is not streamed until the next full sync, or until the streaming job read it again. The other streams continue |
| A selected stream is missing from the catalog, or the connector has no catalog | Its entry and its position stay as they are. A discovery that does not return a stream does not say that its primary key changed |
| The catalog lists a stream for the first time that already has an entry, because its table was selected or read by a full sync before a discovery found it | The entry takes the primary key of the catalog and keeps its snapshot and its position |
| A stream is no longer selected for streaming | Its entry is removed |
| The index name of the connector | The reader is suspended, the next claim copies the name to the job and fails as described under [Another index](#another-index) |
| Connector deleted | The job ends as `error` and releases what streaming left on the backend |

Sync rules and pipelines are applied to documents as they are written. Documents that were written before a change keep their old form until the row changes or a full sync runs.

A full sync reads all selected streams, resets the start positions of all streams and clears `position`. For most sources it is the only thing that brings a pending stream in.

### Snapshots the streaming job takes

A source that sets `streaming_snapshot_enabled` reads a pending stream in `get_docs_streaming`, next to the changes it applies. The streaming job then starts without a full sync, and a stream that is selected later joins without one. PostgreSQL does this, see [cdc/postgresql-snapshot-while-streaming.md](cdc/postgresql-snapshot-while-streaming.md).

- The source gets a pending stream as `Checkpoint(stream, state, complete=False)` from `self.checkpoint(stream)`: `state` is `None` for a stream it has not started, otherwise the last state it yielded.
- It yields the rows as index operations in one order with the changes, `Checkpoint(stream, state)` to save how far it read, and `Checkpoint(stream, state, complete=True)` at the end. The source has to make sure that a later operation on a document is never older than an earlier one. The sink keeps the order of operations per id.
- The framework stores the progress in `start_position.own_snapshot` of the stream with every position it saves, stamps the documents of the stream with the marker of the snapshot, and at the end deletes the documents of the stream that were in the index before and were not written since. Then the entry becomes `snapshot: done` with `state` as its start position.
- `can_stream_from(state)` lets the source say that a full sync read a stream without preparing it for streaming. Such a stream stays pending and is read by the streaming job.
- While a full sync is unfinished the streaming job takes no snapshot, and the progress of one is cleared whenever `position` is.

A changed setting that changes document ids is such a configuration field: the job is suspended, its position is cleared, and it streams again after the next full sync, see [cdc/document-ids.md](cdc/document-ids.md#changing-it).

## Positions

The reader has one position, because one reader follows one change log. It is saved to `position` on the job at most every `elasticsearch.bulk.checkpoint.interval` seconds and when the job stops. Only a position whose operations all have a final outcome in Elasticsearch is saved, so a restarted job repeats operations and never skips one. Repeating is harmless: operations on one id are applied in order and deleting a missing document is not an error. A position past a rejected document is saved in the same write as the record of that document. With a [dead letter data stream](cdc/operations.md#dead-letter-data-stream), the entry of the document is written or counted as failed before that.

Every write of the job, a save of the position included, is sent with the sequence number the document was read with, and with the id of the worker and the write epoch of its claim. Elasticsearch only applies it to a document that still has all three. A worker that gets a conflict reads the document again. If it no longer names the claim of the worker, or the job is no longer running, the worker stops and saves nothing.

The counters of the streams (`streams.<name>.indexed_document_count` and the others) count the operations the source emitted, including repeated ones, since the start of the current generation. `indexed_document_count` and `deleted_document_count` of the job count what Elasticsearch applied, as for every sync: an id that is written several times in one bulk request counts once, and a delete of a document that is not in the index does not count. The job can therefore show fewer deletes than its streams. They stop at 2,147,483,647, which is what their fields hold, and a warning is logged once.

### Lost position

When the stream can't continue from its position, the source raises `StreamingResyncRequired` for one or several streams. The job ends as `error`, the named streams go back to `snapshot: pending`, and `position` is cleared when no stream is left that it is good for. The next completed full sync takes new snapshots. With a source that takes snapshots itself, the next attempt of the streaming job reads the named streams again.

### Another index

The position continues what a full sync wrote to one index. A claim compares the index of the job with `start_position.destination` of every stream whose snapshot is done. The destination is the index name and the UUIDs of the indices behind it, as full and incremental syncs store it with their checkpoints, see [Destination index](CHECKPOINTS.md#destination-index). It differs when the connector got another index name, when the index was deleted, or deleted and created again, and when an alias points to other indices.

The job then fails like one whose source lost its position: it ends as `error` with "Run a full sync" before the source is asked for anything, its streams go back to `snapshot: pending` and `position` is cleared. It does not start again until a full sync completed on the index. That full sync leaves its destination with its snapshots in the cursor of the connector, and the next claim takes both.

Where Elasticsearch names no UUID for an index, as Serverless does, the destination is the index name alone and a missing identity never stops the job:

- Destinations are compared by name when one of them has no UUIDs. A stream entry with a `destination` of `null` continues on any index without UUIDs.
- A full sync that completes stores the number of documents it left in the index as `sync_cursor.checkpoint.destination_documents`. A claim that finds the index empty while that number is above zero fails with "Run a full sync", because the index was created again. An index the full sync left empty continues.
- An index that was emptied by the stream itself, every document deleted at the source, looks the same and also needs a full sync after the next restart.
- The count is what a search sees. If the full sync's documents were not searchable yet when it completed, it stores a lower number or zero and the check does less.

The index is looked up at every claim. A job that is running does not notice that its index is replaced, the next claim does. What the source holds for the position, such as a replication slot, stays until the full sync on the new index replaces it or streaming is turned off.

### Deleted job document

If the document is missing, the scheduler creates it again. It has no position, and its streams wait for the next full sync: it does not start from the snapshots of the last one, which the lost position followed. Because nothing can continue from what the source held for that position, the source is asked to release it. When the source can't release it yet, for example because the worker of the deleted job still reads from the backend, the scheduler of that service asks again on its next passes, until the release worked or a full sync is waiting, running or has prepared the streams.

The write epoch went with the document, and the documents it wrote keep their versions. The first claim of a job without an epoch, and a full or incremental sync that finds no epoch on the streaming job, read the highest version of the content index and start above it.

## Streaming and full syncs

They never write at the same time. The write versions of two jobs order by when each job claimed its epoch, so a full sync that ran next to the stream could put an older row over a newer change.

1. A streaming job stops at its next position when a full or incremental job is waiting, and is not claimed while one is waiting or running. All its writes have an outcome before it is suspended. A source that yields no position within 30 seconds, for example because it waits in a read or is inside a long transaction, is interrupted: the job is suspended at its last acknowledged position and repeats what came after it.
2. A full or incremental sync does not start while a worker holds the lease of the streaming job.
3. A full sync that completes leaves its snapshots in the cursor of the connector. The next claim of the streaming job takes them and clears `position`. A source that only notes where it started (the SQL sources, MongoDB when streaming is not in use) leaves that as the state, and streaming repeats every change made during the full sync. A source can also read its changes while it reads the snapshot and yield them from `get_docs` with their operation. MongoDB does when streaming is in use, and streaming continues where the full sync stopped reading.
4. A stream that is selected later, or whose definition changed, waits for the next full sync. It does not start from the last one: the reader is past the point where that full sync read it.

A document can be stale, missing or back in the index while the changes made during a full sync are repeated. It is correct once the stream caught up.

## Implementing a source

```python
class MyDataSource(BaseDataSource):
    checkpointing_enabled = True
    streaming_sync_enabled = True
    position_safe_fields = ("fetch_size", "password")

    async def get_docs(self, filtering=None):
        position = await self.current_position()
        async for row in self.rows():
            yield {"_id": row.id, STREAM_FIELD: "table", **row.fields}, None
        yield Checkpoint("table", {"position": position}, complete=True)

    async def get_docs_streaming(self, filtering=None):
        start = self.checkpoint("table")
        if start is None or start.state is None:
            raise StreamingResyncRequired("table", "no snapshot")
        position = self.streaming_position() or start.state["position"]
        async for batch, position in self.changes(after=position):
            for change in batch:
                operation = OP_DELETE if change.deleted else OP_INDEX
                yield {"_id": change.id, STREAM_FIELD: "table", **change.fields}, None, operation
            yield StreamPosition(position)
```

- Read the position before the first row of a full sync.
- `self.checkpoint(stream)` is the checkpoint the full sync completed the stream with, for every stream whose snapshot is done. `self.streaming_position()` is the last saved position, `None` when the reader starts from the snapshots.
- A full sync may yield changes it read next to the snapshot as `(doc, None, operation)`, like a streaming sync. Yield a change only when every row that was read before the change happened is already yielded, and store the position after the last change you yielded. A document that such a change makes stop matching the basic rules is deleted.
- Use the same `_id` as the full sync.
- Yield a position every few seconds, also when nothing changed. Operations are sent to Elasticsearch when a position follows them, and a job that makes way for a content sync stops at a position.
- A position must be a point every stream was read through. A source that reads one change table per stream keeps the place in each of them in its position, as SQL Server does.
- Set `source_time` on the positions: the commit time of the last change before it, or the time of the backend when nothing is left to read. The lag of the job is computed from it, see [the contract](cdc/operations.md#the-contract-for-a-source).
- List in `position_safe_fields` the configuration fields that can change without making the position invalid. A change of any other field asks for new snapshots.
- Expect to be cancelled anywhere: the generator is closed when the job is suspended, canceled or its settings changed, and after 30 seconds without a position when a content sync waits. Do not block the event loop in a read.
- Yield `StreamTruncated(stream)` when the source emptied a stream. Every document of the stream is deleted, in order with the operations around it.
- `features.streaming_sync.enabled` is `true` on the connector document of such a source.

## MongoDB

- Needs a replica set or sharded cluster. On a standalone server full syncs work as before and store no position.
- The stream is `<database>.<collection>`. The position of the job is `{"resume_token": {...}}`. A full sync leaves the same as start position when streaming is in use: it reads the change stream between the chunks of its read. Otherwise it leaves `{"cluster_time": [seconds, increment]}`, the time it started at.
- A full sync is read in `_id` order and resumable. One that reads the change stream needs an oplog that covers the time between two saved positions. One that does not keeps the position of its first attempt and stores none when that position leaves the oplog before it ends.
- A full sync reads with majority read concern, whatever the connection string says and also on a secondary, so it does not index a write that a failover rolls back. A standalone server accepts majority read concern (checked on 6.0, 7.0 and 8.0). A server that refuses it fails the sync with a message that says so; there is no fallback to a weaker read concern.
- Inserts, updates and replaces index the current document (`updateLookup`), deletes delete it.
- Dropping or renaming the collection, and a resume token that is no longer in the oplog, need a full sync.
- Advanced sync rules are not supported by streaming syncs. A full sync with advanced rules stores no position.
- Design, server requirements, failure modes and limits: [cdc/mongodb.md](cdc/mongodb.md).

## Microsoft SQL Server

- Needs change data capture for the database and a capture instance for every streamed table, and SQL Server Agent running. See [the design](cdc/mssql.md).
- A table is the stream `table:<schema>.<table>`. A full sync reads the last captured LSN once, before its first table, and adds it as `{"cdc": {"lsn": "0x..."}}` to the state of every table. A full sync that continues an interrupted one keeps the LSN of the first attempt.
- Every table has its own change table, which is read on its own. The position of the job is therefore the place in each of them, by stream: `{"table:dbo.orders": {"lsn": "0x..."}, ...}`. A table that was read further than another one does not move the place of the other.
- With selected streams, the tables selected with the sync mode `streaming` are streamed. Without, every table the connector syncs is, and each needs a capture instance.
- A position that is older than the change table, and a table whose capture instance was removed, need a full sync.
- Advanced sync rules are not supported by streaming syncs.

## How the job is stored

The framework reads and writes the streaming job through one interface with two implementations, `connectors/protocol/streaming_store.py`.

| | Connector API | Bridge |
| --- | --- | --- |
| Used when | Elasticsearch has the fixed-id job, its restart, a read that says whether the lease has ended and the job level checkpoint with a lease that Elasticsearch enforces | It has not, as 8.19 and 9.x releases |
| Create | `PUT _connector/{connector_id}/_streaming_job`, which answers with `created` | Index with `op_type=create` and the fixed id. A 409 means the job exists. If the jobs index is missing, `.elastic-connectors-sync-jobs-v1` is created first, so its index template applies |
| Read | `GET _connector/_sync_job/{id}`, with `_seq_no`, `_primary_term` and `_lease_expired` | Multi-get by id, with `_seq_no` and `_primary_term` |
| Every write | `PUT _connector/_sync_job/{id}/_checkpoint` with `worker_id`, `write_epoch` and, after the first write, `if_seq_no` and `if_primary_term` | A scripted update with `if_seq_no` and `if_primary_term` |
| Who may write | Elasticsearch compares `worker_id` and `write_epoch` with the stored ones: the same worker may write, another one only with a higher epoch. A refused worker gets a 409 `status_exception`, a document that changed a 409 `version_conflict_engine_exception` | The script does the same: a worker has to be the one the document names with the epoch of its claim, anyone else needs a higher epoch |
| Lease | The worker sends `lease_duration`. Elasticsearch sets `last_seen` and `lease_expires_at` from its own clock, returns them, and refuses another worker with a 409 while the job runs and the lease has not ended, whether or not the write is a claim. A worker that waits to take a job over reads `_lease_expired`, so the clock of its host is not used | `last_seen` and `lease_expires_at` are set by the script from the clock of Elasticsearch, and the script refuses a claim while the lease runs |
| Back to `pending`, new copy of the connector | `POST _connector/{connector_id}/_streaming_job/_restart`, which also starts the new generation. A claim calls it after Elasticsearch accepted the worker. While streaming is off it refreshes the copy and leaves the status | The same scripted update |
| Clearing a field | A `null` removes `position`, `checkpointed_at`, `error`, `release_at` and `dead_letter_error`. A `null` in another field is left out of the request, the endpoint answers 400 to it |
| Rejected documents | `rejected_document_count` and `rejected_documents` are part of the checkpoint that saves the position, so Elasticsearch stores both or neither. It takes at most 100 entries of at most 8192 bytes each and answers 400 to more. The dead letter counts, data stream and error of the job are part of the same checkpoint |
| Not stored | `generation` as the framework counts it: Elasticsearch counts it at a restart | Everything is stored |

Every writer of the job has a `worker_id` and takes a higher `write_epoch` than the one before: a worker at its claim, the scheduler (`scheduler`) when it moves a job no worker holds.

The service asks once per connection which one applies and uses it for every job: `GET _capabilities` for `PUT /_connector/c/_streaming_job` (`streaming_job`), `POST /_connector/c/_streaming_job/_restart` (`streaming_job`), `GET /_connector/_sync_job/j` (`seq_no,lease_expired`) and `PUT /_connector/_sync_job/j/_checkpoint` (`streaming_job_checkpoint,if_seq_no,lease_duration,null_clears,job_fields,event,rejected_documents`). An answer of 400, 403, 404, 405 or 410, which is what Serverless gives, means the endpoints are not there. The unit tests of the job run against both. The endpoints the unit tests use are an emulation in `tests/test_checkpointing.py` that follows the Elasticsearch prototype: the fields it takes, the nulls, the lease, both kinds of 409, the size bounds and the status changes it allows.

### What the connector API store guarantees

Checked against the Elasticsearch prototype on 19 December 2026, see [cdc/endpoint-store-test-report.md](cdc/endpoint-store-test-report.md).

- **One writer of the job.** Every write names a worker and the write epoch of its claim. Elasticsearch refuses a worker that is not the one the job names, and refuses any other worker while the job runs and its lease has not ended. Of two workers that take an ended lease at the same moment one gets a version conflict, because both writes carry the sequence number they read.
- **The lease runs on the clock of Elasticsearch.** A worker sends how long its lease is, never when it ends. Elasticsearch sets the end, compares it with its own clock when another worker asks for the job, and tells a waiting service whether it has ended (`_lease_expired`). A service whose clock is five minutes ahead or behind takes a job over when a service with a right clock would. The write fence of a worker measures the time since the moment before its report on its own host, so nothing compares the clock of one machine with the clock of another.
- **A worker that lost the job saves nothing.** A worker that was frozen past its lease and wakes up gets a 409 for its position, its report and its end status, and stops without writing the job.
- **Position and rejected documents are one write.** `rejected_document_count`, the last 100 `rejected_documents` and the dead letter counts are in the request that saves the position. Elasticsearch stores all of it or nothing, and a worker that starts after a restart reads the count and the record back.
- **Fields are removed with a null.** `position`, `checkpointed_at`, `error`, `release_at` and `dead_letter_error`.

What the store does not guarantee:

- A claim that also brings the copy of the connector up to date is two requests: the checkpoint that takes the job, then the restart. A service that dies in between leaves a claimed job with the copy it had, and the next comparison with the connector finds the difference again.
- `generation` is counted by Elasticsearch at every restart, so its numbers can differ from the ones the bridge writes. It only goes up in both.
- `release_at` and `restart.next_attempt_at` are deadlines the services set and compare on their own clocks, with both stores.
- With the bridge a service that waits to take a job over still compares `lease_expires_at` with its own clock before it tries. Elasticsearch refuses a claim that comes early, and a service whose clock is behind tries late.
- On a cluster of several nodes the lease is set and compared with the clock of one node, the one with the primary of the sync jobs index: the prototype of the endpoints runs the checkpoint and the read of a job there. When the primary moves to a node with another clock, a running lease is compared with that clock once. Before that change the node that received the request decided, and a node clock that was a minute ahead took a job from a live worker, see [the test report](cdc/endpoint-store-test-report.md#node-clocks).
