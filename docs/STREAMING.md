# Streaming syncs

A streaming sync is a sync job that does not end. It applies the changes of the source as they happen and saves its position through the [checkpoint contract](CHECKPOINTS.md). This is a proof of concept, implemented for MongoDB change streams, PostgreSQL logical replication, SQL Server change data capture and the MySQL binary log.

[cdc/README.md](cdc/README.md) has the contract for sources in full: what they yield, how they learn which positions are saved, and how what they leave on the backend is cleaned up. [cdc/postgresql.md](cdc/postgresql.md) describes PostgreSQL. [cdc/operations.md](cdc/operations.md) describes what keeps a worker that lost its job from writing, what happens to documents Elasticsearch rejects, the lag and health a job reports, and the settings.

## Job type

`streaming` is a fourth job type, run by the `sync_streaming` service.

- The job stays `in_progress`. It reports every 10 seconds, so it is not idle.
- Service shutdown or a waiting content sync suspends it. A canceled job ends as `canceled`, a failed one as `error`. It never completes.
- A job that stopped reporting for `service.streaming_takeover_timeout` (60 seconds) lost its worker. The next service that polls takes it over, unless it is the service that still runs the job: a job also stops reporting while Elasticsearch does not answer. The idle job cleanup leaves streaming jobs alone.
- One worker runs a job. A worker claims a job with the sequence number it read it with and stores a `worker_id` on it, so of several services that find the same job one gets it. A worker that finds another `worker_id` on its job stops without writing positions or job state.
- A worker that lost its job does not write to the index either: it only starts a bulk request while its last report is less than half the takeover timeout old, its documents carry the write epoch of its claim as their version, and positions are only saved for the epoch that is registered on the connector. See [Write-path fencing](cdc/operations.md#write-path-fencing).
- A document Elasticsearch rejects is skipped and recorded on the job, see [Rejected documents](cdc/operations.md#rejected-documents).
- The job writes its lag and health to `sync_health` on the job and the connector, see [Lag and health](cdc/operations.md#lag-and-health).
- One streaming job runs per connector. A job that finds an earlier active streaming job of its connector ends as `canceled`.
- A job follows the connector's settings, see [Changed settings](#changed-settings).
- It does not change `last_sync_status` and the other `last_sync_*` fields of the connector.
- It never deletes documents that the source did not report as deleted.

Start one with `POST _connector/_sync_job {"id": "<connector id>", "job_type": "streaming", "trigger_method": "on_demand"}`. An Elasticsearch without the job type rejects this, see below.

With `scheduling.streaming.enabled: true` on the connector document, the scheduler creates a streaming job whenever the connector has none, no content sync is waiting or running and a position is stored. The last content sync does not have to be completed: a full sync that fails leaves the positions of the last completed one in place. If the connector has selected streams, the position has to be that of a stream selected with the sync mode `streaming`. Disable the flag before canceling a job, otherwise the scheduler starts a new one. After a failed job the scheduler waits 15 seconds, doubled for every streaming job of the connector that failed in the last hour, up to 15 minutes.

## Decided changes

Decided on 16 December 2026. The code on this branch does not do this yet.

- **One job per connector with a fixed id.** The streaming job is the document `<connector_id>-streaming` in the sync jobs index, for the life of the connector. It is created with `op_type=create`, so Elasticsearch refuses a second one.
- **One position, on the job.** The job has one `position` for its reader. Each stream entry holds its selection hash, whether its first snapshot is done, the position of that snapshot, its status and its counters. Streaming checkpoints no longer write the connector document. Full and incremental syncs keep their position in `sync_cursor` on the connector.
- **Lease and write epoch on the same document.** Claim, heartbeat and checkpoint are one write guarded by `if_seq_no` and `if_primary_term`. A worker that lost the lease can't save a position.
- **Restartable.** For a streaming job `error` and `canceled` go back to `pending`. The restart delay is stored on the job, so it survives a service restart. `generation` counts the restarts.
- **Changed settings.** The job is not canceled and created again. Its snapshot of the connector is refreshed, `generation` goes up and the reader restarts. Only a stream whose selection changed is read again.
- **History.** The job keeps its last 20 status changes with their reason.
- **Deletion.** Deleting the streaming job through the job API is refused unless forced. A missing document is created again with no position.
- **Stopping.** See [Operating streaming syncs](cdc/operations.md#decided-changes).
- **Through the connector API.** The streaming job, its checkpoints, the stream selection and the positions of full and incremental syncs are read and written through `_connector` endpoints, which are extended for it. Every change to the API is additive, so an older service and an older Kibana keep working. Direct writes to `.elastic-connectors*` remain only as a bridge for an Elasticsearch that does not have the endpoints, see [Elasticsearch without the job type](#elasticsearch-without-the-job-type).

## Changed settings

A running job checks the connector every 5 seconds and ends when a setting it works with changed. Its last acknowledged positions are saved first.

| Changed | The job | Continues as |
| --- | --- | --- |
| Configuration, sync rules or pipeline | ends as `canceled`, because a job works with the copy of them it was created with | a new job: the scheduler creates it when `scheduling.streaming.enabled` is set, otherwise the worker creates one for a job that was started on demand |
| Selected streams | is suspended, because the selection is read from the connector when a job starts | the same job, resumed by the next service that polls |
| Connector deleted | ends as `error` and releases what streaming left on the backend | nothing |

A pending or suspended job whose configuration, sync rules or pipeline are outdated is canceled when a service picks it up.

A changed setting that changes document ids needs a full sync before the stream can continue. The SQL sources then fail the new job with `StreamingResyncRequired`, see [cdc/document-ids.md](cdc/document-ids.md#changing-it).

## Positions

The position of each stream is a checkpoint in `sync_cursor.checkpoint.streams` on the connector, saved at most every `elasticsearch.bulk.checkpoint.interval` seconds and when the job stops. Only positions whose operations all have a final outcome in Elasticsearch are saved, so a restarted job repeats operations and never skips one. Repeating is harmless: operations on one id are applied in order and deleting a missing document is not an error. A position past a rejected document is saved after the job document has the record of that document.

If Elasticsearch has `PUT _connector/_sync_job/{id}/_checkpoint`, each saved position is also written to the job as `streams.<stream>` with `status`, `error`, `indexed_document_count`, `deleted_document_count` and `rejected_document_count`. The counts are operations the source emitted for the stream, including repeated ones.

## Streaming and full syncs

They never write at the same time:

1. A full sync stores a position when it completes. A source that only notes where it started (the SQL sources, MongoDB when streaming is not in use) stores that, and streaming repeats every change made during the full sync. A source can also read its changes while it reads the snapshot and yield them from `get_docs` with their operation, see below. MongoDB does when streaming is in use, and streaming continues where the full sync stopped reading.
2. A streaming job stops at its next checkpoint when a full or incremental job is waiting, and is not started while one is waiting or running. All its writes have an outcome before it is suspended. A source that yields no checkpoint within 30 seconds, for example because it waits in a read or is inside a long transaction, is interrupted: the job is suspended at its last acknowledged position and repeats what came after it.
3. A full or incremental sync does not start while a streaming job of the connector is running.
4. A streaming job that finds other positions on the connector than the ones it saved stops without saving.

A document can be stale, missing or back in the index while the changes made during a full sync are repeated. It is correct once the stream caught up.

A streaming sync needs a full sync first. When its position can't be continued, the source raises `StreamingResyncRequired` for one or several streams: the job fails, their positions are removed and the next completed full sync stores new ones. A position belongs to the index it was stored for: on another index, or one that was deleted and created again, a streaming sync gets no position and fails the same way, see [Destination index](CHECKPOINTS.md#destination-index).

After every save the source is told which positions are stored (`checkpoints_saved`), so it can let the backend discard older history. When streaming is turned off or the connector is deleted while a job runs, the source is asked to remove what it left on the backend (`release_streaming_resources`).

## Implementing a source

```python
class MyDataSource(BaseDataSource):
    checkpointing_enabled = True
    streaming_sync_enabled = True

    async def get_docs(self, filtering=None):
        position = await self.current_position()
        async for row in self.rows():
            yield {"_id": row.id, STREAM_FIELD: "table", **row.fields}, None
        yield Checkpoint("table", position, complete=True)

    async def get_docs_streaming(self, filtering=None):
        checkpoint = self.checkpoint("table")
        if checkpoint is None or checkpoint.state is None:
            raise StreamingResyncRequired("table", "no position")
        async for batch, position in self.changes(after=checkpoint.state):
            for change in batch:
                operation = OP_DELETE if change.deleted else OP_INDEX
                yield {"_id": change.id, STREAM_FIELD: "table", **change.fields}, None, operation
            yield Checkpoint("table", position, complete=True)
```

- Read the position before the first row of a full sync.
- A full sync may yield changes it read next to the snapshot as `(doc, None, operation)`, like a streaming sync. Yield a change only when every row that was read before the change happened is already yielded, and store the position after the last change you yielded. A document that such a change makes stop matching the basic rules is deleted.
- Use the same `_id` as the full sync.
- Yield a checkpoint every few seconds, also when nothing changed. Operations are sent to Elasticsearch when a checkpoint follows them, and a job that makes way for a content sync stops at a checkpoint.
- Set `source_time` on the checkpoints: the commit time of the last change before it, or the time of the backend when nothing is left to read. The lag of the job is computed from it, see [the contract](cdc/operations.md#the-contract-for-a-source).
- Expect to be cancelled anywhere: the generator is closed when the job is suspended, canceled or its settings changed, and after 30 seconds without a checkpoint when a content sync waits. Do not block the event loop in a read.
- Yield `StreamTruncated(stream)` when the source emptied a stream. Every document of the stream is deleted, in order with the operations around it.
- `features.streaming_sync.enabled` is `true` on the connector document of such a source.

## MongoDB

- Needs a replica set or sharded cluster. On a standalone server full syncs work as before and store no position.
- The stream is `<database>.<collection>`. A streaming sync stores `{"resume_token": {...}}`. So does a full sync when streaming is in use: it reads the change stream between the chunks of its read. Otherwise a full sync stores `{"cluster_time": [seconds, increment]}`, the time it started at.
- A full sync is read in `_id` order and resumable. One that reads the change stream needs an oplog that covers the time between two saved positions. One that does not keeps the position of its first attempt and stores none when that position leaves the oplog before it ends.
- Inserts, updates and replaces index the current document (`updateLookup`), deletes delete it.
- Dropping or renaming the collection, and a resume token that is no longer in the oplog, need a full sync.
- Advanced sync rules are not supported by streaming syncs. A full sync with advanced rules stores no position.
- Design, server requirements, failure modes and limits: [cdc/mongodb.md](cdc/mongodb.md).

## Microsoft SQL Server

- Needs change data capture for the database and a capture instance for every streamed table, and SQL Server Agent running. See [the design](cdc/mssql.md).
- A table is the stream `table:<schema>.<table>`. A full sync adds `{"cdc": {"lsn": "0x..."}}` to the state of a table that has a capture instance, a streaming sync moves it.
- With selected streams, the tables selected with the sync mode `streaming` are streamed. Without, every table the connector syncs is, and each needs a capture instance.
- A position that is older than the change table, and a table whose capture instance was removed, need a full sync.
- Advanced sync rules are not supported by streaming syncs.

## Elasticsearch without the job type

`POST _connector/_sync_job` rejects `streaming` with a 400. The scheduler then writes the job document directly, and stream state is only stored on the connector. Fencing, the record of rejected documents and `sync_health` work the same: they are scripted and partial updates of the job and connector documents.
