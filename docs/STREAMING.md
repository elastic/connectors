# Streaming syncs

A streaming sync is a sync job that does not end. It applies the changes of the source as they happen and saves its position through the [checkpoint contract](CHECKPOINTS.md). This is a proof of concept, implemented for MongoDB change streams.

## Job type

`streaming` is a fourth job type, run by the `sync_streaming` service.

- The job stays `in_progress`. It reports every 10 seconds, so it is not idle.
- Service shutdown or a waiting content sync suspends it. A canceled job ends as `canceled`, a failed one as `error`. It never completes.
- A job that stopped reporting for 60 seconds lost its worker. The next service that polls takes it over. The idle job cleanup leaves streaming jobs alone.
- One worker runs a job. A worker claims a job with the sequence number it read it with and stores a `worker_id` on it, so of several services that find the same job one gets it. A worker that finds another `worker_id` on its job stops without writing positions or job state.
- One streaming job runs per connector. A job that finds an earlier active streaming job of its connector ends as `canceled`.
- A job uses the configuration, sync rules and pipeline it was created with. When they differ from the connector's, the job ends as `canceled` and the next job uses the new ones.
- It does not change `last_sync_status` and the other `last_sync_*` fields of the connector.
- It never deletes documents that the source did not report as deleted.

Start one with `POST _connector/_sync_job {"id": "<connector id>", "job_type": "streaming", "trigger_method": "on_demand"}`. An Elasticsearch without the job type rejects this, see below.

With `scheduling.streaming.enabled: true` on the connector document, the scheduler creates a streaming job whenever the connector has none, its last content sync completed and a position is stored. If the connector has selected streams, one of them has to be selected with the sync mode `streaming`. Disable the flag before canceling a job, otherwise the scheduler starts a new one. After a failed job the scheduler waits 15 seconds, doubled for every streaming job of the connector that failed in the last hour, up to 15 minutes.

## Positions

The position of each stream is a checkpoint in `sync_cursor.checkpoint.streams` on the connector, saved at most every `elasticsearch.bulk.checkpoint.interval` seconds and when the job stops. Only positions whose operations all have a final outcome in Elasticsearch are saved, so a restarted job repeats operations and never skips one. Repeating is harmless: operations on one id are applied in order and deleting a missing document is not an error.

If Elasticsearch has `PUT _connector/_sync_job/{id}/_checkpoint`, each saved position is also written to the job as `streams.<stream>` with `status`, `error`, `indexed_document_count`, `deleted_document_count` and `rejected_document_count`. The counts are operations the source emitted for the stream, including repeated ones.

## Streaming and full syncs

They never write at the same time:

1. A full sync stores the position it started at when it completes. Streaming continues from there, so it repeats every change made during the full sync.
2. A streaming job stops at its next checkpoint when a full or incremental job is waiting, and is not started while one is waiting or running. All its writes have an outcome before it is suspended.
3. A full or incremental sync does not start while a streaming job of the connector is running.
4. A streaming job that finds other positions on the connector than the ones it saved stops without saving.

A document can be stale, missing or back in the index while the changes made during a full sync are repeated. It is correct once the stream caught up.

A streaming sync needs a full sync first. When its position can't be continued, the source raises `StreamingResyncRequired`: the job fails, the position is removed and the next completed full sync stores a new one.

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
- Use the same `_id` as the full sync.
- Yield a checkpoint every few seconds, also when nothing changed. Operations are sent to Elasticsearch when a checkpoint follows them, and the job can only stop at a checkpoint.
- `features.streaming_sync.enabled` is `true` on the connector document of such a source.

## MongoDB

- Needs a replica set or sharded cluster. On a standalone server full syncs work as before and store no position.
- The stream is `<database>.<collection>`. A full sync stores `{"cluster_time": [seconds, increment]}`, a streaming sync `{"resume_token": {...}}`.
- Inserts, updates and replaces index the current document (`updateLookup`), deletes delete it.
- Dropping or renaming the collection, and a resume token that is no longer in the oplog, need a full sync.
- Advanced sync rules are not supported by streaming syncs. A full sync with advanced rules stores no position.
- Design, server requirements, failure modes and limits: [cdc/mongodb.md](cdc/mongodb.md).

## Elasticsearch without the job type

`POST _connector/_sync_job` rejects `streaming` with a 400. The scheduler then writes the job document directly, and stream state is only stored on the connector.
