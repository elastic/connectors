# Sync checkpoints

A data source can save its progress during a sync. If the sync is interrupted, the next one continues from the last saved checkpoint. Sources that don't opt in sync as before.

## Opting in

Set `checkpointing_enabled = True` on the data source and yield `Checkpoint` objects between documents:

```python
from connectors_sdk.source import STREAM_FIELD, BaseDataSource, Checkpoint


class MyDataSource(BaseDataSource):
    checkpointing_enabled = True

    async def get_docs(self, filtering=None):
        for table in await self.tables():
            checkpoint = self.checkpoint(table)
            if checkpoint is not None and checkpoint.complete:
                continue

            last_key = checkpoint.state["key"] if checkpoint else None
            async for page in self.pages(table, after=last_key):
                for row in page:
                    yield {"_id": row.id, STREAM_FIELD: table, **row.fields}, None
                last_key = page[-1].key
                yield Checkpoint(table, {"key": last_key})

            yield Checkpoint(table, {"key": last_key}, complete=True)
```

- `Checkpoint(stream, state, complete=False)`: `stream` names an independent part of the source, such as a table. `state` is any JSON value from which the source can continue that stream. `complete=True` says the stream was enumerated to its end.
- `self.checkpoint(stream)` returns the last acknowledged checkpoint of a stream or `None`. A full sync gets the checkpoints of the interrupted full sync it resumes, so it gets none when it starts from scratch. An incremental sync gets the checkpoints of the last sync, full or incremental.
- Set `STREAM_FIELD` (`_sync_stream`) on every document to the stream it belongs to, in full and incremental syncs. Documents without it are only deleted when every stream is complete.
- An incremental sync must implement `get_docs_incrementally` and yields checkpoints the same way.
- `self._sync_cursor` still works and is written when a sync completes.

A checkpoint covers everything yielded before it, in all streams. Yield one per page, not per document.

## Acknowledgement

Bulk requests run concurrently, so a later request can finish before an earlier one. A checkpoint is acknowledged when every operation yielded before it has a final outcome in Elasticsearch: it was applied, or it was rejected and counted. Only acknowledged checkpoints are saved.

Checkpoints are saved to the connector's `sync_cursor` during the sync and when it ends, whatever its outcome. `elasticsearch.bulk.checkpoint.interval` (30 seconds) is the minimum time between two saves, and a save happens earlier once `elasticsearch.bulk.checkpoint.max_docs` (50000) documents were acknowledged since the last one.

Operations on the same document id are applied in the order they were yielded. This holds for all sources.

## Full syncs

A full sync of a checkpointing source is a snapshot. It writes every document it reads and stamps it with the snapshot id in `_sync_snapshot`. It does not load the ids of the index into memory.

The next full sync resumes an unfinished snapshot when the job has the same configuration, sync rules and pipeline settings, and writes to the same [destination index](#destination-index). Otherwise it starts a new snapshot and rewrites everything. Set `elasticsearch.bulk.checkpoint.resume: false` to always start a new one, for example after changing the ingest pipeline itself.

Documents written by an incremental sync while a snapshot is unfinished get its snapshot id too. Without an unfinished snapshot an incremental sync sets `_sync_snapshot` to `none`, so every document a checkpointing source writes has the field.

## Destination index

Checkpoints belong to the index they were saved for. They are stored with the connector's index name and the UUID of the index, which Elasticsearch changes when an index is deleted and created again. A sync whose index has another name or UUID drops the stored checkpoints and the unfinished snapshot:

- a full sync starts a new snapshot and reads everything,
- an incremental sync gets no checkpoints, so `self.checkpoint(stream)` returns `None` for every stream, as in the first sync of a connector.

If the index name is an alias, the UUIDs of all its indices count, so pointing the alias to another index or adding an index to it drops the checkpoints. The same goes for the backing indices of a data stream, which change on every rollover.

A sync that creates the index saves its checkpoints for the index it created. If Elasticsearch returns no UUID for an index, checkpoints are never reused.

The index is looked up when a sync starts. If it is replaced while a sync runs, that sync does not notice and the next one drops the checkpoints.

Only checkpoints are bound to the index. What a source keeps in `self._sync_cursor` is passed on as before.

## Deleting documents

When `get_docs` returns, the sync deletes the documents whose `_sync_snapshot` holds another value than the snapshot id:

- in the whole index if every checkpointed stream is complete,
- otherwise only in the complete streams.

A sync that completed no stream deletes nothing and logs that. This includes a sync with no tables selected: deselecting everything does not empty the index.

Documents without `_sync_snapshot` are never deleted. These are documents written before the field existed and documents an ingest pipeline removed it from. The sync logs how many there are once, as a warning, before it deletes. Delete them by hand with a query on `must_not: exists: _sync_snapshot` once the pipeline keeps the field and a full sync has rewritten the current documents.

The marker fields are `_sync_snapshot` and `_sync_stream`. An ingest pipeline has to keep both: a document without `_sync_snapshot` is never deleted by a full sync, and one without `_sync_stream` is only deleted by a full sync that completed every stream.

Returning from `get_docs` therefore means that everything was enumerated, except for the streams whose last checkpoint is not complete. Raise if the source could not be read.

Nothing is deleted when the sync fails or is interrupted. The resumed sync deletes once it finishes, and documents read before the interruption are safe because they have the snapshot id.

Documents that are deleted in the source while a snapshot runs can stay in the index until the next full sync.

## Rejected writes

If Elasticsearch finally rejects a write, and the sync stays below the `error_monitor` thresholds, the checkpoint moves past it. One bad document can't block a sync forever, but an incremental sync does not try it again until it changes or a full sync runs. The rejection is logged and counted in `bulk_item_responses.result_errors`.

The previous copy of that document is never deleted by the snapshot. The same goes for documents that were dropped for their size, dropped by the ingest pipeline or whose download failed. Their ids are stored with the snapshot. Above 10000 ids, or when no document in the index has the snapshot id although documents were written, the snapshot deletes nothing.

## Stored state

Everything is stored under the `checkpoint` key of `sync_cursor`. See [checkpoints.py](../app/connectors_service/connectors/checkpoints.py).
