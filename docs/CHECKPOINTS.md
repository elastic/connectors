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
- `self.synced_streams()` returns the checkpoints of the last sync by stream. A full sync uses it to decide about a stream it no longer reads: a complete checkpoint has its documents deleted, an incomplete one keeps them. This also holds when the sync reads no stream at all, for example with an [empty stream selection](DISCOVERY.md#connector-document): the SQL sources then delete the documents of every stream.
- `self._sync_cursor` still works and is written when a sync completes.
- Raise `SnapshotRestartRequired` from `get_docs` when an interrupted full sync can't be continued. The job fails, nothing is deleted, and the next full sync starts a new snapshot.
- `can_continue_full_sync()` is asked before a full sync continues an interrupted one. A source returns `False` when what it read before the interruption can no longer be completed into a consistent copy. The full sync then starts over with a new snapshot.
- `get_docs` may also yield `(doc, None, operation)` with `index` or `delete` for a change the source read next to the snapshot, for example from a change stream it follows while it reads. Such a document is written or deleted like in an incremental sync, an indexed one belongs to the snapshot, and one that stopped matching the basic rules is deleted. The source has to yield every row it read before the change happened first.

A checkpoint covers everything yielded before it, in all streams. Yield one per page, not per document.

## Acknowledgement

Bulk requests run concurrently, so a later request can finish before an earlier one. A checkpoint is acknowledged when every operation yielded before it has a final outcome in Elasticsearch: it was applied, or it was rejected and counted. Only acknowledged checkpoints are saved.

Checkpoints are saved to the connector's `sync_cursor` during the sync and when it ends, whatever its outcome. `elasticsearch.bulk.checkpoint.interval` (30 seconds) is the minimum time between two saves, and a save happens earlier once `elasticsearch.bulk.checkpoint.max_docs` (50000) documents were acknowledged since the last one.

Operations on the same document id are applied in the order they were yielded. This holds for all sources.

## Full syncs

A full sync of a checkpointing source is a snapshot. It writes every document it reads and stamps it with the snapshot id in `_sync_snapshot`. It does not load the ids of the index into memory.

The next full sync resumes an unfinished snapshot when the job has the same configuration, sync rules and pipeline settings, and writes to the same [destination index](#destination-index). Otherwise it starts a new snapshot and rewrites everything. Set `elasticsearch.bulk.checkpoint.resume: false` to always start a new one, for example after changing the ingest pipeline itself.

Documents written by an incremental sync while a snapshot is unfinished get its snapshot id too. Without an unfinished snapshot an incremental or streaming sync sets `_sync_snapshot` to `none`, so every document a checkpointing source writes has the field. A streaming job that takes the snapshot of a stream itself stamps the documents of that stream with the marker of that snapshot instead, and deletes at its end the documents of the stream that still carry a marker from before it ([STREAMING.md](STREAMING.md#snapshots-the-streaming-job-takes)). It takes none while a full sync is unfinished.

## Destination index

Checkpoints belong to the index they were saved for. They are stored with the connector's index name and the UUID of the index, which Elasticsearch changes when an index is deleted and created again. A sync whose index has another name or UUID drops the stored checkpoints and the unfinished snapshot:

- a full sync starts a new snapshot and reads everything,
- an incremental sync gets no checkpoints, so `self.checkpoint(stream)` returns `None` for every stream, as in the first sync of a connector.

`self.synced_streams()` is empty in both, because the index has no documents of an earlier sync. The id of the last completed full sync is dropped with the checkpoints, so a streaming job takes no snapshots from the cursor until a full sync completed on the new index.

The position of a streaming sync is not in `sync_cursor`. It is on the streaming job document `<connector id>-streaming`, and every stream entry there names the destination of the full sync it starts from in `start_position.destination`. A streaming job that is claimed for an index with another destination fails once with "Run a full sync": its `position` is cleared and its streams go back to `snapshot: pending`, and it is not started again until a full sync completed on the new index. See [Another index](STREAMING.md#another-index).

If the index name is an alias, the UUIDs of all its indices count, so pointing the alias to another index or adding an index to it drops the checkpoints. The same goes for the backing indices of a data stream, which change on every rollover.

A sync that creates the index saves its checkpoints for the index it created. If Elasticsearch returns no UUID for an index, as Serverless does, the destination is the index name alone and checkpoints are never reused: every full sync starts a new snapshot and an incremental sync gets no checkpoints. A streaming sync does continue on such an index, see [Another index](STREAMING.md#another-index). A sync that may not read the index fails before it loads the checkpoints and leaves them as they are.

The index is looked up when a sync starts, and when a streaming job is claimed. If it is replaced while a sync runs, that sync does not notice and the next one drops the checkpoints.

The destination is part of the checkpoint state, so it is saved with the write that saves the checkpoints. A worker that lost its job can't change it, see [Jobs that lost their worker](#jobs-that-lost-their-worker).

Only checkpoints and the streaming position are bound to the index. What a source keeps in `self._sync_cursor` is passed on as before. What streaming left on the backend, such as a replication slot, stays until the full sync on the new index and the streaming sync after it replace it, or until streaming is turned off.

## Deleting documents

When `get_docs` returns, the sync deletes the documents whose `_sync_snapshot` holds another value than the snapshot id:

- in the whole index if every checkpointed stream is complete,
- otherwise only in the complete streams.

A sync that completed no stream deletes nothing and logs that, for example a first sync that selects no table.

Documents without `_sync_snapshot` are never deleted. These are documents written before the field existed and documents an ingest pipeline removed it from. The sync logs how many there are once, as a warning, before it deletes. Delete them by hand with a query on `must_not: exists: _sync_snapshot` once the pipeline keeps the field and a full sync has rewritten the current documents.

The marker fields are `_sync_snapshot` and `_sync_stream`. An ingest pipeline has to keep both: a document without `_sync_snapshot` is never deleted by a full sync, and one without `_sync_stream` is only deleted by a full sync that completed every stream.

Returning from `get_docs` therefore means that everything was enumerated, except for the streams whose last checkpoint is not complete. Raise if the source could not be read.

Nothing is deleted when the sync fails or is interrupted. The resumed sync deletes once it finishes, and documents read before the interruption are safe because they have the snapshot id.

A sync that completes saves its final cursor, which ends the snapshot, before its job is marked as completed. A service that stops in between leaves a job that is still in progress and is failed by the job cleanup, and the next full sync starts a new snapshot.

Documents that are deleted in the source while a snapshot runs can stay in the index until the next full sync. The same goes for a row that changes after it was read, also in the time between an interruption and the sync that continues: a continued sync does not read it again. An incremental or streaming sync picks the change up, the next full sync otherwise.

An incremental sync deletes one kind of document: when the source yields a document that the basic sync rules exclude, the copy that was indexed before it stopped matching is deleted by id.

## Rejected writes

If Elasticsearch rejects a document, the sync skips it and the checkpoint moves past it. Bad documents can't block a sync forever, but an incremental sync does not try one again until it changes or a full sync runs. The rejection is logged, counted in `bulk_item_responses.result_errors` and recorded on the sync job in `rejected_documents`, and the checkpoint is saved after that record. The sync fails when more than `error_monitor.max_total_errors` operations were rejected within `error_monitor.error_window_seconds` and they are more than `error_monitor.max_error_rate` of its operations, when the index can't be written, and when operations still fail with a status other than 400 after the retries. Only a 400 counts as a rejected document. [cdc/operations.md](cdc/operations.md#rejected-documents) has the policy in full.

The previous copy of that document is never deleted by the snapshot. The same goes for documents that were dropped for their size, dropped by the ingest pipeline or whose download failed. Their ids are stored with the snapshot. Above 10000 ids, or when no document in the index has the snapshot id although documents were written, the snapshot deletes nothing.

## Jobs that lost their worker

A sync of a checkpointing source stores a `worker_id` on its job and reports with it. When the job cleanup failed the job, because it did not report for `service.idle_job_timeout` seconds, a worker that comes back stops: it starts no bulk request once its last report is half that time old, its writes carry a version that a later sync outranks, and it can no longer save checkpoints. [cdc/operations.md](cdc/operations.md#write-path-fencing) describes the mechanism, which streaming syncs share.

## Stored state

Everything is stored under the `checkpoint` key of `sync_cursor`. See [checkpoints.py](../app/connectors_service/connectors/checkpoints.py).

## PostgreSQL

Every table is a stream named `table:<schema>.<table>`. With advanced sync rules every query is a stream named `query:<hash of the rule>`.

### Full sync

A table is read in primary key order, `fetch_size` rows per statement, all statements of a table in one `REPEATABLE READ` transaction, so the table is read as it was at one moment ([cdc/postgresql.md](cdc/postgresql.md#tables-that-are-not-streamed)). Every 1000 rows a checkpoint saves the primary key of the last row as text. An interrupted full sync does not read complete tables again. A table it did not finish is read again from its start, in a new transaction: continued after the saved key, a row whose key moved from behind that key to in front of it while no sync ran would be in neither part, and its document would be deleted. A query of an advanced sync rule cannot be continued: it is complete or it is run again.

What a full sync does with the documents of a table:

| Table | Documents |
| --- | --- |
| Read to its end, also when it is empty | Those of rows that are gone are deleted |
| A read fails, for example a table named in `tables` that the user may not read | The sync fails and deletes nothing |
| Has no primary key | Kept if the table was synced before, with a warning on every sync. A table that never had one is skipped |
| `tables` is `*` and the user lost all privileges on the table, so `information_schema.tables` no longer lists it while `pg_class` does | Kept if the table was synced before, with a warning on every sync |
| `tables` is `*` and the user has no `SELECT` privilege on the whole table, only on some columns or only other privileges | Skipped with a warning. Kept if the table was synced before |
| Dropped, or removed from `tables` | Deleted |
| Query of an advanced sync rule that does not return its id columns, or whose tables have no primary key while the rule has no `id_columns` | The sync fails and deletes nothing. The error names the query and the columns |
| Query of an advanced sync rule that runs and returns no rows | Its documents are deleted |
| Two tables of the sync can give rows the same document id, and `deconflicted_ids` is off | The sync fails before it reads and deletes nothing ([cdc/document-ids.md](cdc/document-ids.md)) |

A table is read without the rows of tables that inherit from it (`FROM ONLY`), which are streams of their own.

Values the documents can't hold as they are:

| Value | Document |
| --- | --- |
| `interval` | ISO 8601 duration such as `P1DT2H3M4S`. The driver counts a month as 30 days |
| Range and multirange | Object with `gte` or `gt` and `lte` or `lt`, `{"empty": true}` for an empty range |
| Composite type | Object with the fields of the type |
| `NaN`, `Infinity` in `real`, `double precision` and `numeric` | null |
| Date and time values before year 1 or after year 9999, a `timestamptz` that passes year 9999 in UTC, the time `24:00` | null, with a warning. The driver can't decode them, and without this one such value fails every sync of its table |
| A value above "Largest column value" (`max_column_size`, 1 MiB) | Text is cut to that many characters, other types are null, with a warning that names table and key ([cdc/postgresql.md](cdc/postgresql.md#wide-rows)) |

Sessions of the connector use `DateStyle` ISO, also for the queries of advanced sync rules. Positions are stored as text and have to read the same whatever the role is set to.

While the documents of a table are kept, a full sync only deletes in the streams it read completely. Documents from before PostgreSQL saved checkpoints have no `_sync_snapshot` and are [never deleted by a full sync](#deleting-documents). To delete kept documents, drop the table or list the tables to sync in `tables`.

### Incremental sync

| Field | Default | Meaning |
| --- | --- | --- |
| `cursor_column` | empty | Column that increases whenever a row is inserted or updated, such as `updated_at` or an id from a sequence. Used for every table that has it |
| `table_cursor_columns` | empty | `table:column` entries, separated by commas, for tables whose cursor column has another name |
| `cursor_overlap` | 300 | How far below the last synced cursor value an incremental sync starts. Seconds for date and time columns, units of the column for numeric columns, ignored for other types |

A table is read with `WHERE (cursor, key) > (last cursor, last key) ORDER BY cursor, key LIMIT fetch_size` and checkpoints the cursor value and primary key of the last row. Rows that share a cursor value are neither skipped nor read twice. An index on the cursor column and the primary key avoids scanning the table.

A full sync saves the highest cursor value of a table that later rows can pass, before it reads the table. The first incremental sync starts at that value, so it sees the rows that changed while the full sync ran.

Late commits: a transaction can commit a cursor value that is lower than a value an earlier sync already read. With `cursor_overlap` every incremental sync starts that far below the highest value it read. A row is found if it commits while its cursor value is less than `cursor_overlap` below the highest synced value of its table. For a column that is set from the clock this means within `cursor_overlap` seconds after the value was set. Transactions that stay open longer are found by the next full sync. The cost: the rows inside the overlap are read and indexed again by every incremental sync, and with `cursor_overlap: 0` nothing is read twice.

An incremental sync does not see:

- deleted rows, the next full sync deletes their documents
- rows whose cursor column is `NULL` or did not change with the row
- changes below a `timestamp` or `date` cursor value that is in the future and at most 14 hours ahead of UTC, until the clock of the writers has passed it, see below
- tables without a primary key or without a cursor column, which are skipped with a log message
- advanced sync rules, an incremental sync with advanced rules reads nothing

A cursor value that is saved must be one that later rows pass. A value of a `timestamptz` column is saved if it is at most `now()`. A value of a `timestamp` or `date` column is saved if it is at most the wall clock 14 hours ahead of UTC, because without a time zone the values can be the local time of any place. `NaN` and `Infinity` of a `real`, `double precision` or `numeric` column are never saved. The saved value is the highest one below these limits, in full and incremental syncs. Without this, one row from a clock that runs fast, or with `infinity`, hides every later change of its table.

| Cursor value of a row | Saved as cursor | The row |
| --- | --- | --- |
| `infinity` or a date above the limit | Never | Indexed by the full sync, read and indexed again by every incremental sync until the limit has passed it |
| `NaN`, `Infinity` | Never | Read and indexed again by every incremental sync |
| `-infinity`, `-Infinity` | While the table has no higher value | Indexed by the full sync. A row that gets the value later is not seen by incremental syncs, like every row whose cursor value goes down |
| `NULL` | Never | Indexed by the full sync, not seen by incremental syncs |

A cursor value after year 9999 fails every incremental sync of its table with `date value out of range`. A full sync indexes the value as null.

A table without a saved position for its cursor column is read completely in cursor order. This applies to a new table and after the cursor column was changed.

## MongoDB

The collection is one stream named `<database>.<collection>`. A full sync reads it in `_id` order and checkpoints `{"cluster_time": ..., "after": "<_id as canonical Extended JSON>", "read": <documents>}` every 1000 documents. An interrupted full sync continues after `after`, with the `cluster_time` of its first attempt. Queries of advanced rules with a filter and pipelines are run again from the start. See [cdc/mongodb.md](cdc/mongodb.md#full-sync).

## MySQL, Microsoft SQL Server and Oracle

Proof of concept. These sources sync like PostgreSQL: the same streams, checkpoint state, full sync table and incremental sync fields. The shared code is in [sql_source.py](../app/connectors_service/connectors/sources/shared/database/sql_source.py), a source adds the SQL of its dialect. What differs:

| | MySQL | Microsoft SQL Server | Oracle |
| --- | --- | --- | --- |
| Table stream | `table:<table>` | `table:<schema>.<table>` | `table:<table>` |
| Advanced sync rules | One `query:<hash>` stream per query | One `query:<hash>` stream per query | None |
| Page | `LIMIT` | `TOP` | `FETCH FIRST` |
| Overlap of a date and time cursor | `- INTERVAL n SECOND` | `DATEADD(second, -n, ...)` | `- NUMTODSINTERVAL(n, 'SECOND')` |
| `tables` is `*` and a synced table is no longer listed | The sync fails, unless the user has `SELECT` on the whole database | The sync fails, unless the user has `VIEW DEFINITION` on the schema | Its documents are deleted, the user owns the tables it reads |

A row comparison `(cursor, key) > (last cursor, last key)` is written out with `OR`, which all three understand.

MySQL runs the query of an advanced sync rule once, as it is written, and reads its result from an unbuffered cursor, `fetch_size` rows at a time. `LIMIT`/`OFFSET` pages are separate statements, between which MySQL can change the order of rows that tie in an `ORDER BY`, so a row would be read twice and another never. See [cdc/mysql.md](cdc/mysql.md#advanced-sync-rule-queries).

A `fetch_size` of 0 or less fails the validation of the configuration of PostgreSQL, MySQL, Microsoft SQL Server and Oracle, also for a connector that was saved before the field had a validation. With 0 a read returns no rows without an error, and the full sync would delete every document. An empty `fetch_size` uses the default, 5000 for MySQL and 50 for the others.

These sources read every page in its own statement, and an interrupted full sync continues an unfinished table after the saved key, where PostgreSQL reads it again from its start. A row whose key moves across the reader or the saved key is missed and its document deleted, or it is indexed under both keys, until the next full sync. MySQL reads the pages of a table in one `REPEATABLE READ`, read-only transaction with a consistent snapshot, so there a row is only missed or indexed twice when its key moves across the saved key between an interrupted sync and the one that continues it.

When a synced table is no longer listed and the user cannot see tables it has no privilege on, the connector cannot tell a dropped table from a hidden one. The sync fails and deletes nothing. Grant the privilege from the table above, or list the tables to sync in `tables`: a table that is listed and cannot be read fails the sync, and one that is no longer listed has its documents deleted.

Microsoft SQL Server makes readers wait for uncommitted rows unless `READ_COMMITTED_SNAPSHOT` is on. With the default a sync waits for a late commit, with snapshot reads `cursor_overlap` covers it as in PostgreSQL. A `rowversion` column works as a cursor column.

With `deconflicted_ids` off, a sync of tables that can give rows the same document id fails before it reads, as for PostgreSQL. The ids are then the ones of the released connectors, see [cdc/document-ids.md](cdc/document-ids.md#released-ids).

### Document ids

| Field | Default | Meaning |
| --- | --- | --- |
| `deconflicted_ids` | `true` for a new connector, `false` for one that existed before the field | Builds ids that rows of different tables can't share. Applies to PostgreSQL, MySQL, Microsoft SQL Server and Oracle |

Changing it changes document ids: incremental and streaming syncs fail until a full sync has indexed every row again, which also deletes the documents with the old ids. An incremental sync of a connector with `deconflicted_ids` that never completed a full sync fails too. [cdc/document-ids.md](cdc/document-ids.md) has the ids, the rule for new and existing connectors and what a change costs.

Not covered yet: `float` (MySQL) keys or cursors, numeric positions in Oracle sessions whose decimal separator changes between syncs, and names with `%` (MySQL) or `:` (SQL Server, Oracle).
