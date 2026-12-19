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

A sync that completed no stream deletes nothing and logs that, for example a first sync that selects no table.

Documents without `_sync_snapshot` are never deleted. These are documents written before the field existed and documents an ingest pipeline removed it from. The sync logs how many there are once, as a warning, before it deletes. Delete them by hand with a query on `must_not: exists: _sync_snapshot` once the pipeline keeps the field and a full sync has rewritten the current documents.

The marker fields are `_sync_snapshot` and `_sync_stream`. An ingest pipeline has to keep both: a document without `_sync_snapshot` is never deleted by a full sync, and one without `_sync_stream` is only deleted by a full sync that completed every stream.

Returning from `get_docs` therefore means that everything was enumerated, except for the streams whose last checkpoint is not complete. Raise if the source could not be read.

Nothing is deleted when the sync fails or is interrupted. The resumed sync deletes once it finishes, and documents read before the interruption are safe because they have the snapshot id.

Documents that are deleted in the source while a snapshot runs can stay in the index until the next full sync.

An incremental sync deletes one kind of document: when the source yields a document that the basic sync rules exclude, the copy that was indexed before it stopped matching is deleted by id.

## Rejected writes

If Elasticsearch finally rejects a write, and the sync stays below the `error_monitor` thresholds, the checkpoint moves past it. One bad document can't block a sync forever, but an incremental sync does not try it again until it changes or a full sync runs. The rejection is logged and counted in `bulk_item_responses.result_errors`.

The previous copy of that document is never deleted by the snapshot. The same goes for documents that were dropped for their size, dropped by the ingest pipeline or whose download failed. Their ids are stored with the snapshot. Above 10000 ids, or when no document in the index has the snapshot id although documents were written, the snapshot deletes nothing.

## Stored state

Everything is stored under the `checkpoint` key of `sync_cursor`. See [checkpoints.py](../app/connectors_service/connectors/checkpoints.py).

## PostgreSQL

Every table is a stream named `table:<schema>.<table>`. With advanced sync rules every query is a stream named `query:<hash of the rule>`.

### Full sync

A table is read in primary key order, `fetch_size` rows per statement. Every 1000 rows a checkpoint saves the primary key of the last row as text. An interrupted full sync does not read complete tables again. A table it did not finish is read again from its start, in a new transaction: continued after the saved key, a row whose key moved from behind that key to in front of it while no sync ran would be in neither part, and its document would be deleted. A query of an advanced sync rule cannot be continued: it is complete or it is run again.

Every table is read in one `REPEATABLE READ`, `READ ONLY` transaction of its own, so all its pages see the table as it was when the transaction started. Read in separate statements, a row whose primary key moved from in front of the reader to behind it was in no page: the sync missed it and deleted its document, and a row that moved the other way was indexed twice. Changes made after the transaction started are not in the documents until the next sync.

What the transaction costs: it holds back vacuum in the whole database for as long as the table is read, like `pg_dump` of that table, and it keeps one more connection open. It turns `idle_in_transaction_session_timeout` off for itself, because it is idle while Elasticsearch indexes a page.

When the snapshot is not there for all of a table, the rows are read as they are at the time of each statement:

| Case | What is read without the snapshot |
| --- | --- |
| The transaction can't be opened, for example behind a pooler in statement mode | The whole table, with a warning |
| The transaction is lost, because the connection dropped or a standby cancelled it for a recovery conflict | The rest of the table, with a warning |

In these cases a row whose key moves across the position of the reader is missed and its document deleted, or it is indexed under both keys. The next full sync repairs both, and an incremental sync indexes a missed row if the change also moved its cursor column. Tables whose primary keys are never updated are not affected.

A continued full sync leaves one thing to the next full sync: the document of a row that the interrupted sync wrote and that was deleted, or got another key, before the table was read again.

Measured on PostgreSQL 17 with a table of 300,000 rows, while two writers moved about 150 keys per second to the front of the table and as many to its end, deleted 80 rows per second and updated 1,500:

| Full sync | Rows without a document after the sync | Rows with two documents |
| --- | --- | --- |
| Every page in its own statement, as before, 2 runs | 1,892 and 2,696 | 1,924 and 2,691 |
| One transaction per table, 4 runs | 0 | 0 |

The transaction was open for 24 to 27 seconds per sync and the table collected up to 68,000 dead tuples in that time, against 27,000 without it. Autovacuum removed them afterwards.

What a full sync does with the documents of a table:

| Table | Documents |
| --- | --- |
| Read to its end, also when it is empty | Those of rows that are gone are deleted |
| A read fails, for example a table named in `tables` that the user may not read | The sync fails and deletes nothing |
| Has no primary key | Kept if the table was synced before, with a warning on every sync. A table that never had one is skipped |
| `tables` is `*` and the user lost all privileges on the table, so `information_schema.tables` no longer lists it while `pg_class` does | Kept if the table was synced before, with a warning on every sync |
| Dropped, or removed from `tables` | Deleted |
| Query of an advanced sync rule that does not return its id columns, or whose tables have no primary key while the rule has no `id_columns` | The sync fails and deletes nothing. The error names the query and the columns |
| Query of an advanced sync rule that runs and returns no rows | Its documents are deleted |
| Two tables of the sync are certain to give rows the same document id, with "Deconflicted document ids" off | The sync fails before it reads and deletes nothing |

While the documents of a table are kept, a full sync only deletes in the streams it read completely. Documents from before PostgreSQL saved checkpoints have no `_sync_snapshot` and are [never deleted by a full sync](#deleting-documents). To delete kept documents, drop the table or list the tables to sync in `tables`.

### Document ids

The setting "Deconflicted document ids" (`deconflicted_ids`) chooses between the ids of the last release and ids that no two rows share. It is on for new connectors and off for connectors that exist. Changing it changes document ids and costs one full sync:

- An interrupted full sync from before the change is not continued, because the configuration is part of what a snapshot is resumed for.
- Incremental syncs fail with `'Deconflicted document ids' is on and no full sync has completed with that setting` and index nothing. A completed full sync stores the setting in `sync_cursor`, and an incremental sync compares it.
- The next full sync indexes every row under its new id and deletes the documents with the old ids when it completes. Until then the index has both. A table whose documents it keeps, because it can't read the table, keeps the old ids. Documents from before PostgreSQL saved checkpoints keep their old ids too, because they have no `_sync_snapshot`: delete them by hand, or run one full sync before changing the setting so every document has the field.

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
| `NaN`, `Infinity` | Never | Read again by every incremental sync |
| `-infinity`, `-Infinity` | While the table has no higher value | Indexed by the full sync. A row that gets the value later is not seen by incremental syncs, like every row whose cursor value goes down |
| `NULL` | Never | Indexed by the full sync, not seen by incremental syncs |

Elasticsearch rejects a document with `NaN` or an infinity in a `real`, `double precision` or `numeric` column, so such a row has no document until the value is a number. A date or timestamp before year 1 or after year 9999, in any column, fails the sync that reads its row with `date value out of range`.

A table without a saved position for its cursor column is read completely in cursor order. This applies to a new table and after the cursor column was changed.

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

These sources read every page in its own statement, and an interrupted full sync continues an unfinished table after the saved key, where PostgreSQL reads it again from its start. A row whose key moves across the reader or the saved key is missed and its document deleted, or it is indexed under both keys, until the next full sync. MySQL reads the pages of a table in one `REPEATABLE READ`, read-only transaction with a consistent snapshot, so there a row is only missed or indexed twice when its key moves across the saved key between an interrupted sync and the one that continues it.

When a synced table is no longer listed and the user cannot see tables it has no privilege on, the connector cannot tell a dropped table from a hidden one. The sync fails and deletes nothing. Grant the privilege from the table above, or list the tables to sync in `tables`: a table that is listed and cannot be read fails the sync, and one that is no longer listed has its documents deleted.

An advanced sync rule query of MySQL or SQL Server that does not return its id columns, or whose tables have no primary key while the rule has no `id_columns`, fails the sync and deletes nothing, as for PostgreSQL. A query that runs and returns no rows is complete, so its documents are deleted.

"Deconflicted document ids" works as for PostgreSQL, see [Document ids](#document-ids). With it off the ids are the ones of the released connectors, and a sync of tables that are certain to give rows the same document id fails before it reads. SQL Server and Oracle documents have column names in lower case, so with the setting off rows that only differ in one of two key columns with the same lower-case name share an id, and the sync warns about the table. With it on the id has the value of every key column.

Microsoft SQL Server makes readers wait for uncommitted rows unless `READ_COMMITTED_SNAPSHOT` is on. With the default a sync waits for a late commit, with snapshot reads `cursor_overlap` covers it as in PostgreSQL. A `rowversion` column works as a cursor column.

Not covered yet: `float` (MySQL) keys or cursors, numeric positions in Oracle sessions whose decimal separator changes between syncs, and names with `%` (MySQL) or `:` (SQL Server, Oracle).
