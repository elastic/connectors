# PostgreSQL: snapshot of a table while streaming

The streaming job takes the first snapshot of a table itself, in chunks, between the changes it applies. The slot is read the whole time, so it advances and PostgreSQL releases WAL while the snapshot runs.

## Why

A full sync of streamed tables creates the replication slot first and reads the tables in the slot's snapshot. Nothing reads the slot until the full sync completed. A first full sync of 100 million rows took 8 hours 16 minutes, the server wrote more WAL than `max_slot_wal_keep_size` meanwhile, PostgreSQL invalidated the slot, and the streaming job failed 16 seconds after the full sync completed. A snapshot that takes longer than the WAL the server keeps could never hand over to streaming.

The same mechanism serves:

- the first snapshot of a connector that streams
- a table added to the selection later
- streaming turned on for a connector that already has a full sync
- a table that needs a new snapshot after `StreamingResyncRequired`: a lost slot, a changed primary key, a table created again

## When it applies

A stream with sync mode `streaming` whose entry on the streaming job has `snapshot: pending` is read by the streaming job when:

- the source sets `streaming_snapshot_enabled`. PostgreSQL does. The other sources keep today's behaviour: the stream waits for a full sync
- the cursor of the connector has no unfinished full sync. That full sync would delete what the snapshot wrote, see "Classic full syncs"
- the job has the configuration of the connector in every field that says where the data is. After a change of the host, the database or the schema the scheduler first releases the slot of the old configuration, which it does once the new one answers. A host that is wrong for a while and corrected costs nothing that way

Nothing changes for a stream whose snapshot is `done`.

## Why chunks and changes can share one pipeline

The change stream carries keys, not values. For every change the reader reads the row as it is now and writes the whole document, or a delete when the row is gone (`_current_rows`). A chunk is the same kind of read: rows as they are now, in key order.

So every write to Elasticsearch is "the row as it was when it was read", and a later read is never older than an earlier one. The rule:

> Chunk reads and row reads run one after the other in one generator and are queued in the order they were read. The sink applies the operations on one id in the order they were queued, also across concurrent bulk requests (`Sink._wait_for_ids`). Every operation of the job carries the write epoch of its claim as external version, so a worker that lost the job can't write after its successor.

A chunk is never read ahead, never read in a second task, and never held back while changes are applied. The generator does one thing at a time: it either reads the next chunk and yields its rows, or takes the next event from the replication connection, reads its rows and yields them.

This is the simple form the plan names for PostgreSQL while rows are read back. It needs no visibility snapshot per chunk, no marker in the stream and no buffer. Those come back the day row values are taken from the WAL: tables under snapshot then have to keep reading rows back, or need the marker design.

## Cases

| Case | What happens |
| --- | --- |
| A row is updated after its chunk was read, and the change is applied before the chunk is written | Can't happen. The change committed after the chunk was read, so the reader takes it from the connection after it yielded the chunk. Its row read is queued behind the chunk and is applied after it |
| A row is deleted after its chunk was read | The same. The delete is queued behind the chunk's index operation for that id |
| A row is updated or deleted before its chunk is read, the change arrives after the chunk | The row read finds the row as it is now, which is what the chunk wrote, or newer. A delete finds the row gone and deletes a document the chunk did not write |
| A key change moves a row from an unread chunk into a chunk that was read | The change carries the old and the new key. The old key is deleted, the new key is read and indexed. Changes of every key of the table are applied from the start of the snapshot, also keys beyond the last chunk |
| A key change moves a row from a read chunk into an unread one | The old key is deleted, the new one is indexed by the change and again by its chunk |
| A transaction started before a chunk was read and commits after | The chunk does not see its rows. Its changes arrive after the commit, behind the chunk |
| A transaction changed the table before the table was in the publication and commits after the first chunk | Its changes are in no chunk and not published. Step 2 below waits for such transactions before the first chunk |
| Nothing else writes to the database | A chunk waits for nothing in the stream. The reader asks the connection for a message for 20 ms, gets none and reads the next chunk |
| The service is killed in the middle of a chunk, or between reading and writing it | The key of a chunk is saved only when every operation queued before it has a final outcome in Elasticsearch. The next job reads from the last saved key again. Reading a chunk twice writes the same or newer rows |
| The slot's confirmed position and unwritten chunks | A chunk needs nothing from the slot. The position is acknowledged by the sink in queue order like every position, so it never passes a change whose row was not written. Chunk key and position are saved in one write and are each valid without the other |
| The table is truncated during its snapshot | The stream deletes every document of the table, the rows inserted afterwards arrive as changes and in the remaining chunks |
| A commit reaches the stream before a new read can see it, for example while its session waits for a synchronous standby | Open for the stream as a whole, not introduced here: the row read sees the old row. A chunk read is exposed in the same way and no more |

## Algorithm

When a streaming job starts, for every table that is selected for streaming:

1. **Done or in progress.** A table whose snapshot is `done`, or that has saved progress, is checked as before: same oid, same primary key, in the publication, the slot can deliver from the saved position. A failed check raises `StreamingResyncRequired`, which clears the progress.
2. **New.** The table is added to the publication. Then:
   - **A slot exists** (other tables stream, or another table's snapshot is in progress): the reader notes `pg_snapshot_xmax(pg_current_snapshot())` and reads no chunk of the table until `pg_snapshot_xmin(pg_current_snapshot())` has reached it, so every transaction that was open when the table joined the publication has ended. The stream runs meanwhile. After 10 seconds a warning names the open transactions, and after "Wait for open transactions" (`slot_creation_timeout`, 300 seconds) the job fails and names them. The next attempt waits again.
   - **No slot exists**: the publication is created first, then the slot with `CREATE_REPLICATION_SLOT`, which waits for open transactions itself, with the same timeout and messages as in a full sync. The exported snapshot is not used and its connection is closed.
3. **One reader** opens the slot at the saved position, or at the consistent point of a new slot, with every table: done, in progress and new. Changes of all of them are applied from here on.
4. **Chunks.** Tables are read one after the other in name order. A chunk is one statement: `SELECT ... WHERE (key) > (last key) ORDER BY key LIMIT fetch_size`, in autocommit, no transaction held open and no vacuum held back. Its rows are yielded as index operations, then a `Checkpoint` of the stream with the last key and `complete=False`.
5. **End of a table.** A chunk with fewer rows than the limit ends the table. The reader yields `Checkpoint(complete=True)`. The framework sweeps (below) and, once the checkpoint is acknowledged, sets the stream to `snapshot: done`.

### Pacing

- Chunks are read back to back for at most 1 second (`SNAPSHOT_SLICE_SECONDS`), then the reader returns to the stream.
- The next slice starts when the connection had nothing to deliver for 20 ms, or at the first position after 1 second of applying changes (`STREAM_SLICE_SECONDS`).

A quiet stream gives the snapshot all the time. A stream that never stops gets half. The stream waits for one slice at most, plus whatever the sink holds back. The replication connection keeps sending status updates every 10 seconds during a slice.

## What is stored

On the stream entry of the streaming job, inside `start_position`, which both job stores keep as it is:

```json
"table:public.orders": {
  "snapshot": "pending",
  "status": "in_progress",
  "start_position": {
    "snapshot": "<id of the last full sync, as before>",
    "state": null,
    "destination": null,
    "own_snapshot": {
      "marker": "<id of this snapshot>",
      "sweep": ["<marker>", "none"],
      "rejected": false,
      "state": {"slot": "...", "lsn": "0/4F00A10", "system": "...", "timeline": 1,
                "oid": 16412, "key": ["id"], "key_types": ["bigint"], "pk": ["41000"]}
    }
  }
}
```

- `marker` and `sweep` are written by the framework before the source starts, `state` is the last acknowledged `Checkpoint` of the stream, saved with the position.
- When the snapshot completes: `snapshot: done` and `start_position: {snapshot, state, destination}` as a full sync leaves it. From then on the stream is like any other.
- The progress is cleared whenever the entry goes back to a plain `pending`: the stream fails with `StreamingResyncRequired`, the position of the job is cleared, a full sync completes, the definition or the settings change, a paused job passes its deadline, or the reader runs while the stream waits for an unfinished full sync. Changes of the table would otherwise pass unapplied.

The source gets a stream in progress as `Checkpoint(stream, state, complete=False)` from `self.checkpoint(stream)`, and a new one with `state=None`.

## Markers and the sweep

Every document carries `_sync_snapshot`. A classic full sync deletes documents of complete streams whose marker is not its own.

While a stream's snapshot is in progress, every document of that stream, from a chunk or from a change, is stamped with the snapshot's `marker`. Other streams are stamped as before.

A connector that already has documents of the table (a full sync before streaming was on, a new snapshot after a resync) can have documents whose rows were deleted while nothing streamed the table. No change will ever name them. At the end of the snapshot the framework:

1. waits until everything queued so far has a final outcome, and refreshes the index
2. deletes the documents with `_sync_stream` = the stream and `_sync_snapshot` in `sweep`

`sweep` is the list of markers the documents of the stream had before the snapshot started, read with a terms aggregation and saved with `marker`. A document that still has one of them was neither in a chunk nor changed since, so its row is gone: every row that exists was in a chunk or was written by a change after its chunk was read.

What is never deleted:

- documents without a marker, as in a classic full sync
- documents another job wrote since the snapshot started, which carry a marker that is not in `sweep`
- anything, when a document of the stream was rejected during the snapshot: its older copy can be the only one. A warning says so, and `rejected` records it across restarts
- anything of another stream

The sweep runs in the generator like a truncate: no change is applied while it runs, and its deletes are queued before the next change. A crash before `done` is saved repeats the last chunks and the sweep.

A stream with more than 1,000 different markers is not swept, with a warning.

## Classic full syncs

- A table without sync mode `streaming`, advanced rules, and every other source: unchanged.
- A full sync the user requests, or that is scheduled: unchanged. The streaming job stops at its next position, the full sync creates the other slot and reads every table in its snapshot, and the streaming job starts from that slot afterwards. Its snapshots replace any snapshot in progress. Full sync and stream never write at the same time.
- While a full sync is unfinished (interrupted, to be continued), the streaming job takes no snapshot: the full sync's sweep deletes documents that do not carry its marker. Pending streams wait for it as before, and their progress is cleared.
- What changed: nobody has to run a full sync to start streaming. Turning streaming on creates the streaming job, and the job snapshots the selected tables. That is the path for a table that takes longer to read than the server keeps WAL.

## Versions

PostgreSQL 13 to 18. `pg_current_snapshot`, `pg_snapshot_xmin` and `pg_snapshot_xmax` exist since 13, which is the minimum for streaming anyway. On a standby (16 or later) the publication has to be changed on the primary, as before, and the wait for open transactions uses the snapshot of the standby.

## Limits

- One table at a time, one reader. A table of 100 million rows takes as long as a full sync or longer, since changes are applied in between. It no longer has to fit into the WAL the server keeps.
- Documents of a new table appear in key order while the snapshot runs. Until it is done the index has part of the table.
- A snapshot after a primary key change leaves the documents with the old ids in the index until the sweep at its end.
- The wait for open transactions counts transactions of every database of the server, like the slot does.
- A slot trails the WAL by 20 to 40 seconds also while it is read ([postgresql.md](postgresql.md), "How far the slot trails"). A server that writes more WAL in that time than `max_slot_wal_keep_size` loses the slot during the snapshot. The job then fails, and its next attempt starts the snapshot over with a new slot, again and again with a growing delay, until the setting is raised.
- The error of a stream that needs a new snapshot still ends with "Run a full sync". The next attempt of the streaming job reads the stream again without one.
