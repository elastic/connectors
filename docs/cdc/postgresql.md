# PostgreSQL change data capture

The PostgreSQL connector streams the changes of selected tables with logical replication. A full sync reads the tables in a snapshot taken at the start of a replication slot, and a streaming sync then applies what the slot delivers: inserts, updates, deletes and truncates, a few hundred milliseconds after they commit.

The framework side is described in [README.md](README.md).

## Server requirements

| Requirement | Why | Error when it is missing |
| --- | --- | --- |
| PostgreSQL 13 or later. Tested with 13 to 18 | `wal_status` and `max_slot_wal_keep_size`, which tell and bound what an unread slot costs | "Streaming needs PostgreSQL 13 or later" |
| `wal_level = logical`, needs a restart | The WAL has to contain what logical decoding needs | "Streaming needs wal_level = logical", with the settings of Amazon RDS and Cloud SQL |
| The user has the `REPLICATION` attribute, or is a member of `rds_replication` on Amazon RDS | Creating and reading a replication slot | `ALTER ROLE "user" REPLICATION` |
| The user has `SELECT` on the tables | As for full syncs | The table is not in the catalog |
| A publication for the streamed tables. The connector creates it if the user has `CREATE` on the database and owns the tables. Otherwise the owner or a superuser creates it once | PostgreSQL only lets the owner of a table publish it | The statement to run, for example `CREATE PUBLICATION "elastic_my_connector_1a2b3c4d" FOR TABLE "public"."orders"` |
| Every streamed table has a primary key and a replica identity that contains it: `DEFAULT`, `FULL`, or `USING INDEX` on an index that includes the key columns | The primary key is the document id, and a delete only carries the replica identity | `ALTER TABLE "public"."orders" REPLICA IDENTITY DEFAULT` |
| A table with a `DEFERRABLE` primary key has `REPLICA IDENTITY FULL` | PostgreSQL does not use a deferrable key as replica identity | `ALTER TABLE "public"."orders" REPLICA IDENTITY FULL` |
| The table is not unlogged and its primary key has no generated column | PostgreSQL does not log the changes of an unlogged table and does not publish generated columns | "it is unlogged", "its primary key has a generated column" |
| Two free replication slots and one free WAL sender (`max_replication_slots`, `max_wal_senders`, 10 each by default) | One slot serves the stream, a full sync creates a second one and the first is dropped after it completed. One connection while a job runs | "Increase max_replication_slots", "Increase max_wal_senders" |
| A primary, or a standby of PostgreSQL 16 or later | Older standbys can't decode | "Connect to the primary" |

Strongly recommended: `max_slot_wal_keep_size`. Without it a slot that nobody reads keeps WAL until the disk of the server is full. With it PostgreSQL invalidates the slot instead, and the connector asks for a full sync. A full sync logs a warning when it is not set. Size it for the WAL of a full sync plus a comfortable outage of the service, and never below a few minutes of peak WAL, see "How far the slot trails".

No change to `pg_hba.conf` is needed: a logical replication connection names the database and matches the same rules as other connections of the user. The replication connection authenticates with a password (`scram-sha-256`, `md5` or `password`) and uses TLS with the configured certificate when "Enable SSL verification" is on.

A table that does not meet the requirements is not offered with the sync mode `streaming` in the catalog, and a full sync that is asked to stream it fails before it creates anything. Such a table is never added to a publication: PostgreSQL refuses updates and deletes on a published table without a replica identity, so adding it would break the application that writes to it.

## Turning it on

1. Select the tables with the sync mode `streaming` (see [DISCOVERY.md](../DISCOVERY.md)). Tables with other sync modes are synced by full and incremental syncs as before.
2. Run a full sync. It creates the publication and the slot and reads the tables.
3. Start a streaming sync, or set `scheduling.streaming.enabled` on the connector to have the scheduler keep one running.

Streaming needs selected streams. A connector without a selection does not stream, because nothing else tells a full sync to create a slot.

## Design

### One publication and two slot names per connector

The publication is named `elastic_<connector id>_<hash>`: the connector id in lower case with everything outside `a-z0-9_` replaced by `_`, cut to 32 characters, followed by the first 8 hex digits of the SHA-256 of the id. The name is a valid identifier for every connector id, two connectors never share one, and an operator can tell from `pg_replication_slots` which connector a slot belongs to.

A slot has that name or that name followed by `_b`. One of them serves the stream. A full sync creates the other one, and the first is dropped when the first streaming job after that full sync starts. Outside a full sync a connector has one slot.

A slot uses the `pgoutput` plugin, which is part of PostgreSQL. One slot serves all streamed tables of the connector, so there is one position, a WAL location (LSN). It is stored as `lsn` in the checkpoint state of every streamed table, next to the name of the `slot`, the `oid` of the table and the names (`key`) and types (`key_types`) of its primary key columns as they were when the full sync read it.

### Full sync: a snapshot at the start of the slot

A full sync with tables selected for streaming:

1. Checks the server, the user and the tables, and creates or updates the publication.
2. Creates the slot the stored positions do not use, with `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput` on a replication connection. A leftover slot of that name is dropped first. PostgreSQL returns the consistent point of the slot and the name of a snapshot of the database at exactly that point.
3. Reads every table of the sync in that snapshot: each page runs in a `REPEATABLE READ` transaction that starts with `SET TRANSACTION SNAPSHOT`. The replication connection stays open until the last table is read, because the snapshot exists as long as the session that exported it.
4. Saves the consistent point as the position of every streamed table.

The index then holds the database as it was at the consistent point, and the slot delivers every transaction that committed after it. Nothing is read twice and nothing falls between snapshot and stream. Deletes made while the full sync ran are in the slot, so no deleted row stays in the index.

Every full sync starts a new slot. That keeps the rule simple (the position of a completed full sync is always the start of its slot), repairs a lost slot, and means a scheduled full sync is the recovery from every resync error.

The slot of the last completed full sync stays until the new positions are saved. A full sync that fails, or whose service is killed, therefore leaves the stream as it was: the streaming job continues from its stored position on its slot, and repeats the changes over whatever the failed full sync wrote. It drops the slot the failed full sync created, which would only retain WAL.

The cost: the snapshot holds back vacuum for as long as the full sync reads, and the slot retains the WAL written since it was created until the first streaming job confirms it. Both are the cost of an initial snapshot in any change data capture. Schedule full syncs of large databases rarely when streaming is on.

Creating a slot waits for every transaction that was open when it was requested. After 300 seconds the full sync fails and says to look for a long-running transaction.

### Interrupted full syncs

A full sync that is interrupted continues from its saved checkpoints ([CHECKPOINTS.md](../CHECKPOINTS.md)). Its snapshot is gone with the connection, the slot is not. The resumed sync keeps the slot when it exists, is not invalidated and still starts at the position in the checkpoints. It reads the remaining rows as they are now, and streaming repeats every change since the start of the slot over them, which ends in the current rows.

If the slot can't be kept, because it is gone, invalidated or was dropped by a streaming job that ran in between, the resumed sync creates a new one and reads the streamed tables from their first row again. Rows that were read before the new slot starts could otherwise have changes that are in no slot.

A streaming job that runs between a failed full sync and its resume has a position from before the new slot. It fails with "Run a full sync" and the positions are removed, so streaming is down until the full sync completed.

The same fallback applies when the replication connection is lost during a full sync: the remaining pages are read without the snapshot and a warning is logged.

### Streaming: keys from the log, rows from the table

A streaming sync opens a replication connection and runs `START_REPLICATION SLOT ... LOGICAL <position> (proto_version '1', publication_names '...')`. PostgreSQL sends each transaction when it commits, as `Begin`, the changes and `Commit`.

From every change the connector takes only the primary key of the row: the new key of an insert or update, the old key of a delete, and both for an update that changes the key. It collects keys per table and then reads those rows with one query per table and batch:

```sql
SELECT k.*, t.*
FROM (SELECT CAST(text_0 AS bigint) AS "_sync_key_0" FROM unnest(CAST(:key_0 AS text[])) AS u(text_0)) AS k
LEFT JOIN "public"."orders" AS t ON t."id" = k."_sync_key_0"
```

A key with a row yields an index operation for the row as it is now. A key without a row yields a delete. An update can store an equal key in another form, such as numeric `1.0` as `1.00`, `citext` `'Abc'` as `'ABC'` or float `-0` as `0`. PostgreSQL logs it as a key change, both forms find the row, and the id of the form the row no longer has is deleted. The document and its id are built by the code of the full sync, from values the same driver decoded.

Why the row is read again and the values in the change are not used:

- **Same documents.** `pgoutput` sends values as text. The full sync gets typed values from `asyncpg` and serializes those. Building equal documents from text would need a second decoder for every type, including arrays, ranges, intervals, geometric and user-defined types, and every difference would be a document that changes shape depending on which sync wrote it last. The ids have the same problem: they are built from the text of the driver's values, which is not always the text PostgreSQL prints.
- **TOAST.** An update that does not change a large value does not log it. The change says "unchanged" and nothing else. The row has the value.
- **No going back in time.** After a restart, changes are applied again. Reading the current row means a repeated old change writes the newest version, never an old one.
- **Schema changes need no bookkeeping.** A new column appears in the next document that is written, a dropped one disappears.

The cost is one indexed read per batch on the server, and that a document shows the row at the time of the read, which can be later than the change. Intermediate versions of a row that changes twice in quick succession are not indexed. For a search index that is the wanted result.

Batches: keys are read when 1,000 changes are collected, when a transaction ends and the last position is a second old, or when the stream was quiet for 0.2 seconds. A transaction of any size is processed in batches while it arrives, so memory use depends on the batch size and stays flat during a large transaction.

### Positions and acknowledgement

A position is only taken at the end of a transaction: the `end_lsn` of its `Commit`. A job that restarts asks for everything that committed after the saved position, so a transaction is applied completely or again, never from its middle.

When no streamed table changes, PostgreSQL sends keepalive messages with the end of the WAL it has read. Outside a transaction that is a valid position too, and the connector yields it. Without this an idle stream would pin the WAL that other tables and databases write.

The slot only advances when the connector sends a standby status update, and the connector only reports positions that the framework saved: `checkpoints_saved` passes the saved LSN on as the flushed position. A status update is sent on every save, every 10 seconds, and when the server asks for one, always with the last saved LSN. `confirmed_flush_lsn` of the slot is therefore never ahead of `sync_cursor` on the connector, and a job that dies loses nothing.

On start, a slot whose `confirmed_flush_lsn` is ahead of the stored position means someone else moved the slot, or a full sync that did not complete replaced it. Changes between the two positions may be gone, so the job asks for a full sync.

### How far the slot trails

A healthy stream keeps the slot a bounded distance behind the WAL. The distance is the sum of:

- the time between two saves of the position, `elasticsearch.bulk.checkpoint.interval` (30 seconds),
- the time Elasticsearch needs for the changes in flight,
- 15 to 30 seconds on the server: PostgreSQL moves `restart_lsn`, which decides what WAL is kept, to a snapshot record it writes every 15 seconds, one record at a time and only after the connector confirmed a position behind that record.

With saves every 5 seconds a slot was measured to keep up to 36 seconds of WAL. With the default settings expect about a minute. On a server without writes `restart_lsn` stays where it is, because no snapshot record is written. `max_slot_wal_keep_size` has to be well above that amount at the peak WAL rate, or PostgreSQL invalidates a slot that is being read normally.

### Truncate

`TRUNCATE` of a streamed table yields `StreamTruncated`: the framework deletes every document of the table's stream, after the operations before it and before the operations after it. `TRUNCATE` followed by a reload in one transaction ends with the reloaded rows.

### Schema changes

PostgreSQL describes a table before its first change on a connection and again after its definition changed. The connector checks the table against what the full sync stored:

| Change | Effect |
| --- | --- |
| Column added, dropped, renamed or changed in type, not part of the primary key | Streaming continues. Documents get the new shape when their row changes, all of them at the next full sync |
| `VACUUM FULL`, `CLUSTER`, `REINDEX`, storage parameters | Streaming continues |
| Table renamed or moved to another schema | `StreamingResyncRequired` for the table. Its documents belong to a stream that no longer exists |
| Table dropped and created again under the same name | `StreamingResyncRequired` within a minute. The documents of the old rows have no delete in the log |
| Primary key changed to other columns, a key column renamed, or the type of a key column changed | `StreamingResyncRequired`. Document ids are built from the key |
| Replica identity changed to one without the key | The job fails with the statement that fixes it. The position is kept |
| Table removed from the publication | `StreamingResyncRequired` within a minute |
| Table dropped | `StreamingResyncRequired` within a minute. The next full sync deletes its documents |
| Partition attached or detached | Streaming continues, a partition is a table of its own |

A drop, a new table under an old name and a table that leaves the publication send no change. The job checks its tables against the catalog once a minute.

A resync error names the affected tables and removes only their positions. The other tables continue to stream in the next job, the affected ones after the next full sync. The scheduler only starts a job while a table that is selected for streaming has a position.

### Connection loss

When the replication connection fails or the server shuts down, the connector connects again and continues from the last position it yielded, up to "Retries per request" times with a growing pause. Keys read after that position are read again. Before every start it checks the slot, so an invalidated slot ends the job with a resync error on the first attempt.

### The replication client

`asyncpg` does not speak the replication protocol. [`replication.py`](../../app/connectors_service/connectors/sources/postgresql/replication.py) is a client for the part of the protocol that logical replication uses: startup of a `replication=database` connection, password authentication, TLS, simple queries, and the copy stream with standby status updates. [`pgoutput.py`](../../app/connectors_service/connectors/sources/postgresql/pgoutput.py) decodes the messages of the plugin. Both are plain `asyncio` and add no dependency. See "Alternatives" for why.

## Failure modes

| What happens | Result |
| --- | --- |
| The service is killed | The slot keeps everything after the last saved position. Another service takes the job over after 60 seconds without a report and continues from that position. Changes since then are applied again |
| The service is stopped | The job is suspended at its last acknowledged position and continues on start |
| Elasticsearch is slow or down | Nothing is acknowledged, the slot does not advance, WAL accumulates. Status updates keep the replication connection alive while nothing is read, and the job continues when Elasticsearch answers again. With several services, another one can try to take the job over after 60 seconds: it fails on the active slot and the job ends in `error` |
| The slot falls more than `max_slot_wal_keep_size` behind | PostgreSQL invalidates it (`wal_status = lost`). The job fails with `StreamingResyncRequired`, the positions are removed, the next full sync creates a new slot |
| The slot is dropped by someone | The same |
| Failover to a standby | The slot does not exist on the new primary: the same. PostgreSQL 17 can synchronize slots to standbys, the connector does not ask for that yet |
| Another process reads the slot | `START_REPLICATION` fails with "replication slot is active". The job fails and is tried again. A full sync terminates the backend that still reads the slot of its connector before it replaces the slot |
| A long transaction is open on the server | Changes of other transactions are still delivered. The WAL since the start of the long transaction is retained, as for every logical slot |
| A transaction changes millions of rows | PostgreSQL decodes it at commit and spills to disk above `logical_decoding_work_mem`. The connector processes it in batches. The position moves when its commit is processed, so a job that restarts in the middle starts the transaction again |
| A write is rejected by Elasticsearch | It is counted and skipped, the position moves on ([CHECKPOINTS.md](../CHECKPOINTS.md)). The next full sync writes the row again. Ten rejected writes in a row end the job (`elasticsearch.bulk.error_monitor`), and the next job fails on the same changes until the rows or the mapping are repaired. The stream reads rows as they are, so repairing the rows in the database is enough |
| A full sync fails or its service is killed | The stream continues from its slot and position. The slot the full sync created is dropped |
| A row has a date or time value outside the range of Python | The value is indexed as null, see [CHECKPOINTS.md](../CHECKPOINTS.md) |
| The connector user loses `SELECT` on a streamed table | The next start asks for a full sync of that table |

## Operations

What the slot costs right now:

```sql
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag
FROM pg_replication_slots WHERE slot_name LIKE 'elastic_%';
```

- `active = false` with a growing `retained_wal` means no streaming job runs. Either start one or turn streaming off.
- `lag` is what the connector has not confirmed. It includes up to `elasticsearch.bulk.checkpoint.interval` seconds (30) of changes that are indexed and not yet saved.
- `wal_status = unreserved` means the slot is about to be invalidated. The job logs a warning when it starts in that state.

**Pause and off are different.** Canceling the streaming job and clearing `scheduling.streaming.enabled` pauses streaming: slot and publication stay, the slot retains WAL, and streaming continues without a full sync as long as the slot is not invalidated. To turn streaming off, select another sync mode for the tables. The connector then drops the slot and the publication within a scheduler pass. If the publication was created by someone else, the connector logs the `DROP PUBLICATION` statement to run.

**Leftovers.** The framework can't clean up after a connector that is deleted while none of its jobs runs, or whose configuration is pointed at another server ([README.md](README.md#cleanup-release_streaming_resources)). Find and remove what is left:

```sql
SELECT slot_name, active, wal_status FROM pg_replication_slots WHERE slot_name LIKE 'elastic_%';
SELECT pg_drop_replication_slot('elastic_my_connector_1a2b3c4d');
DROP PUBLICATION "elastic_my_connector_1a2b3c4d";
```

**Full syncs.** Keep a full sync schedule. It is the recovery from every resync error and the only thing that picks up a table that was added to the selection, dropped, or changed in a way streaming can't follow. Each full sync pauses streaming and replaces the slot.

**Adding a table.** A table that is selected for streaming after the last full sync is not streamed until the next one. The job logs which tables wait.

**Sizing.** The read load on the server is one primary key lookup per changed row, in batches. A table that is rewritten constantly costs more through streaming than through a nightly full sync.

## Known limits

- Streaming needs selected streams, and does not run advanced sync rules. A streaming job of a connector with advanced rules fails.
- Basic sync rules apply to the documents streaming writes. A row that stops matching is deleted from the index when it changes.
- A document shows its row at the time the connector read it, which can be later than the change that triggered the read.
- At-least-once: after a crash, changes since the last saved position are applied again.
- Views, materialized views, foreign tables, partitioned parents, unlogged tables, tables without a primary key and tables whose primary key has a generated column are not streamed. Partitions and tables that inherit from another are streamed as the tables they are.
- A dropped table keeps its documents until the next full sync.
- Row-level security applies: the connector reads rows as its user, so a change of a row the user can't see deletes its document.
- Changes that are not in the WAL of the published tables are not seen: rows changed while the table was out of the publication, and `ALTER TABLE` rewrites, which change no row.
- A publication someone else created must not have a row filter and must not use `publish_via_partition_root`: the full sync and the streaming job fail with the reason. A column list has to contain the primary key.
- Failover needs a full sync. Slots are not created with the failover option of PostgreSQL 17.
- Logical decoding on a standby (PostgreSQL 16) is allowed by the checks and was not tested. The publication has to exist on the primary.
- The replication connection supports password authentication only: no GSSAPI, SSPI or client certificates, and no channel binding. It sends a status update every 10 seconds, so `wal_sender_timeout` has to stay above that.
- A numeric or other key whose driver value prints differently from its SQL text works, because both syncs build ids from the driver value. It is the reason the type of a key column can't change without a full sync.
- Managed services were not tested. The checks accept `rds_replication` membership on Amazon RDS, the rest is expected to behave like PostgreSQL.
- Several schemas need several connectors, as for full syncs. Each has its own slot.
- Limits of the framework apply: takeover after a crash takes 60 seconds, a failing job is started again after a delay of 15 seconds to 15 minutes while the slot retains WAL, and a worker that can't reach Elasticsearch keeps the slot until it stops, so the worker that took its job over retries `retry_count` times and then fails ([README.md](README.md)).
- Test results, including what was not tested, are in [postgresql-test-report.md](postgresql-test-report.md).

## Alternatives

**A driver with a replication API (`psycopg2`).** It is the only maintained Python driver that speaks the protocol. Rejected because it is a C extension under the LGPL with a blocking API, its binary wheels bundle their own `libpq` and OpenSSL, which the FIPS image can't use, and building it from source needs `libpq` headers in every image. It would also be a second PostgreSQL driver next to `asyncpg`, with its own TLS and authentication settings. The part of the protocol that is needed is small and specified, so the connector implements it on `asyncio` with the TLS stack of Python. The price is owning authentication code: SCRAM-SHA-256 and MD5 are implemented, other methods are not.

**Polling the slot over SQL** with `pg_logical_slot_peek_binary_changes` and `pg_replication_slot_advance`, on the existing `asyncpg` connection. Rejected for three reasons. A slot created with the SQL function has no snapshot, so the full sync could not read at the slot's consistent point and every handoff would rely on replaying a window. Each call decodes from the slot's restart point again and returns whole transactions, so a large transaction is materialized on the server for every poll until it is confirmed. And there is no keepalive: the position of an idle slot only moves by polling and advancing.

**Decoding the values of a change into the document.** See "Streaming: keys from the log, rows from the table". It would also need `REPLICA IDENTITY FULL` or a read per row for TOAST values.

**Streaming large transactions while they are open** (`proto_version '2'`, PostgreSQL 14). It moves buffering from the server to the client, which would have to hold or spill the changes until the commit decides whether they count. Version 1 lets PostgreSQL do that with `logical_decoding_work_mem`.

**One slot per table.** Positions would be independent and a resync would affect one table. Rejected because slots are a limited resource on the server, each retains WAL separately, and a transaction over two tables would be applied in two halves.

**Keeping the slot across full syncs** and storing `pg_current_wal_lsn()` as the start position, as the MongoDB connector does with its cluster time. Rejected because it gives up the exact snapshot for a replay window, and a lost slot would need its own recovery path.

**Raising a resync error on `TRUNCATE`.** It needs no framework support, but a table that is truncated and reloaded every night would stop streaming every night.
