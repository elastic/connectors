# PostgreSQL change data capture

The PostgreSQL connector streams the changes of selected tables with logical replication. The streaming job reads the tables itself when it starts, in chunks between the changes ([postgresql-snapshot-while-streaming.md](postgresql-snapshot-while-streaming.md)). A full sync can do it too: it reads the tables in a snapshot taken at the start of a replication slot, and a streaming sync then applies what the slot delivers: inserts, updates, deletes and truncates, a few hundred milliseconds after they commit.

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
| A primary, or a standby of PostgreSQL 16 or later with `hot_standby_feedback = on` | Older standbys can't decode. Without feedback the primary removes catalog rows the slot needs, and the standby invalidates the slot: a full sync on every such conflict | "Connect to the primary", and a resync error that names the conflict |

Strongly recommended: `max_slot_wal_keep_size`. Without it a slot that nobody reads keeps WAL until the disk of the server is full. With it PostgreSQL invalidates the slot instead, and the connector asks for a full sync. A full sync logs a warning when it is not set, and a warning when the server writes more WAL during the estimated time of the full sync than the setting keeps. Size it for the WAL of a full sync plus a comfortable outage of the service, and never below a few minutes of peak WAL, see "How far the slot trails".

No change to `pg_hba.conf` is needed: a logical replication connection names the database and matches the same rules as other connections of the user. The replication connection authenticates with a password (`scram-sha-256`, `md5` or `password`) and uses TLS with the configured certificate when "Enable SSL verification" is on.

A table that does not meet the requirements is not offered with the sync mode `streaming` in the catalog, and a full sync that is asked to stream it fails before it creates anything. Such a table is never added to a publication: PostgreSQL refuses updates and deletes on a published table without a replica identity, so adding it would break the application that writes to it.

## Turning it on

1. Select the tables with the sync mode `streaming` (see [DISCOVERY.md](../DISCOVERY.md)). Tables with other sync modes are synced by full and incremental syncs as before.
2. Set `scheduling.streaming.enabled` on the connector. The scheduler creates the streaming job of the connector, `<connector id>-streaming`.
3. The streaming service claims the job. It creates the publication and the slot and reads the tables itself, in chunks, between the changes it applies ([postgresql-snapshot-while-streaming.md](postgresql-snapshot-while-streaming.md)). No full sync is needed, and none should be run for a large table: a full sync keeps its slot unread until it completed.

A full sync still works: it creates the other slot, reads the tables in its snapshot and leaves their snapshots to the streaming job, as described below. It can also run before the flag is set.

Streaming needs selected streams. A connector without a selection does not stream, because nothing else says which tables to publish.

## Design

### One publication and two slot names per connector

The publication is named `elastic_<connector id>_<cluster hash>_<connector hash>`: the connector id in lower case with everything outside `a-z0-9_` replaced by `_`, cut to 32 characters, followed by the first 8 hex digits of the SHA-256 of the cluster UUID of Elasticsearch (`cluster_uuid` of `GET /`) and the first 8 of the SHA-256 of the connector id. That is at most 61 bytes, a valid identifier for every connector id. Two connectors never share a name, and neither do two deployments with the same connector id: a restored or staging cluster that points at the same database has another cluster UUID, so it creates and cleans up its own slot and publication and does not touch those of the other. An operator can tell from `pg_replication_slots` which connector and which cluster a slot belongs to: `printf %s <cluster_uuid> | sha256sum | cut -c1-8` gives the cluster part.

If Elasticsearch reports no cluster UUID, or the API key may not call `GET /` (`monitor` cluster privilege), a full sync of streamed tables and the streaming job fail with a message that says so, and nothing is created.

A slot has that name or that name followed by `_b`. One of them serves the stream. A full sync creates the other one, and the first is dropped when the first streaming job after that full sync starts. Outside a full sync a connector has one slot.

A slot uses the `pgoutput` plugin, which is part of PostgreSQL. One slot serves all streamed tables of the connector, so there is one position, a WAL location (LSN). The streaming job stores it as `position`: `{"lsn", "timeline", "slot"}`. Where a full sync read a table is the `start_position` of its stream on the job: the `lsn` at which the slot starts, the name of the `slot`, the identifier of the database cluster (`system`) and the `timeline` the position is on, the `oid` of the table and the names (`key`) and types (`key_types`) of its primary key columns as they were when the full sync read it. A stream continues at `position` when that is in the slot of its start position, and at its start position otherwise, which is the case right after a full sync.

### Full sync: a snapshot at the start of the slot

A full sync with tables selected for streaming:

1. Checks the server, the user and the tables, and creates or updates the publication.
2. Creates the slot the stored positions do not use, with `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput` on a replication connection. A leftover slot of that name is dropped first. PostgreSQL returns the consistent point of the slot and the name of a snapshot of the database at exactly that point.
3. Reads every table of the sync in that snapshot: each page runs in a `REPEATABLE READ` transaction that starts with `SET TRANSACTION SNAPSHOT`. The replication connection stays open until the last table is read, because the snapshot exists as long as the session that exported it.
4. Saves the consistent point with the checkpoint of every streamed table. The full sync leaves them in the cursor of the connector. The next claim of the streaming job takes them as the start positions of its streams and clears `position`.

The index then holds the database as it was at the consistent point, and the slot delivers every transaction that committed after it. Nothing is read twice and nothing falls between snapshot and stream. Deletes made while the full sync ran are in the slot, so no deleted row stays in the index.

Every full sync starts a new slot. That keeps the rule simple (the position of a completed full sync is always the start of its slot), repairs a lost slot, and means a scheduled full sync is the recovery from every resync error.

The slot of the last completed full sync stays until the new start positions are stored. A full sync that fails, or whose service is killed, therefore leaves the stream as it was: the streaming job continues from its stored position on its slot, and repeats the changes over whatever the failed full sync wrote. It drops the slot the failed full sync created, which would only retain WAL.

The cost: the snapshot holds back vacuum for as long as the full sync reads, and the slot retains the WAL written since it was created until the first streaming job confirms it. Both are the cost of an initial snapshot in any change data capture. Schedule full syncs of large databases rarely when streaming is on.

### A full sync that outlasts the WAL the server keeps

Start streaming without a full sync, as in "Turning it on": the streaming job reads the slot while it takes the snapshot, so the slot never has to keep more than about a minute of WAL. What follows is for a full sync that runs anyway.

Nothing reads the new slot until the full sync completed, so the slot has to keep every byte of WAL the whole server writes meanwhile, other databases included. When that is more than `max_slot_wal_keep_size`, PostgreSQL invalidates the slot and streaming can't start from the full sync. A first full sync of 100 million rows ran 8 hours 16 minutes this way and was worth nothing at the end.

The full sync says so at the start and stops as soon as it happens:

- At the start it reads the estimated rows and bytes of its tables (`pg_class.reltuples`, `pg_table_size`), `max_slot_wal_keep_size`, and the end of the WAL twice, 3 seconds apart. It assumes a read rate of 3,000 rows a second, which is what the run above measured, and 150 bytes per row for a table that was never analyzed. When the server writes more WAL in the estimated time than it keeps, the log has a warning with the numbers: "The handover of this full sync to streaming is at risk". The full sync runs whatever the estimate says. With `max_slot_wal_keep_size = -1` the slot can't be lost and the log says once how much WAL the disk has to hold.
- Once a minute while it reads, it looks at the slot in `pg_replication_slots`. A slot that is `lost`, has an `invalidation_reason` (PostgreSQL 17), is `conflicting` or is gone fails the full sync at once. The error says how many rows were read in how much time, the value of `max_slot_wal_keep_size`, and what to do: raise it for the time of the first full sync, or reduce the other write load on the server.
- A slot that is `unreserved`, or whose `safe_wal_size` lasts less than the rest of the read at the WAL rate of the last minute (and always when it lasts less than 5 minutes), is logged as a warning once, with the time left. While it lasts the `sync_health` of the job is `degraded` with the issue `replication_slot_at_risk`.

The failed full sync keeps its checkpoints, and the next one starts its streamed tables over with a new slot.

### Open transactions when the slot is created

PostgreSQL creates a logical slot only after every transaction that was writing when the slot was requested has ended. It has to: the snapshot of the slot must not contain half of a transaction the slot does not deliver. A transaction that only reads does not count, one that is idle after a write does, and so does a prepared transaction nobody finished. Nothing in the connector can shorten this wait.

What the full sync does while it waits:

- After 10 seconds, and then every minute, it logs a warning that names what the slot waits for: `backend 4711 of user 'app' (application 'nightly import'), idle in transaction, open for 512 seconds`, or `prepared transaction 'forgotten' of user 'app', open for 86400 seconds`. State and age of another user's backend are only visible to a member of `pg_read_all_stats`, without it the warning has pid, user and application.
- After "Wait for open transactions" (`slot_creation_timeout`, 300 seconds) it fails with the same names. PostgreSQL drops the half-made slot when the connection closes.
- The stream is not affected: it continues from the slot and the positions of the last completed full sync, and the next scheduled full sync tries again.

On a standby a new slot also waits for the primary to log which transactions are running. A busy primary does that every 15 seconds, an idle one only when something is written: creating the slot took 7 to 64 seconds on an idle primary. `SELECT pg_log_standby_snapshot()` on the primary ends the wait. The warning then names no transaction.

There is no retry inside the job. A transaction that has been idle for minutes rarely ends within the next ones, and a full sync that waits holds the stream paused. Raise the setting for databases with long batch transactions, and look for prepared transactions (`SELECT * FROM pg_prepared_xacts`) when a full sync fails this way for no visible reason.

### Tables that are not streamed

A table that is selected as `full` or `incremental`, and every table of a connector without streamed tables, is read by a full sync in one `REPEATABLE READ` transaction of its own: all its pages see the table as it was when its first page was read. Read page by page in separate statements, a row whose key moved from in front of the reader to behind it was missed and its document deleted, and one that moved the other way was indexed twice. At 300,000 rows with about 3,000 key moves and 1,200 deletes during the sync, that was 1,237 to 1,326 missing rows and as many duplicates per sync before, and none with the transaction.

What it costs: the transaction holds back vacuum in the whole database for as long as the table is read, like `pg_dump` of that table. In the same run the table collected 12,000 to 33,000 dead tuples in 55 seconds of reading under 400 writes per second, which autovacuum removed afterwards. The transaction turns `idle_in_transaction_session_timeout` off for itself, because it is idle while Elasticsearch indexes a page.

When the transaction is lost, because the connection dropped or a standby cancelled it for a recovery conflict, a warning is logged and the rest of the table is read without it, as before. A full sync that continues after an interruption skips the tables it had finished and reads an unfinished table again from its start, in a new transaction. Continued after the saved key, a row whose key moved from behind that key to in front of it while no sync ran would be in neither part, and its document would be deleted. What stays until the next full sync is the document of a row the interrupted sync wrote and that was deleted, or got another key, before the table was read again.

Changes made after the first page of a table are not in its documents until the next sync, as with any copy.

### Interrupted full syncs

A full sync that is interrupted continues from its saved checkpoints ([CHECKPOINTS.md](../CHECKPOINTS.md)). Its snapshot is gone with the connection, the slot is not. The resumed sync keeps the slot when it exists, is not invalidated and still starts at the position in the checkpoints. For the streamed tables it reads the remaining rows after the saved key as they are now, and streaming repeats every change since the start of the slot over them, which ends in the current rows. Tables the slot does not cover are read again from their start, see "Tables that are not streamed".

If the slot can't be kept, because it is gone, invalidated, on a server that lacks its history, or was read by a streaming job that ran in between, the full sync does not continue. It starts over as a new full sync with a new slot and reads every table again. What the interrupted sync wrote can't be completed into a consistent copy: a row it read and that was deleted before the new slot starts is in no slot, and a continued sync does not delete documents it wrote itself.

A streaming job that runs between a failed full sync and its resume has a position from before the new slot. It fails with "Run a full sync" and its streams go back to `snapshot: pending`, so streaming is down until the full sync completed.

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

While the last message of the server is such a keepalive, the stream is caught up and `sync_health.lag_seconds` is 0. `sync_health.source_time` is the clock of that keepalive, so it shows when PostgreSQL was last heard from. A keepalive names the WAL the sender has read, which is not the end of the WAL while the sender waits: with `synchronized_standby_slots` it sends nothing to a failover slot before the listed slots have it, also when one of them does not exist on a promoted server. The stream compares each keepalive with the end of the WAL. A sender that stays behind it for 20 seconds is not caught up, the lag counts from when it was first seen behind, and one warning names the position and the setting.

The slot only advances when the connector sends a standby status update, and the connector only reports positions that the framework saved: `position_saved` passes the saved LSN on as the flushed position. A status update is sent on every save, every 10 seconds, and when the server asks for one, always with the last saved LSN. `confirmed_flush_lsn` of the slot is therefore never ahead of `position` on the streaming job, and a job that dies loses nothing.

On start, a slot whose `confirmed_flush_lsn` is ahead of the stored position means someone else moved the slot, or a full sync that did not complete replaced it. Changes between the two positions may be gone, so the job asks for a full sync.

### Failover and restored servers

An LSN only means something on the history it was read from. A standby that is promoted starts a new timeline at the point up to which it had replayed the log of the old primary. If the connector had read further than that, it holds a position, and documents, of changes the new primary never had. Once the new primary has written past that LSN on its own timeline, nothing about the number says so.

The stored position is not enough to tell. It is saved at most every `elasticsearch.bulk.checkpoint.interval` seconds, and the index already has the changes read since. A promoted server that has the stored position can still lack those. So a timeline change needs a full sync, with one exception: a failover slot on servers where the primary waits for its standby before it sends a change to the connector.

A full sync therefore stores what `IDENTIFY_SYSTEM` reports with the start positions: the system identifier of the cluster and the timeline. Every time a streaming job connects, it compares them with the server it reached:

| The server reports | The job |
| --- | --- |
| The stored system identifier and timeline | continues |
| A later timeline that left the stored one at or after the stored position (`TIMELINE_HISTORY`), and the slot is a synchronized failover slot, see below | continues, and stores the new timeline in its next `position`. The log says so |
| A later timeline that left the stored one at or after the stored position, with any other slot | fails with `StreamingResyncRequired`: "the server left timeline 1 at 0/3BA5C30 and is on timeline 2: it was promoted, and the index can hold changes the connector read after the stored position ..." followed by what is missing |
| A later timeline that left the stored one before the stored position | fails with `StreamingResyncRequired`: "the server left timeline 1 at 0/3BA5C30, before the stored position 0/411CEC8" |
| A timeline whose history does not contain the stored one | the same |
| Another system identifier: another cluster, or one restored from a dump | the same |
| An error for `IDENTIFY_SYSTEM` | fails with a setup error and keeps its position: a failover could not be detected. A full sync fails the same way before it creates a slot. A lost connection is retried |

A synchronized failover slot is decided on the server the job reached after the promotion, from three things:

1. `pg_replication_slots.failover` is true for the slot. The column exists from PostgreSQL 17.
2. `pg_replication_slots.synced` is true for the slot: this server received the slot from the old primary while it was a standby (`sync_replication_slots`). The flag stays set after the promotion.
3. `synchronized_standby_slots` is not empty. With it a primary does not send a change to a failover slot before the listed standbys have it. The connector can only read the setting of the promoted server and takes it as the configuration of both, so set it on every server that can become primary. A promoted server then waits for those slots too: until each of them exists there and its standby is connected, the stream gets no change and reports a growing lag.

On PostgreSQL 13 to 16 there is no failover slot, so every timeline change needs a full sync, also where an extension or a managed service copied the slot.

The connector creates its slots without the failover option. To use the exception, turn it on once per slot on a replication connection of the primary: `ALTER_REPLICATION_SLOT "<slot>" (FAILOVER true)`. A full sync creates a new slot, which needs it again.

Before that, the checks of the slot apply: a slot that does not exist, which is what a failover leaves unless something copied the slot, and a stored position after the end of the log of the server both ask for a full sync.

All of this is about a connector that reaches the new primary under the host and port it is configured with, through a virtual address or a DNS name. A host or port that is changed in the configuration clears the position, as every changed setting the position depends on does (see [STREAMING.md](../STREAMING.md#changed-settings)), and the stream waits for a full sync whatever the new server has.

This matters where slots survive a failover: PostgreSQL 17 failover slots (`sync_replication_slots`), `pg_failover_slots`, and managed services that copy slots to their standbys. Only the first can continue without a full sync.

Not detected: a server that was set back in time on the same timeline, such as a file system snapshot that is started without recovery. It has the stored system identifier and timeline, and after it wrote past the stored position it is indistinguishable from the original. Run a full sync after such a restore.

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
| The user loses `SELECT` on a streamed table | The job fails with "may not read table" and starts again with its delay. The position of the table is kept, and streaming continues from it when the user can read the table again. No full sync is needed while the slot still has the changes |
| Partition attached or detached | Streaming continues, a partition is a table of its own |

A drop, a new table under an old name and a table that leaves the publication send no change. The job checks its tables against the catalog once a minute.

A resync error names the affected tables and sets only their streams back to `snapshot: pending`. The other tables continue to stream from `position` when the scheduler starts the job again, the affected ones after the next full sync. When every table is affected, `position` is cleared. The scheduler only starts the job again while a table has a snapshot. Where this page says that a resync error is repaired by the next full sync, the next attempt of the streaming job now reads the affected tables itself ([postgresql-snapshot-while-streaming.md](postgresql-snapshot-while-streaming.md)), unless a full sync is unfinished.

### Connection loss

When the replication connection fails or the server shuts down, the connector connects again and continues from the last position it yielded, up to "Retries per request" times with a growing pause. Keys read after that position are read again. Before every start it checks the slot, so an invalidated slot ends the job with a resync error on the first attempt.

### Connections that go silent

A firewall, a load balancer or a failed host can drop a connection without closing it. Nothing arrives anymore, and without a timeout a statement or a stream waits forever. Three things bound that:

| Setting | Default | What it does |
| --- | --- | --- |
| "Statement timeout" (`query_timeout`) | 300 s | The driver gives up on a statement, or on the next batch of rows of an advanced rule query, after this time. It has to be above the slowest statement of a sync, which is usually a page of an incremental sync on a cursor column without an index. 0 turns it off |
| "Network timeout" (`network_timeout`) | 60 s | Every connection gets TCP keepalive: probes after half of this time without traffic, the connection is closed after the other half without an answer. On Linux, data that is sent and not acknowledged closes it after the same time (`TCP_USER_TIMEOUT`). Also the time to connect. 0 leaves it to the operating system, which notices after about two hours |
| The same, on the replication connection of a streaming job | 60 s | The connector asks the server for a reply with every status update, every 10 seconds. A connection on which nothing arrives for the network timeout, or for `wal_sender_timeout` of the server if that is longer, is given up and the stream connects again |

What happens then is what happens when a connection fails: a statement is tried again "Retries per request" times and the sync fails, a stream connects again and the job fails when it can't. Nothing is deleted, the position is kept, and the next attempt of the job continues.

Measured with a proxy that stops forwarding (statement timeout 8 s, network timeout 8 s, `wal_sender_timeout` 10 s, 2 retries): a silent replication connection was noticed after 10.5 s and the same job continued on a new connection. With every connection silent a streaming job failed after 23 s, with only the query connections silent after 26 s. With packets dropped by `iptables` on Linux and a statement timeout of 600 s, a full sync failed 30 s after the packets stopped, through keepalive alone.

A new slot that waits for the server is the exception: the request has no reply to ask for, so on a connection that stopped forwarding it ends after "Wait for open transactions". TCP keepalive still ends it when packets are dropped.

The server side has its own settings, which the connector does not change: `tcp_keepalives_idle` and its siblings end the backend of a connector that vanished, and `wal_sender_timeout` ends its replication connection.

### Wide rows

PostgreSQL sends the whole new row with every change, although the connector only uses the key. A row change of more than 1 MiB is therefore reduced while it arrives: values above 64 KiB are skipped as they come off the socket and never held in memory. No key column can be that large, an index entry has to fit in a third of a page.

Rows are then read with a limit per value, "Largest column value" (`max_column_size`, 1 MiB), in full syncs, incremental syncs and streaming alike:

| Column type | A value above the limit |
| --- | --- |
| `text`, `character varying`, `citext` | is indexed up to its first `max_column_size` characters |
| `bytea`, `json`, `jsonb`, `xml`, arrays and every other type that can be large | is indexed as null |
| Numbers, dates, booleans, uuids, enums, network addresses, key columns | have no limit, they are small |

The database does the cutting, so the value never reaches the connector. For `text` and `bytea` the size is the size in bytes. For other types it is the stored size, and for a value whose stored size is above a hundredth of the limit also the size of its text, because compression can make the stored size much smaller.

Every row this is done to is logged with table and key: `Table 'docs', row {'id': 5}: body above the limit of 1048576 bytes per value`. After 10 rows of a table the log counts instead, one line per 1,000 rows.

With the default, a document can still exceed `elasticsearch.bulk.max_text_document_size` (3 MiB) when several columns of a row are near the limit. The framework then drops the document, logs its id, and keeps the document the row had before. Lower the limit for such tables. With `max_column_size: 0` nothing is cut, and memory use is that of the largest row several times over.

Measured: a table with values of 1, 10, 50 and 200 MB and a 5 MB `jsonb` value. Full sync, an update that rewrites the 200 MB value, an insert of 50 MB and a transaction that inserts five rows of 50 MB: the service stayed between 73 and 111 MB of memory. Before, the same run took it to 1.2 and 1.6 GB, which it did not give back.

The values still cross the network once per change, from the slot. A publication with a column list would avoid that, and is not used on purpose: PostgreSQL refuses updates and deletes of a table whose published column list lacks a replica identity column, so a later `REPLICA IDENTITY FULL` on a streamed table would break the application that writes to it.

### The replication client

`asyncpg` does not speak the replication protocol. [`replication.py`](../../app/connectors_service/connectors/sources/postgresql/replication.py) is a client for the part of the protocol that logical replication uses: startup of a `replication=database` connection, password authentication, TLS, simple queries, and the copy stream with standby status updates. [`pgoutput.py`](../../app/connectors_service/connectors/sources/postgresql/pgoutput.py) decodes the messages of the plugin. Both are plain `asyncio` and add no dependency. See "Alternatives" for why.

## Failure modes

| What happens | Result |
| --- | --- |
| The service is killed | The slot keeps everything after the last saved position. Another service takes the job over after 60 seconds without a report and continues from that position. Changes since then are applied again |
| The service is stopped | The job is suspended at its last acknowledged position and continues on start |
| Elasticsearch is slow or down | Nothing is acknowledged, the slot does not advance, WAL accumulates. Status updates keep the replication connection alive while nothing is read, and the job continues when Elasticsearch answers again. With several services, another one can try to take the job over after 60 seconds: it fails on the active slot and the job ends in `error` |
| The slot falls more than `max_slot_wal_keep_size` behind | PostgreSQL invalidates it (`wal_status = lost`). The job fails with `StreamingResyncRequired`, `position` is cleared and every stream goes back to `pending`. The next attempt of the streaming job, 15 seconds to 15 minutes later, creates a new slot and reads every table again in place. The index keeps its documents meanwhile, and documents of rows that were deleted are removed when the table was read |
| The slot is dropped by someone | The same |
| The slot of a running full sync is invalidated or dropped | The full sync fails within a minute and names `max_slot_wal_keep_size`, see "A full sync that outlasts the WAL the server keeps" |
| The publication is changed so that it no longer publishes inserts, updates, deletes or truncates (`ALTER PUBLICATION ... SET (publish = ...)`) | Noticed when a job starts and once a minute while it runs: the job fails with `StreamingResyncRequired`, names the missing operations and the statement that publishes them again, and `position` is cleared, because changes of that kind made meanwhile were not streamed. The next full sync runs the statement itself. A change that is reverted between two checks is not noticed |
| A slot on a standby is invalidated by a recovery conflict | The connection ends with "conflict with recovery", the job connects again, finds the slot invalidated and asks for a full sync. Set `hot_standby_feedback = on` on the standby |
| Failover to a standby | The slot does not exist on the new primary: the same. If something copied the slot, the job asks for a full sync too, unless it is a synchronized failover slot of PostgreSQL 17 and the primary waits for its standby, see "Failover and restored servers" |
| A connection stays open and delivers nothing | Noticed within the statement timeout or the network timeout, see "Connections that go silent". The sync fails or the stream connects again, nothing is deleted |
| A transaction that wrote is open, or prepared and never finished, when a full sync creates its slot | The full sync waits, names the transaction in the log and fails after "Wait for open transactions". The stream continues |
| Two tables of the connector can give rows the same document id, and "Deconflicted document ids" is off | Every sync fails before it reads, with the names of the tables. When the ids are only equal for a key value that contains `_`, the sync runs and logs a warning, see [document-ids.md](document-ids.md#the-check) |
| "Deconflicted document ids" was changed | The streaming job ends, the next one asks for a full sync, which indexes every row under its new id, deletes the documents with the old ids and creates a new slot, see [document-ids.md](document-ids.md#changing-it) |
| A row has a value above "Largest column value" | Text is cut, other types are indexed as null, a warning names table and key, see "Wide rows" |
| Cleanup, or a full sync that needs the name, finds a slot that a backend reads (`active_pid`) | The slot is not dropped and its reader is not ended: a job may still stream from it. Cleanup keeps the publication too, logs a warning that names the backend and tries again on the next scheduler pass. A full sync fails with the same message. A streaming job that finds the slot it does not use still read logs a warning and streams on |
| A worker that was replaced still reads the slot: it hangs, or the server has not noticed that its connection is gone | The job that starts terminates that backend (`pg_terminate_backend`) and reads the slot. The slot has the cluster in its name, so the reader is a worker of this deployment. Without this the new job fails with "replication slot is active" until `wal_sender_timeout` ends the old connection, 60 seconds by default and never when it is 0. A job that connects again after a lost connection only ends its own old backend, so a replaced worker that wakes up does not end its successor. Its writes are refused by the fence of the framework ([operations.md](operations.md)) |
| A long transaction is open on the server | Changes of other transactions are still delivered. The WAL since the start of the long transaction is retained, as for every logical slot |
| A transaction changes millions of rows | PostgreSQL decodes it at commit and spills to disk above `logical_decoding_work_mem`. The connector processes it in batches. The position moves when its commit is processed, so a job that restarts in the middle starts the transaction again |
| A write is rejected by Elasticsearch | It is skipped and recorded on the job, the position moves on ([operations.md](operations.md#rejected-documents)). The next full sync writes the row again |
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

- `active = false` with a growing `retained_wal` means the streaming job does not run. Look at its `status`, `restart` and `release_at` (`GET .elastic-connectors-sync-jobs/_doc/<connector id>-streaming`).
- `lag` is what the connector has not confirmed. It includes up to `elasticsearch.bulk.checkpoint.interval` seconds (30) of changes that are indexed and not yet saved.
- `wal_status = unreserved` means the slot is about to be invalidated. The job logs a warning when it starts in that state.

**Turning streaming off is a pause with a deadline.** Clearing `scheduling.streaming.enabled`, or canceling the streaming job, ends the job as `canceled`. Slot and publication stay until `release_at` on the job, 24 hours later by default (`service.streaming_pause_retention`, or `scheduling.streaming.pause_retention` on the connector). The slot retains WAL meanwhile. Setting the flag again before the deadline continues from `position` in the same slot without a full sync, as long as the slot is not invalidated. After the deadline the connector drops the slot and the publication, and streaming needs a full sync. Selecting another sync mode for all tables drops them within a scheduler pass. If the publication was created by someone else, the connector logs the `DROP PUBLICATION` statement to run.

**Changed configuration.** A change of `password`, `fetch_size`, `retry_count`, `advanced_rules_statement_timeout`, `cursor_column`, `table_cursor_columns`, `cursor_overlap`, `query_timeout`, `network_timeout` or `slot_creation_timeout` restarts the reader at its position in a new generation of the job. A change of any other field, such as host, database, schema or tables, clears the position: the connector drops slot and publication on the server the old configuration points at, and the next full sync creates them again.

**Leftovers.** The framework can't clean up after a connector that is deleted while none of its jobs runs, or whose configuration is pointed at another server while the old one can't be reached ([README.md](README.md#cleanup-release_streaming_resources)). Find and remove what is left:

```sql
SELECT slot_name, active, wal_status FROM pg_replication_slots WHERE slot_name LIKE 'elastic_%';
SELECT pg_drop_replication_slot('elastic_my_connector_9f8e7d6c_1a2b3c4d');
DROP PUBLICATION "elastic_my_connector_9f8e7d6c_1a2b3c4d";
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
- A stream that fails with `StreamingResyncRequired` (lost slot, changed primary key, table created again, publication changed) is read again by the next attempt of the streaming job, without a full sync. The error stays in `restart.last_error` and in the events of the job.
- Row-level security applies: the connector reads rows as its user, so a change of a row the user can't see deletes its document.
- Changes that are not in the WAL of the published tables are not seen: rows changed while the table was out of the publication, and `ALTER TABLE` rewrites, which change no row.
- A publication someone else created must not have a row filter and must not use `publish_via_partition_root`: the full sync and the streaming job fail with the reason. A column list has to contain the primary key.
- Failover needs a full sync, unless the slot is a synchronized failover slot of PostgreSQL 17 and `synchronized_standby_slots` is set. Slots are not created with the failover option. A server set back in time on its timeline is not detected.
- Table names decide document ids. A connector that existed before "Deconflicted document ids" refuses tables whose ids can collide, and turning the setting on costs a full sync ([document-ids.md](document-ids.md)).
- Logical decoding on a standby (PostgreSQL 16) needs the publication on the primary and `hot_standby_feedback = on` on the standby.
- The replication connection supports password authentication only: no GSSAPI, SSPI or client certificates, and no channel binding. It sends a status update every 10 seconds, so `wal_sender_timeout` has to stay above that.
- A numeric or other key whose driver value prints differently from its SQL text works, because both syncs build ids from the driver value. It is the reason the type of a key column can't change without a full sync.
- Managed services were not tested, see "Managed services" for what a review of their documentation found.
- Several schemas need several connectors, as for full syncs. Each has its own slot.
- Limits of the framework apply: takeover after a crash takes `service.streaming_takeover_timeout` (60 seconds), a failing job is started again after a delay of 15 seconds to 15 minutes (`restart.next_attempt_at` on the job) while the slot retains WAL, a paused job retains WAL until its deadline, and a worker that can't reach Elasticsearch keeps the slot until it stops, so the worker that took its job over retries `retry_count` times and then fails ([README.md](README.md)).
- Through PgBouncer in transaction mode the connector needs prepared statement support: PgBouncer 1.21 or later with `max_prepared_statements` above 0. Without it statements fail now and then with "prepared statement does not exist": 3 of 8 syncs in one run, a stream that fell behind in another, nothing in a third, and never with it. Nothing is deleted by a sync that fails this way. Replication connections pass through PgBouncer 1.26.
- One connector applies about 7,000 to 8,500 changes per second. A burst above that is applied later: after about ten million row changes in eight minutes the stream was still behind sixteen minutes after the writes stopped.
- A row whose document exceeds the field limit of the index stops the streaming job, and every job after it, until the limit is raised or the row is changed. The framework treats that error as one that must not be skipped.
- Test results, including what was not tested, are in [postgresql-test-report.md](postgresql-test-report.md).

## Managed services

**Reviewed, not tested.** Nothing here ran against a managed service. The code was read against the documentation of Amazon RDS, Amazon Aurora, Google Cloud SQL and Azure Database for PostgreSQL flexible server, in December 2026. "Inferred" marks what follows from how PostgreSQL works and is not stated by the vendor.

### Settings

| | Amazon RDS | Amazon Aurora | Cloud SQL | Azure flexible server |
| --- | --- | --- | --- | --- |
| Logical decoding | `rds.logical_replication = 1` in the parameter group, reboot | The same in the cluster parameter group, reboot of the writer | Flag `cloudsql.logical_decoding = on`, restart | Server parameter `wal_level = logical`, restart |
| Replication privilege | `GRANT rds_replication TO "user"` | The same | `ALTER USER "user" WITH REPLICATION`, run by a member of `cloudsqlsuperuser` | `ALTER ROLE "user" WITH REPLICATION`, run by the server admin |
| Publication | `GRANT CREATE ON DATABASE db TO "user"` and the user owns the tables. Tables usually belong to the application role, so the normal path is that their owner runs the `CREATE PUBLICATION ... FOR TABLE` statement the full sync prints | The same | The same | The same |
| Endpoint | The instance. In a Multi-AZ DB cluster the writer endpoint | The cluster writer endpoint. Readers can't decode | The instance | The server, port 5432 |
| Authentication | A user with a password. Not a member of `rds_iam` | The same | A built-in user with a password | A user with a password, not a Microsoft Entra principal |
| TLS | Required by default from PostgreSQL 15 (`rds.force_ssl`). Works with "Enable SSL verification" off. To verify, paste the RDS CA bundle and use the endpoint name as host | The same | With verification the host has to be the DNS name in the certificate, an IP address fails | Required by default. Paste the root certificates, never intermediates |
| `max_slot_wal_keep_size` | Settable, default -1: set it | Listed, whether it can be changed was not found | Flag, set it | Read-only, -1 |
| Slots and WAL senders | Defaults suffice | Defaults suffice | 10 each by default | 10 each by default, high availability uses 4 slots and 2 senders itself |

### Risks

| # | Service | Risk | Effect | State |
| --- | --- | --- | --- | --- |
| 1 | All | **Token authentication.** A user that authenticates with an IAM or Entra token passes the checks, because they only look at the replication privilege. The token is sent as password and expires after 15 minutes (RDS) to an hour | The first connection works, every later one fails: pool connections, each new replication connection, each reconnect of a stream | Open. Use a password user |
| 2 | Azure | **Unused slots are dropped under storage pressure**, and the server becomes read-only at 95% storage. `max_slot_wal_keep_size` can't be set. During a full sync both slots of the connector are unread | After a long full sync on a database with a high WAL rate the first streaming job finds no slot and asks for a full sync again | Open. Keep storage headroom, turn storage autogrow on |
| 3 | RDS, Cloud SQL | **No slot invalidation by default.** A paused stream or a deleted connector leaves a slot that retains WAL until the storage is full | Database outage | The full sync warns. Set `max_slot_wal_keep_size` |
| 4 | RDS Multi-AZ DB cluster, Azure with `pg_failover_slots`, Aurora Global Database | **A slot that is copied to the new primary.** A logical WAL sender delivers a commit before a standby confirmed it (inferred), so the connector can be ahead of the promoted server | Without detection: the stream continues and misses changes | A timeline change asks for a full sync, if the service reports timelines as PostgreSQL does. Not tested on these services |
| 5 | Aurora | **Failover inside a cluster is not documented for logical slots.** Aurora keeps its log in the storage layer. Whether a slot survives, and what `IDENTIFY_SYSTEM` and `TIMELINE_HISTORY` return, could not be found | Unknown. An error for `IDENTIFY_SYSTEM` fails the full sync and the streaming job | Open. Run a failover test before relying on streaming on Aurora |
| 6 | RDS Multi-AZ instance, Cloud SQL HA | **Failover onto the same storage.** The slot survives and the timeline does not change (inferred) | The stream continues. Changes the old primary acknowledged and the storage lost can't be detected, as on any crash recovery | Inferred |
| 7 | Aurora, RDS Multi-AZ DB cluster | **A reader endpoint.** The checks accept a standby of PostgreSQL 16 or later, Aurora readers can't decode and cluster readers can't create slots | The full sync fails with the error of the server when it creates the slot or the publication | Open, the message could say "use the writer endpoint" |
| 8 | All | **Poolers and proxies.** RDS Proxy has no replication mode. AlloyDB managed pooling refuses users with the replication privilege. Transaction pooling also breaks reading in a snapshot | Startup error or a hang when the slot is created | Connect to the instance directly |
| 9 | All | **Idle connections dropped by the network.** AWS Network Load Balancers and PrivateLink drop a flow after 350 s without traffic, Cloud SQL after 10 minutes. The snapshot connection of a full sync is idle for the whole sync | The snapshot is lost, the rest is read without it and a warning says so | Mitigated: TCP keepalive on every connection, probes after 30 s by default |
| 10 | Aurora (default 24 hours), others if set | **`idle_in_transaction_session_timeout`** ends the connection that holds a snapshot | The same | Closed: both snapshot connections turn the timeout off for themselves |
| 11 | AWS | **`wal_sender_timeout` is 30 s** instead of 60 s. The connector reports every 10 s | A service whose event loop is blocked for 20 s loses the replication connection and connects again | Keep `wal_sender_timeout` at 30 s or more |
| 12 | Cloud SQL, Azure | **TLS verification by IP address or private endpoint** fails on the host name. The connector has no mode that verifies the CA without the name | Configuration error with "Enable SSL verification" on | Use the DNS name of the certificate |
| 13 | All | **Major version upgrades and blue/green switchovers** need the slots gone, or delete them | The DBA has to turn streaming off first, see "Pause and off are different". Afterwards the stream asks for a full sync | By design |
| 14 | Cloud SQL | **Ending the backend that still reads a slot** needs `pg_signal_backend` when that backend belongs to another user, which happens after the user of the connector was changed | The full sync fails and names the statement to run | Closed with a clear error |
| 15 | Azure | The warning about `max_slot_wal_keep_size` can't be acted on | Noise in the log of every full sync | Open |
| 16 | Aurora Serverless v2 | Does not pause while logical replication is on | Cost | By design of the service |

What the review did not find: a service on which the privilege check wrongly refuses. `ALTER ROLE ... REPLICATION` sets the standard attribute on Cloud SQL and Azure, and membership of `rds_replication` covers RDS and Aurora, also through `rds_superuser`.

## Alternatives

**A driver with a replication API (`psycopg2`).** It is the only maintained Python driver that speaks the protocol. Rejected because it is a C extension under the LGPL with a blocking API, its binary wheels bundle their own `libpq` and OpenSSL, which the FIPS image can't use, and building it from source needs `libpq` headers in every image. It would also be a second PostgreSQL driver next to `asyncpg`, with its own TLS and authentication settings. The part of the protocol that is needed is small and specified, so the connector implements it on `asyncio` with the TLS stack of Python. The price is owning authentication code: SCRAM-SHA-256 and MD5 are implemented, other methods are not.

**Polling the slot over SQL** with `pg_logical_slot_peek_binary_changes` and `pg_replication_slot_advance`, on the existing `asyncpg` connection. Rejected for three reasons. A slot created with the SQL function has no snapshot, so the full sync could not read at the slot's consistent point and every handoff would rely on replaying a window. Each call decodes from the slot's restart point again and returns whole transactions, so a large transaction is materialized on the server for every poll until it is confirmed. And there is no keepalive: the position of an idle slot only moves by polling and advancing.

**Decoding the values of a change into the document.** See "Streaming: keys from the log, rows from the table". It would also need `REPLICA IDENTITY FULL` or a read per row for TOAST values.

**Streaming large transactions while they are open** (`proto_version '2'`, PostgreSQL 14). It moves buffering from the server to the client, which would have to hold or spill the changes until the commit decides whether they count. Version 1 lets PostgreSQL do that with `logical_decoding_work_mem`.

**One slot per table.** Positions would be independent and a resync would affect one table. Rejected because slots are a limited resource on the server, each retains WAL separately, and a transaction over two tables would be applied in two halves.

**Keeping the slot across full syncs** and storing `pg_current_wal_lsn()` as the start position, as the MongoDB connector does with its cluster time. Rejected because it gives up the exact snapshot for a replay window, and a lost slot would need its own recovery path.

**Raising a resync error on `TRUNCATE`.** It needs no framework support, but a table that is truncated and reloaded every night would stop streaming every night.
