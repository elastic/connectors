# Microsoft SQL Server: streaming with change data capture

A [streaming sync](../STREAMING.md) of the Microsoft SQL Server connector applies inserts, updates and deletes to the index a few seconds after they are committed. It reads them from the change tables that SQL Server change data capture (CDC) fills from the transaction log. It needs no driver or dependency beyond the SQL connection the connector already has.

Tested against SQL Server 2019 and 2022 Developer Edition on Linux. See [Known limits](#known-limits) for what was not tested, and [mssql-test-report.md](mssql-test-report.md) for the hardening campaign through the service.

## Design

### Streams and positions

Every table is a stream named `table:<schema>.<table>`, the same stream a full or incremental sync uses. A full sync stores where it read a table in the checkpoint of the stream, next to the state of the other sync types:

```json
{
  "stream": "table:dbo.orders",
  "complete": true,
  "state": {
    "pk": ["30000"],
    "cursor": {"column": "updated_at", "value": "2026-12-15T21:39:42.537", "pk": null},
    "cdc": {"lsn": "0x0000002E000063800017", "committed_at": "2026-12-15T21:39:42.537000Z"}
  }
}
```

The full sync leaves that state in the cursor of the connector. The next claim of the streaming job, `<connector id>-streaming`, takes it as `streams.<stream>.start_position.state`.

The position of the streaming job is the place of the reader in every change table, by stream:

```json
{
  "table:dbo.orders": {"lsn": "0x0000002E000063800017", "committed_at": "2026-12-15T21:39:42.537000Z"},
  "table:dbo.invoices": {"lsn": "0x0000002E000063800017", "committed_at": "2026-12-15T21:39:42.537000Z"}
}
```

`lsn` is a commit log sequence number (LSN): every change of the table from every transaction up to and including that LSN was applied. `committed_at` is the commit time of that transaction in UTC, for display.

Inside a large transaction the place of a table also names the last applied row of its change table:

```json
{"lsn": "0x0000003000001A280004", "command_id": 41822, "seqval": "0x0000003000001A2002F1", "operation": 4}
```

`(__$start_lsn, __$command_id, __$seqval, __$operation)` is the unique clustered key of a change table, so this identifies one row and a stream continues after it. Without it a job that is interrupted in a transaction of a million rows would start that transaction again, and it could not stop for a waiting full sync before the transaction ends.

**Why one position for the job is safe.** The LSN is a property of the database, the same for every table. But every table has its own change table, and they are read one after another, so one table can be ahead of another when a job stops, also inside one transaction. The position therefore holds the place of every table. A table that is ahead never moves the place of another one: a save after `orders` was read through a transaction and before `invoices` was has the new place for `orders` and the old one for `invoices`. A job that crashes there reads the changes of `invoices` in that transaction again and skips none.

A table that is not in the saved position, which is the case after a full sync cleared it, starts at its start position.

Full and incremental syncs keep their own state, `pk` and `cursor`, in `sync_cursor` on the connector. A streaming sync does not write it. So the three sync types can follow each other on one table in any order.

### Where a stream starts

A full sync reads `sys.fn_cdc_get_max_lsn()` once, before the first row of its first table, and stores it as the position of every table it reads, also of a table without a capture instance.

A full sync that continues an interrupted one takes no new position. It gives every table the position the interrupted sync stored: the interrupted sync wrote documents for rows it saved no checkpoint for, a table that has no checkpoint is read again from its start, and a row that was deleted in between is in neither read. Only a stream that starts at the first position deletes its document. Before this, a continued full sync took a new position for such a table and the document of a row that was deleted in between stayed in the index until the next full sync that started anew. If the interrupted sync stored no position, because change data capture was not enabled or not readable then, the tables without a checkpoint get none and the stream asks for a full sync.

This is safe because the capture job writes transactions to the change tables in commit order:

- A transaction with a commit LSN at or below that value committed before the full sync read the table, so the full sync sees it.
- A transaction with a higher commit LSN is in the change table, or will be, so the stream applies it.

The capture job running behind only makes the position older, so more changes are applied twice. Applying a change twice is harmless: writes to one document are applied in order and deleting a missing document is not an error.

Two cases have no usable `fn_cdc_get_max_lsn()`: nothing was captured yet (the function returns `NULL`), or the capture instance of the table was created so recently that the capture job has not reached it. The full sync then stores the LSN just before the start of the capture instance. No change of the table exists in a change table below that LSN, and the changes made before it committed before the table was read. A full sync that continues an interrupted one does not do this for a table without a checkpoint, since the capture instance can be newer than the documents of the first attempt: the table keeps the position of the first attempt, and if its capture instance starts after it the stream asks for a full sync.

No table gets a position when the database has no CDC, when no table of the schema has a capture instance, or when the connector's user may not read the `cdc` schema. Full and incremental syncs work as before in those cases. The position of a table without a capture instance only serves a continued full sync: a capture instance that is created later starts after it, and the stream then asks for a full sync.

### Reading changes

The stream reads the change tables `cdc.<capture instance>_CT` directly, in the order of their clustered index:

```sql
SELECT TOP (1000) [__$start_lsn], [__$command_id], [__$seqval], [__$operation], <captured columns>
FROM [cdc].[dbo_orders_CT]
WHERE [__$start_lsn] > <position> AND [__$start_lsn] <= <last captured LSN>
ORDER BY [__$start_lsn], [__$command_id], [__$seqval], [__$operation]
```

A page that ends inside a transaction is followed by pages for the rest of that transaction (`[__$start_lsn] = <lsn> AND [__$command_id] >= <command> AND ...`), then by the transactions after it. Every statement is a seek in the clustered index for at most 1000 rows, whatever the size of a transaction.

The upper bound is `sys.fn_cdc_get_max_lsn()`, read once per poll for all tables. Change tables only contain committed transactions, and a transaction is in the change tables completely once the function returns its commit LSN or a higher one.

| `__$operation` | Change | Operation on the index |
| --- | --- | --- |
| 1 | Deleted row | Delete the document |
| 2 | Inserted row | Index the document |
| 3 | Row before an update | None, unless the row after the update has another document id: then delete the old document |
| 4 | Row after an update | Index the document |

A document is built from the captured row with the code of the full sync, so ids, field names and serialization are the same. `_timestamp` is the time the change was read.

Primary key updates: SQL Server logs an update of a key column as a delete of the old row and an insert of the new row (operations 1 and 2), which the mapping above handles. This was observed for clustered and nonclustered keys, composite keys and updates that only change the case of a key in a case-insensitive collation. The handling of operation 3 covers an update that changes a key in place, which SQL Server is not known to produce.

The order by `__$command_id` matters. `UPDATE t SET id = id + 1` on a heap with a nonclustered primary key writes, for the rows 1, 2 and 3:

| `__$command_id` | `__$seqval` | Operation | `id` |
| --- | --- | --- | --- |
| 1 | A | delete | 1 |
| 2 | B | delete | 2 |
| 3 | C | delete | 3 |
| 4 | A | insert | 2 |
| 5 | B | insert | 3 |
| 6 | C | insert | 4 |

In command order the result is the rows 2, 3 and 4. In `__$seqval` order, which is all that `cdc.fn_cdc_get_all_changes_<capture instance>` exposes, row 2 is inserted and then deleted, and the index ends up with row 4 alone. That is why the stream does not use the function, see [Alternatives rejected](#alternatives-rejected).

### The poll loop

Every `cdc_poll_interval` seconds (default 2) the stream reads `sys.fn_cdc_get_max_lsn()`, and when the user may see the capture job, when it last scanned the log (see [Lag](#lag)). Nothing else happens while no table is behind that LSN, so an idle database costs two small statements per poll. Otherwise one round follows:

1. Read the capture instances of the schema (one statement).
2. For every streamed table, read the pages of its change table up to that LSN (one statement for a table without changes).
3. Read the capture instances again and check that the cleanup job did not move the start of a change table into a range that was just read (one statement).
4. Yield the position, with the LSN of this round as the place of every table.

Tables without changes move to the new LSN too, so their place does not fall behind the retention.

The position is yielded at least every 2 seconds, also with a longer poll interval, so the job can stop or make way for a full sync quickly. The framework saves the acknowledged position to the streaming job at most every `elasticsearch.bulk.checkpoint.interval` seconds (30 by default), and a restarted job repeats what was applied after the last save.

Inside a table, a position follows every full page of 1000 change rows, unless the page ends between the two rows of an update. It has the new place of that table and the unchanged places of the others. Before each of those the stream checks the start of the change table again.

### Which tables are streamed

- With selected streams: the tables selected with the sync mode `streaming`. A table selected as `full` or `incremental` is left to those syncs, so tables with and without CDC can be mixed in one connector this way. An incremental sync skips a table that is selected for streaming.
- Without selected streams: every table the connector syncs (`tables` in the configuration) that has a primary key. Each of them needs a capture instance. If one has none the job fails before it reads anything and names the tables and the commands to run. A stream that silently covers half of the tables would leave the other half stale until the next full sync, so mixing has to be chosen by selecting streams.

Discovery offers the sync mode `streaming` for the tables that have a capture instance the user may read.

A table without a primary key is not streamed, as it is not synced by a full sync either.

Advanced sync rules are not supported by a streaming sync. The job fails with a message that says so.

### Schema changes

A capture instance records the columns its table had when the instance was created. SQL Server allows two capture instances per table so that a consumer can move from one to the other.

- The stream reads the newest capture instance whose change table has the changes after the position. A stream that is still behind the start of a new instance reads the old instance up to that point first, then switches. Nothing is read twice or skipped by the switch, because the position is an LSN and means the same in both.
- A column of the table that the capture instance does not record is indexed as `null` in every document the stream writes, and a warning names the table, the columns and the procedure below. This applies to columns added after the instance was created, computed columns (SQL Server never captures their values) and columns left out with `@captured_column_list`.
- A dropped column is left out of the documents the stream writes. Documents of rows that do not change keep the field until the next full sync.
- The primary key columns have to be captured. Otherwise the job fails with a message that says so.

After adding a column:

```sql
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders',
     @role_name = NULL, @capture_instance = N'dbo_orders_v2';
-- once the service log says "Table 'orders' is now read from capture instance 'dbo_orders_v2'"
EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'orders',
     @capture_instance = N'dbo_orders';
```

Values written to the new column between `ALTER TABLE` and the creation of the second capture instance were never captured. Run a full sync if rows were written in between.

### Retention

The cleanup job of SQL Server deletes change rows older than its retention, 3 days by default, and moves the start of the change table up (`start_lsn` in `cdc.change_tables`, also returned by `sys.fn_cdc_get_min_lsn`). A stream whose next LSN is below that start has lost changes. It raises `StreamingResyncRequired`: the job fails, the stream of that table goes back to `snapshot: pending` and a full sync is needed. The stream does not start a snapshot by itself.

The same happens when the capture instance was disabled, or when it was created after the position was stored.

The check is made when the job starts, in every round, and again after reading, because the stream reads the change table without the range check that the `fn_cdc_get_all_changes` functions make. The cleanup job moves `start_lsn` before it deletes rows, so a read that was followed by an unchanged `start_lsn` at or below its first LSN missed nothing.

### Lag

`sys.fn_cdc_map_lsn_to_time` gives the commit time of an LSN from `cdc.lsn_time_mapping`, in the same statement that reads the last captured LSN. The stream uses it three ways:

- `committed_at` in the stored position.
- A debug log line per round with the number of changes and the seconds between the commit of the newest captured transaction and the read.
- An info log line per minute in which changes were applied, with the same lag.

The lag has two parts: the capture job scans the log every 5 seconds by default (`pollinginterval` of the capture job), and the stream polls every `cdc_poll_interval` seconds. With the defaults a change is in the index between about 1 and 8 seconds after its commit.

**What `sync_health` says.** A table that is at the last captured LSN has everything its change table has. Whether the change table has everything that was committed depends on the capture job, so every poll also reads `sys.dm_cdc_log_scan_sessions`:

| The capture job | `caught_up` | `source_time`, from which the lag is computed |
| --- | --- | --- |
| ended a scan that found nothing to capture in the last 20 seconds, and no scan after it | `true` | when that scan ended |
| last found nothing to capture longer ago: it is stopped, SQL Server Agent is not running, or it scans less often than every 20 seconds | `false` | when that scan ended, so the lag grows for as long as nothing is scanned |
| last ended a scan that captured transactions, so the log may have more | `false` | the commit time of the last captured transaction |
| has not scanned since the server started | `false` | the commit time of the last captured transaction |

While rows are written, the lag is therefore a few seconds and the stream is caught up again after the first scan that finds nothing, 5 seconds later with the defaults. This needs `VIEW DATABASE STATE`. Without it the stream can't see the capture job, takes the change tables for complete and reports `caught_up` and no lag also while the capture job is stopped.

### The capture job and SQL Server Agent

CDC only captures while its capture job runs, and the job is run by SQL Server Agent. When it does not run, no error occurs anywhere: the change tables just stop growing. The changes are not lost, since the transaction log keeps them until the job has processed them.

A streaming job therefore does not fail. It is not caught up and its lag grows from the last scan of the capture job, see [Lag](#lag), so `sync_health` reports `lagging` once the lag passes `service.streaming_lag_warning_threshold`. Every minute it also logs a warning with the remedy when the last scan is older than 5 minutes or there was none since the server started. Both need `VIEW DATABASE STATE`. Without that permission the job logs once that it cannot report a stopped capture job.

## Server requirements and permissions

- SQL Server 2016 or later, in an edition with CDC: Enterprise, Developer or Standard. Change tables need the `__$command_id` column, which older versions lack.
- SQL Server Agent running. In containers: `MSSQL_AGENT_ENABLED=true`.
- CDC enabled for the database, by a member of `sysadmin`:

  ```sql
  EXEC sys.sp_cdc_enable_db;
  ```

- A capture instance for every table to stream, created by a member of `db_owner`, that captures all columns (the default):

  ```sql
  EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', @role_name = NULL;
  ```

  `@supports_net_changes` is not needed. The gating role (`@role_name`) is not used by the connector, because it guards the `fn_cdc_get_*` functions and not the change tables.
- A primary key on every table to stream.
- A full sync after CDC was enabled for a table. It stores the position the stream starts from.

Permissions of the connector's user:

| Permission | Needed for |
| --- | --- |
| `SELECT` on the tables, as before | Full and incremental syncs |
| `GRANT SELECT ON SCHEMA::cdc TO [user]` | Reading `cdc.change_tables`, `cdc.captured_columns` and the change tables. Without it full syncs store no position and a streaming job fails with this command in its error |
| `GRANT VIEW DATABASE STATE TO [user]` | Optional, recommended: lag and `caught_up` that include the capture job, and the warning about a capture job that does not run |

`db_datareader` includes the first two. The connector never writes to the database and creates nothing in it.

## Configuration

| Field | Default | Meaning |
| --- | --- | --- |
| `cdc_poll_interval` | 2 | Seconds between two reads of the change tables by a streaming sync |

`fetch_size` does not apply to the stream, which reads 1000 change rows per statement.

"Deconflicted document ids" (`deconflicted_ids`) chooses how document ids are built, for every sync type. See [document-ids.md](document-ids.md) before changing it.

Turn streaming on as described in [Streaming syncs](../STREAMING.md): set `scheduling.streaming.enabled` on the connector and run a full sync. The connector has one streaming job, `<connector id>-streaming`.

## Failure modes

| Situation | What happens | What to do |
| --- | --- | --- |
| CDC is not enabled for the database | The job fails: `Change data capture is not enabled for database 'x'. Enable it with: EXEC sys.sp_cdc_enable_db` | Enable it, enable the tables, run a full sync |
| The user may not read the `cdc` schema | The job fails with the `GRANT` statement in its error. Full syncs store no position | Grant it, run a full sync |
| A table to stream has no capture instance | The job fails before reading, with the tables and one `sp_cdc_enable_table` command for each | Run the commands and a full sync, or select the streams to stream |
| CDC was enabled for a table after the last full sync | `StreamingResyncRequired`: the table has no position, or one from before its capture instance | Run a full sync |
| The position is older than the change table (retention, or the stream was off too long) | `StreamingResyncRequired`, the stream of the table waits for a new snapshot | Run a full sync. Raise the retention if it happens again |
| The cleanup job deletes rows that are being read | `StreamingResyncRequired`. No position past the deleted rows is saved | Run a full sync |
| CDC is disabled for a table, or the table is dropped | `StreamingResyncRequired` in the next round | Run a full sync, which also removes the documents of a dropped table |
| The user loses `SELECT` on a streamed table | The job fails with "may not read table" and starts again with its delay. The capture instance still exists, so the position of the table is kept | Grant `SELECT` on the table. Streaming continues from the position, no full sync is needed while the change table still has the changes |
| "Deconflicted document ids" was changed | `StreamingResyncRequired` for every streamed table when the next job starts | Run a full sync, which indexes every row under its new id and deletes the documents with the old ids, see [document-ids.md](document-ids.md#changing-it) |
| The capture job or SQL Server Agent is not running | The job keeps running and applies nothing. If the user has `VIEW DATABASE STATE`: `caught_up` is `false`, the lag grows, and a warning is logged every minute after 5 minutes | Start the Agent, `EXEC sys.sp_cdc_start_job`. The stream catches up, nothing is lost |
| A column was added | The stream continues and indexes the column as `null`, with a warning | Create a second capture instance, see [Schema changes](#schema-changes) |
| The old capture instance is dropped before the stream reached the new one | `StreamingResyncRequired` | Run a full sync. Wait for the log line about the switch next time |
| The primary key of a table is dropped, or a capture instance does not capture it | The job fails with a message that names the table | Restore the key or create a capture instance with all columns |
| SQL Server is unreachable | A statement is retried `retry_count` times, then the job fails. The position is kept | The scheduler starts the job again at `restart.next_attempt_at`, and it continues from its position |
| The service is killed | The job stays `in_progress` and is taken over after 60 seconds. Changes since the last saved position are applied again | Nothing |
| A full or incremental sync is requested | The stream stops at its next position, within seconds. After a full sync it continues from the start positions the full sync left, after an incremental sync from its own position | Nothing |

A failed job ends as `error` and the scheduler starts the same job again at `restart.next_attempt_at`: 15 seconds after the failure, doubled per failure in a row, up to 15 minutes. A job that fails for a reason a full sync does not fix fails again at that pace, see [Known limits](#known-limits).

A change of `password`, `fetch_size`, `retry_count` or `cdc_poll_interval` restarts the reader at its position. A change of any other configuration field, such as host, database, schema or tables, clears the position and asks for a full sync. Turning streaming off keeps the position until `release_at` on the job, see [Turning streaming off](../STREAMING.md#turning-streaming-off). The retention of the change tables has to cover that time.

## Operational guidance

**Retention.** The retention of the cleanup job has to cover the longest time a stream can be behind: the duration of a full sync, since the stream waits for it and then continues from where the full sync started, plus the longest outage of the connector service to survive without a full sync. The default is 3 days:

```sql
EXEC sys.sp_cdc_change_job @job_type = N'cleanup', @retention = 10080; -- minutes
```

**Transaction log.** While the capture job is behind or stopped, SQL Server cannot truncate the transaction log past the changes it has not captured (`log_reuse_wait_desc = REPLICATION` in `sys.databases`). A stopped Agent on a busy database fills the log disk. Monitor it independently of the connector.

**Latency.** Lower the scan interval of the capture job to get below the default 5 seconds:

```sql
EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 1;
EXEC sys.sp_cdc_stop_job @job_type = N'capture';
EXEC sys.sp_cdc_start_job @job_type = N'capture';
```

The capture job processes at most `maxtrans` (500) transactions per scan and `maxscans` (10) scans per cycle, so about 1000 transactions per second with the defaults. A workload above that makes the capture job fall behind, which shows as a growing lag in the stream's log lines.

**Monitoring.**

```sql
-- last captured transaction
SELECT sys.fn_cdc_get_max_lsn(), sys.fn_cdc_map_lsn_to_time(sys.fn_cdc_get_max_lsn());
-- oldest change still kept for a capture instance, compare with state.cdc.lsn of the stream
SELECT sys.fn_cdc_get_min_lsn('dbo_orders');
-- capture job activity and errors
SELECT TOP (5) * FROM sys.dm_cdc_log_scan_sessions ORDER BY session_id DESC;
SELECT * FROM sys.dm_cdc_errors;
```

The streaming job (`GET .elastic-connectors-sync-jobs/_doc/<connector id>-streaming`) has the place of every table in `position`, and the snapshot state and counters of every stream in `streams`.

**Load on the server.** The stream reads change tables and catalog views only. It never reads the source tables, so it takes no locks on them and does not wait for open transactions. A round costs two catalog statements and one statement per streamed table. For hundreds of tables, raise `cdc_poll_interval`.

**Large transactions.** A transaction is applied in pages of 1000 rows with a saved position in between. Nothing is held in memory beyond one page. Other tables wait until the table that is being read has caught up.

**Adding a table.** Enable CDC for it, select it if streams are selected, and run a full sync. With selected streams the new table waits with `snapshot: pending` and the other tables keep streaming. Without selected streams the streaming job fails with `no full sync stored a change data capture position` until the full sync completed.

**Reconcile.** Keep a full sync schedule. It is the only thing that repairs a lost position, columns that were not captured and fields of dropped columns.

## Smoke run through the service

A smoke run, not a hardening campaign: SQL Server 2022 (amd64 image under emulation) with change data capture enabled in Docker, the connector service of `poc/hardening-harnesses` at `56f64263` and a stock Elasticsearch 9.6.0 with jobs written directly, on 18 December 2026. The scenario is [`f5_sql_smoke.py`](../../app/connectors_service/tests/sources/fixtures/streaming/hardening/f5_sql_smoke.py) of the streaming harness, which compares every row of the table with the documents of the index after each step.

| Step | Result |
| --- | --- |
| Full sync of 2,000 rows with the table selected as `streaming` | equal |
| Three rounds of 60 inserts, 20 updates, 10 deletes, an update across the table and a transaction that is rolled back (an insert, an update and a delete) while the job streams | equal at 2,150 rows, nothing of the rolled-back transaction in the index |
| The same changes while the service is stopped with `SIGINT`, then a restart | equal at 2,200 rows |
| The same changes before and after a `SIGKILL` of the service, then a restart | equal at 2,300 rows, about 60 seconds after the restart |
| Whole run | one full sync, no failed streaming job |

6 of 6 checks. `f3_sql_lag.py mssql` of the same harness, which reads `sync_health` while the table is idle, written to and with the server frozen, passed 4 of 4.

The campaign that followed on 19 December, with kills at chosen points, schema changes, large transactions and SQL Server 2019, is in [mssql-test-report.md](mssql-test-report.md).

## Known limits

- At-least-once. After a crash the changes since the last saved position are applied again, in order.
- Tested with SQL Server 2019 and 2022 Developer Edition on Linux only. Not tested: versions before 2019, Azure SQL Database and Managed Instance (where a scheduler runs the capture instead of the Agent), availability groups and failover, case-sensitive database collations.
- One schema per connector, as for full syncs.
- Computed columns are `null` in documents written by the stream and have their value in documents written by a full sync.
- A capture instance created with a column list makes the stream write `null` for the other columns, which a full sync then fills in again. Capture all columns.
- Values of a new column that were written before its capture instance existed are missing until a full sync.
- SQL Server refuses to rename a column of a table that has a capture instance: `sp_rename` fails with "Cannot alter column ... because it is 'REPLICATED'". To rename one, disable change data capture for the table, rename the column, enable change data capture again and run a full sync. A renamed table is a new stream and needs a full sync.
- SQL Server limits captured values to `max text repl size` (65536 bytes by default) and fails the writing statement above that. This is a server setting to raise, the connector is not involved.
- `_timestamp` of a document written by the stream is the time it was read, not the commit time.
- When one table needs a full sync the whole job fails, and the other tables are not streamed until it is started again. The scheduler starts the job again after a delay that grows from 15 seconds to 15 minutes, with the tables that still have a snapshot.
- The lag in the logs is measured against the last captured transaction of the database, not per table.
- An idle database does not move the position, since there is no new LSN. The position stays valid because the cleanup job does not remove the last captured LSN.
- A change table row without `__$command_id`, written by a SQL Server version that predates the column, fails the job.
- The framework limits of [streaming syncs](../STREAMING.md) apply: takeover of a killed job after `service.streaming_takeover_timeout` (60 seconds), and what [operations.md](operations.md#what-remains) lists for a worker whose job was taken over. Without `VIEW DATABASE STATE` the lag in `sync_health` is the lag behind the change tables, and a stopped capture job does not show in it.

## Alternatives rejected

**Change Tracking.** Change Tracking records, synchronously with the write, that a row changed: its primary key, the kind of change and a version number. It is lighter than CDC, exists in every edition including Express and needs no Agent. It was not chosen because:

- It has no row values. Every change needs a join with the source table, so the stream would read the OLTP tables continuously and wait on their locks unless the database uses snapshot isolation. Microsoft recommends snapshot isolation for a consistent read of changes and data, which is a database setting the connector cannot assume.
- The data it reads is the row as it is now, not as it was written. That is enough for a search index but makes a replay depend on the current state of the table.
- It is a second mechanism with its own enablement per database and table, its own retention (`CHANGE_TRACKING_MIN_VALID_VERSION`) and its own permission (`VIEW CHANGE TRACKING`), so supporting both doubles the setup paths and the tests.

It fits the stream contract (position = version, one stream per table) and is the way to support editions without CDC and servers without the Agent. It is a possible second mode, not a replacement.

**`cdc.fn_cdc_get_all_changes_<capture instance>`.** The documented way to query changes. Rejected because the functions do not return `__$command_id`, without which a statement that shifts keys is applied in the wrong order (see [Reading changes](#reading-changes)), and because paging through them needs a sort per page where the change table gives a seek. What the functions add is the check of the LSN range against the retention, which the stream does itself, and the gating role, which is replaced by `SELECT` on the `cdc` schema.

**`cdc.fn_cdc_get_net_changes_<capture instance>`.** One row per changed key instead of every change. It needs `@supports_net_changes = 1` and an extra index on every change table, and the server computes the net result per call. The sink already collapses nothing and applies in order cheaply.

**Reading the current row from the source table for every change.** What MongoDB's `updateLookup` does. It would make the capture instance's column list irrelevant and remove the schema change procedure. Rejected for the reason given for Change Tracking: the stream would read and wait on the source tables.

**One LSN for all tables.** Simpler state, since the LSN is database-wide. Rejected because tables are read one after another, so a job that stops in the middle of a round has tables at different LSNs. The one position of the job is therefore a map with the place of every table.

**Falling back to a snapshot inside the streaming job when the position is lost.** Rejected as for MongoDB: a full sync is a different job type with its own scheduling, deletion sweep and exclusion from the stream. The job fails with a clear error instead.

**Failing the job when the capture job does not run.** Rejected because nothing is lost while it is stopped, and a failed job would have to be restarted by hand after a maintenance window that the stream could have waited out.
