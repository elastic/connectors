# MySQL: streaming syncs from the binary log

A streaming sync of the MySQL connector reads the row-based binary log of the server as a replica does and applies every committed row change to the index within about a second. It runs on the [streaming job type](../STREAMING.md) and the [checkpoint contract](../CHECKPOINTS.md). Full and incremental syncs keep working as before, and a full sync is what gives a streaming sync its start position.

Verified against MySQL 8.0.46, 8.3.0 and 8.4.13. MySQL 8.1 and 8.2 are accepted and were not tested. MariaDB (checked with 11.4.14) and MySQL before 8.0 are rejected with an error. The hardening campaign through the service, on 8.0.46 and 8.4.13, is in [mysql-test-report.md](mysql-test-report.md).

## Design

### Position

The position of a streaming sync is one place in the binary log of the server:

| `gtid_mode` | Position | Stored as |
| --- | --- | --- |
| `ON` | The set of executed transactions | `{"gtid": "<uuid>:1-63454"}` |
| anything else, or `ON` with tagged GTIDs or an empty executed set | Binary log file and offset | `{"file": "binlog.000002", "pos": 11649508, "server_uuid": "<uuid>"}`, with `"snapshot": true` when a full sync stored it |

A full sync reads the position before it reads the first row and stores it in the checkpoint of every table, under the key `binlog` next to the keys of the full and incremental sync (`pk`, `cursor`). When the full sync completes, the framework stores these checkpoints as `streams.<table>.start_position` on the streaming job of the connector, `<connector id>-streaming`. A full sync that resumes an interrupted one keeps the position the interrupted sync took, because the rows that sync already read are only covered by that position. The full sync does not fail when the server has no binary log or the user may not read the position. It logs the reason and stores no position.

A streaming sync has one position for all tables, the place of its reader in the binary log. It is saved as `position` on the streaming job. After a full sync the job has no position yet, and the reader starts at the earliest start position of the tables it follows. Afterwards it continues from `position` and repeats every change after it. Repeating is harmless: a row change becomes an index or delete operation on one document id, and operations on one id are applied in order.

One position is safe because the binary log is one ordered log and one reader follows it: every change of every followed table before the position was yielded. Which tables are consistent with it is on the job, per stream: `snapshot: done` for a table a full sync read. A table that waits for its snapshot, for example one that was added to the selection after the last full sync, is not streamed until a full sync read it.

An incremental sync keeps the `binlog` key of a table, and a streaming sync keeps `pk` and `cursor`.

### From full sync to stream

The server writes a transaction to the binary log before other connections can see its rows. A full sync that starts in between does not read those rows, and they are before the end of the binary log. The stream has to start before every such transaction.

- **GTID set.** `gtid_executed` only has transactions that are visible, so the stream starts exactly where the full sync did. Nothing more is needed.
- **File and offset.** `SHOW BINARY LOG STATUS` reports the end of the binary log, which includes transactions that are not visible yet. Starting the stream there loses them: in two runs of 12 full syncs under 12 writing sessions it left wrong documents after 19 of the 24, up to 11 each. The streaming sync therefore reads the last transactions before the position again:
  - Every session has at most one transaction between the binary log and its commit in the storage engine, and with `binlog_order_commits=ON` (the default) these are the last transactions of the binary log. The stream starts `2 * (max_connections + replica_parallel_workers) + 64` transactions before the position of the full sync. With `binlog_order_commits=OFF` it starts at the beginning of that binary log file. Transactions in earlier files are always visible, because the server waits for them before it starts a new file.
  - To find that start, the reader first reads the file from its beginning to the position, looking only at the headers of transactions and at statements. This is one pass over at most `max_binlog_size` (1 GB by default) and happens when the first streaming sync after a full sync starts.
  - A DDL statement waits for the transactions of its table. The changes of a table before a DDL statement in that range are certainly in the full sync and are not read again, which also keeps a `TRUNCATE` or `ALTER TABLE` from shortly before the full sync from failing the stream.
  - Until the stream has passed the position of the full sync, the stored position stays as it is. A job that restarts before that starts over.

With this, all 24 ended with the documents of the source. With GTID positions the same test did so without any of it.

### Reading the binary log

`aiomysql` has no replication protocol. The connector uses [`mysql-replication`](https://github.com/julien-duponchelle/python-mysql-replication) (see [Client library](#client-library)), which is blocking, in one thread per streaming job:

```
MySQL --COM_BINLOG_DUMP[_GTID]--> reader thread --bounded buffer--> get_docs_streaming --> sink
          BinLogStreamReader        BinlogTranslator                  documents, checkpoints
```

- `BinlogReader` (`sources/mysql/binlog.py`) owns the thread. It registers as a replica with a server id, asks for the events after the position and hands the result to the event loop.
- `BinlogTranslator` turns events into `RowChanges` (the rows one event changed in one table, with values as a `SELECT` returns them) and `Commit`s (the position after a transaction). It holds the changes of a transaction until the transaction commits, see [Transactions](#transactions).
- `ChangeBuffer` holds at most 10,000 rows or 32 MB of what the translator handed over. When it is full the thread waits, stops reading from its socket and the server stops sending. Memory does not grow with the speed of Elasticsearch.
- `get_docs_streaming` (`sources/mysql/datasource.py`) builds the documents and yields them with checkpoints.

The reader asks the server for a heartbeat every 2 seconds, so a read never waits longer than that, and treats 60 seconds without any data as a lost connection.

### Documents

A streaming sync writes the document a full sync writes for the same row:

- The id is built by the same function from the primary key values: `<table>_<key values>`, with the table name encoded when "Deconflicted document ids" is on ([document-ids.md](document-ids.md)).
- The fields are built by the same `row2doc` and `serialize` from the row image of the binary log. The reader first converts every value to what `aiomysql` returns for the column, see [Values](#values).
- `_timestamp` is the commit time of the change.

| Change | Operations |
| --- | --- |
| Insert | index |
| Update | index. If the primary key changed: delete of the old id, then index of the new id |
| Delete | delete |

The connector does not read rows back from the table when it sees a change. The server writes a transaction to the binary log before the transaction is visible to other connections, so a row read after its event can still be the old row, and nothing would correct the document afterwards.

### Checkpoints

The source yields its position after a committed transaction (an XID event, a `COMMIT` or a DDL statement), once for all followed tables. It is yielded

- after a commit, as soon as the reader has nothing more to hand over, which is the normal case and keeps the delay low,
- under load after 1,000 changes or 1 second,
- every 2 seconds when nothing happens.

The position also moves for transactions that change other tables or databases, so a quiet table does not hold the position back. So does the time the lag is computed from: it is the commit time of the last transaction that was read, whatever it changed. A busy server sends no heartbeats, and without this a stream of quiet tables on a busy server reported a growing lag.

The rows of a transaction are sent to Elasticsearch once the transaction committed. While they are sent the yielded position is the one before the transaction, so the job can be stopped and its position saved at any of them. A job that stops or crashes in between applies that transaction again from its start.

### Transactions

The reader holds the changed rows of a transaction in memory and hands them over when the transaction ends:

| The transaction ends with | What is applied |
| --- | --- |
| An XID event or `COMMIT` | Every change |
| `ROLLBACK` | Nothing |
| `ROLLBACK TO <savepoint>`, then a commit | The changes before the savepoint and those after the rollback |
| `XA PREPARE` | Nothing yet. The changes are held until `XA COMMIT` applies them or `XA ROLLBACK` drops them, also when that comes in a later binary log file |
| `XA COMMIT ... ONE PHASE` | Every change |

**Tables without transactions.** A rollback does not undo the rows of a MyISAM table, or of another engine without transactions, on the server. The changes of such a table are applied when the transaction ends, whether it commits or is rolled back.

**Prepared XA transactions hold the position back.** While an XA transaction that changed a streamed table is prepared, the saved position stays before it: a file position stays at the start of the earliest prepared transaction, a GTID set leaves the GTID of the prepared transaction out. A job that restarts reads the prepared transaction again and applies the transactions after it a second time. An XA transaction that stays prepared for longer than the binary log is kept costs a full sync after the next restart. XA transactions that change no streamed table do not hold the position.

An XA transaction that was prepared before the full sync took its position and is committed after the full sync read its table is in neither. Its changes are missing until the next full sync, and the stream can't tell it from an XA transaction of other tables.

**Size.** The reader holds at most 100,000 changed rows (`binlog_max_transaction_rows`) and 256 MB of binlog events, prepared XA transactions included. A transaction that changes more rows of the streamed tables fails the job with "Run a full sync": the stream can't apply part of a transaction that may still roll back. The full sync reads the result of the transaction and the stream continues after it. Changes of tables that are not streamed do not count.

With file positions the stream reads the last transactions before the position of a full sync again (see [From full sync to stream](#from-full-sync-to-stream)), and a transaction above the bound can be among them: when few transactions followed it, or when it committed shortly before a full sync. Another full sync does not get past it. The job then fails with its position kept and an error that says so, and continues from the position when `binlog_max_transaction_rows` is raised above the rows of that transaction. `FLUSH BINARY LOGS` on the server followed by a full sync gets past it too: the stream never reads an earlier file again. With GTID positions nothing is read again. Expect a few times the size of the binlog events in memory.

### Tables and stream selection

Every table is a stream `table:<table>`, as for full syncs.

- With selected streams, a streaming sync follows the tables that are selected with the sync mode `streaming`. A job fails when no table is selected for it. Tables selected as `full` or `incremental` are not streamed.
- Without a selection it follows the configured tables, or with `*` every table a full sync left a start position for.
- The catalog lists `streaming` as a sync mode of every table when the server meets the [requirements](#server-requirements).
- Advanced sync rules are queries, which a row change can't be matched against. A streaming sync with advanced rules fails. See [Advanced sync rule queries](#advanced-sync-rule-queries) for how a full sync reads them.

Tables without a primary key are not synced by full syncs and are not streamed.

### Column changes

Row events have no column names. Where they come from depends on `binlog_row_metadata`:

| | `FULL` | `MINIMAL` (the default of MySQL) |
| --- | --- | --- |
| Column names, primary key, `ENUM` and `SET` values, signedness, character sets | From the table map event of each change, so they are those of the moment the change was made | From `INFORMATION_SCHEMA` when the change is read, so they are those of the table as it is then |
| `ALTER TABLE` while the stream is up to date | Exact | Exact, the statement is read before the changes that follow it |
| `ALTER TABLE` that is read late: the stream is behind, was stopped, or repeats changes after a full sync | Exact | Columns added or dropped at the end are recognised. If the types no longer line up the table needs a full sync. A column that was dropped and replaced by another of the same type in the same place is not recognised and gets the new name |

Set `binlog_row_metadata=FULL`. It is dynamic (`SET PERSIST binlog_row_metadata = 'FULL'`) and adds a few bytes per changed table to a transaction.

An `ALTER TABLE` changes no rows as far as the binary log is concerned. After a column is added, dropped or renamed, the documents of rows that change get the new fields, and all other documents keep the old ones until the next full sync. The service logs a warning when a followed table is altered.

A change that the stream can't follow needs a full sync of that table: `TRUNCATE`, `DROP TABLE`, `RENAME TABLE`, and a changed primary key. See [Failure modes](#failure-modes).

### Reconnect

The reader connects again when it loses its connection (errors 2002, 2003, 2006, 2013, 1053 and other network errors), from the position after the last complete transaction, up to 5 times in a row with a growing pause. A heartbeat or a commit resets the count. The changes of the transaction that was being read are read again.

### Shutdown

When the job is suspended, canceled or fails, the reader is closed: the socket of the binlog connection is shut down, which ends a blocked read, the thread closes its connections and exits. The job waits up to 10 seconds for the thread.

## Server requirements

| Setting | Needed | Checked |
| --- | --- | --- |
| MySQL 8.0 or later | yes | when a streaming sync starts |
| `log_bin` | `ON` | when a streaming sync starts |
| `binlog_format` | `ROW` | when it starts, and per change: a statement that changed a followed table without row events fails the job |
| `binlog_row_image` | `FULL` | when it starts, and per change: a row without all columns fails the job |
| `binlog_row_value_options` | empty (no `PARTIAL_JSON`) | when it starts, and per change |
| `binlog_transaction_compression` | `OFF` | when it starts, and per transaction |
| `binlog_row_metadata` | `FULL` recommended | logged when it is not |
| `gtid_mode` | `ON` recommended | |
| `binlog_expire_logs_seconds` | longer than the longest time streaming is stopped, including the duration of a full sync | when a streaming sync starts, by comparing the position with what the server still has |

The checks at the start read global variables. A session can override `binlog_format`, `binlog_row_image`, `binlog_row_value_options` and `binlog_transaction_compression`, which is why they are also checked on what arrives.

The start checks fail the job with one error that lists every problem, for example `Streaming syncs can't read the binary log of this server: binlog_format is MIXED, set it to ROW; binlog_row_image is MINIMAL, set it to FULL.` They come before anything else, so a server whose full sync could store no position, such as MariaDB or a server without a binary log, fails with its reason and not with "Run a full sync".

Reading from a replica works when the replica writes its own binary log (`log_replica_updates`, on by default) with the settings above. The binary log of a replica only has what the replica applied, so a replica that is behind its source holds the stream back while its heartbeats say that it has nothing more. At every heartbeat the reader therefore runs `SHOW REPLICA STATUS`: while the replica is behind, or does not receive or apply, the stream is not `caught_up`, its lag is at least `Seconds_Behind_Source`, and a warning is logged once a minute. This needs the `REPLICATION CLIENT` privilege. Without it the reader logs once that it can't tell, and a replica that is behind does not show as lag.

## Permissions

| Privilege | Scope | Needed for |
| --- | --- | --- |
| `SELECT` | the database | full and incremental syncs, and column names with `binlog_row_metadata=MINIMAL` |
| `REPLICATION SLAVE` | global | reading the binary log |
| `REPLICATION CLIENT` | global | file positions: `SHOW BINARY LOG STATUS` and `SHOW BINARY LOGS`. With `gtid_mode=ON` only for the lag of a server that is a replica (`SHOW REPLICA STATUS`) |

```sql
GRANT SELECT ON shop.* TO 'connector'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'connector'@'%';
```

`REPLICATION SLAVE` lets the user read every change of every database of the server, also of tables it has no `SELECT` on. The connector asks the server for the configured database only and discards the rest.

A missing privilege fails the job with the `GRANT` statement to run. If the privileges come from a role, which `SHOW GRANTS` does not expand, the check is skipped and a missing `REPLICATION SLAVE` shows as the error of the server when the binary log is requested.

## Configuration

| Field | Default | Meaning |
| --- | --- | --- |
| `binlog_server_id` | empty | The server id the streaming sync registers with. It must differ from the id of every server, replica and other connector of the topology. Empty picks a random id between 2,000,000,000 and 4,294,967,294 for every connection |
| `binlog_max_transaction_rows` | 100,000 | How many changed rows of transactions that did not commit yet a streaming sync holds in memory, see [Transactions](#transactions) |

"Deconflicted document ids" (`deconflicted_ids`) chooses how document ids are built, for every sync type. See [document-ids.md](document-ids.md) before changing it.

A random id needs no coordination between connectors. If it collides with another replica, the server ends one of the two connections and the reader connects again with a new id. With a configured id a collision fails the job with an error that names the id.

The connector registers with the host name `elastic-connectors`, so `SHOW REPLICAS` lists it with its server id.

## Failure modes

"Full sync" means: the job fails with `StreamingResyncRequired`, the streams of the named tables go back to `snapshot: pending`, and the next completed full sync takes new snapshots. When the scheduler starts the job again it follows the tables that still have a snapshot, from `position`. When every followed table is named, `position` is cleared. The cursors of incremental syncs are in `sync_cursor` on the connector and are not touched.

| What happens | Result | What to do |
| --- | --- | --- |
| The server purged binary logs the stream still needs (checked at start, or error 1236 while reading) | Full sync of every followed table | Run a full sync. Raise `binlog_expire_logs_seconds` |
| File position and the server is another one than the position came from (failover) | Full sync of every followed table | Run a full sync. Use `gtid_mode=ON` to keep the position across a failover |
| GTID position has transactions the server never executed (failover to a replica that was behind) | Job fails, position kept | It continues once the server caught up. If the transactions were lost, run a full sync |
| `TRUNCATE`, `DROP TABLE` or `RENAME TABLE` of a followed table, or the table is gone after a DDL statement | Full sync of that table. A restarted job follows the other tables | Run a full sync |
| The user loses `SELECT` on a streamed table and has no `SELECT` on the whole database | With `binlog_row_metadata=FULL` the stream keeps following the table: its changes carry their column names and `REPLICATION SLAVE` lets the user read them. Once the reader has to ask `INFORMATION_SCHEMA` about the table, which is after a DDL statement that names it and for every change with `binlog_row_metadata=MINIMAL`, the job fails with "can't see table" and starts again with its delay. The position of the table is kept, a table the user can't see may still exist | Grant `SELECT` on the table. Streaming continues from the position, no full sync is needed while the server still has the binary logs. If the table was dropped, grant `SELECT` on the database: the job then asks for a full sync of that table |
| The primary key of a followed table changed | Full sync of that table | Run a full sync |
| "Deconflicted document ids" was changed | Full sync of every followed table, which indexes every row under its new id and deletes the documents with the old ids | Run a full sync, see [document-ids.md](document-ids.md#changing-it) |
| `DROP DATABASE` of the configured database | Full sync of every followed table | |
| A transaction changed more rows of the streamed tables than `binlog_max_transaction_rows`, or more than 256 MB of binlog events | Full sync of every followed table | Run a full sync. Raise `binlog_max_transaction_rows` or change fewer rows per transaction, see [Transactions](#transactions) |
| File positions: such a transaction is among the transactions the stream reads again after a full sync | Job fails, position kept. A full sync does not help | Raise `binlog_max_transaction_rows` above the rows of the transaction, or run `FLUSH BINARY LOGS` and a full sync |
| A followed table was changed by a statement that is not in row format, by a row without all columns, or by a partial JSON update | Full sync of that table | Fix the session setting, run a full sync |
| A compressed transaction, or a transaction with a tagged GTID while the position is a GTID set | Full sync of every followed table | Turn compression off. Tagged GTIDs: the full sync then stores a file position |
| With `binlog_row_metadata=MINIMAL`: the column types of a change don't match the table anymore | Full sync of that table | Set `binlog_row_metadata=FULL`, run a full sync |
| Connection lost, server restarted | Reconnects from the last transaction, up to 5 times in a row. Then the job fails, position kept | Nothing, or check the server |
| Another replica uses the configured server id | Job fails, position kept | Configure another id, or none |
| Missing privilege or server setting | Job fails with the fix in its error, position kept | Apply the fix |
| Service killed | The job is taken over after 60 seconds without a report and continues from the saved position | |
| Elasticsearch slow or down | The buffer fills, the thread waits, the server stops sending. If that lasts longer than `net_write_timeout` (60 seconds by default) the server closes the connection and the reader connects again later | |
| A value can't be decoded | Job fails, position kept. The job fails again at the same change when it is restarted | Report it. A full sync moves the position past the change |

Streaming is turned on with `scheduling.streaming.enabled` on the connector. A job that failed is started again by the scheduler at `restart.next_attempt_at`, with a delay that grows from 15 seconds to 15 minutes per failure in a row. A job that failed with its position kept therefore fails again at that pace until its cause is fixed. A job whose followed tables all wait for a snapshot is not started again before a full sync ran.

A change of `password`, `fetch_size`, `retry_count`, `binlog_server_id` or `binlog_max_transaction_rows` restarts the reader at its position. A change of any other configuration field, such as host, database or tables, clears the position and asks for a full sync. Turning streaming off keeps the position until `release_at` on the job, see [Turning streaming off](../STREAMING.md#turning-streaming-off). The binary log has to cover that time.

## Operations

- **Retention.** The binary log must cover the longest pause of streaming. Streaming pauses for the whole duration of a full sync and afterwards repeats everything since that sync started. `binlog_expire_logs_seconds` (30 days by default) below the duration of a full sync makes every streaming start fail.
- **Keep a full sync schedule.** A full sync is the only thing that brings all documents to a new table definition, removes what a lost position left behind and picks up new tables.
- **Use `gtid_mode=ON` and `binlog_row_metadata=FULL`.** The first keeps the position valid after a failover, needs one privilege less and makes the start after a full sync exact without reading part of the binary log twice. The second makes column changes exact.
- **See the connector on the server.** `SHOW REPLICAS` lists it as `elastic-connectors`. `SHOW PROCESSLIST` shows its `Binlog Dump` or `Binlog Dump GTID` connection.
- **Lag.** A server that is a replica adds what it is behind its source, see [Server requirements](#server-requirements). The position of the connector is `position` on the streaming job (`GET .elastic-connectors-sync-jobs/_doc/<connector id>-streaming`), and `sync_health.lag_seconds` next to it. With GTIDs, `SELECT GTID_SUBTRACT(@@global.gtid_executed, '<position>')` is what the connector has not applied yet.
- **Load on the server.** One binlog dump connection and one idle connection per streaming job. The server sends the events of every database and filters nothing, so a busy server costs network and CPU on the connector even when the followed tables are quiet.
- **Many tables.** A save writes the one position, whatever the number of followed tables. The entry of a table on the job is only written when its counters changed.

## Advanced sync rule queries

Only a full sync runs advanced sync rules. Every query is a stream `query:<hash of the rule>`, which is complete or run again: a query can't be continued after a row.

A query runs once, as it is written, on a connection of its own, and its result is read from an unbuffered cursor, `fetch_size` rows at a time. The connector holds one batch in memory and the server sends the next rows as they are read.

The query is not read in `LIMIT`/`OFFSET` pages. Every page is a statement of its own, and MySQL does not return rows that tie in an `ORDER BY` in the same order for every statement, also not inside one transaction. A page then repeats a row of an earlier page and another row is on no page, while every page has the expected length. The sync completes and deletes the document of the row it never read. Measured against MySQL 8.3 with 20,000 rows and a `fetch_size` of 500, with and without concurrent updates:

| Query | Read in pages | Read through one cursor |
| --- | --- | --- |
| `SELECT * FROM items ORDER BY category` (20 categories) | 20,000 rows read, 14 twice, 14 never | 20,000 rows read, each once |
| `SELECT id, category, COUNT(*) AS n FROM items GROUP BY id, category ORDER BY category` | 20,000 rows read, 1,969 twice, 1,969 never | 20,000 rows read, each once |
| `SELECT * FROM items`, which was paged in primary key order | 20,000 rows read, each once | 20,000 rows read, each once |

What follows from one statement:

- **The query is not rewritten.** No `ORDER BY` or `LIMIT` is added and no row count is taken first, so a query with its own `ORDER BY`, `LIMIT`, `UNION`, common table expression or trailing comment is read as written. A trailing semicolon is removed.
- **One view of the data.** An InnoDB statement reads the rows as they were when it started, so no transaction is opened around it.
- **A stream that ends early fails the sync.** A lost connection, `KILL QUERY` or `max_execution_time` raises an error in the middle of the result. The stream gets no checkpoint and no document is deleted. A statement that fails before its first row is retried, a stream that fails later is not, because it can't continue where it stopped.
- **`net_write_timeout` is one hour for the session of the query.** The server ends a statement whose rows are not read for `net_write_timeout` seconds, 60 by default, and Elasticsearch can hold the connector back for longer. When the variable can't be set the connector logs a warning and the query runs with the value of the server.
- **The statement stays open for as long as the rows are synced.** Its read view keeps InnoDB from purging old row versions for that time, as any long-running query does.

The id columns of a rule are checked before its query runs: a query that does not return them, or tables without a primary key in a rule without `id_columns`, fail the sync with `QueryIdColumnsError` and nothing is deleted.

## Values

The reader converts the values of a row image to what `aiomysql` returns for a `SELECT`, so that `serialize` produces the same document fields. A document that was written by a streaming sync is equal to the one a full sync writes, field by field.

| Type | Row image | Converted to |
| --- | --- | --- |
| Integer types, `UNSIGNED`, `DECIMAL`, `DOUBLE`, `DATE`, `DATETIME`, `TIME`, `CHAR`, `VARCHAR`, `TEXT`, `ENUM`, `GEOMETRY` | as a `SELECT` returns them | unchanged |
| `FLOAT` | 4 byte float | rounded to 6 significant digits, as MySQL prints it |
| `TIME(n)` with a fraction, negative | seconds and fraction as the client decodes them, which is wrong for negative values (`-12:34:56.789` arrives as `-12:34:56.211`) | the value of the server |
| `TIMESTAMP` | seconds since 1970 in UTC | date and time in the session time zone of the server. The offsets are asked from the server (`FROM_UNIXTIME`) once per calendar year, so `SYSTEM` and named time zones with daylight saving follow the rules of the server |
| `BINARY(n)` | without trailing zero bytes | padded to `n` bytes |
| `BIT(n)` | bits | bytes |
| `SET` | members | text in the order of the definition, empty set as empty text |
| `YEAR` | offset from 1900 | year, `0000` as 0 |
| `JSON` | binary JSON | the text MySQL prints: key order, separators, number format of doubles, dates and decimals, `base64:type<n>:` for binary values |
| Zero dates and times (`0000-00-00`, `0000-00-00 00:00:00.000`) | zero | the text MySQL returns |
| Invisible columns | present | left out, as `SELECT *` leaves them out |
| Generated columns, stored and virtual | present | unchanged |

`TIME` values could not be synced at all before this change: `serialize` has no rule for them and the sync failed. They are now written as MySQL prints them (`-12:34:56`, `838:59:58.123000`), by full, incremental and streaming syncs.

## Smoke run through the service

A smoke run, not a hardening campaign: MySQL 8.4 in Docker, the connector service of `poc/hardening-harnesses` at `56f64263` and a stock Elasticsearch 9.6.0 with jobs written directly, on 18 December 2026. The scenario is [`f5_sql_smoke.py`](../../app/connectors_service/tests/sources/fixtures/streaming/hardening/f5_sql_smoke.py) of the streaming harness, which compares every row of the table with the documents of the index after each step.

| Step | Result |
| --- | --- |
| Full sync of 2,000 rows with the table selected as `streaming` | equal |
| Three rounds of 60 inserts, 20 updates, 10 deletes, an update across the table and a transaction that is rolled back (an insert, an update and a delete) while the job streams | equal at 2,150 rows, nothing of the rolled-back transaction in the index |
| The same changes while the service is stopped with `SIGINT`, then a restart | equal at 2,200 rows |
| The same changes before and after a `SIGKILL` of the service, then a restart | equal at 2,300 rows, about 60 seconds after the restart |
| Whole run | one full sync, no failed streaming job |

6 of 6 checks, in two runs. `f3_sql_lag.py mysql` of the same harness, which reads `sync_health` while the table is idle, written to and with the server frozen, passed 4 of 4. [`transactions.py`](../../app/connectors_service/tests/sources/fixtures/mysql/transactions.py) ran in process against MySQL 8.4 with and without GTID positions: the changes the reader handed over equalled the tables after transactions that were rolled back, rolled back to a savepoint, and prepared with XA and then committed or rolled back.

The campaign that followed on 19 December, with kills at chosen points, schema changes, large transactions and MySQL 8.0, is in [mysql-test-report.md](mysql-test-report.md).

## Known limits

- **Old fields after `ALTER TABLE`.** See [Column changes](#column-changes). Only a full sync rewrites documents of rows that did not change.
- **File positions: changes that can't be read shortly before a full sync.** In the range the stream reads again (see [From full sync to stream](#from-full-sync-to-stream)), the changes of a table before a statement-format change or a compressed transaction are left to the full sync, because reading them without the change that follows would bring back old rows. If one of them was not visible to the full sync it is lost until the next full sync. A partial JSON update or a row without all columns in that range fails the job, and keeps failing after every full sync until 2 * (`max_connections` + `replica_parallel_workers`) + 64 transactions or a `FLUSH BINARY LOGS` have passed.
- **Primary key changes are only noticed while the job runs.** A key that changes while streaming is stopped is not noticed, and documents with ids of the old key stay until a full sync.
- **Dates with zero parts** (`2026-00-15`, allowed without `NO_ZERO_IN_DATE`) are written as `0000-00-00`.
- **`FLOAT(M,D)`**, the deprecated form with a fixed number of decimals, is written with 6 significant digits where a full sync writes `D` decimals (`123.457` and `123.4568` for a `FLOAT(7,4)`). `DOUBLE(M,D)` is equal.
- **Statement detection is textual.** `TRUNCATE`, `DROP`, `RENAME` and statement-format changes are recognised by the names in the statement. A statement-format change that names a followed table as a column name asks for a full sync it does not need. Changes through stored routines or triggers in statement format are not recognised.
- **Table names are compared exactly**, also on servers with `lower_case_table_names` 1 or 2.
- **Tagged GTIDs** (MySQL 8.3 and later, `gtid_next='AUTOMATIC:<tag>'`): the client library does not read them. A full sync of a server whose `gtid_executed` has tags stores a file position, and streaming from it follows tagged and untagged transactions. The first tagged transaction on a server that had none fails the job once and needs a full sync.
- **Compressed transactions** are not read, see requirements.
- **Rows without a full image** and **partial JSON updates** are not read, see requirements.
- **New tables** with `tables: *` are streamed after the next full sync, also when they were created after the position.
- **Basic sync rules** are applied as in incremental syncs: a row that stops matching has its document deleted.
- **One thread per streaming job.** Decoding events holds the interpreter lock. On a service with many busy streaming jobs they compete with everything else in the process.
- **MariaDB** is rejected. Its GTIDs and binary log differ, and streaming from it was not attempted. Full and incremental syncs of MariaDB work as before and store no position.
- **MySQL 5.7** is rejected. It has no `binlog_row_metadata` and is out of support.

## Client library

`mysql-replication` 1.0.17, pinned in `pyproject.toml`.

| | |
| --- | --- |
| Licence | Apache License 2.0. Compatible with redistribution in this repository, which is under the Elastic License 2.0 and already ships Apache-2.0 dependencies such as `pymongo`. Listed in `NOTICE.txt`. The wheel has no licence file, so `NOTICE.txt` shows the licence name without its text, as `pip-licenses` generates it |
| Dependencies | `PyMySQL` (already a dependency, MIT) and `packaging` (already installed, Apache-2.0 or BSD-2-Clause). Pure Python, no compiled code |
| Maintenance | 59 releases since May 2013. Eight between November 2025 and August 2026 (1.0.10 to 1.0.17), the last on 2026-08-06 |
| Protocol | `COM_BINLOG_DUMP` and `COM_BINLOG_DUMP_GTID`, checksums, heartbeats, the optional metadata of `binlog_row_metadata=FULL` |

What the connector does around it:

- **Thread.** The library blocks. It runs in a thread and is stopped by shutting down its socket.
- **`binlog_row_metadata=MINIMAL`.** Without column names the library decodes text as UTF-8, returns signed integers for unsigned columns and `None` for `ENUM` and `SET`, and fails on bytes that are not UTF-8. The connector completes the column definitions of every table map from `INFORMATION_SCHEMA` before the rows are decoded.
- **JSON.** The library decodes binary JSON to Python values and loses binary values, the difference between SQL `NULL` and JSON `null`, and the number format. The connector makes the library hand over the raw bytes and writes the text MySQL prints with its own decoder (`json_text`).
- **Reconnect.** The library reconnects by itself after errors 2006 and 2013 from the position it was created with. The connector keeps that position up to date and does its own reconnects for everything else.
- **Not supported by the library:** compressed transactions, tagged GTIDs. Both are detected and fail the job.

What depends on the inside of the library: the connector changes the column objects of table map events (names, character sets, `ENUM` and `SET` values, the type of JSON columns) before the library decodes rows with them, it reaches for `_stream_connection._sock` to end a blocked read, and the unit tests build events without packets. An upgrade of the pin needs the unit tests and a run of the type comparison against a server.

## Alternatives rejected

- **`asyncmy`** (0.3.0, Apache-2.0) has a replication client for asyncio, derived from an older `mysql-replication`. Its driver is Cython, so it adds compiled wheels to the build and a second MySQL driver beside `aiomysql`. Its replication code does not read the optional metadata of `binlog_row_metadata=FULL`, so column names would always come from `INFORMATION_SCHEMA`. An asyncio client would save the thread, and the decoding would then run on the event loop.
- **Own implementation on `aiomysql`.** The replication handshake is small, the decoding of 30 column types, table maps, checksums and GTID sets is not, and `mysql-replication` has a decade of fixes for it.
- **Reading rows back by primary key** (the binary log only says which rows changed, the values come from a `SELECT`, as the MongoDB source does with `updateLookup`). It would give the values of a full sync without any conversion. It was rejected because the binary log is ahead of what a `SELECT` sees, see [Documents](#documents), and because it adds a query per batch of changes to the server.
- **Debezium or Maxwell beside the connector.** Another service to run, with a Kafka or a queue in between, for a connector whose point is to need neither.
- **Polling by cursor column**, which is what incremental syncs do. It misses deletes and needs a column that every write updates.
- **A position per table.** The first version stored the position in the checkpoint of every table. The position is now one value on the streaming job, and the job says per table whether its snapshot is done.
- **A global read lock around reading the file position** (`FLUSH TABLES WITH READ LOCK`, as backup tools do). It makes the position exact, needs the `RELOAD` privilege, blocks every write on the server for a moment and is not allowed on managed services.
- **Starting the stream at the beginning of the binary log file** of the full sync. Always safe and without the first pass, but it repeats up to 1 GB of changes after every full sync.
- **A stable server id derived from the configuration.** Two connectors with the same configuration, for example two indices from one database, would end each other's connection in a loop.

## Changes outside the MySQL source

- `connectors_sdk.source.StreamingResyncRequired` takes one stream or a list of them, for sources whose streams share one position. The job runner sets all of them back to `snapshot: pending`.
- `mysql-replication` in `pyproject.toml` and `NOTICE.txt`.
