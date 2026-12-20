# MySQL connector: hardening test report

What was run against the streaming syncs of the MySQL connector on 19 December 2026, the first campaign through the real service. Until then the binary log reader had unit tests, an in-process check of transactions and a smoke run. The design is in [mysql.md](mysql.md), [STREAMING.md](../STREAMING.md) and [CHECKPOINTS.md](../CHECKPOINTS.md).

In short: 30 scenario runs with 885 checks on the final code, 0 failed. 93 kills of the service. Six product defects were found and fixed, one of them in the streaming framework, and one statement of the documentation was corrected. The soak of 90 minutes ended with the index equal to the tables.

## Setup

| | |
| --- | --- |
| Code | `poc/hardening-harnesses`. The runs that found the defects started on `5234b553`. The runs of the tables are on the commits named under them, which have the fixes. The head that was pushed is the commit that adds this report, on `92051798` |
| Service | The real connector service (`elastic-ingest`) on macOS, one process per scenario, `service.idling: 2`, `elasticsearch.bulk.checkpoint.interval: 2` (30 in the soak) |
| Elasticsearch | 9.6.0 in Docker, stock, security off, 1 GB heap. Jobs are written directly: the service is 9.7.0 and needs `ALLOW_ES_VERSION_MISMATCH=true` |
| MySQL | 8.4.13 with `gtid_mode=ON` and `binlog_row_metadata=FULL` for every scenario. 8.4.13 with file positions, 8.0.46 with GTIDs, 8.0.46 with file positions and `binlog_row_metadata=MINIMAL` for the scenarios that depend on them. MariaDB 11.4.14 for the refusal |
| User | `SELECT` on the database, `REPLICATION SLAVE` and `REPLICATION CLIENT`. Not `root` |
| Harness | [`tests/sources/fixtures/mysql/hardening`](../../app/connectors_service/tests/sources/fixtures/mysql/hardening/README.md), on the harness of the PostgreSQL scenarios |
| Load | A SQL Server lane ran next to every MySQL run, on a second Elasticsearch |

### The oracle

As for PostgreSQL: every test table has a column `rid` that identifies a row whatever happens to its key and a column `v` with its content. After every step the harness reads all rows and all documents of a stream and reports rows without a document (missing), documents without a row (resurrected), documents with old content (stale), rows with two documents (duplicate) and documents under another id than the one built from the key (wrong id). Streaming steps wait for the index to converge, with a timeout. A monitor counts the documents of a table that never changes every 0.4 seconds.

The tables: `items` (integer key, 20,000 rows at the start), `orders` (key of text and integer), `tags` (text key with `_`, `%` and spaces), `blobs` (`binary(16)` key), `fixed` (500 rows that never change). A writer inserts, updates, deletes and changes keys in all four in one transaction.

## Scenarios and results

"Checks" are assertions of the harness. A run is one start of a scenario script.

### MySQL 8.4 with GTIDs

| Scenario | Checks | Failed | Kills | Minutes | Result |
| --- | --- | --- | --- | --- | --- |
| Column types and key types (`s1.py`) | 18 | 0 | 0 | 2 | pass |
| Kill ladder (`s2.py 3`) | 99 | 0 | 33 | 38 | pass. 33 kills: 3 during a full sync, 3 after its end, 3 mid-stream and 24 at eight named points. 3 more full syncs, 3 handovers and 3 streams were stopped with SIGINT |
| Transactions (`s3.py`) | 26 | 0 | 1 | 2 | pass |
| Schema changes (`s4.py`) | 44 | 0 | 0 | 8 | pass |
| Server failures (`s5.py`) | 38 | 0 | 0 | 14 | pass |
| Elasticsearch failures (`s6.py`) | 31 | 0 | 0 | 10 | pass |
| The streaming job (`s7.py`) | 36 | 0 | 4 | 10 | pass. Takeovers 27 to 31 seconds after the kill, with a timeout of 30 |
| Health (`s8.py`) | 14 | 0 | 0 | 5 | pass |
| Health with a replica as the source (`s8.py replica`) | 7 | 0 | 0 | 3 | pass. On `c4b174e2` |
| Soak (`s9.py 90 4`) | 43 | 0 | 1 | 92 | pass. See below |
| **10 runs** | **356** | **0** | **39** | **184** | |

### Other versions and position kinds

| Scenario | Checks | Failed | Kills | Minutes | Result |
| --- | --- | --- | --- | --- | --- |
| 8.4.13, file positions: kills between full sync and stream and at the named points, with the point after the reader read the transactions before the position again (`s2.py 2 handoff points`) | 56 | 0 | 20 | 21 | pass |
| 8.4.13, file positions: transactions, with a MyISAM table in a transaction that is rolled back (`s3.py`) | 27 | 0 | 1 | 3 | pass. On `290607a5`, after fix 5 |
| 8.4.13, file positions: privileges revoked, `REPLICATION CLIENT` among them, and purged binary logs (`s5.py privilege purge`) | 14 | 0 | 0 | 3 | pass |
| 8.0.46, GTIDs: column types and key types (`s1.py`) | 18 | 0 | 0 | 2 | pass |
| 8.0.46, GTIDs: kill ladder (`s2.py 1`) | 39 | 0 | 11 | 11 | pass |
| 8.0.46, GTIDs: transactions (`s3.py`) | 26 | 0 | 1 | 2 | pass |
| 8.0.46, GTIDs: schema changes (`s4.py`) | 44 | 0 | 0 | 8 | pass |
| 8.0.46, GTIDs: server failures (`s5.py`) | 38 | 0 | 0 | 14 | pass |
| 8.0.46, GTIDs: the streaming job (`s7.py`) | 36 | 0 | 4 | 10 | pass |
| 8.0.46, GTIDs: health (`s8.py`) | 14 | 0 | 0 | 5 | pass |
| 8.0.46, file positions, `binlog_row_metadata=MINIMAL`: kills (`s2.py 1 handoff points`) | 31 | 0 | 10 | 10 | pass. 10 kills. Second run, on the merged head. The first is among the runs that failed below |
| 8.0.46, file positions, `MINIMAL`: transactions (`s3.py`) | 27 | 0 | 1 | 3 | pass |
| 8.0.46, file positions, `MINIMAL`: column changes, also read late (`s4.py columns late`) | 23 | 0 | 0 | 1 | pass. The column changes while the stream is up to date are exact. The ones that are read late ask for a full sync of that table, as documented for `MINIMAL`, and the other tables are followed meanwhile. Fourth run of this scenario, see the harness defects |
| 8.0.46, file positions, `MINIMAL`: privileges revoked, a table hidden, purged binary logs (`s5.py privilege select purge`) | 17 | 0 | 0 | 5 | pass |
| MariaDB 11.4.14: full sync, then the refusal (`s5.py mariadb`) | 5 | 0 | 0 | 0 | pass. On `19da690c`, after fix 6 |
| **15 runs** | **415** | **0** | **48** | **97** | |

### On the merged code

While this campaign ran, nine commits of the work on the streaming job endpoints were pushed to the stack by others (`0453e50e` to `070df075`, in the framework: `connectors/protocol/streaming_store.py` and `connectors.py`). Later a fix of the PostgreSQL source followed, which lets a source add issues to the health of a job (`f18715eb`, in `sync_job_runner.py` and the SDK). All of it was merged into every branch after the runs above. The unit suite passes on every merged branch. `e3ca9d2f` is the merge with the endpoint commits, `92051798` the one that also has the PostgreSQL fix and is the code of the head that was pushed. On them, MySQL 8.4.13 with GTIDs:

| Scenario | Checks | Failed | Kills | Minutes | Result |
| --- | --- | --- | --- | --- | --- |
| The streaming job (`s7.py`) | 36 | 0 | 4 | 10 | pass. On `e3ca9d2f` |
| Transactions (`s3.py`) | 26 | 0 | 1 | 2 | pass. On `e3ca9d2f` |
| SIGKILL and SIGINT mid-stream (`s2.py 1 stream`) | 7 | 0 | 1 | 2 | pass. On `e3ca9d2f` |
| Elasticsearch failures (`s6.py`) | 31 | 0 | 0 | 10 | pass. On `e3ca9d2f` |
| Health (`s8.py`) | 14 | 0 | 0 | 5 | pass. On `92051798` |
| **5 runs** | **114** | **0** | **6** | **29** | |

The second run of `s2.py 1 handoff points` on 8.0 in the table above ran on `92051798` too.

The PostgreSQL scenarios on `e3ca9d2f` are under fix 4 below.

What the scenarios cover:

- **Column types (`s1.py`).** 35 columns: signed and unsigned integers at their limits, `DECIMAL(20,6)` and `DECIMAL(50,20)`, `FLOAT`, `DOUBLE`, `BOOLEAN`, `BIT(1)` and `BIT(12)`, `DATE`, `DATETIME` and `TIMESTAMP` with and without six decimals in a session time zone with daylight saving, `TIME` up to 838 hours, negative and with a fraction, `YEAR`, `CHAR`, `VARCHAR` with four-byte characters, `TEXT`, `LONGTEXT`, `BINARY`, `VARBINARY`, `BLOB`, `ENUM`, `SET`, `JSON` and `POINT`, a row of `NULL`s. The document a full sync writes is compared with the one the stream writes for the same row, column by column, after the stream wrote every row again unchanged, after values were exchanged between rows, and after a full sync that follows the stream.
- **Kill ladder (`s2.py`).** SIGKILL of the service 0.2 to 6 seconds into a full sync, SIGINT at such a moment, SIGKILL and SIGINT 0 to 6 seconds after a full sync completed (before or after the first saved position of the stream), SIGKILL and SIGINT mid-stream under three writers, and SIGKILL at named points: after the full sync read its position, before its third table, after its last page, before a cursor save, before its final state, before the third save of a streaming position, after a streaming position was saved and before the source is told, after the 25th commit the reader thread handed over, and with file positions after the reader read the transactions before the position again.
- **Transactions (`s3.py`).** 16,500 changed rows in one transaction. 20 rollbacks between commits. Savepoints with rollback to a savepoint, nested and released ones. XA: one phase, prepared with later transactions before its commit, rolled back, prepared across a SIGKILL of the service, prepared across two new binary log files and a restart. 60 pairs of sessions whose transactions overlap on three tables next to three writers. A MyISAM table. One transaction of 30,000 rows with `binlog_max_transaction_rows` at 20,000.
- **Schema changes (`s4.py`).** `ADD COLUMN` at the end and after the key, `DROP COLUMN`, `RENAME COLUMN`, `MODIFY` to a wider type, `ALGORITHM=INSTANT`, and two rounds of adds and drops made while the service was stopped, with row changes between them. A table created, selected and read by a full sync, a table taken out of the selection and put back. `TRUNCATE`, `RENAME TABLE`, a changed primary key and `DROP TABLE` of a streamed table.
- **Server failures (`s5.py`).** MySQL stopped and started, killed and started, frozen for 90 seconds. The binlog connection killed 6 times and every connection of the connector 3 times under load. 8 new binary log files, a purge of the files the stream has read, a purge of files it has not read. `binlog_format=STATEMENT` and `binlog_row_image=MINIMAL` as global settings, `binlog_row_image=MINIMAL` in one session. `REPLICATION SLAVE` revoked while the job streams, `REPLICATION CLIENT` revoked with file positions, `SELECT` on a streamed table taken away.
- **Elasticsearch failures (`s6.py`).** Through a proxy, 45 seconds each under load: 30% and 100% of the bulk requests rejected with 429, 20% of the operations rejected with 429, every bulk request answered with 503, every bulk request delayed by 4 seconds. Elasticsearch restarted twice mid-stream. 61 rows whose value the mapping rejects with 400. Every operation failed with 500.
- **The streaming job (`s7.py`).** Turned off for 30 seconds of writes and a restart of the service, and on again. Canceled through the job endpoint and turned on again. Three full syncs requested under load. A second service on the connector, then four kills of the service that holds the job, with a takeover timeout of 30 seconds. The job document deleted while it streams.
- **Health (`s8.py`).** `sync_health` idle, under two writers, with MySQL frozen for 50 seconds, with a transaction of 5,000 changed rows left open for 40 seconds, with writes to another database only, and with a replica as the source that stops applying while its own source is written to.
- **Soak (`s9.py`).** See below.

**Runs that failed before the fixes and the corrections of the harness.** 16 runs with 366 checks, 39 of them failed: 6 for the product defects 1 to 5 below (2 in `s1.py`, 2 in `s8.py replica`, 1 in `s4.py`, 1 in `s3.py` on file positions), 1 for the documentation (`s5.py`), and 32 for the harness, see [Harness defects of this run](#harness-defects-of-this-run). Defect 6 was read from the output of a run whose checks passed. A first soak was stopped after 34 minutes, see [Soak](#soak). Every scenario of these runs ran again and is in the tables above, on the code with the fixes.

**Code of the runs.** The 8.4 pass with GTIDs ran on `7471d056`, which has fixes 1 to 4. The runs on file positions, on 8.0 and on MariaDB ran on that commit and on the two after it that add fixes 5 and 6, `e1d6f312` and `4928c4f3`. The soak ran on `2aa5240e`, which has all of them.

## Soak

`s9.py 90 4` on MySQL 8.4.13 with GTIDs, through the fault proxy, checkpoint interval 30 seconds.

| | |
| --- | --- |
| Duration | 90 minutes of writes, 92 with the last checks |
| Writes | 128,239 transactions of three writers over the four key types, 23 schema changes |
| Faults | 23, one every 4 minutes: MySQL restarted 4 times and frozen for 25 seconds 3 times, 3 new binary log files 5 times, every connection of the connector killed 3 times, Elasticsearch restarted 3 times, 2 transactions of 30,000 changes, an XA transaction prepared for 25 seconds next to 20 rollbacks, the service stopped with SIGINT once and killed once. Twice bulk requests were rejected or delayed by the proxy as part of a restart of Elasticsearch |
| Syncs | 3 full syncs under the writers, of 0.4, 1.0 and 1.5 million documents in 73 to 169 seconds, each followed by the stream |
| Checks | 43 of 43: 18 oracle checks of the streamed tables every 5 minutes, converged in 1 to 40 seconds, no document of the unchanged table ever deleted, no full sync the soak did not ask for |
| End | Streamed tables equal at 1,721,649 rows. One streaming job, in its sixth generation, never failed, no rejected document |
| Service | 113 MB of memory at most. The lag the job reported at the minute samples was at most 10.6 seconds |

A first soak was stopped after 34 minutes. Its XA fault failed on a lock wait before it resolved its transaction, which is a defect of the harness. The transaction stayed prepared for 5 minutes, across the full sync of minute 20, and was then committed by hand. Its two inserted rows were in neither the full sync nor the stream: that is the limit [mysql.md](mysql.md#transactions) documents for an XA transaction that is prepared before a full sync and committed after it. The four checks before it had passed, the fifth was waiting for those two rows.

## Defects found and fixed

Severity as in the [PostgreSQL report](postgresql-test-report.md): **high** loses or corrupts data, **medium** stops syncing until someone acts or hides that it stopped, **low** is the rest.

| # | Severity | Defect | Found by | Root cause | Fix |
| --- | --- | --- | --- | --- | --- |
| 1 | high | A streaming sync wrote a wrong value for a negative `TIME(n)` with a fraction: `-12:34:56.789` became `-12:34:56.211`. A full sync writes the right value, so a document changed its value with the sync type that last wrote it | `s1.py`: the stream's document differed from the full sync's in `c_time3`. A probe of 98 values through the reader then had 37 wrong, every negative one with a fraction, for 1 to 6 decimals | MySQL stores such a value with the seconds one higher and the fraction as a negative number. `mysql-replication` 1.0.17 adds the two | `da9f3c65` on `poc/mysql-binlog`: the reader converts what the library decoded to the value of the server. The unit test decodes the bytes MySQL writes with the library, so a library that changes its decoding fails it. After it: 98 of 98 values equal |
| 2 | medium | A stream that reads a replica reported `caught_up` and a lag of 0 while the replica was behind its source. With the applier of the replica stopped and its source written to for a minute the index had 2,035 of 9,689 rows and the job was healthy | `s8.py replica` | A heartbeat meant that the server has nothing more. A replica sends heartbeats when its own binary log has nothing more, whatever it has not applied | `59ee58d4` on `poc/mysql-binlog`: at every heartbeat the reader runs `SHOW REPLICA STATUS`. A replica that is behind is not caught up, the source time is the heartbeat minus `Seconds_Behind_Source` and does not move while the replica does not apply. After it: lag 54 seconds and `lagging` after a minute, caught up when the replica applies again |
| 3 | low | The lag of a stream grew with the clock, and `sync_health` reported `lagging`, while every change was applied: on a server that is busy with other tables or databases while the followed tables are quiet. 30 seconds and `lagging` after half a minute in the run that found it | `s8.py replica`, on a replica that wrote the empty transactions of databases it filters. `s8.py` has the case as "writes to another database only" | The source time only moved with a change of a followed table and with a heartbeat, and a busy server sends no heartbeats | `c4b174e2` on `poc/mysql-binlog`: a commit carries the time of its event, and the stream takes it as its source time whatever the transaction changed. After it: lag at most 0.95 seconds with 10 writes per second to another database |
| 4 | medium | A table that was selected for streaming, or read by a full sync of a connector without a selection, before a discovery listed it, stopped streaming when the next discovery listed it: its stream went back to `snapshot: pending` without an error, and its changes were not applied until the next full sync. In the run that found it the table streamed for four minutes and then stopped | `s4.py`, the table that is added to the selection | The definition of a stream has the primary key the catalog lists. An entry made while the catalog did not list the table has none, and the first listing looked like a changed key | `0a678185` on `poc/streaming-framework`: a stream whose definition has no key takes the key of its first listing and keeps its snapshot and position. Unit tests in `tests/test_streaming_job.py`. After it: `s4.py` 44 of 44, and the added table goes on streaming after the discovery that lists it |
| 5 | medium | With file positions, a transaction above `binlog_max_transaction_rows` failed the stream again after the full sync it had asked for, and after every further one, for as long as it was among the transactions the stream reads again after a full sync (the last 2 * (`max_connections` + `replica_parallel_workers`) + 64 of its binary log file). The documentation said that the stream continues after the full sync. In the run the stream failed 6 seconds after the full sync and the index stayed behind | `s3.py` on MySQL 8.4 without GTIDs | The bound asked for a full sync wherever the transaction was read, also in the range before the position of a full sync, where a full sync changes nothing | `290607a5` on `poc/mysql-binlog`: in that range the job fails with its position kept and an error that names the two ways out: raise the bound, which continues from the position, or `FLUSH BINARY LOGS` and a full sync. After it: `s3.py` on file positions raises the bound and the index is equal 11 seconds later, without another full sync |
| 6 | low | On MariaDB, and on any server whose full sync can store no position, the streaming job failed with "no full sync stored a binary log position, which needs a server with log_bin enabled. Run a full sync". The binary log was on, and a full sync never helps. The documentation says that MariaDB is rejected with an error | `s5.py mariadb` | The stream looked for the positions of its tables before it checked the server, so the check that names MariaDB was only reached when the server changed after a full sync | `19da690c` on `poc/mysql-binlog`: the server is checked first. After it: "Streaming syncs can't read the binary log of this server: the server runs MariaDB (11.4.14-MariaDB-ubu2404-log), whose binary log and GTIDs differ from those of MySQL." |

Defects 2 and 3 are the MySQL forms of the PostgreSQL defect of 18 December, a stream that said it was caught up while the server held changes back, and of its opposite. 4 is in the framework and applies to every source.

Every fix has a unit test that failed before it. The PostgreSQL scenarios that share the framework code ran again on PostgreSQL 17 after fix 4: `s5a.py 3`, `s5b.py 2`, `s5d.py`, `s7.py 3`, `s16.py changes` and `s16.py ladder 10` on `e3ca9d2f`, 195 checks, none failed.

## Documentation corrected

| Where | What it said | What happens |
| --- | --- | --- |
| [mysql.md](mysql.md#failure-modes), "The user loses `SELECT` on a streamed table" | The job fails with "can't see table" | With `binlog_row_metadata=FULL` the stream keeps following the table from the binary log, which `REPLICATION SLAVE` lets the user read: four minutes in the run, index equal. It fails as described once a DDL statement names the table, and for every change with `binlog_row_metadata=MINIMAL`. `8b26c540` |
| [mysql.md](mysql.md), versions | 8.0 to 8.2 accepted and not tested | 8.0.46 ran, see above |
| [mysql.md](mysql.md#values) | | The row for negative `TIME` values, with fix 1 |
| [mysql.md](mysql.md#server-requirements), [operations.md](operations.md#the-contract-for-a-source) | A heartbeat is the server saying that its binary log has nothing more | What a replica adds, and that commits move the source time, with fixes 2 and 3 |
| [STREAMING.md](../STREAMING.md#changed-settings) | | The row for a stream the catalog lists for the first time, with fix 4 |

## Limits seen

- **`DECIMAL` values are JSON numbers.** A full sync and the stream write the same number, which keeps about 16 digits: `12345678901234.567891` is `12345678901234.568` in the document. Not new and not changed here.
- **Binary values are text of their bytes.** `BINARY`, `VARBINARY`, `BLOB`, `BIT` and `POINT` are written as the released connector writes them, equal in full sync and stream.
- **A table that is dropped stays selected.** Its stream waits for a snapshot until it is taken out of the selection. The scenario takes it out.
- **A prepared XA transaction holds its GTID out of the position**, as documented: `<uuid>:1-59830:59832-59936` while transaction 59831 was prepared.
- **With file positions and `binlog_row_metadata=MINIMAL`, a column change right after a full sync is one that is read late.** The stream reads the last transactions before the full sync again at that time, with the columns the table has now. A column added in the middle of the table then asks for a full sync of that table, as [mysql.md](mysql.md#column-changes) says for changes that are read late. Once the stream passed the position of the full sync the same changes are followed exactly.
- **A changed primary key** is noticed by the reader when the next change of the table arrives, or by the framework at the next discovery, whichever comes first. Both end with the stream of that table waiting for a full sync.

## Harness defects of this run

| What was wrong | Effect | Change |
| --- | --- | --- |
| The runner script was edited while a scenario ran, and the shell read it again at another place | The output of one finished SQL Server run was overwritten and a wait never ended. Nothing ran twice | Runner scripts are written once. A changed runner is a new file |
| The helper that waits for the stream took a stream that waits for the claim after a full sync for one that needs a full sync | `s4.py` asked for 10 full syncs of its own and failed 16 checks in its first run | A stream waits for a full sync when the last completed one is the one it does not start from |
| The wait for a streaming error returned the error of the step before | Checks of `s4.py` ran before the stream had failed | An error is returned once |
| The column checks of `s4.py` looked at rows of `items`, which the writers delete | One failed check | A table of its own |
| A prepared XA transaction locked ranges every writer transaction needs: a `LIKE` on the key of `tags`, and `orders` without an index on the column the writers search | `s3.py` stopped with lock wait timeouts in four runs. The prepared transaction a stopped run left behind blocked `DROP DATABASE` of the next run for seven minutes, and the cleanup written for that rolled back the transaction of a scenario that ran next to it | Rows by key, an index, lock waits of 3 seconds with a retry, XA transactions named after their database |
| `s5.py` expected "can't see table" as soon as `SELECT` is revoked | One failed check, see "Documentation corrected" | The scenario checks that the stream goes on, then names the table in a DDL statement |
| `s3.py` looked for the name of the configuration field in the error of the bound. The error has its label | One failed check | "holds in memory" |
| The proxy statistics were read after they were reset | The first `s6.py` could not show that its faults were injected | Read before, and checked |
| `s5.py` asked for a saved position while the job had none of its own yet, on file positions right after a full sync | One failed check on 8.4 with file positions | A job that has not passed the position of its full sync has none |
| `s4.py` changed columns right after the full sync. With file positions the stream reads earlier transactions again at that time, so with `binlog_row_metadata=MINIMAL` the change was one that is read late and asked for the documented full sync | Seven failed checks on 8.0 with `MINIMAL` in one run, two in the next for the same reason in the step that reads late | The scenario waits until the stream passed the position of the full sync, and with `MINIMAL` expects the full sync for the changes that are read late |
| The kill point at the second cursor save of a full sync was not reached by a full sync of 6 seconds | One failed check on 8.0 with file positions | The first cursor save |
| A run that was meant to wait for another started when the other wrote its result, and replaced the output | The output of one passing rerun of `s4.py columns late` on 8.0 is lost. Its result line is in the run log | |

## Not run

- MySQL 8.1, 8.2 and 8.3. 8.3.0 is the version the unit-level comparison of values ran against.
- On MySQL 8.0 and on file positions: the Elasticsearch failures and the soak. On 8.0 with file positions the schema scenario only ran its column steps.
- Failover: a GTID position on a replica that is promoted, the position with transactions the new server never executed, group replication. Managed services.
- Tagged GTIDs, compressed transactions and partial JSON updates. The code refuses them, which has unit tests only.
- TLS to MySQL, `lower_case_table_names`, table and column names with odd characters, a sync without selected streams (`tables: *`).
- "Deconflicted document ids" on. Every connector of the campaign had the released ids.
- Incremental syncs next to the stream, and sync rules.
- Connections that stay open and deliver nothing. The server was frozen and connections were killed, no proxy stalled one.
- Scale and throughput: nothing above the 1.7 million rows of the soak, no measurement of changes per second, no table with wide rows.
- A second soak, and a soak with file positions.

## Rerun

```sh
cd app/connectors_service/tests/sources/fixtures/mysql/hardening
PY=../../../../../.venv/bin/python
$PY s1.py; $PY s2.py 3; $PY s3.py; $PY s4.py; $PY s5.py; $PY s6.py; $PY s7.py; $PY s8.py; $PY s9.py 90 4
```

The containers and the environment are in the [README](../../app/connectors_service/tests/sources/fixtures/mysql/hardening/README.md) of the harness.

## Round two: stack regression pass and snapshot-transaction scenario (2026-12-20)

Regression pass on MySQL 8.4 (GTIDs, `binlog_row_metadata=FULL`) and MySQL 8.0 (file positions, `gtid_mode=OFF`, `binlog_row_metadata=MINIMAL`) after `main` was merged into the stack, the streaming-snapshot hooks landed in the framework, the `SlotInUseError` scheduling fix (`4b532a2e`) was added, and the new transaction scenario `s10.py` (`e41d80da`) was added.

In short: no product defect in the MySQL source. Three harness defects in `s10.py` and `s5.py`, all fixed. 14 passing runs with 618 checks on the final code, 0 failed, 80 kills of the service, and a 60-minute soak that ended equal.

### Setup

| | |
| --- | --- |
| Code | `poc/postgresql-snapshot-while-streaming` at `06d40dfc` for 8.4 `s1.py` to `s9.py`; `5f0cdaee` (with `4b532a2e`) for 8.4 `s7.py` and 8.0 `s2.py`, `s3.py`; `10e5eda4` for 8.4 `s10.py`; `40232930` for 8.0 `s5.py` |
| Elasticsearch | 9.6.0 in Docker, stock, security off, 1 GB heap, direct job writes (`ALLOW_ES_VERSION_MISMATCH=true`) |
| MySQL | 8.4.13 (`gtid_mode=ON`, `binlog_row_metadata=FULL`) and 8.0.46 (`gtid_mode=OFF`, `binlog_row_metadata=MINIMAL`) |
| Load | Ran next to SQL Server or MongoDB lanes on a second Elasticsearch node |

### Results

#### MySQL 8.4.13 with GTIDs

| Scenario | Code | Checks | Failed | Kills | Minutes | Result |
| --- | --- | --- | --- | --- | --- | --- |
| Column types and key types (`s1.py`) | `06d40dfc` | 18 | 0 | 0 | 1.8 | pass |
| Kill ladder (`s2.py 3`) | `06d40dfc` | 99 | 0 | 33 | 38.0 | pass |
| Transactions (`s3.py`) | `06d40dfc` | 26 | 0 | 1 | 2.3 | pass |
| Schema changes (`s4.py`) | `06d40dfc` | 45 | 0 | 0 | 8.2 | pass |
| Server failures (`s5.py`) | `06d40dfc` | 38 | 0 | 0 | 13.6 | pass |
| Elasticsearch failures (`s6.py`) | `06d40dfc` | 31 | 0 | 0 | 10.5 | pass |
| The streaming job (`s7.py`) | `06d40dfc` | 36 | 0 | 4 | 9.4 | pass |
| The streaming job (`s7.py`, after `4b532a2e`) | `5f0cdaee` | 36 | 0 | 4 | 9.4 | pass |
| Health (`s8.py`) | `06d40dfc` | 14 | 0 | 0 | 5.0 | pass |
| Soak (`s9.py 60 4`) | `06d40dfc` | 31 | 0 | 0 | 61.2 | pass, see below |
| Snapshot transactions (`s10.py`) | `10e5eda4` | 73 | 0 | 1 | 15.2 | pass, see below (first run on `5f0cdaee` failed 10 of 73 for the harness) |
| **11 passing runs** | | **447** | **0** | **43** | **174.6** | |

#### MySQL 8.0.46 with file positions and `MINIMAL` metadata

| Scenario | Code | Checks | Failed | Kills | Minutes | Result |
| --- | --- | --- | --- | --- | --- | --- |
| Kill ladder (`s2.py 3`) | `5f0cdaee` | 105 | 0 | 36 | 47.2 | pass |
| Transactions (`s3.py`) | `5f0cdaee` | 27 | 0 | 1 | 3.1 | pass |
| Server failures (`s5.py`) | `40232930` | 39 | 0 | 0 | 21.8 | pass (earlier runs on `5f0cdaee` and `10e5eda4` failed for the harness, see below) |
| **3 passing runs** | | **171** | **0** | **37** | **72.1** | |

### Soak of round two

`s9.py 60 4` on MySQL 8.4.13 (`06d40dfc`), checkpoint interval 30 seconds: 60.0 minutes of writes, 87,686 write transactions, 15 schema changes, 15 faults (2 database pauses, 5 binary log rotations and purges, 1 prepared XA transaction with 20 rollbacks, 2 connector connection kills, 2 database restarts, 2 Elasticsearch restarts, 1 transaction of 30,000 changes), 2 full syncs under load (3 total), 12 oracle checks, 1,232,110 rows at the end (1,231,610 streamed plus 500 unchanged), one streaming job (generation 5, write epoch 7, restart `None`, 0 rejected), 103 MB RSS at the end, 31 of 31 checks.

### Snapshot-transaction observations (`s10.py`)

New scenario `s10.py` (`e41d80da`, corrected in `b958b1ce`) inspects `information_schema.innodb_trx` and InnoDB `trx_rseg_history_len` on MySQL 8.4.13 during streaming, full syncs, kills, commits between position and snapshot, and incremental syncs:

- **Stream alone:** 0 open connector transactions (`oldest 0.0 s, 0 seen`).
- **Held transaction and InnoDB history list (`held`):** a 400,000-row full sync (`429,351` documents in `73 s`) under 3 writers used 3 connector transactions, at most 1 open at a time, oldest open `35.5 s`, every transaction longer than `1 s` was `read only` and `REPEATABLE READ`. `trx_rseg_history_len` was `92` before, peaked at `976` during the full sync, and purged to `9` afterwards; 0 transactions remained open after completion (`0.00066 s`); index equal at `437,928` rows (converged in `16.1 s`).
- **Kill, stop and freeze (`kill`):**
  - `SIGKILL` mid-full-sync (tx `87`): server ended the abandoned transaction in `0.2 s`; resumed sync read in new tx `96`; 0 open transactions after completion; index equal at `317,738` rows (`8.0 s`).
  - `SIGINT` mid-full-sync (tx `115`): stopped service left 0 open transactions (`0.0 s`); resumed in new tx `123`; 0 open after; index equal at `332,172` rows (`8.4 s`).
  - `SIGSTOP` mid-full-sync (tx `142`): frozen service held the transaction open while stopped (`26 s`); after `SIGCONT`, completed with 0 open transactions after; index equal at `352,077` rows (`13.7 s`).
- **Commits between position and snapshot (`between`):** full sync waited on the first page of `items` while inserts, updates, deletes and key moves committed on `orders`, `tags`, `blobs` and `items`; completed cleanly after unlock; index equal at `10,036` rows (`0.1 s`), every `'between'`, `'between updated'` and `'between moved'` row present with 1 document each; post-window writes converged in `1.3 s` (`10,066` rows).
- **Incremental syncs (`incremental`):** 3 rounds of 3 incremental syncs plus a full sync under writes and a final incremental sync (10 incremental syncs total) on `events` next to active writers (`7,523` writer rounds) and 4 streamed tables: 4, 3 and 3 connector transactions per round (max open ages `5.4 s`, `5.7 s`, `5.9 s`), all read-only `REPEATABLE READ`, 0 open afterwards; `events` (up to `77,768` rows) and the 4 streamed tables (up to `78,511` rows) converged equal after every round with 0 unchanged-table deletes.

### Framework fix and harness fixes

- **`4b532a2e` (`poc/streaming-framework`):** wait for a service's previous run of a deleted streaming job before claiming the recreated job; verified on MySQL by `s7.py` (`36 of 36` on `5f0cdaee`).
- **`b958b1ce` (`s10.py`):** fixed three harness defects from the first run (`63 of 73`): told transactions apart by session and start time rather than InnoDB's synthetic `trx_id` (which is reused across read-only transactions), excluded short catalog-query transactions from the read-only snapshot check, and filtered the incremental-table oracle to `events` so documents of the streamed tables are not counted as unknown. Rerun passed `73 of 73`.
- **`a7dd8616` (`s5.py`):** on file positions (`gtid_mode=OFF`), the `session` step (`binlog_row_image=MINIMAL`) re-read the partial row transaction on restart until the binary log rotated; added `FLUSH BINARY LOGS` before the recovery full sync.
- **`40232930` (`s5.py`):** file positions run the extra `REPLICATION CLIENT` revocation step, making `purge` the sixth consecutive injected failure (restart backoff `480 s`, exceeding the default `300 s` wait in `streaming_recovers`); raised the post-full-sync recovery waits in `s5.py` to `1000 s` to match `fails_and_continues`. Rerun on 8.0 passed `39 of 39`.

### Not run in round two

- `s8.py replica`, MariaDB, 8.4 with file positions, 8.0 with GTIDs, and 8.0 `s1.py`, `s4.py`, `s6.py`, `s7.py`, `s8.py`, `s9.py`.
- The items listed under "Not run" of round one.

