# Microsoft SQL Server connector: hardening test report

What was run against the streaming syncs of the Microsoft SQL Server connector on 19 December 2026, the first campaign through the real service. Until then the change data capture reader had unit tests against a fake database and a smoke run. The design is in [mssql.md](mssql.md), [STREAMING.md](../STREAMING.md) and [CHECKPOINTS.md](../CHECKPOINTS.md).

In short: 18 scenario runs with 517 checks on the final code, 0 failed. 48 kills of the service. Two product defects of the SQL Server source were found and fixed, one of which left documents of deleted rows in the index, and one statement of the documentation was corrected. The soak of 90 minutes ended with the index equal to the tables.

## Setup

| | |
| --- | --- |
| Code | `poc/hardening-harnesses`. The runs that found the defects started on `5234b553`. The runs of the tables are on the commits named under them, which have the fixes. The head that was pushed is the commit that adds this report, on `92051798` |
| Service | The real connector service (`elastic-ingest`) on macOS, one process per scenario, `service.idling: 2`, `elasticsearch.bulk.checkpoint.interval: 2` (30 in the soak) |
| Elasticsearch | 9.6.0 in Docker, stock, security off, 1 GB heap. Jobs are written directly: the service is 9.7.0 and needs `ALLOW_ES_VERSION_MISMATCH=true` |
| SQL Server | 2022 Developer Edition (16.0.4335.5, CU28) for every scenario, 2019 Developer Edition (15.0.4520.7, CU32) for the scenarios named below. Images of `mcr.microsoft.com/mssql/server` with `MSSQL_AGENT_ENABLED=true`, change data capture enabled for every test database, the capture job with its defaults (a scan every 5 seconds) |
| User | A login that is a member of `db_datareader` and has `VIEW DATABASE STATE`. Not `sa` |
| Harness | [`tests/sources/fixtures/mssql/hardening`](../../app/connectors_service/tests/sources/fixtures/mssql/hardening/README.md), on the harness of the PostgreSQL scenarios |
| Load | A MySQL lane ran next to every SQL Server run, on a second Elasticsearch |

**The images are amd64 and the machine is arm64.** SQL Server ran under emulation, several times slower than on its own architecture: a full sync of 9,500 rows took 37 to 43 seconds, a restart of the server one to two minutes. The workloads are sized for that: 4,000 rows in the largest table at the start, writers that pause 0.3 seconds between transactions, transactions of up to 13,500 changes. Throughput and latency figures of this report say nothing about SQL Server on its own hardware.

### The oracle

As for PostgreSQL: every test table has a column `rid` that identifies a row whatever happens to its key and a column `v` with its content. After every step the harness reads all rows and all documents of a stream and reports rows without a document (missing), documents without a row (resurrected), documents with old content (stale), rows with two documents (duplicate) and documents under another id than the one built from the key (wrong id). Streaming steps wait for the index to converge, with a timeout. A monitor counts the documents of a table that never changes every 0.4 seconds.

The tables: `items` (integer key), `orders` (key of text and integer), `tags` (text key with `_`, `%` and spaces), `blobs` (`uniqueidentifier` key), `fixed` (500 rows that never change), each with a capture instance. A writer inserts, updates, deletes and changes keys in all four in one transaction.

## Scenarios and results

"Checks" are assertions of the harness. A run is one start of a scenario script.

### SQL Server 2022

| Scenario | Checks | Failed | Kills | Minutes | Result |
| --- | --- | --- | --- | --- | --- |
| Column types and key types (`s1.py`) | 18 | 0 | 0 | 3 | pass |
| Kill ladder (`s2.py 2`) | 73 | 0 | 24 | 37 | pass. 24 kills: 2 during a full sync, 2 after its end, 2 mid-stream and 18 at nine named points. 2 more full syncs, 2 handovers and 2 streams were stopped with SIGINT |
| Transactions and the capture job (`s3.py`) | 31 | 0 | 1 | 10 | pass. One kill, with the saved position inside a transaction of 121,500 changes |
| Schema changes (`s4.py`) | 36 | 0 | 0 | 5 | pass |
| Server failures (`s5.py`) | 24 | 0 | 0 | 9 | pass. SQL Server Agent was not stopped in this run, the capture job was |
| SQL Server started without SQL Server Agent (`s5.py agent_off`) | 12 | 0 | 0 | 4 | pass. A container that is started without `MSSQL_AGENT_ENABLED`, see "Limits seen" |
| Elasticsearch failures (`s6.py`) | 31 | 0 | 0 | 11 | pass |
| The streaming job (`s7.py`) | 36 | 0 | 4 | 12 | pass. Takeovers within the timeout of 30 seconds plus the poll |
| Health (`s8.py`) | 18 | 0 | 0 | 9 | pass |
| Soak (`s9.py 90 4`) | 43 | 0 | 1 | 92 | pass. See below |
| **10 runs** | **322** | **0** | **30** | **193** | |

### SQL Server 2019

| Scenario | Checks | Failed | Kills | Minutes | Result |
| --- | --- | --- | --- | --- | --- |
| Column types and key types (`s1.py`) | 18 | 0 | 0 | 3 | pass |
| Kill ladder (`s2.py 1`) | 41 | 0 | 12 | 18 | pass |
| Transactions and the capture job (`s3.py`) | 31 | 0 | 1 | 10 | pass. Whole, with the kill inside the large transaction. Second run on 2019, the first is among the runs that failed below |
| The kill inside a transaction of 121,500 changes (`s3.py large`) | 9 | 0 | 1 | 2 | pass. That step alone, before the whole scenario ran again. Killed with the saved position at command 8,000 of the transaction, continued inside it, equal 75 seconds later |
| Server failures (`s5.py`) | 24 | 0 | 0 | 9 | pass |
| Health (`s8.py`) | 18 | 0 | 0 | 9 | pass |
| **6 runs** | **141** | **0** | **14** | **52** | |

### On the merged code

While this campaign ran, nine commits of the work on the streaming job endpoints were pushed to the stack by others (`0453e50e` to `070df075`, in the framework: `connectors/protocol/streaming_store.py` and `connectors.py`). Later a fix of the PostgreSQL source followed, which lets a source add issues to the health of a job (`f18715eb`, in `sync_job_runner.py` and the SDK). All of it was merged into every branch after the runs above. The unit suite passes on every merged branch. `e3ca9d2f` is the merge with the endpoint commits, `92051798` the one that also has the PostgreSQL fix and is the code of the head that was pushed. On them, SQL Server 2022:

| Scenario | Checks | Failed | Kills | Minutes | Result |
| --- | --- | --- | --- | --- | --- |
| The streaming job (`s7.py`) | 36 | 0 | 4 | 13 | pass. On `e3ca9d2f` |
| Health (`s8.py`) | 18 | 0 | 0 | 9 | pass. On `92051798` |
| **2 runs** | **54** | **0** | **4** | **22** | |

The second `s3.py` on 2019 in the table above ran on `92051798` too.

What the scenarios cover:

- **Column types (`s1.py`).** 36 columns: `tinyint` to `bigint` at their limits, `bit`, `decimal(20,6)`, `numeric(38,10)`, `money`, `smallmoney`, `float`, `real`, `date`, `time(7)`, `time(3)`, `datetime`, `datetime2(7)`, `smalldatetime`, `datetimeoffset(7)`, `char`, `varchar`, `varchar(max)`, `nchar`, `nvarchar` with characters outside the basic plane, `nvarchar(max)`, `text`, `ntext`, `binary`, `varbinary`, `varbinary(max)`, `image`, `uniqueidentifier`, `xml`, `hierarchyid`, `sql_variant`, `rowversion` and a computed column, a row of `NULL`s. The document a full sync writes is compared with the one the stream writes for the same row, column by column, after the stream wrote every row again unchanged, after values were exchanged between rows, and after a full sync that follows the stream.
- **Kill ladder (`s2.py`).** SIGKILL of the service 0.2 to 15 seconds into a full sync, SIGINT at such a moment, SIGKILL and SIGINT 0 to 6 seconds after a full sync completed, SIGKILL and SIGINT mid-stream under three writers, and SIGKILL at named points: after the full sync read its position, before its third table, after its last page, before a cursor save, before its final state, before the third save of a streaming position, after a streaming position was saved and before the source is told, after a page of a change table was read, and after a round over all change tables.
- **Transactions and the capture job (`s3.py`).** 6,500 changes in one transaction, read in pages of 1,000. 121,500 changes in one transaction, the service killed when the job had saved a position inside it, and the restart inside the transaction. 15 rollbacks and 15 rollbacks to a savepoint between commits. 40 pairs of sessions whose transactions overlap next to three writers. A transaction that stays open for 25 seconds while others commit. The capture job stopped for 70 seconds of writes, and scanning every 40 seconds. `sp_cdc_cleanup_change_table` past the position of a table while the service is stopped. Change data capture disabled for a streamed table and enabled again. A column added and a second capture instance, then the first one dropped.
- **Schema changes (`s4.py`).** A column added (null in the stream with a warning, then captured by a second instance), dropped, retyped. A rename, which SQL Server refuses for a captured column, done with capture disabled and enabled again. A table created, enabled, selected and read by a full sync, a table taken out of the selection. A streamed table dropped.
- **Server failures (`s5.py`).** SQL Server stopped and started, killed and started, frozen for 90 seconds. Every session of the connector killed 6 times under load. `SELECT` denied on a streamed table and on the `cdc` schema while the job streams. Nothing captured for 80 seconds.
- **Elasticsearch failures (`s6.py`).** Through a proxy, 45 seconds each under load: 30% and 100% of the bulk requests rejected with 429, 20% of the operations rejected with 429, every bulk request answered with 503, every bulk request delayed by 4 seconds. Elasticsearch restarted twice mid-stream. 61 rows whose value the mapping rejects with 400. Every operation failed with 500.
- **The streaming job (`s7.py`).** Turned off for 30 seconds of writes and a restart of the service, and on again. Canceled through the job endpoint and turned on again. Three full syncs requested under load. A second service on the connector, then four kills of the service that holds the job, with a takeover timeout of 30 seconds. The job document deleted while it streams.
- **Health (`s8.py`).** `sync_health` idle, under two writers, with SQL Server frozen for 50 seconds, with the capture job stopped for 70 seconds of writes, and the same for a user without `VIEW DATABASE STATE`.
- **Soak (`s9.py`).** See below.

**Runs that failed before the fixes and the corrections of the harness.** 11 runs with 249 checks, 35 of them failed: 2 for product defect 1 (`s2.py`), 1 for the documentation (`s4.py`), and 32 for the harness, see [Harness defects of this run](#harness-defects-of-this-run). Defect 2 was fixed before its scenarios ran. Every scenario of these runs ran again and is in the tables above, on the code with the fixes.

**Code of the runs.** Every run of the tables is on a commit between `1ff2bbc3` and `2aa5240e` of `poc/hardening-harnesses`. All of them have both fixes of the SQL Server source. From `7471d056` on they also have the framework fix, which is every run but `s5.py` on 2022. The second `s3.py` on 2019 ran on the merged head, see below.

## Soak

`s9.py 90 4` on SQL Server 2022, through the fault proxy, checkpoint interval 30 seconds.

| | |
| --- | --- |
| Duration | 90 minutes of writes, 92 with the last checks |
| Writes | 44,091 transactions of three writers over the four key types, 23 schema changes |
| Faults | 23, one every 4 minutes: the capture job stopped for 45 seconds 8 times, SQL Server restarted 4 times and frozen for 25 seconds 3 times, Elasticsearch restarted 3 times, 2 transactions of 7,500 changes, 20 rollbacks, the service stopped with SIGINT once and killed once |
| Syncs | 3 full syncs under the writers, of 0.13, 0.31 and 0.49 million documents in 78 to 122 seconds, each followed by the stream |
| Checks | 43 of 43: 18 oracle checks of the streamed tables every 5 minutes, converged within 15 seconds, no document of the unchanged table ever deleted, no full sync the soak did not ask for |
| End | Streamed tables equal at 541,548 rows. One streaming job, in its eighth generation. It failed twice when SQL Server was restarted (`Server closed connection`), kept its position and was started again by the scheduler. No rejected document |
| Service | 110 MB of memory at most. The lag the job reported at the minute samples was at most 56 seconds, while the capture job was stopped |

## Defects found and fixed

Severity as in the [PostgreSQL report](postgresql-test-report.md): **high** loses or corrupts data, **medium** stops syncing until someone acts or hides that it stopped, **low** is the rest.

| # | Severity | Defect | Found by | Root cause | Fix |
| --- | --- | --- | --- | --- | --- |
| 1 | high | After a full sync was killed and the next one continued it, documents of rows that were deleted in between stayed in the index, and a row whose key changed in between had two documents. They stayed until a full sync that started anew. 40 documents of deleted rows and 2 second documents after one kill 13.9 seconds into a full sync under two writers, 3 after a kill before the third table | `s2.py`: the kills during a full sync and the kill point before a table | A full sync read the last captured LSN per table, before the first row of that table, and saved it with the checkpoints of the table. A sync that was killed after it wrote documents of a table and before the first checkpoint of that table was saved left no position for it. The sync that continued read the table from its start with a new position. A row deleted in between was in neither read, its document carried the id of the continued snapshot, so the deletion sweep kept it, and the stream started after the delete. With the default checkpoint interval of 30 seconds the window is wider than in the run | `d13ca1db` on `poc/mssql-cdc`: a full sync reads the LSN once, before its first table, and stores it with every table, also one without a capture instance. A sync that continues an interrupted one takes no new position: a table without a checkpoint gets the LSN of the first attempt, or none when it stored none. After it: `s2.py` with the same kills, 73 of 73 on 2022 and 41 of 41 on 2019, and the soak |
| 2 | medium | A stream reported `caught_up` and a lag of 0 while nothing was captured: with the capture job stopped, with SQL Server Agent not running, and between two scans of a capture job that scans rarely. Rows written meanwhile were in no change table, the index fell behind and the job looked healthy | Read from the code before the first run, then `s3.py`, `s5.py` and `s8.py` | A table at the last captured LSN counted as caught up, with the clock of the server as its time. The last captured LSN stops moving when the capture job does | `aba6a9bd` on `poc/mssql-cdc`: every poll also reads `sys.dm_cdc_log_scan_sessions`. The time of a table at the last captured LSN is the end of the last scan that found nothing to capture, and the stream is caught up only while that scan is the last one and less than 20 seconds old. After it: lag 65 to 78 seconds and `lagging` with the capture job stopped for 70 to 80 seconds, caught up within 25 seconds after it started again. Without `VIEW DATABASE STATE` the stream can't see the capture job and reports as before, which the run shows as well |

A defect of the streaming framework was found by the MySQL campaign and applies here too: a stream whose table the catalog listed for the first time after it got its entry lost its snapshot. See defect 4 of the [MySQL report](mysql-test-report.md#defects-found-and-fixed), fixed in `0a678185`.

Every fix has a unit test that failed before it.

## Documentation corrected

| Where | What it said | What happens |
| --- | --- | --- |
| [mssql.md](mssql.md#known-limits), renamed column | A renamed column is a dropped and an added column to the capture instance, null until a second capture instance exists | SQL Server refuses the rename: `sp_rename` fails with "Cannot alter column ... because it is 'REPLICATED'". With change data capture disabled, the column renamed and capture enabled again, the table needs a full sync. `0d69afed` |
| [mssql.md](mssql.md#where-a-stream-starts) | One LSN per table, read before its first row | One LSN per full sync, kept by the sync that continues it, with fix 1 |
| [mssql.md](mssql.md#lag), [operations.md](operations.md#the-contract-for-a-source) | The lag is the lag behind the change tables, a stopped capture job does not show in it | What the capture job adds, with fix 2 |
| [mssql.md](mssql.md), versions | Tested with SQL Server 2022 only | SQL Server 2019 ran too |

## Limits seen

- **A full sync as a user without `VIEW SERVER PERFORMANCE STATE`** retries `sys.dm_db_index_usage_stats` three times per table, about 6 seconds each, logs "Unable to fetch last_updated_time" and goes on. Released behaviour of the full sync, not changed here.
- **Computed columns** are null in documents the stream writes, as documented. `rowversion` changes with every write of the row.
- **`decimal`, `numeric` and `money` values are JSON numbers** and keep about 16 digits. `time`, `datetime2` and `datetimeoffset` keep six of their seven decimals. Binary values, `hierarchyid` and `rowversion` are text of their bytes. Equal in full sync and stream, released behaviour.
- **SQL Server Agent could not be stopped inside a running container.** `mssql-conf set sqlagent.enabled false` has no effect in a container that was started with `MSSQL_AGENT_ENABLED=true`: the variable wins at every start. `s5.py agent_off` therefore ran against a container that was started without the variable: the full sync stored the LSN before the capture instances, rows were written for 90 seconds, the job kept running, was not caught up and had no lag to report (`lag_seconds` is null, nothing was ever captured), 16,027 rows differed, and the service warned that the capture job has not scanned since the server started. With the agent turned on and the server restarted the changes arrived without a full sync
- **A server that never captured anything has no lag to report.** `lag_seconds` stays null until a first transaction is captured, with `caught_up` false and the warning about the capture job in the log.
- **The capture job needs a moment to stop.** `sp_cdc_stop_job` returns while a scan that is under way goes on. The harness waits for the job to end.

## Harness defects of this run

| What was wrong | Effect | Change |
| --- | --- | --- |
| The runner script was edited while a scenario ran, and the shell read it again at another place | The output of the first `s1.py` was overwritten after it had finished, and a wait never ended. The scenario ran again | Runner scripts are written once. A changed runner is a new file |
| The type table had a `sql_variant` column with values of several types, and a computed column that overflowed | The first `s1.py` failed its full sync, the second had one document rejected by the mapping | One type in the `sql_variant` column, a `bigint` expression |
| The kill point script patched a method that fix 1 removed | Six kills at named points did not happen in the first `s2.py`: the service did not start | Patched the method that replaced it |
| The kill inside a large transaction was placed by a kill point that also counts rounds, then by one that counts pages, and the saved position was not yet inside the transaction: the job saves a position every 5 seconds | Two failed checks in four runs of `s3.py` on 2022, and two in the first run on 2019 | A transaction of 121,500 changes, and the harness kills the service when the job document has a position inside it |
| `sp_cdc_stop_job` returns before the capture job has ended. And a database that is dropped can leave its capture job with SQL Server Agent: the job then scans a new database of the same name, next to the job of that database, which fails with error 22903 every minute, and stopping the capture job of the database stops the wrong one | Two runs of `s3.py` did not stop the capture: one check failed, one run stopped | The harness waits for the job to end and removes the jobs of a database it drops |
| The sessions of `s3.py` that overlap were chosen as deadlock victims by SQL Server | One run stopped | The pair is rolled back and the loop goes on |
| `s4.py` renamed a captured column | The run stopped, see "Documentation corrected" | The scenario expects the refusal and renames with capture disabled |
| `s6.py` looked for the record of the rejected documents before the capture job had delivered the rows | Three failed checks in its first run | It waits for the count on the job |
| `s5.py` tried to stop SQL Server Agent inside a container that was started with `MSSQL_AGENT_ENABLED=true`. The variable overrides `mssql-conf` | The agent step stopped the capture job, and a first `agent_off` run failed its check that the agent is off | `s5.py agent_off` runs against a container without the variable |

## Not run

- SQL Server 2016 and 2017, Standard and Enterprise editions, Azure SQL Database and Managed Instance, availability groups and failover, case-sensitive collations.
- On SQL Server 2019: schema changes, Elasticsearch failures, the streaming job scenario and the soak.
- SQL Server on its own architecture: everything ran under emulation, so nothing here says how fast the stream is.
- SQL Server Agent stopped while the server runs. See "Limits seen".
- The cleanup job at its own retention. The scenario moved the low water mark by hand.
- Values above `max text repl size`, tables without selected streams (`tables: *`), a schema other than `dbo`.
- TLS, "Deconflicted document ids" on, incremental syncs next to the stream, sync rules.
- Connections that stay open and deliver nothing.
- A second soak.

## Rerun

```sh
cd app/connectors_service/tests/sources/fixtures/mssql/hardening
export MSH_ES=http://localhost:19701 MSH_ES_CONTAINER=ms-es2
PY=../../../../../.venv/bin/python
$PY s1.py; $PY s2.py 3; $PY s3.py; $PY s4.py; $PY s5.py; $PY s6.py; $PY s7.py; $PY s8.py; $PY s9.py 90 4
```

The containers and the environment are in the [README](../../app/connectors_service/tests/sources/fixtures/mssql/hardening/README.md) of the harness.

## Round two: stack regression pass (2026-12-20)

Full scenario ladder on SQL Server 2022 after `main` was merged into the stack, the PostgreSQL streaming-snapshot hooks landed in the framework, the `SlotInUseError` scheduling fix (`4b532a2e`) was added, and a unit test for advanced-rule key counting (`91d8128a`) was added on `fix/sql-collision-free-document-ids`.

In short: no product defect. One harness defect in `s3.py`, fixed. 9 passing scenario runs with 335 checks on the final code, 0 failed, 45 kills of the service.

### Setup

| | |
| --- | --- |
| Code | `poc/postgresql-snapshot-while-streaming` at `06d40dfc` for `s1.py` to `s8.py`; `5f0cdaee` (which includes `91d8128a`, `4b532a2e` and the `s3.py` harness fix) for the `s3.py` and `s7.py` reruns |
| Elasticsearch | 9.6.0 in Docker, stock, security off, 1 GB heap, direct job writes (`ALLOW_ES_VERSION_MISMATCH=true`) |
| SQL Server | 2022 Developer Edition (`16.0.4335.5`, amd64 under emulation on arm64) |
| Load | Ran next to a MySQL lane on a second Elasticsearch node |

### Results

| Scenario | Code | Checks | Failed | Kills | Minutes | Result |
| --- | --- | --- | --- | --- | --- | --- |
| Column types and key types (`s1.py`) | `06d40dfc` | 18 | 0 | 0 | 3.4 | pass |
| Kill ladder (`s2.py 3`) | `06d40dfc` | 105 | 0 | 36 | 56.1 | pass |
| Transactions and the capture job (`s3.py`) | `5f0cdaee` | 31 | 0 | 1 | 9.8 | pass (initial run on `06d40dfc` failed 1 of 31 for the harness, see below) |
| Schema changes (`s4.py`) | `06d40dfc` | 36 | 0 | 0 | 5.2 | pass |
| Server failures (`s5.py`) | `06d40dfc` | 24 | 0 | 0 | 8.7 | pass |
| Elasticsearch failures (`s6.py`) | `06d40dfc` | 31 | 0 | 0 | 11.3 | pass |
| The streaming job (`s7.py`) | `06d40dfc` | 36 | 0 | 4 | 12.5 | pass |
| The streaming job (`s7.py`, after `4b532a2e`) | `5f0cdaee` | 36 | 0 | 4 | 12.6 | pass |
| Health (`s8.py`) | `06d40dfc` | 18 | 0 | 0 | 9.0 | pass |
| **9 passing runs** | | **335** | **0** | **45** | **128.6** | |

### Fixes and unit tests

- **`91d8128a` (`fix/sql-collision-free-document-ids`, merged across the stack):** added unit tests in `tests/sources/test_mssql.py` verifying that the advanced-rule collision check counts the actual primary-key columns of a table without `id_columns`, covering a 3-column key colliding with a 2-column rule and a 1-column key not colliding with a 1-column rule.
- **`4b532a2e` (`poc/streaming-framework`, merged across upper branches):** wait for a service's previous run of a deleted streaming job to exit before claiming the recreated job document. Verified on SQL Server by `s7.py` on `5f0cdaee` (36 of 36).

### Harness defect

In `s3.py` on `06d40dfc`, the second-capture-instance step failed 1 of 31 checks because writers from earlier steps could delete the `items` rows it updated before checking the new column's values. Fixed in `5f0cdaee` by giving that step rows of its own; rerun passed 31 of 31.

### Not run in round two

- SQL Server 2019, `s5.py agent_off` and `s9.py` (covered in round one).
- The items listed under "Not run" of round one.

