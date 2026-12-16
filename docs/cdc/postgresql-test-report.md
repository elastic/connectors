# PostgreSQL connector: hardening test report

What was run against the PostgreSQL connector to find defects before production use: full syncs with keyset paging, resumed full syncs, incremental syncs with a cursor column and streaming with logical replication. The design is in [postgresql.md](postgresql.md) and [CHECKPOINTS.md](../CHECKPOINTS.md).

The verdict is at the end. In short: 25 defects were found and fixed, the scenarios below pass on the merged code, and four things still stand between this connector and production.

## Setup

- The real connector service (`elastic-ingest`), one process per scenario, with `service.idling: 2` and `elasticsearch.bulk.checkpoint.interval: 2`.
- Elasticsearch 9.7.0-SNAPSHOT with the streaming job type (the prototype build). Stock Elasticsearch 9.7.0-SNAPSHOT, 9.2.0 and 8.19.14 in the topology scenarios.
- PostgreSQL 17 in Docker with `wal_level=logical` and `max_slot_wal_keep_size` set. PostgreSQL 16 and 17 pairs of primary and standby in the topology scenarios.
- The connector connects as a role with `REPLICATION` that owns the tables, except where a scenario says otherwise.
- The harness is in [`app/connectors_service/tests/sources/fixtures/postgresql/hardening`](../../app/connectors_service/tests/sources/fixtures/postgresql/hardening/README.md).

### The oracle

Every test table has a column `rid` that identifies a row whatever happens to its key, and a column `v` with its content. After every step the harness reads all rows and all documents of a stream and reports:

| Difference | Meaning |
| --- | --- |
| missing | a row without a document |
| resurrected | a document without a row |
| stale | a document with old content |
| duplicate | a row with two documents |
| wrong id | a document under another id than the one built from the key |

Streaming scenarios wait for the index to converge, with a timeout. The failure scenarios also run a monitor: three tables that never change (one streamed, one incremental, one full) must have all their documents at every moment, sampled every 0.4 seconds. A delete that a failed or partial read causes shows there, also when a later sync would repair it.

## Scenarios and results

"Merged" means the run was on the branch after the merge of the MongoDB hardening and the SQL change data capture branch (commit `3f484445` or later). Checks are assertions of the harness.

| Scenario (script) | What fails or changes | Iterations | Checks | Result on merged code |
| --- | --- | --- | --- | --- |
| Column values (`probe_types.py`) | 88 values of every type through the source and the JSON serializer | 1 | 88 | pass, run before the merge. 31 failed before the fixes |
| Key types and identities (`s1.py types`) | 51 tables: full syncs in pages of 3 rows, incremental syncs, streaming, each after inserts, updates, key updates, deletes | 3 full, 3 incremental, 4 streaming rounds | 124 and 119 in two runs | pass. In the first run the harness changed equal keys without moving the cursor column, the second run repeated the incremental and streaming phases |
| Names (`s1.py names`) | 14 tables with odd table and column names, same phases | 3 + 3 + 4 rounds | 53 | pass |
| Id collision (`s1.py coll`) | Two tables whose ids collide | 3 full | 3 pass, 3 fail | **fail**, open defect, see "Blockers" |
| Schema objects (`s2.py`) | Partitions, inheritance, views, foreign and unlogged tables, row-level security, privileges, generated columns | 2 full, 3 streaming rounds, detach and attach | 22 | pass |
| Change semantics (`s3.py`) | See below | 1 run, 5 rounds of random writers (77,562 transactions) | 51 | pass |
| Incremental (`s4.py`) | Ties, late commits, cursor types, NULL, backwards, future, infinity, NaN, time zone and date style, changed cursor | 1 run, 30 incremental syncs | 68 | pass, with the documented limits shown |
| Sync rules (`s6.py`) | Basic rules in all modes, rules changed mid-stream, advanced rules, a failing advanced rule query | 1 | 14 | pass |
| SIGKILL of the service (`s5a.py`) | During the snapshot, between full sync and first streaming position, mid-stream, while the slot is created, during an incremental sync | 3 each, 15 kills | 51 | pass. Mid-stream: converged 63 to 70 s after the restart |
| Failed full sync (`s7.py`) | Full sync killed after it created its slot, no other full sync follows | 3 | 10 | pass: the stream continues. Failed before fix 2 |
| PostgreSQL failures (`s5b.py`) | Walsender terminated mid-stream (6 times, 4 reconnects). Snapshot connection and page connections of a full sync terminated (2 each). Fast and immediate restart mid-stream (2 each) and during a full sync (2). `docker pause` for 20 s and 80 s mid-stream and 30 s during a full sync. `statement_timeout` 30 ms, `idle_in_transaction_session_timeout` 1 s, `idle_session_timeout` 1 s, `lock_timeout` 200 ms with a table locked. `CONNECTION LIMIT 0`. Password rotated | 27 injections | 36 | pass. No streaming job failed in the terminations, restarts and pauses, and every full sync completed. Without a connection jobs fail, nothing is deleted, positions are kept and streaming returns |
| Interference (`s5b.py interference`) | Slot dropped, publication dropped, table taken out of the publication, SELECT revoked, each by someone else mid-stream | 1 each | 21 | pass: resync error, a full sync repairs, the documents of the unreadable table are kept |
| Elasticsearch 429, 503, slow (`s5c.py`) | 30% and 100% of the bulk requests rejected, 20% and 100% of the operations rejected, every request 503, every bulk request delayed by 4 s, each for 40 to 60 s under load | 6 | 12 | pass, no job failed, RSS of the service at most 106 MB |
| Full sync with 1% of the operations rejected (`s5c.py`) | 429 for 1% of the operations and 10% of the requests, 0.3 s delay | 1 | none | not finished after 15 minutes: 117 documents per second. See "Limits" |
| Rejected documents, Elasticsearch frozen and killed (`s5c.py rejected freeze kill_es`) | 3 and then 61 rows with a mapping conflict. SIGSTOP for 40 s and 100 s mid-stream. SIGKILL and restart mid-stream and during a full sync | 5 | 19 | pass, with the finding on rejected documents under "Blockers". One check of the harness looked before the stream had caught up |
| Two services, configuration, selection (`s5d.py`) | A second service on the connector under load with a full and an incremental sync, then the service that streams is killed. `fetch_size` changed mid-stream and during a full sync, host changed to one that does not answer. Table moved from streaming to full, deselected, selected again, streaming turned off and on | 1 | 37 and 25 | pass. One reader of the slot at any time. The selection steps were run again after the harness learned the second slot name |
| Delete monitor | Documents of tables that never change, sampled every 0.4 s in all `s5` and `s7` runs | whole runs | in the counts above | pass: never a document less |

The fixes 4, 15, 18 to 21 and 25 were made after these runs. On the commit with them (`9ce7387a`) `s2.py`, `s1.py names stream`, `s7.py 2`, `s5b.py 1 walsender interference` and `s3.py` ran again and passed (22, 37, 9, 23 and 51 checks).

The scenarios also ran on the code before the merge. Differences: `s5b.py` connection limit failed there, because the scheduler did not create a streaming job after a failed full sync, and `s7.py` failed before fix 2.

What the scenarios cover:

- **Data shapes.** 38 key types: integers at their limits, uuid, numeric with trailing zeros, NaN and exponents, text with `_`, `%`, empty string, unicode, quotes, line breaks, 300 characters, text with another collation, varchar, char, timestamptz with infinity and a DST gap, timestamp, date, time, timetz, interval, boolean, bytea, citext, enum, two domains, float with NaN, infinity and -0, inet, cidr, macaddr, money, bit, varbit, integer and text arrays, ranges, oid, pg_lsn, name, "char". Six composite keys, among them two text columns whose values contain the separator of the document id. Replica identity FULL, USING INDEX with and without the key, NOTHING, and a 2,560 character key stored out of line. Tables without a primary key and with a unique constraint over NULLs. 88 column values of every type, a 3 MB text and a jsonb with 20,000 keys. 14 tables whose names or column names contain quotes, a colon, a dot, a semicolon, `%`, a backslash, a space, unicode, upper case or are reserved words.
- **Schema objects.** Declarative partitions with a default partition and sub-partitions, detach and attach while streaming, a row that moves between partitions, inheritance, views, materialized views, a foreign table, an unlogged table, row-level security with rows that become hidden and visible, a table the user holds only column privileges on and one it holds none on, identity and generated columns, a generated primary key.
- **Change semantics while streaming.** 6,000 updates of two rows, insert and delete of a row in one transaction, key swaps, a rotation and a shift of all keys with a deferred constraint, rollbacks, savepoints, 150 subtransactions, prepared transactions, 200,000 rows inserted, updated and deleted in one transaction each, 100,000 rows loaded with COPY, TRUNCATE CASCADE, TRUNCATE RESTART IDENTITY with a reload under the same keys, a sequence that wraps 120 times, add, rename, retype (integer to bigint) and drop of a column, VACUUM FULL, CLUSTER, REINDEX, replica identity changes, a dropped table, a renamed table, a primary key moved to another column, a table dropped and created again, and five rounds of 20 seconds with six writers doing random upserts, deletes, key moves, rollbacks and range deletes on 40 keys.
- **Incremental syncs.** 2,500 rows with one cursor value across pages and checkpoints, rows written later with the cursor value the last sync ended on, late commits inside and beyond `cursor_overlap`, version, serial, float, text and date cursors, NULL cursors, cursors that go backwards, deleted rows, values in the future, `infinity`, `NaN`, four changes of the time zone and date style of the role, a changed cursor column, advanced rules.
- **Failures.** See the table. Every iteration has random timing and runs under a write load of two or three writers that insert, update, delete and move keys.

## Defects found and fixed

Severity: **high** loses or corrupts data, or breaks the application that writes to the database. **Medium** stops syncing until someone acts. **Low** is the rest.

| # | Severity | Defect | Root cause | Fix |
| --- | --- | --- | --- | --- |
| 1 | high | A table with a `DEFERRABLE` primary key was published, and every UPDATE and DELETE of the application then failed with "cannot update table ... because it does not have a replica identity and publishes updates" | The check of the replica identity did not know that PostgreSQL does not use a deferrable key | Refused with `ALTER TABLE ... REPLICA IDENTITY FULL`, with which it streams |
| 2 | high | A full sync that failed or was killed ended the stream: the index stopped following the database until the next scheduled full sync completed | The full sync dropped the slot the stored positions belong to before it read its first row | Two slot names per connector. A full sync creates the one that is not in use, the other one serves the stream until the new positions are saved |
| 3 | high | Streaming left a second document behind when an update stored an equal key in another form: numeric `1.0` as `1.00`, citext `'Abc'` as `'ABC'`, float `-0` as `0` | PostgreSQL logs it as a key change, both keys find the row, the id is built from the printed key | The id of the form the row no longer has is deleted |
| 4 | high | A stored position after the end of the log of the server was accepted: after a failover to a standby that lagged, with the slot synchronized to it, the job ran without error and the index kept 6,055 documents of rows the new primary never had | Only `confirmed_flush_lsn` of the slot was compared with the position | Resync error when the position is after the end of the log |
| 5 | high | A table that other tables inherit from was read with the rows of its children. Their documents existed twice, and streaming updated one of them | `SELECT ... FROM parent` includes children | `FROM ONLY` |
| 6 | high | With `publish_via_partition_root` the changes of a streamed partition arrive as changes of the partitioned table and were dropped without a word | Unknown relations are skipped | The job fails with the statement that turns the option off |
| 7 | high | A publication with a row filter was accepted: changes of the rows it excludes never reach the index | Not checked | Refused in the full sync and at the start of a streaming job |
| 8 | high | A table that was dropped and created again, or taken out of the publication, kept its old documents while the streaming job ran, for as long as the job ran | Neither sends a change | The job checks its tables against the catalog once a minute |
| 9 | medium | A table with an `interval`, range, multirange or composite column, or with NaN or infinity in a float or numeric column, failed every sync | The values can't be serialized to JSON | Intervals as ISO 8601 durations, ranges and composite values as objects, NaN and infinity as null |
| 10 | medium | One date or time value outside the range of Python failed every sync of its table: before year 1, after year 9999, a `timestamptz` such as `9999-12-31 23:59:59-12`, the time `24:00` | The driver can't decode the row | The page is read again with those values as NULL, and the table is read that way from then on |
| 11 | medium | A table, column or schema whose name contains a double quote, a single quote or a colon failed the sync of the whole schema | Names were put into SQL unquoted, and SQLAlchemy reads `:name` as a parameter | Names and literals are quoted, colons escaped |
| 12 | medium | With `tables: *`, a table the user holds only a column privilege or another privilege than SELECT on failed the sync of the whole schema | `information_schema.tables` lists it, `SELECT *` fails | Skipped with a warning, its documents kept |
| 13 | medium | One row whose cursor value is in the future, `infinity` or `NaN` made incremental syncs read nothing of its table anymore | The saved cursor was the highest value read | The saved cursor of a `timestamptz` is at most `now()`, of a `timestamp` or `date` at most the wall clock 14 hours ahead of UTC, NaN and infinity are never saved |
| 14 | medium | After a change of the `DateStyle` of the role or database every incremental sync failed with "date/time field value out of range", or would have swapped day and month | Positions are stored as text in the date style of the session | Sessions of the connector use `DateStyle` ISO |
| 15 | medium | With "Enable SSL verification" off, slot creation and streaming failed on a server that demands TLS, while full syncs worked | The replication client only used TLS with a certificate, the driver encrypts whenever the server can | The replication client does the same |
| 16 | medium | Streaming was offered for unlogged tables and for tables whose primary key has a generated column. PostgreSQL refuses to publish the first and does not publish the second: the first change ended the stream of the table with "the primary key of the table changed" | Not checked | Not offered, refused with the reason |
| 17 | medium | A streaming job kept the sync rules and the configuration it was created with, also after it was suspended and continued | It runs with the copy in its job document | Fixed in the framework by the merged MongoDB hardening: the job ends as canceled and a new one is created. An own fix was dropped in the merge |
| 18 | low | A publication dropped mid-stream failed the job with the error of the server, and the next job asked for the full sync after the restart delay | The error was not recognized | Resync error at once |
| 19 | low | On a standby the full sync failed with the raw error of `CREATE PUBLICATION` | Only "permission denied" was mapped | Says to run the statement on the primary |
| 20 | low | A password with mixed text directions authenticated on the driver's connection and not on the replication connection | SASLprep lacked the bidi rule | Added |
| 21 | low | A user name with `:`, `/` or `%` broke the connection of the driver | The connection URL was built as a string | `URL.create` |
| 22 | low | "Retries per request" 0 made every read return nothing, so the connector could not connect | The retry helper counts attempts | 0 means one attempt |
| 23 | low | The catalog offered streaming and the full sync then failed, or the other way round, for the cases of 1 and 16 | The catalog and the full sync share the check | Follows from 1 and 16 |
| 24 | low | A continued full sync was documented to miss deletes made meanwhile. It also does not read rows again that changed after they were read | Documentation | [CHECKPOINTS.md](../CHECKPOINTS.md) |
| 25 | low | The first change of every table made the stream read the replica identities of all tables of the schema: 601 queries of 600 rows for 600 tables | `_relation` asked for every table | It asks for the one table |

Defects 4, 15 and 19 to 21 were found by the topology runs and 25 by the scale runs. 17 was also found by the MongoDB hardening.

Every fix has a unit test in `tests/sources/test_postgresql*.py`, except 17 (tests of the framework), 23 and 24.

## Open defects and limits

### Blockers

1. **Document ids of two tables can collide.** The id is `<database>_<schema>_<table>_<key values>`, and `_` in a table name is not encoded. Table `user` with the key `(role, id)` and the row `('role', 5)` and table `user_role` with the key `(id)` and the row `5` both get `..._user_role_5`. One document replaces the other in every sync mode: `s1.py coll` ends with 1 of 3 rows of `user` in the index. A discriminator column next to a table named after its value is not exotic. The fix is to encode the table name as the key values are, which changes the id of every document of a table with `_` in its name: a full sync repairs that, an incremental or streaming sync before it writes duplicates. It was not made here because it needs a decision about existing indices, and `hash_id` is shared with MySQL, SQL Server and Oracle.
2. **A burst of rejected documents ends the streaming job, again and again.** Ten rejected writes in a row end the job with `TooManyErrors` (`elasticsearch.bulk.error_monitor`). The position moves past them, so the next job does not read them again, but it starts after the restart delay of 15 seconds to 15 minutes, and every further burst ends it again while the slot retains WAL. A column that changes its type from integer to text is enough: the field is mapped as `long`, and every row that changes from then on is rejected (seen in `s3.py` before the retype was taken out of it: five failed jobs in a row). With 61 rejected rows in one transaction: two failed jobs in 45 seconds, the other tables kept streaming in between. Fewer than ten in a row are skipped and counted. In all cases the rows keep their old documents until they are repaired in the database (the stream reads rows as they are, verified) or a full sync runs after the mapping was repaired. There is no dead-letter path and no way to see which rows are behind. This is a gap of the framework.
3. **A full sync can't start while a transaction that writes is open.** Creating the slot waits for every transaction that was open when it was requested, and gives up after 300 seconds. One long transaction fails every full sync of a connector with streamed tables (waiting shown in `s5a.py`, the timeout by the earlier runs of the streaming work). A prepared transaction that is never finished should do the same, which was not run.
4. **After a failover the stream needs a full sync, and one case is not detected.** The slot does not exist on the new primary, the job asks for a full sync (tested on PostgreSQL 16 and 17). With a slot someone synchronized to the standby, the stream continues without a full sync when the standby had received everything (tested), and asks for a full sync when it lagged (defect 4). Not detected: a new primary that lagged and has since written past the stored position on its new timeline. That needs the timeline in the stream state.

### Limits of the design, measured or shown

- **Full syncs of tables that are not streamed are not a snapshot.** Every page is its own statement. A row that changes after its page was read keeps its old document, a row whose key moves behind the reader is missed and its old document deleted, until the next sync. Tables selected for streaming are read in the snapshot of their slot and are exact after the stream caught up.
- **Elasticsearch that rejects part of a bulk request slows a sync down to a crawl.** With 15% of the operations answered with 429 a full sync wrote 23 documents per second where it writes about 5,000, because every batch waits out its retries. It stayed correct and alive. With 20% for 40 seconds and 100% for 60 seconds a streaming job caught up afterwards without a failed job.
- **A killed full or incremental sync is not continued for five minutes**, the idle threshold of the job cleanup. A killed streaming job is taken over after 60 seconds: measured 65 to 79 seconds from restart to a converged index.
- **Incremental syncs** do not see deletes, rows whose cursor did not move, rows whose cursor became NULL or went backwards, and commits later than `cursor_overlap`. All shown in `s4.py`, all repaired by the next full sync. For a `timestamp` or `date` cursor, a value in the future still hides later changes for up to 14 hours.
- **A change that is read between a change of the sync rules and the restart of the streaming job** is handled with the old rules. The job notices within about five seconds.
- **Float columns without a selection are mapped by Elasticsearch as `float`**: a `double precision` value above 3.4e38 is rejected, and precision is lost. With selected streams the connector maps them as `double`.
- **A jsonb column whose values have different shapes** is rejected by Elasticsearch row by row, as for any source.
- **An empty or wrong database empties the index.** A full sync that finds no table of an earlier sync, because the configuration points at a fresh server or the schema is being restored, deletes their documents. That is delete-by-absence working as designed, and the reason to not schedule full syncs during a restore.
- **Slots on a standby stay there after a promotion**, and a slot that a failed full sync created stays until the next streaming job starts. Set `max_slot_wal_keep_size`.
- **Wide rows travel twice.** `pgoutput` sends the whole new row although only the key is used. A 200 MB value in a streamed table took the service from about 100 MB to 1.2 GB of memory, five rows of 50 MB in one transaction to 1.6 GB, and it did not come back down. An update of another column of such a row writes 1 KB of WAL and makes the connector read the whole row again. A publication with a column list of the key (PostgreSQL 15) would avoid the first, it was not tried.
- **A document above `elasticsearch.bulk.max_text_document_size` (3 MiB) is dropped.** A row that grows above it keeps its old document while streaming.
- **One Elasticsearch field per column of every table.** 600 tables with 4 columns need 2,400 fields. The full sync failed at table 198 with the field limit error, clearly and without deleting, and ran with `index.mapping.total_fields.limit` raised.

### Not tested

- **Managed services** (Amazon RDS, Aurora, Cloud SQL, Azure): nothing ran against one. Their slot handling on failover, parameter groups and forced TLS differ.
- **PostgreSQL 13, 14, 15 and 18** did not run these scenarios. The earlier runs of the streaming work covered snapshot, changes, acknowledgement and truncate on 13 to 18. Everything here is PostgreSQL 17, and 16 for failover and standbys.
- **A new primary that has written past the stored position on a new timeline** after a failover with a synchronized slot. See blocker 4.
- **Slot invalidation on a standby by a recovery conflict**, and a snapshot read cancelled by one: two attempts did not provoke either.
- **Released stock Elasticsearch 9.7**: none exists yet. 8.19 and 9.2 only run with a switch meant for CI.
- **Write fencing between two services.** A worker that hangs, is taken over and wakes up again can still send the bulk requests it had in flight. The exclusive claim of the merged framework prevents two workers from starting the same job, shown with two services here. A frozen worker was not provoked.
- **Network partitions.** `docker pause` and killed connections were used. A connection that stays open and delivers nothing (a firewall that drops packets) was not, and the driver's connections have no TCP keepalive or statement timeout of their own.
- **Kerberos, client certificates, channel binding** on either connection.
- **Kill points by position.** Kills were at random times, 3 per phase. A kill between the save of the positions and the status update to the slot, or inside a bulk request, was hit by chance or not at all.
- **Several connectors on one database**, and one connector per schema with the same table names, each with its own slots.
- **The Kibana side**: selecting streams and reading job state in the UI.
- **Long runs.** See "Scale and duration" for what the longest run was.

## Scale and duration

Run by the scripts in `scale/` of the harness on their own PostgreSQL 17 and Elasticsearch, next to each other and next to the other scenarios, so rates are conservative. Code: commit `4677a04c`, before the merge and before fixes 1, 2, 4, 8 and 13 to 21, unless marked "two slots": that is `f31d8952`, with the two slot names and before the merge of the framework.

| Scenario | Size | Result |
| --- | --- | --- |
| Full sync of streamed tables with two writers | 10 million rows with a bigint key, 2 million with a `(text, text)` key | 1,655 s, 7,251 documents per second, flat. RSS of the service 101 to 112 MB. Every page is an index scan of the key: 0.57 ms per 1,000 rows on the bigint key, 1.88 ms on the text key, the same for the first and the last page. The index equals the database 47 s after streaming started: counts, sums, minimum and maximum of two columns, 3,000 sampled rows and 2,000 sampled documents |
| What that full sync costs the server | same | The snapshot held back vacuum for 27.6 minutes (119,000 dead tuples). The slot retained 2.9 GB of WAL, with the other scenarios writing to the same server |
| SIGKILL three times during the full sync, two slots | same | Each next full sync continued and kept the slot. 58,579 rows were read twice (0.49%). The number of documents never dropped. A killed full sync is continued after 300 s, the idle threshold |
| 600 streamed tables of 200 rows | 120,000 rows | Catalog after 3.1 s, 163 KiB. Full sync 36 to 47 s. `sync_cursor` 98 KiB, saved in 2 to 3 ms. First change of every table indexed after 12.7 s, with 601 catalog queries of 600 rows each, which the last commit of this branch reduces to one row each (not measured again). 9,284 transactions spread over all tables in 120 s: exact |
| 3 of 600 tables streamed | same | The publication has 3 tables, the 3 converge, nothing of the others is deleted |
| Write load, single-row transactions | 500 to 3,200 per second | The stream keeps up: slot lag at most 51 MB, caught up 3 to 9 s after the load. The load generator could not deliver more |
| Write load, transactions of 1,000 rows | 9,300 and 28,000 changes per second | The stream indexes 7,000 to 8,500 documents per second with one core at 75%. Above that the slot lag grows with the write rate: 1.3 GB in 150 s. It caught up 42 s and 381 s after the load, exact. RSS 100 to 104 MB |
| Elasticsearch stopped for 90 s at 2,000 changes per second, two slots | 2 million rows | RSS 102 MB, 403 MB of WAL retained, the same job continued and caught up in 15 s, exact |
| Full sync of a table selected as `full` while keys move and rows are deleted | 300,000 rows, about 4,000 key moves and 1,500 deletes during the sync | 1,237 to 1,326 rows missing, 784 to 1,102 documents of rows that are gone, 1,075 to 1,296 rows with two documents, until the next full sync. See "Limits". The same table selected as `streaming`: nothing missing, exact 14 to 18 s after the sync |
| Soak: 21 streamed tables, inserts, updates, deletes, key updates, 48 truncates, 47 transactions of 30,000 changes, a full sync at minute 38 | 75 minutes, 749,888 operations | 15 checks every five minutes and the final one clean. One streaming job. RSS 72 to 114 MB without a trend, 86 to 97 file descriptors, 2 to 3 connections |
| A document that exceeds the field limit of the index | one jsonb row with 1,500 keys | On `4677a04c` the streaming job and the full sync hung. The merged framework fails a sync whose bulk request failed. Not run again on merged code |

Not run: a slot that is invalidated at `max_slot_wal_keep_size` under load and a slot that survives unrelated WAL (the earlier runs of the streaming work covered both at 256 MB), the WAL two slots retain during a full sync, a soak longer than 75 minutes, values above 200 MB.

## Topology

Run by the scripts in `topology/` of the harness. "Before" is the code before fix 2. "Merged" here is the working tree at `f31d8952` or later: with the two slot names, and for the later runs with the merged framework. The runs do not record which. None of them had fixes 4 and 15 to 21, which came out of them.

| Scenario | Versions | Result | Iterations | Code |
| --- | --- | --- | --- | --- |
| Primary killed under load, standby promoted, connector pointed at it | PostgreSQL 16 | pass: one resync error "replication slot ... does not exist", no restart loop, positions kept while the host was unreachable, nothing deleted, full sync and streaming converge on the new primary | 2 | 1 before, 1 merged |
| Same | PostgreSQL 17 | pass | 1 | before |
| Slot altered to `FAILOVER` by hand, synchronized to the standby, failover | PostgreSQL 17 | pass: streaming continued from the stored position without a full sync | 2 | 1 before, 1 merged |
| Same, with the standby behind the connector at the failover | PostgreSQL 17 | **failed**: defect 4. With the fix, verified in process: resync error | 2 | 1 before, 1 merged, both without fix 4 |
| Same, `synchronized_standby_slots` names a slot the new primary lacks | PostgreSQL 17 | The walsender waits, the job looks healthy and delivers nothing. PostgreSQL logs a warning, the connector has no lag signal | 2 | before |
| Connector configured against a standby: full sync, streaming under load, vacuum on the primary | PostgreSQL 16 and 17 | pass. Creating the slot with its snapshot took 7 to 28 s on an idle primary. The publication has to be created on the primary (defect 19) | 2 and 1 | 1 merged (16), others before |
| pgbouncer 1.26.1 in transaction mode: 4 full, 3 incremental syncs, streaming | PostgreSQL 17 | pass, replication connections pass through | 2 | 1 before, 1 merged |
| Same with `max_prepared_statements = 0`, as older pgbouncer | PostgreSQL 17 | 1 of 16 syncs failed with the driver's message about prepared statements, nothing was deleted, the next full sync continued | 2 | 1 before, 1 merged |
| Stock Elasticsearch: full, incremental, streaming, SIGKILL and restart, full sync next to streaming | 9.7.0-SNAPSHOT image | pass, 19 checks. The streaming job type is refused with 400 and the scheduler writes the job document itself, the catalog endpoint is missing and the catalog is written to the connector document | 2 | 1 before, 1 merged |
| Same | 9.2.0, 8.19.14 | pass, only with `ALLOW_ES_VERSION_MISMATCH=true`: the service refuses these versions at startup | 1 each | before |
| Authentication and TLS of both connections, about 40 cases | PostgreSQL 17 | md5, cleartext, SCRAM, non-ASCII and normalized passwords, passwords with `@ / : % ? #`, quotes, control characters and 300 characters, user names with spaces, non-ASCII, `@` and quotes pass. Wrong CA and a certificate for another host fail on both connections. 5 cases failed: defects 15, 20, 21. With the fixes, patched in process, all pass | 3 | before |
| `--uvloop`: full sync in the snapshot over TLS, load, a 100,000-row transaction, SIGKILL, full sync next to streaming, walsender terminated, SIGINT | PostgreSQL 17 | pass, RSS 117 to 118 MB | 1 | before |

## Shared files touched

The fixes are in `connectors/sources/postgresql/`. Outside of it:

| File | Change |
| --- | --- |
| `app/connectors_service/pyproject.toml` | Lint exceptions for the harness directory |
| `docs/CHECKPOINTS.md`, `docs/cdc/postgresql.md` | Behavior and limits |

`connectors/sync_job_runner.py`, `docs/STREAMING.md` and `tests/test_streaming.py` were changed by commit `8259495e` and taken from the merged branch again in the merge, so they do not differ from it.

## Rerun

See the [README of the harness](../../app/connectors_service/tests/sources/fixtures/postgresql/hardening/README.md). Unit tests and lint: `make test` and `make lint` in `app/connectors_service`.

## Verdict

Not ready for production as it stands. Ready for a controlled pilot on PostgreSQL 16 or 17 with selected streams, `max_slot_wal_keep_size` set, a full sync schedule and someone who watches the jobs.

What speaks for it:

- With the fixes, every scenario above ends with an index that equals the database, in all four sync modes, under kills, restarts, pauses, dropped connections, rejected requests and interference, for 38 key types and odd names.
- No failure made the connector delete a document it should have kept. The monitor never saw a document of an unchanged table missing.
- Reading rows by key held up as a design: no intermediate state, equal documents in all modes, self-repair after rejected writes, and row-level security applies. Its cost is the read load and wide rows.
- Memory of the service stayed near 100 MB at 12 million rows, at 28,000 changes per second and over 75 minutes.

What blocks it:

1. The document id collision between tables (blocker 1). It loses rows silently and its fix changes ids.
2. A burst of rejected documents ends the streaming job repeatedly, and nothing says which rows are behind (blocker 2, framework).
3. 25 defects were found in about a day of testing, eight of them high, most in code paths the unit tests covered with fakes. The rate had not dropped to zero when the time ran out: the runs on the merged code still found defects 18 and 25. More of the same kind should be expected in what was not run: managed services, the other PostgreSQL versions, long runs.
4. Failover is safe only in the cases that were tested (blocker 4), and nothing was run on a managed service, where most production databases of this kind live.

What an operator has to know either way: a long transaction blocks full syncs of streamed tables, a full sync holds back vacuum and retains WAL while it runs, tables selected as `full` are not read in a snapshot, and one connector streams about 7,000 to 8,500 changes per second.
