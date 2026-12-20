# PostgreSQL connector: hardening test report

What was run against the PostgreSQL connector to find defects before production use: full syncs with keyset paging, resumed full syncs, incremental syncs with a cursor column and streaming with logical replication. The design is in [postgresql.md](postgresql.md) and [CHECKPOINTS.md](../CHECKPOINTS.md).

The verdict is at the end. In short: 25 defects were found and fixed, the scenarios below pass on the merged code, and four things still stand between this connector and production.

**Changed after these runs, on 18 December 2026:** a timeline change now asks for a full sync unless the slot is a synchronized failover slot and `synchronized_standby_slots` is set, so the rows below where streaming continued after a failover on a copied or altered slot no longer hold as written. Slots and publications have the cluster in their names, and a slot that is read is not dropped. A continued full sync reads unfinished tables outside the slot from their start. A full sync no longer deletes documents without `_sync_snapshot`, which a connector version from before checkpoints wrote. [Round three](#round-three-after-the-fixes-of-18-december) ran the scenarios on that code. See [postgresql.md](postgresql.md) and [CHECKPOINTS.md](../CHECKPOINTS.md).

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
| 13 | medium | One row whose cursor value is in the future, `infinity` or `NaN` made incremental syncs read nothing of its table anymore | The saved cursor was the highest value read | The saved cursor is the highest value that is at most `now()` for a `timestamptz`, at most the wall clock 14 hours ahead of UTC for a `timestamp` or `date`, NaN and infinity are never saved |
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
- **Incremental syncs** do not see deletes, rows whose cursor did not move, rows whose cursor became NULL or went backwards, and commits later than `cursor_overlap`. All shown in `s4.py`, all repaired by the next full sync. For a `timestamp` or `date` cursor, a value in the future that is at most 14 hours ahead of UTC still hides later changes until the clock of the writers has passed it.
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

# Round two

A second round on the same connector: close the open blockers of round one, run the fixes that had only been verified in process against real servers, widen the coverage, and repeat until a full pass finds nothing. Everything above this line is round one as it was written, including its verdict. The verdict of round two is at the end.

In short: the four blockers of round one are closed or, for document ids, turned into a refusal. Sixteen defects were fixed: six that round one had listed as open and ten new ones, two of those in the framework. A first attempt at the final pass found two of the ten. The final pass found one more, defect 41, at the end of a four-hour soak. The part it affects was repeated on the fix and found nothing.

## Setup of round two

- Code: branch `poc/postgresql-round2`, which contains the framework work on write fencing, rejected documents and lag ([operations.md](operations.md)). The final pass ran on commit `a5b3e032`, the repeat after defect 41 on `cdb8571f`.
- Elasticsearch 9.7.0-SNAPSHOT with the streaming job type (the prototype build), two instances. Stock Elasticsearch 8.19.26 and 9.6.0, the newest released versions that could be pulled.
- PostgreSQL 13.23, 14.25, 15.20, 16.16, 17.12 and 18.7 in Docker. Pairs of primary and standby of 16 and 17.
- The harness of round one with new scenarios: `s8` to `s13`, `t7`, `x8`, `netproxy.py`, `killpoint.py`, see its [README](../../app/connectors_service/tests/sources/fixtures/postgresql/hardening/README.md).
- The machine ran the scenarios of two other test efforts at the same time, with a load average of 10 to 17 on 14 cores. Times are conservative.

## The open items of round one

| Item | State | What was done |
| --- | --- | --- |
| Document ids of two tables can collide (blocker 1) | **Narrowed.** No sync that could lose rows this way runs anymore. The id scheme is unchanged and waits for a decision | Before a full, incremental or streaming sync reads, the tables it syncs are compared for ids that can collide, by name parts and by what the key columns can hold. The sync fails and names the tables. The check is in the shared SQL code, so MySQL, SQL Server and Oracle have it too. [document-ids.md](document-ids.md) is the decision record with the proposed scheme |
| A burst of rejected documents ends the streaming job (blocker 2) | **Closed** by the framework work. Rerun here with PostgreSQL | 61 rows the mapping rejects in one transaction: the job keeps running, counts and names them, the position moves on, the other tables keep streaming. A full sync with 30 such rows completes and keeps their old documents |
| A full sync can't start while a transaction that writes is open (blocker 3) | **Narrowed.** The wait is PostgreSQL's and can't be removed | A warning after 10 seconds and every minute names the transactions, with pid, user, application, state and age, also a prepared transaction. The error after the configurable wait names them too. The stream continues meanwhile |
| Failover onto a standby that lagged and has since written past the stored position (blocker 4) | **Closed** for PostgreSQL 16 and 17 | System identifier and timeline are stored with the positions and compared on every connect |
| Fix 4 (position after the end of the log) only verified in process | **Closed** | Run live on PostgreSQL 16 and 17, three times each |
| Fixes 15, 19, 20, 21 never rerun live | **Closed** | 39 authentication and TLS cases, the publication on a standby |
| Connections that stay open and deliver nothing | **Closed** | Statement timeout, TCP keepalive and user timeout, and a liveness check of the replication connection. All configurable |
| Tables selected as `full` are not read in one snapshot | **Closed** | One `REPEATABLE READ` transaction per table |
| Wide rows: 1.2 to 1.6 GB of memory, documents above 3 MiB dropped | **Closed** | Large row changes are reduced while they arrive, values are cut or left out by the database, with a warning that names table and key |
| PostgreSQL 13, 14, 15 and 18 | **Closed** | The core ladder ran on each |
| Kill points by position | **Closed** | Nine named points, ten kills each |
| Slot invalidation on a standby by a recovery conflict | **Closed** | Provoked on 16 and 17 |
| Write fencing between two services | **Closed** by the framework work. Rerun here with PostgreSQL | A frozen worker past the takeover time, default and lowered |
| Released stock Elasticsearch | **Narrowed** | 8.19.26 and 9.6.0 pass, both only with `ALLOW_ES_VERSION_MISMATCH=true`: the service refuses an Elasticsearch with another major version or an older minor version than its own 9.7.0, and no 9.7 is released |
| Managed services | **Open.** Reviewed against their documentation, not tested | [postgresql.md](postgresql.md#managed-services) |
| A soak longer than 75 minutes | **Closed** | 240 minutes, which found defect 41, and 90 minutes on the fix |

## Defects found in round two

Numbers continue those of round one. "Known" means round one listed it as an open item, the others were found by the runs of this round.

| # | Severity | Defect | Found by | Root cause | Fix |
| --- | --- | --- | --- | --- | --- |
| 26 | high | Known. Rows of two tables with the same document id replace each other | `s1.py coll` | `_` in a table name is not encoded | The sync is refused. The scheme is unchanged |
| 27 | high | Known. After a failover to a standby that lagged, once the new primary had written past the stored position, the stream continued and never applied the changes in between | `t1_failover.py ... lagging-standby write-past` | A position was compared with the end of the log only | System identifier and timeline are stored, `IDENTIFY_SYSTEM` and `TIMELINE_HISTORY` on every connect |
| 28 | high | Known. A full sync of a table selected as `full` missed rows whose key moved behind the reader, and deleted their documents: 1,237 to 1,326 rows of 300,000 | `x6.py` | Every page was its own statement | One `REPEATABLE READ` transaction per table: 0 missing, 0 duplicate in three runs |
| 29 | high | An interrupted full sync that could not keep its replication slot left documents of deleted rows in the index for good: 81 to 476 documents in the runs that hit it | Kill points `before_swap` and `after_swap` (2 of 20), restart of PostgreSQL during a full sync on PostgreSQL 18 | The continued sync read the streamed tables again under a new slot, in the old snapshot. Documents the interrupted part had written kept the snapshot id, so the sweep kept them, and their deletes were before the start of the new slot | A data source can refuse to continue an interrupted full sync (`can_continue_full_sync`). PostgreSQL does when the slot is gone or was read past its start, and the full sync starts over. Framework and SDK |
| 30 | high | A full sync that completed while its service was stopped left a completed job with an unfinished snapshot. The next full sync continued it: it read nothing and deleted nothing | The same kill points: the harness stops the service the moment the job says completed | The job was marked completed before the final cursor was saved | The cursor is saved first. Framework |
| 31 | medium | Known. A statement or a stream on a connection that was dropped without notice never returned. Reproduced on round-one code: no answer after 90 seconds, when the test gave up | `s8.py`, `s8b.py` | No timeout and no keepalive on any of the three kinds of connection | `query_timeout`, `network_timeout`, liveness of the replication connection |
| 32 | medium | A worker that hangs kept the replication slot. The worker that took its job over failed with "replication slot is active" until `wal_sender_timeout` ended the old connection, and never recovered with `wal_sender_timeout = 0`. With a takeover time of 10 seconds every takeover cost failed jobs and 53 to 77 seconds | `s11.py zombie` | Only a full sync ended the backend that reads a slot | A streaming job that starts ends that backend. One that connects again only ends its own old backend |
| 33 | medium | Known. A row with a 200 MB value took the service to 1.2 GB of memory, which it kept | `x4.py` | The whole row change was buffered and decoded, and rows were read whole | Row changes above 1 MiB are reduced on arrival, values above `max_column_size` are cut or left out in SQL: 73 to 111 MB in the same run |
| 34 | medium | Known. A full sync that waits for an open transaction said nothing for 300 seconds and then said "look for a long-running transaction" | `s9.py` | No lookup of what the slot waits for | Warnings and an error that name the transactions, `slot_creation_timeout` |
| 35 | low | The slot request that timed out left a backend that created the slot once the transaction it waited for ended, with nobody to read it | `s9.py`: two slots after the failed full sync | Closing the connection does not end a backend that waits for a lock | The backend is terminated |
| 36 | low | A standby that invalidated the slot for a recovery conflict ended the connection with "canceling statement due to conflict with recovery". The job failed with that text, and only the job after it asked for a full sync. On PostgreSQL 16 the reason read "its WAL was removed" | `t7_conflict.py` | The error was not retried, so the check of the slot did not run. PostgreSQL 16 has `conflicting` and no reason | The stream connects again, the check decides. The reason names the conflict and `hot_standby_feedback` |
| 37 | low | On a standby the release of streaming resources failed with the raw error of `DROP PUBLICATION` | `t7_conflict.py` | Only "permission denied" was handled | A warning with the statement to run on the primary |
| 38 | low | A timeout of the driver failed a job with the text "TimeoutError" and nothing else | `s8b.py` | The driver raises it without a message | The message says what did not answer and which settings apply |
| 39 | medium | Fix 32 did not free the slot: the backend of the frozen worker was terminated and kept the slot until `wal_sender_timeout` all the same | First final pass, `s11.py zombie 10` | PostgreSQL does not end a WAL sender whose client does not read on the first `pg_terminate_backend`. It blocks while it sends its last message, and ends when asked again. Shown in isolation: still active 8 seconds after one call, gone within a second of the second | The backend is asked again every second until the slot is free |
| 40 | medium | A streaming job failed with "column t.extra2 does not exist" when a column was dropped while its table was streamed. The next job continued | First final pass, `s3.py` on PostgreSQL 13 | Introduced in this round: rows are read with a list of columns, and the list was only read again when it came from an earlier read, not when the table changed between the read of the list and the read of the rows | A failed statement is repeated whenever the columns differ from the ones it named |
| 41 | high | An incremental sync after a full sync of a connector with streamed tables missed the rows of incremental tables that changed while the full sync read the tables before them: 4,721 rows missing and 22,428 stale of 312,402 at the end of the soak. The next full sync repaired them | Final pass, `s13.py`, the check of the incremental tables at its end. `s14.py` shows it in one full sync | Present in round one. Every table is read in the snapshot of the replication slot, which is taken when the full sync starts. The cursor value the first incremental sync starts from was read outside that snapshot, when the read of the table began: 473 seconds later in the soak. `cursor_overlap` of 300 seconds hid every gap shorter than that, so no shorter scenario saw it | The cursor value is read in the snapshot the rows are read in |

Every fix has a unit test in `tests/sources/test_postgresql*.py`, `tests/sources/test_generic_database.py`, `tests/sources/test_sql_checkpointing.py` or `tests/test_checkpointing.py`.

Defects 29 and 30 deserve a note. Both made a full sync leave wrong documents behind while every job reported success, both need an interruption at the wrong moment, and round one ran the scenarios that could have shown them (kills during full syncs, restarts of PostgreSQL) without hitting them: with three kills at random times the windows were missed. Ten kills at each named point found them twice in twenty.

## Measurements of round two

| What | Result |
| --- | --- |
| A silent replication connection (proxy that stops forwarding, `network_timeout` 8 s, `wal_sender_timeout` 10 s) | Noticed after 10.0 to 10.5 s. The same streaming job continued on a new connection |
| Every connection silent while streaming | The job failed after 26 to 30 s, positions kept, nothing deleted |
| Only the query connections silent while streaming | The job failed after 23 to 25 s |
| The snapshot connection of a full sync silent | The full sync completed, the pages are read on other connections |
| Every connection silent during a full sync, before an incremental sync | Failed after 21 s and 22 to 23 s. A full sync that was stalled while it created its slot failed after 341 s, the wait for open transactions |
| Packets dropped with `iptables` on Linux, statement timeout 600 s, network timeout 8 s | A full sync failed 30 to 31 s after the packets stopped, a streaming job after 45 s, through keepalive and `TCP_USER_TIMEOUT` |
| The same statement on round-one code | No answer after 90 s, when the test gave up |
| Full sync of a `full` table of 300,000 rows during about 3,000 key moves and 1,200 deletes | 0 rows missing, 0 with two documents, in three runs. Round one: 1,237 to 1,326 missing. The read took 55 s and left 12,000 to 33,000 dead tuples, which autovacuum removed |
| Values of 1, 10, 50 and 200 MB, a 5 MB `jsonb`, updates and inserts of 50 MB rows while streaming | 73 to 111 MB of memory. Round one: 1.2 to 1.6 GB. Every row is indexed, the text cut at 1 MiB, the `jsonb` as null, 13 warnings with table and key |
| WAL retained by the two slots during a full sync of 1.5 million rows at 9 MiB of WAL per second | The sync took 342 s and 3,058 MiB of WAL were written. The slot of the stream retained up to 3,454 MiB, the new one 2,943 MiB, and the WAL directory grew by 3,072 MiB: the two overlap, the cost is the WAL of the sync and not twice that. The old slot was dropped within a second of the first streaming job after the sync |
| Catching up after that load | The stream applied about ten million row changes later than they were made: 18,881 rows were still behind 16 minutes after the writes stopped |
| Frozen worker, takeover time 60 s | The other service streamed 65 s after the freeze. Nothing stale or resurrected after the frozen worker woke up, in 2 rounds |
| Frozen worker, takeover time 10 s | The other service streamed 13 and 33 s after the freeze, without a failed job, and had caught up with what was written meanwhile 13 and 53 s later. Before the fix every takeover had failed jobs in between |
| Frozen worker, `wal_sender_timeout = 0` | The other service streamed and caught up as with the default. Before the fix the stream never recovered |
| Lag reported in `sync_health` | Idle 0.4 to 10 s (the server answers every 10 s), under load 0.3 to 0.5 s, PostgreSQL frozen for 45 s: `lagging` and `stalled`, healthy again afterwards |
| 61 rows the mapping rejects, in one transaction | The streaming job kept running and recorded 61 rejected documents with their stream. The rows kept their old documents until they were repaired in the database |
| Slot invalidated at `max_slot_wal_keep_size` (64 MB), service frozen, 400 MB of WAL | One resync error "was invalidated (wal_removed)", no restart loop, nothing deleted, repaired by a full sync |
| The same during a full sync | The full sync completed, the first streaming job asked for a full sync. A full sync that writes more WAL than the server keeps never reaches streaming |
| A new slot waits for an open transaction, wait 30 s | Warning after 10 s, error after 39 to 41 s, both with pid, user, application, and for the user's own backends state and age. The stream converged meanwhile |

## Limits found or confirmed in round two

- **The id scheme is unchanged.** Tables whose ids can collide are refused, also when no row collides today. See [document-ids.md](document-ids.md).
- **PgBouncer without prepared statement support** fails now and then, more often than in round one: 3 of 8 syncs in one run, a stream that did not catch up within a minute in another, nothing in the final pass. Round one saw 1 of 16. Tables are now read in one transaction each, which takes a server connection out of the pool for that time, so the statements outside of it land on other server connections more often. With prepared statement support every sync passed.
- **A standby without `hot_standby_feedback`** invalidates the slot again and again: on PostgreSQL 16 the slot of the repairing full sync was invalidated within a minute.
- **A row that exceeds the field limit of the index** stops the stream until someone acts: three failed jobs in 90 seconds, no hang. Policy of the framework.
- **A server set back in time on its timeline**, such as a file system snapshot started without recovery, is not detected.
- **A full sync that is continued** still does not read again what the interrupted part read, for tables that are not streamed. A row of such a table that changes or is deleted between the interruption and the continuation keeps its old document until the next full sync, as documented in round one.
- **The wait for a new slot on a connection that stopped forwarding** ends after "Wait for open transactions" (300 s), not after the network timeout, and the message then names no transaction.
- **A stream that is overloaded stays behind for long.** After 150 seconds at 76,000 changes per second the connector, at 6,100 per second on a loaded machine, was 24 minutes behind and still applying. Nothing was lost, the index equalled the table once the rest was applied.
- **A `date` cursor with one value in the future** hides the changes of the day from 10:00 UTC on, until the date has passed. The documented limit of round one, seen again when a scenario ran after that hour. The next full sync repairs it.
- **A service that streams can take more than 60 seconds to stop.** Seen at the end of both soaks and once at a kill point. The harness killed it, nothing was wrong afterwards. Not analysed.
- **Lowering `streaming_takeover_timeout`** below about 15 seconds gains little: the job is taken over sooner, and the new worker then needs the time to connect and to replay from the last saved position.

## Not tested in round two

- **Managed services.** Reviewed against documentation only. Aurora's failover behaviour for logical slots is not documented and has to be tried before streaming is relied on there.
- **PostgreSQL failover slots created by the connector.** It does not create them. The runs used slots that were altered or created by hand.
- **Kerberos, client certificates, channel binding, token authentication.**
- **Several connectors on one database** with streaming, and one index written by two connectors.
- **The Kibana side.**
- **More than one Elasticsearch node.** Write fencing was proven by the framework work on a single node, and here too.
- **Advanced sync rules under failures.** They ran in the sync rule scenarios only.
- **MySQL, SQL Server and Oracle with the id check, live.** Unit tests only.
- **Values above 200 MB**, and tables with more than a few hundred columns with the size limit.
- **The whole matrix on the last commit.** After defect 41 only the part it affects ran again, on PostgreSQL 17: versions 13, 14, 15 and 18, the topology scenarios and the scale scenarios ran on the commit before the fix.
- **The driver error of the 240-minute soak** ("cannot switch to state 12") was not reproduced or analysed.
- **Linux as the platform of the service** for everything except the packet-drop scenario. The service ran on macOS.

## Shared files touched in round two

| File | Change |
| --- | --- |
| `connectors/sources/shared/database/generic_database.py` | `check_document_ids` and what it needs. `hash_id` and `encode_id_value` are unchanged |
| `connectors/sources/shared/database/sql_source.py` | `_check_table_ids`, `_check_query_ids` and their hooks in `CheckpointedSqlSource` |
| `connectors/sources/mysql/datasource.py`, `mssql/datasource.py`, `oracle/datasource.py` | Call the check before a full, incremental or streaming sync reads |
| `connectors/sync_job_runner.py` | The final cursor is saved before a job is marked as completed. A data source is asked whether an interrupted full sync can continue |
| `connectors/checkpoints.py` | `SyncCheckpoints.start_over` |
| `libs/connectors_sdk/connectors_sdk/source.py` | `BaseDataSource.can_continue_full_sync`, default `True` |
| `tests/test_checkpointing.py`, `tests/sources/test_generic_database.py`, `tests/sources/test_sql_checkpointing.py` | Tests of the above |
| `docs/CHECKPOINTS.md`, `docs/cdc/postgresql.md`, `docs/cdc/document-ids.md` | Behaviour, limits, the decision record |

## The final pass

The whole matrix of round one and the scenarios of round two, on the final code. A first attempt was stopped after 25 minutes: it had found defects 39 and 40. They were fixed, and the pass started again from the beginning on commit `a5b3e032`.

**New defects found by the final pass: 1.** Defect 41, found by the check of the incremental tables at the end of the soak. It was fixed in `cdb8571f`.

**New defects found by the repeat of the affected part: 0.** The fix changes how a full sync reads the cursor of a table, so these ran again on `cdb8571f` with PostgreSQL 17:

| Scenario | Iterations | Checks | Result |
| --- | --- | --- | --- |
| `s14.py`, new: full syncs while rows are written, each followed by an incremental sync, `cursor_overlap` 0 | 2 rounds on `a5b3e032`, 3 on the fix | 12 and 13 | `a5b3e032`: both rounds fail, 3,614 rows missing and 4,105 stale in the first. Fix: pass |
| Column values, `s1.py` types, names and collisions, `s2.py`, `s3.py`, `s6.py` | as in the table below | 368 | pass |
| `s4.py` | 30 incremental syncs | 68 | pass, after one check was made independent of the time of day, see below |
| `s5a.py`, `s7.py`, `s5b.py`, `s5d.py` | 15 kills, 3 failed full syncs, 24 injections, 1 | 153 | pass |
| `s10.py`: the 4 kill points of a full sync and the 2 around the drop of the old slot | 5 each, 35 kills | 204 | pass |
| Soak `s13.py`, now with an incremental sync and a check of the incremental tables every 10 minutes | 90 minutes, 80,613 write transactions, 23 schema changes, 13 faults, 3 full and 18 incremental syncs | 52 | pass |

One finding of the final pass is open and not counted above, because no document was wrong: in the 240-minute soak one streaming job failed with `InternalClientError: cannot switch to state 12; another operation (2) is in progress`, an error of the driver about a connection that is used while another statement on it has not ended. It followed a stalled connection. The next job continued from the saved position. It happened once in 240 minutes with 33 faults, and not in the 90-minute soak. Root cause not established.

"Checks" are assertions of the harness, across all iterations. Every scenario ends with the oracle.

| Scenario | PostgreSQL | Iterations | Checks | Result |
| --- | --- | --- | --- | --- |
| Column values (`probe_types.py`) | 17 | 88 values | 88 | pass |
| Key types and identities (`s1.py types`): 51 tables, full, incremental, streaming | 13, 14, 15, 17, 18 | 3 + 3 + 4 rounds each | 125 each | pass |
| Names (`s1.py names`) | 13, 14, 15, 17, 18 | 3 + 3 + 4 rounds each | 53 each | pass |
| Id collision refused (`s1.py coll`) | 13, 14, 15, 17, 18 | full, incremental, streaming, two connectors | 15 each | pass |
| Schema objects (`s2.py`) | 13, 14, 15, 17, 18 | 2 full, 3 streaming rounds | 22 each | pass |
| Change semantics (`s3.py`) | 13, 14, 15, 17, 18 | 1 run, 5 rounds of random writers | 51 each | pass |
| Incremental (`s4.py`) | 13, 14, 15, 17, 18 | 30 incremental syncs | 68 each | pass |
| Sync rules (`s6.py`) | 13, 14, 15, 17, 18 | 1 | 14 each | pass |
| SIGKILL at random times (`s5a.py`) | 13, 14, 15, 17, 18 | 15 kills each | 51 each | pass |
| Failed full sync (`s7.py`) | 13, 14, 15, 17, 18 | 3 each | 10 each | pass |
| PostgreSQL failures and interference (`s5b.py`) | 13, 14, 15, 17, 18 | 26 or 27 injections each | 58 to 60 each | pass |
| Two services, configuration, selection (`s5d.py`) | 13, 14, 15, 17, 18 | 1 each | 38 each | pass |
| SIGKILL at named points (`s10.py`): 4 in a full sync, 3 in a streaming job, 2 around the drop of the old slot | 17 | 10 each, 89 kills | 556 | 550 pass, 6 failed for the harness, see below. The full sync points again with the corrected check, 9 kills: 65 pass |
| Elasticsearch 429, 503, slow, rejected documents, frozen, killed (`s5c.py`) | 17 | 12 injections | 32 | pass on the second run. In the first, 2 checks failed for the harness, see below |
| Silent connections through a proxy (`s8.py`) | 17 | 2 rounds of 6 stalls | 36 | pass with `slot_creation_timeout` 45. In the first run 1 of 36 failed for the harness, see below. A silent replication connection was noticed after 10 seconds, a silent query connection after 21 to 30 |
| Dropped packets on Linux (`s8b.py`) | 17 | 2 rounds of 2 | 20 | pass |
| Open transactions at slot creation (`s9.py`) | 17 | 4 cases | 30 | pass |
| Frozen worker, takeover 60 s, 10 s, and with `wal_sender_timeout = 0` (`s11.py zombie`) | 17 | 2 + 2 + 1 rounds | 41 | pass: nothing stale or resurrected |
| Rejected documents, lag, epochs across job types (`s11.py`) | 17 | 1 each | 28 | pass |
| Slot invalidated at `max_slot_wal_keep_size` (`s12.py`) | 17 | 2 rounds of 2 | 26 | pass |
| Failover with a slot on the standby that lagged (`t1_failover.py`) | 16, 17 | 3 each | 69 | pass: "after the end of the log" or "left timeline" every time |
| The same, the new primary wrote past the position | 16, 17 | 3 each | 69 | pass: "left timeline" every time |
| Failover with a slot on a standby that had everything, and without a slot | 16, 17 | 1 each | 27 | pass: continued on the new timeline, and one resync error |
| Standby: full sync, streaming, vacuum on the primary (`t2_standby.py`) | 16, 17 | 1 each | 30 | 29 pass. On 17 the slot needed 64 s on an idle primary, the check allows 60 |
| Slot on a standby invalidated by a recovery conflict (`t7_conflict.py`) | 16, 17 | 1 each | 20 | pass |
| Authentication and TLS of both connections (`t5_auth.py`) | 17 | 40 cases | 40 | pass, with the cases that failed before fixes 15, 20 and 21 |
| PgBouncer 1.26.1, transaction mode, with and without prepared statements (`t3_pgbouncer.py`) | 17 | 8 syncs and a stream each | 22 | pass |
| `--uvloop` (`t6_uvloop.py`) | 17 | 1 | 11 | pass |
| Stock Elasticsearch 9.6.0 and 8.19.26 (`t4_stock.py`) | 17 | 1 each | 68 | pass with `ALLOW_ES_VERSION_MISMATCH=true`, refused at startup without |
| Scale (`x1` to `x6`) | 17 | 1 each, `x3` and `x4` twice | 59 | `x3` (600 tables), `x4` (wide rows, 80 to 114 MB), `x6` (keys that move under a full sync) pass. `x1`: 12,000,025 rows in 2,660 s, 4,511 documents per second, 111 MB. `x2`, `x3b`, `x5`: 6 checks failed for the harness or for an overload the scenario means to cause, see below |
| Soak (`s13.py`) | 17 | 240 minutes, 153,701 write transactions, 58 schema changes, 33 faults, 8 full and 23 incremental syncs | 99 | 98 pass: 46 oracle checks of the streamed tables, no document of an unchanged table deleted, memory 41 to 116 MB, 100 file descriptors, 7 connections and 1 slot at most. 1 failed: defect 41 |

Checks that failed in the final pass, and why none of them is counted as a defect:

| Check | Why |
| --- | --- |
| `s10.py`, 5 of the full sync points: "one slot is left" | The harness looked before the streaming job had dropped the old slot. It was gone 18 seconds later. The check now waits up to 60 seconds |
| `s10.py after_swap`: "the service was killed at the point" | The service took more than 60 seconds to stop and the harness killed it. The slot had been dropped, the oracle passes |
| `s5c.py`, 2 checks after the slow Elasticsearch step | The step ran into the known limit of a sync that is slower than its checkpoints, and the harness continued as if it had not. The step is bounded now |
| `s8.py`: the stall during slot creation ended after 341 seconds | That is `slot_creation_timeout` (300) plus the detection, the documented bound. The scenario now sets 45 |
| `t2_standby.py` on 17: the slot took 64 seconds | A slot on a standby waits for the next running-transactions record of an idle primary. PostgreSQL behaviour, in [postgresql.md](postgresql.md) |
| `x1.py`: no oracle at the end | The count request of the harness timed out after the sync. `x2.py` compared the same 12 million rows afterwards: equal |
| `x2.py`, 3 checks: a resumed attempt deleted 23 documents, the third attempt did not resume | The connector still had the nearly finished snapshot of a run that was stopped by hand. The second attempt resumed that one, completed and deleted the documents of 23 deleted rows, which is correct, so the third had nothing to resume. The final attempt resumed after a kill, read 2.5% of the rows twice and ended equal to PostgreSQL |
| `x3b.py`, 2 checks: positions saved 5 and 2 times in 90 seconds | The check expected the position of an idle server to be saved on every keepalive. It is saved when it moves |
| `x5.py`: index differs from the table 606 seconds after the ramp | The step of 76,000 changes per second left more than the scenario waits for: the connector applied 6,100 per second and was 24 minutes behind when the service was stopped. Started again, it applied the rest in 180 seconds and the index equalled the table. The harness reported "caught up" when its wait of 900 seconds ran out |
| `s4.py` in the repeat: rows changed after a date in the future was synced | The documented limit: the saved value of a `date` cursor is at most the date 14 hours ahead of UTC, which is tomorrow from 10:00 UTC on. The pass ran before that hour, the repeat after it. The check now states which of the two applies |

## Where PostgreSQL uses the framework work

The framework branch wired PostgreSQL into lag reporting itself (commit times and keepalive clocks as `source_time`). Round two added two things on top of it:

- **Fencing lets a starting job end the old reader.** A streaming job that starts terminates the backend that still reads its slot. That is only safe because a replaced worker can't write anymore: its documents and positions are refused by the write epoch. Before fencing, the slot was the only thing that kept two workers apart.
- **`can_continue_full_sync`** is a new question of the framework to a data source, asked before an interrupted full sync continues.

Rejected documents, lag and takeover times need nothing from the connector. The scenarios in `s11.py` ran them with PostgreSQL.

## Verdict of round two

**Full and incremental syncs: ready for production on self-managed PostgreSQL 13 to 18**, with three conditions.

- The schema passes the id check, or the tables that can collide are synced by separate connectors. The id scheme itself is undecided.
- The connector connects directly, or through PgBouncer 1.21 or later with prepared statement support.
- Managed services are a first deployment, not a tested platform: plain reads are what every client does there, and nothing ran against one.

What supports it: every scenario of both rounds passes on five major versions, a table is now read as one snapshot, a silent connection ends a sync within a bound, wide rows no longer decide the memory of the service, and no run of either round deleted a document it should have kept. What a user has to accept: a full sync that is continued after an interruption keeps what it read before, the read holds back vacuum for as long as a table takes, and tables whose ids can collide are refused.

**Streaming: not ready for unattended production. Ready for a supervised pilot** on self-managed PostgreSQL 16 to 18, and on 13 to 15 against a primary.

What blocks it:

1. **Managed services are untested**, and that is where failover is automatic and slots are handled differently. Aurora's behaviour for logical slots on failover is not documented. The timeline check is the right mechanism and was shown on PostgreSQL 16 and 17 only.
2. **The defect rate did not reach zero over a full pass.** Round two fixed sixteen defects, ten of them new, two of those in the way a full sync completes and continues, which round one had tested without finding them. The first attempt at a final pass still found two, the final pass one more: defect 41 had been there since round one and needed a full sync of more than five minutes followed by a check that no scenario made. Only the repeat of the affected part was clean. That is not a clean full pass. A second team or a longer run would be the next evidence.
3. **The platform under it is a prototype**: the streaming job type of Elasticsearch, and write fencing that was proven on a single node.
4. **Operating it needs care that is not automated**: a full sync retains the WAL of its whole duration and holds back vacuum, a slot that falls behind is invalidated and costs a full sync, a standby needs `hot_standby_feedback`, one connector applies 7,000 to 8,500 changes per second, and nothing alerts on lag yet.
5. **The id scheme** has to be decided before indices exist that a later change would rewrite.

What speaks for it: the stream survived every failure that was thrown at it in both rounds without a wrong or lost document once the fixes were in, including 89 kills at named points, failover onto a standby that lagged, a frozen worker, invalidated slots and soaks of 240 and 90 minutes with a fault every seven minutes.

## After round two: document ids

The id scheme is decided: new connectors get deconflicted ids, connectors that exist keep the released ids and the check, and the setting can be changed at the cost of a full sync ([document-ids.md](document-ids.md)). That settles the first condition of the verdict for full and incremental syncs and blocker 5 for streaming.

`s15.py` on PostgreSQL 17 with stock Elasticsearch 8.19.14, which needs `ALLOW_ES_VERSION_MISMATCH=true`. Tables have 3 to 5 rows, pages have 3.

| Part | What ran | Checks | Result |
| --- | --- | --- | --- |
| `default` | 5 connectors prepared by the service: created with an empty configuration, synced before the field existed, configured and never synced, partial configuration without the field, partial configuration with the field on. A full sync of the first two | 11 | pass: `true`, `false`, `false`, `false`, `true`, and each wrote the ids of its value |
| `collide` | 6 tables, among them `user` and `user_role`, `orders` and `orders_2024`, a table name with `%` and `_`, text keys with `_`, `,` and `%`. Setting on: 4 full syncs, 2 incremental syncs, 4 rounds of changes under one streaming job. Setting off: full and incremental sync, full sync of streamed tables | 26 | pass: index equals PostgreSQL after every step with the setting on, 18 documents for 18 rows. With it off all 3 syncs are refused and index nothing |
| `schemas` | Table `b_c` of schema `a` and table `c` of schema `a_b`, one connector and index each, with the setting off and on | 10 | pass: the same 3 ids with it off, different ids with it on |
| `switch` | 4 tables, 2 streamed, 1 incremental, 1 full, with data and a running streaming job. The setting turned on and later off again while rows change | 33 | pass, see below |
| `upgrade` | The same 4 tables synced and streamed by the service of commit `4a56b36d`, which has no such setting. That service is stopped, rows change, the service with the setting starts | 10 | pass: the field is added with `false`, the stream continues from its slot without a failed job, an incremental sync completes without a full sync before it, and a full sync of 16 rows deletes nothing |

| `released` | 15 tables in a schema named `sales_eu`, one per key type (bigint, text, numeric, double precision, boolean, date, timestamp, timestamptz, time, uuid, bytea) and four composite keys, with values that hold `_`, `%`, `,`, the empty string, unicode and ids of 511, 512 and 513 bytes. 3 advanced rule queries with NULL in their id columns, on a second connector. Both synced by the service of the release (`main`, `5d613473`), then by this one with the setting off, then the tables with it on | 21 | pass, see below |

What `released` saw:

- The released service wrote 54 documents for 55 rows, because two rows of the table `pair` share an id, and 9 documents for the 11 rows of the queries. One id was over 512 bytes and hashed.
- This service added the field with `false`. Its full syncs of both connectors changed 0 ids and deleted 0 documents, and logged the warning about `pair` once.
- An incremental sync after every row changed indexed 54 documents under the same 54 ids.
- A streaming job applied an update of every row to the same 54 ids, and the delete of one row in each of 14 tables removed 14 documents.
- With the setting on, the full sync wrote 41 documents for the 41 rows left and deleted the 40 documents with released ids.
- The released service fails the sync of a table with an `interval` column, so that type is not in the tables.

What `switch` saw, the same in both directions:

- The streaming job that followed the change failed with `StreamingResyncRequired` and the two streamed tables lost their positions.
- The incremental sync failed with `DocumentIdsChangedError` and indexed nothing.
- 20 seconds later, with rows still changing, every document still had an id of the old scheme: 12 of 12 before the first change, 14 of 14 before the second.
- The full sync indexed every row and deleted every document with an old id: indexed 14 and deleted 12 when the setting was turned on, indexed 16 and deleted 14 when it was turned off. Afterwards the index had one document per row and no id of the old scheme.
- A new streaming job started by itself and the index equalled PostgreSQL after each of 3 rounds of changes. The incremental sync completed.

Not run against a database: a full sync that is interrupted after the setting changed, which unit tests cover. Not tested at all: the setting changed back after such a full sync, a table that a full sync keeps while the setting changes, larger tables, the other major versions, and the setting in Kibana.

# Round three: after the fixes of 18 December

The scenarios of rounds one and two on the code with the fixes of 18 December, which had not run since. Run on 18 and 19 December 2026.

In short: two defects, both fixed, and four harness defects. Every scenario passes on the final head. The run that found each defect is listed with the run that shows the fix.

## Setup of round three

| | |
| --- | --- |
| Code | `poc/hardening-harnesses` at `56f64263` for the campaign. `9e5d17aa`, which adds the two fixes below, for the scenarios the fixes touch and for the soak |
| Elasticsearch | 9.6.0 in Docker, stock, security off, 1 GB heap. Jobs are written directly: the service is 9.7.0 and needs `ALLOW_ES_VERSION_MISMATCH=true`. The dead letter scenarios use a 9.6.0 node with security on |
| PostgreSQL | 13.23, 15.20, 17.12 and 18.7 for the scenarios, pairs of primary and standby of 16, 17 and 18 |
| Service | macOS, one process per scenario |
| Load | Three or four PostgreSQL lanes next to three MongoDB lanes, load average 6 to 15 on 14 cores |

Every scenario ran on PostgreSQL 17. The scenarios that depend on the version (replication protocol, slot names, failover) ran on 13, 15 and 18 as well: the report's matrix on all of 13 to 18 does not fit the time, so 14 did not run.

## Results of round three

"Checks" are assertions of the harness over all iterations. Unless marked, the code is `56f64263`.

| Scenarios | PostgreSQL | Runs | Checks | Failed | Result |
| --- | --- | --- | --- | --- | --- |
| Column values, key types, names, id collision, schema objects, change semantics, incremental, sync rules (`probe_types.py`, `s1.py`, `s2.py`, `s3.py`, `s4.py`, `s6.py`) | 17 | 8 | 444 | 0 | pass |
| The same without column values | 13, 15, 18 | 7 each | 356 each | 0 | pass |
| SIGKILL at random times, failed full sync, PostgreSQL failures and interference, two services and configuration changes (`s5a.py 3`, `s7.py 3`, `s5b.py 2`, `s5d.py`) | 13, 15, 17, 18 | 4 each | 150 to 151 each | 0 | pass. 15 kills per version in `s5a.py`. `s5d.py` ran twice on every version, see "Mistakes of this run" |
| Revoked SELECT around a discovery (`s17.py`) | 13, 15, 17, 18 | 1 each | 23 each | 0 | pass: the position is kept and the changes arrive without a full sync |
| One streaming job under random kills (`s16.py ladder`) | 17: 30 kills. 13, 15, 18: 10 kills each | 4 | 42 | 0 | pass |
| SIGKILL at the nine named points (`s10.py 10`) | 17 | 1 | 532 | 0 | pass, 90 kills |
| Frozen worker, takeover 60 s, 10 s and with `wal_sender_timeout = 0` (`s11.py zombie`) | 17 | 3 | 46 | 0 | pass |
| Two services, changes, pause, deleted job document, full sync next to streamed updates, dead worker (`s16.py`) | 17 | 6 | 135 and one run that stopped | 0 | 5 pass. `deleted` stopped at "the slots to be released": defect 43 |
| Rejected documents, lag, epochs (`s11.py`) | 17 | 3 | 30 | 0 | pass |
| Elasticsearch 429, 503, slow, rejected documents, frozen, killed (`s5c.py`) | 17 | 2 | 53 | 0 | pass |
| Open transactions at slot creation, full syncs under writes with `cursor_overlap` 0, silent connections, slot invalidated at 64 MB (`s9.py`, `s14.py 3`, `s8.py 2`, `s12.py 2`) | 17 | 4 | 107 | 0 | pass |
| Document ids: default, collide, schemas, switch, released (`s15.py`) | 17 | 1 | 101 | 0 | pass. The released service is `main` at `5d613473` |
| Failover without a slot on the standby | 16, 17, 18 | 1 each | 27 | 0 | pass: one resync error, full sync and streaming converge on the new primary |
| Failover with a slot on the standby that had everything: failover slot on 17 and 18, slot created by hand on 16 | 16, 17, 18 | 1 each | 32 | 0 | pass: resync error. Round two saw the stream continue here, which the timeline rule of 18 December ends |
| The same with a standby that lagged, and with a new primary that wrote past the position | 16, 17, 18 | 4 each | 140 | 0 | pass: resync error every time |
| Failover slot with `synchronized_standby_slots`: the stream has to continue (`held-back`) | 17, 18 | 3 each | 30 | 0 | pass with the corrected scenario: continued on the new timeline without a full sync, index equal. The 10 runs before the correction failed for the harness, see below |
| The same, and the promoted server has no reader of the slot it waits for (`held-back no-standby`) | 17 | 1 | 7 | 2 | **fail**: defect 42 |
| Port of the connector changed to the new primary (`repoint`) | 17 | 1 | 9 | 0 | pass |
| Standby: full sync, streaming, vacuum on the primary. Slot invalidated by a recovery conflict (`t2_standby.py`, `t7_conflict.py`) | 16, 17 | 2 each | 50 | 0 | pass |
| PgBouncer 1.26.1 with and without prepared statements, `--uvloop`, stock Elasticsearch 9.6.0 with kills (`t3_pgbouncer.py`, `t6_uvloop.py`, `t4_stock.py`) | 17 | 4 | 67 | 0 | pass |
| Authentication and TLS, 40 cases (`t5_auth.py`) | 17 | 3 | 119 | 1 | The first run failed one case for the harness, see below. Two runs after the correction: 40 of 40 |
| 600 streamed tables, 3 of 600 streamed, wide rows, keys that move under a full sync (`x3.py`, `x3b.py`, `x4.py wide`, `x6.py`) | 17 | 4 | 46 | 0 | pass |
| Dead letter data stream with PostgreSQL (`dead_letter/hardening/s1` to `s9`) | 17 | 9 | 166 | 0 | pass |
| Lag of a PostgreSQL stream: idle, writing, probe, frozen (`streaming/hardening/f3_sql_lag.py postgresql`) | 17 | 1 | 4 | 0 | pass. `mysql` and `mssql`: 4 of 4 each |

On `9e5d17aa`, with both fixes, on PostgreSQL 17 unless marked:

| Scenarios | Runs | Checks | Failed |
| --- | --- | --- | --- |
| `s16.py deleted`, `ladder 10`, `pause`, `changes`, `dead 3` | 5 | 119 | 0 |
| `s11.py lag`, `s17.py`, `s3.py`, `s5a.py 2`, `s5b.py 1`, `s5d.py` | 6 | 204 | 0 |
| Failover `held-back`, `held-back no-standby` and `failover-slot lagging-standby`, on 17 and 18 | 6 | 48 | 0 |
| `t2_standby.py` | 1 | 15 | 0 |
| `held-back no-standby` on the PostgreSQL fix alone (`d848e1fe`) | 2 | 14 | 0 |

Kills of the service in round three: 60 at random times in `s5a.py`, 70 in the job ladders, 90 at named points, 3 in the soak, and those of the stock Elasticsearch, dead letter and two-service scenarios.

## Soak of round three

`s13.py 125 7` on `9e5d17aa`, PostgreSQL 17, through the fault proxy, with restarts of the Elasticsearch container among the faults.

| | |
| --- | --- |
| Duration | 125 minutes |
| Writes | 119,205 transactions, 31 schema changes |
| Faults | 18: Elasticsearch restarted 3 times, PostgreSQL restarted 2 and paused 3 times, the WAL sender terminated 3 times, all backends once, the replication connection stalled twice, every connection once, the service killed 3 times |
| Syncs | 4 full and 24 incremental syncs completed next to the stream |
| Checks | 71 of 71: 25 oracle checks of the streamed tables every 5 minutes, the incremental tables every 10 minutes, no document of an unchanged table ever deleted |
| End | Streamed tables equal at 2,426,492 rows, all 7 tables equal at 2,675,910 rows after a last full sync, one streaming job, one replication slot |

## Defects found in round three

| # | Severity | Defect | Found by | Root cause | Fix |
| --- | --- | --- | --- | --- | --- |
| 42 | medium | A stream whose WAL sender waits reported `caught_up` and lag 0 while the server held changes back. After a failover onto a server that has `synchronized_standby_slots` and not the slot it names, which is the setup the failover rule asks for, the index stayed behind (240 to 435 rows missing and as many stale in the runs) with a healthy job, until a standby attached | `t1_failover.py ... held-back`, first as a scenario that never converged, then as `held-back no-standby` | A keepalive names the WAL the sender has read, and since 18 December a keepalive means caught up. A sender that waits answers with keepalives too. Before that change the lag stayed near 0 for the same reason, which round one listed as "no lag signal" | `d848e1fe` on `poc/postgresql-cdc`: each keepalive is compared with the end of the WAL. A sender that stays behind it for 20 seconds is not caught up, the lag counts from when it was first seen behind, one warning names the position and the setting. Unit tests `test_change_stream_is_not_caught_up_while_the_server_holds_back_wal` and `..._when_the_sender_moves_on`. Live: lag 30 s and then 70 s with the warning, 0 again and index equal once the slot had a reader |
| 43 | low | After the document of a streaming job was deleted while its worker streamed, the replication slot of the lost position stayed, and retained WAL until the next full sync | `s16.py deleted`: the slots were not released within 120 seconds | The scheduler creates the job again and asks the source to release once. The worker of the deleted job still read the slot at that moment, and since 18 December a slot that is read is not dropped. Nothing asked again. Any release that fails at that moment had the same end before | `05d0bff2` on `poc/streaming-framework`: the scheduler asks again on its next passes until the release worked or a full sync is waiting, running or has prepared the streams. Unit tests in `tests/services/test_streaming_job_scheduling.py`. Live: `s16.py deleted` 19 of 19 |

Neither lost or corrupted a document. Both follow from the fixes of 18 December meeting something the unit tests had as a fake: a keepalive that is taken for the end of the WAL, and a release that now can refuse.

## Harness changes in round three

| Scenario | What was wrong | Change |
| --- | --- | --- |
| `t1_failover.py ... held-back` | Updated on 18 December without a run. It cleared `synchronized_standby_slots` on the promoted server, where the connector reads it, so every run ended in a resync error. With the setting kept the WAL sender waits for a slot the promoted server lacks. 10 runs failed for this: 4 as written, 6 with a first correction that set the option with `ALTER SYSTEM` and still cleared it | The promoted server keeps the setting and gets the slot with `pg_receivewal` reading it. New variant `no-standby`, which starts that reader only after the stream reported that the server holds changes back |
| `t5_auth.py` | Released the slot right after it closed its own stream. A slot that is read is no longer dropped, and the server ends the backend a moment later: 1 of 40 cases failed with `SlotInUseError` | The release is repeated for up to 10 seconds. A check that asserted the behaviour from before 18 December |
| The harness as a whole | Followed the new slot names and the failover rule without a run | Nothing else needed a change: the slot names with the cluster hash, the resync errors after a failover and the unfinished table that starts over passed as updated |

## Mistakes of this run

- The runner script of the campaign was edited while scenarios ran. The shell read it again at another place and started `s5d.py` (4 versions), `t4_stock.py` and `s10.py` a second time. The second runs of `s5d.py` and `t4_stock.py` replaced the output of the first, so their first runs are not counted. The first run of `s10.py` is the one in the table, its second run was stopped.
- An Elasticsearch container was killed for memory once during the PostgreSQL scenarios, between two lanes. No PostgreSQL scenario was running against it. The scenarios queued behind it failed to connect and ran again on another node.

## Not run in round three

- PostgreSQL 14, and on 13, 15 and 18 everything outside the rows above.
- `s8b.py` (packets dropped on Linux): it needs a Linux container with the service and `iptables`.
- `x1.py`, `x2.py`, `x5.py`, `x7.py`, `x8.py`: 12 million rows and the write ramp, left out for disk and time. `x4.py jkeys`.
- Stock Elasticsearch 8.19, and the prototype Elasticsearch with the streaming job type. Every job of this round was written directly.
- The first-head campaign again on `9e5d17aa`: only the scenarios the two fixes touch and the soak ran there. The fixes change the keepalive handling of the stream and one branch of the scheduler.
- What "Not tested in round two" lists.

## After round three: a full sync that outlasts the WAL the server keeps

19 December 2026. A first full sync of 100 million rows on a Serverless project ran 8 hours 16 minutes, the server wrote more WAL than `max_slot_wal_keep_size` meanwhile, and the streaming job failed 16 seconds after the full sync completed. The full sync now looks at its slot once a minute and estimates at its start ("A full sync that outlasts the WAL the server keeps" in [postgresql.md](postgresql.md)).

`s19.py` on PostgreSQL 17 with `max_slot_wal_keep_size=64MB` and `checkpoint_timeout=30s`, Elasticsearch 9.6.0: 2 million rows through a sink of 200 operations per request and one request at a time, another database writing 1 MB of WAL a second.

| Time | What |
| --- | --- |
| Start | Warning: "The handover of this full sync to streaming is at risk", with 2,000,000 rows, 11 minutes at the assumed 3,000 rows a second, 1,002 kB of WAL a second, 64 MB kept, used up after 65 seconds |
| 60 s | Warning: the slot has 17.3 MB of WAL left, about 17 seconds, 612,612 rows read, about 2 minutes more. `sync_health.issues` of the job has `replication_slot_at_risk` |
| 84 s | PostgreSQL invalidates the slot, after 92 MB of WAL |
| 122 s | The full sync fails, 38 seconds after the slot was lost, with 1,245,448 of 2,000,000 rows read. The error names the slot, `wal_removed`, the rows and the time, `max_slot_wal_keep_size` and its value 64.0 MB, and what to change |
| After the load stopped | The next full sync completes in 208 seconds, streaming starts, the index equals the table (1,998,000 rows) |

All 14 checks pass. A first run with 600,000 rows completed in 67 seconds, before the slot was lost: the scenario needs a read of more than two minutes.

`s12.py` changed with it: its full sync under 400 MB of extra WAL may now stop with "was invalidated" where it had to complete before. It was not rerun.

Not run: PostgreSQL 13 to 16 and 18 (`safe_wal_size` exists from 13, `invalidation_reason` from 17, the unit tests cover a slot without it), a standby, a managed service.
## Round four: the streaming job takes the snapshot

19 December 2026, on `poc/postgresql-snapshot-while-streaming`. The streaming job reads a pending table itself, in chunks, between the changes it applies ([postgresql-snapshot-while-streaming.md](postgresql-snapshot-while-streaming.md)). No scenario of `s20.py` runs a full sync to start streaming, except `existing`, which starts from one.

| | |
| --- | --- |
| Elasticsearch | 9.6.0 in Docker, stock, security off, 1 GB heap, one node. Jobs are written directly |
| PostgreSQL | 17 for every scenario, 13 and 18 for the rows that say so. One server with `max_slot_wal_keep_size=64MB` and `checkpoint_timeout=30s`, one with 2 GB |
| Service | macOS, one process per scenario, `fetch_size` 1,000, `streaming_takeover_timeout` 10 s |
| Load | Scenarios of another test effort on the same machine. The core ladder ran in two lanes next to each other |

### Scenarios of the snapshot, PostgreSQL 17

| Scenario | What ran | Result |
| --- | --- | --- |
| `wal`: the failure of the first long run | 2,000,000 rows on the server that keeps 64 MB of WAL. Another database wrote 0.75 MB and another table of the same database 0.25 MB of WAL a second the whole time | 9 of 9 checks. Snapshot done after 199 s, 408 MB of WAL written meanwhile. The slot retained at most 19.8 MB and was `reserved` at every sample. Index equal to the table, streaming continued through 500 inserts, 2,000 updates and 2,000 deletes |
| `churn`: writes on the table while it is read | 400,000 rows, three writers: inserts, updates, deletes, keys moved to the end of the table and to negative keys, in front of everything that was read | 3 of 3. Snapshot done after 99 s, 12,788 transactions meanwhile. Missing 0, stale 0, resurrected 0, duplicate 0, wrong id 0 of 472,565 rows |
| `kill 8`: SIGKILL during the snapshot | 600,000 rows, one writer, 8 kills 3 to 12 s apart, restart after 0 to 3 s | 7 of 7. One marker from the first chunk to the last, the saved key only moved forward (44,544 to 618,043), the slot was created once. Done after 206 s, index equal (640,650 rows) |
| `add`: a second table joins | 20,000 rows streaming with 40 changes a second, then a table of 600,000 rows is selected | 4 of 4. Snapshot of the second table done after 55 s. A change of the first table was in the index after 0.7 s median and 1.3 s at most during the snapshot, 1.0 s at most before. `lag_seconds` of the job at most 1.6 s. One slot, both tables equal |
| `existing`: streaming turned on after a full sync | 100,000 rows read by a full sync with sync mode `full`, then 1,000 rows deleted, 1,000 updated, 1,000 moved to other keys, 300 inserted, then streaming on | 8 of 8. Snapshot in place done after 14 s, the job never failed, the end of the snapshot deleted 2,000 documents (deleted rows and old keys), index equal |
| `quiet`: nobody writes | 300,000 rows, the server wrote 3 kB of WAL in the smoke run | 2 of 2. Done after 34 s, 8,800 rows a second |
| `blocked`: an open transaction | A transaction of another user is idle after a write when the first snapshot starts, and again when a second table joins the stream. "Wait for open transactions" is 30 s | See below |

`blocked`, first run: 8 of 10. The first snapshot waited, warned after 10 s with the backend and its application, and failed after 35 s with the same names, and no slot was left. After the commit it completed. When the second table joined, the first stream kept running (100 updates in the index within 1.1 s), no row of the second table was read, the job failed after the wait and completed after the commit, and the row of the held transaction had its document. Two checks failed:

- The warning and the error for the second table did not name the transaction. The lookup read `backend_xid` from `pg_stat_activity`, which the connector's user does not see for a session of another user. Fixed: the open transactions are found through their `transactionid` locks in `pg_locks`, which every user sees. Rerun below.
- The scenario looked for the warning 15 s after the selection changed, before the job had been claimed again and waited its 10 s. The scenario now looks after the job failed.

`blocked`, after the fix: 10 of 10. Warning after 10 s and error after 43 s for the second table both name "backend 364 of user 'postgres' (application 'batch-job')".

### The same on PostgreSQL 13 and 18

On 13, one server with `max_slot_wal_keep_size=64MB` and `checkpoint_timeout=30s` for all five scenarios, so `churn` and `kill` also ran against the small limit. On 18 that did not hold, see below the table.

| Scenario | PostgreSQL 13.23 | PostgreSQL 18.7 |
| --- | --- | --- |
| `quiet`, 100,000 rows | 2 of 2, 14 s | 2 of 2, 14 s |
| `blocked` | 10 of 10 | 10 of 10, on a server with 2 GB |
| `churn`, 400,000 rows | 3 of 3. 99 s, 12,669 transactions, missing 0, stale 0, resurrected 0, duplicate 0 of 472,209 rows | 3 of 3 on a server with 2 GB. 84 s, 11,080 transactions, missing 0, stale 0, resurrected 0, duplicate 0 of 463,752 rows |
| `kill 6`, 600,000 rows | 7 of 7. 6 kills, one marker, keys 42,521 to 483,741, slot created once, 168 s | 7 of 7 on a server with 2 GB. 6 kills, one marker, keys 47,530 to 474,662, slot created once, 168 s |
| `wal`, 2,000,000 rows | 9 of 9. 199 s, 409 MB of WAL, slot retained at most 19.8 MB, never lost | 9 of 9 with the table vacuumed first. 184 s, 428 MB of WAL, slot retained at most 30.8 MB, never lost. Without the vacuum: 6 of 9, see below |

PostgreSQL 18 turns data checksums on by default. The first read of rows that were just loaded then writes their pages to the WAL, and updates write more full pages after every checkpoint. On the server with 64 MB and a checkpoint every 30 seconds:

- `churn` wrote 7 MB of WAL a second. The slot was invalidated 19 seconds after the job started and again in every later attempt: 6 attempts in 12 minutes, each with a new slot and from the first chunk, until the run was stopped. A slot trails the WAL by 20 to 40 seconds also while it is read, which is 140 MB or more here. No slot survives that limit on that server, whoever reads it. `churn`, `kill` and `blocked` then ran on a server with 2 GB.
- `wal` without a vacuum wrote 1,277 MB of WAL in 227 seconds, three times what 13 and 17 wrote, because the snapshot's own reads wrote pages. The slot was invalidated once, 35 seconds in. The job failed, started again 15 seconds later with a new slot and completed: index equal to the table, streaming continued. 3 of 9 checks failed: the slot was lost once, it retained up to 80.4 MB, and the job logged "Run a full sync". This is the first failure the snapshot by the streaming job repaired by itself in a live run.
- `wal` with `VACUUM big` before the start, which is the state of a table that was not just loaded: 9 of 9.

What follows from it is in "Limits" of [postgresql-snapshot-while-streaming.md](postgresql-snapshot-while-streaming.md) and in the operator table of [operations.md](operations.md): the limit has to cover the WAL of the time a slot trails, and a job whose slot is lost for that reason starts over with a growing delay.

### The core ladder again, PostgreSQL 17

The scenarios that round three ran on every version, on the code of this round, in two lanes on two servers. The fault scenarios ran on the server that keeps 64 MB of WAL.

| Scenarios | Checks | Failed |
| --- | --- | --- |
| `s1.py types` (with `PGH_DECONFLICTED=1`), `names`, `coll` | 125, 53, 18 | 0 |
| `s2.py`, `s3.py`, `s4.py`, `s6.py` | 22, 51, 73, 14 | 0 |
| `s17.py` | 23 | 0 |
| `s16.py ladder 10` | 10 | 0 |
| `s5a.py 3`, `s7.py 3` | 51, 10 | 0 |
| `s5b.py 2` | 52 | 0 |
| `s5d.py` | 38 | 2, see below. After the fix and the change of the scenario: 39 of 39 |

Lane A and `s5a.py`, `s7.py`, `s5b.py` ran on `d7fc0b64` plus the fix of defect 44, `s5d.py` on that merged with `poc/hardening-harnesses` at `d034334a`. Where a scenario runs "the full sync the error asks for" after a resync error, the full sync and the new attempt of the streaming job both lead to the same index.

`s5d.py` failed two checks:

- "The positions survive a wrong host": defect 46 below. The index was equal again 60 seconds after the host was restored, through a new snapshot of every table.
- "The streaming job says that orders waits for a full sync": the job no longer waits, it read the table itself. The scenario now checks that.

On the head with the fix of defect 46, `e76ccbba`, on the PostgreSQL 17 server that keeps 64 MB: `s20.py existing` 8 of 8, `add 300000` 4 of 4, `kill 4 400000` 7 of 7.

### Defects found in round four

| # | Defect | Fix |
| --- | --- | --- |
| 44 | A table that waits for open transactions before it joins a stream did not name them when they belong to another user: `pg_stat_activity` hides `backend_xid` from a user without `pg_read_all_stats` | The open transactions are read from their `transactionid` locks in `pg_locks`. Unit test and `s20.py blocked` |
| 45 | A full sync that started while the streaming job had its slot from a snapshot of its own, and no full sync had stored a slot, took the slot of the stream for itself | The full sync takes the slot the saved position does not name, and a job that takes a snapshot saves a position before its first row. Unit test |
| 46 | A host that is changed to one that does not answer, and changed back, cost the position: the streaming job was claimed for the snapshots the changed host asks for, released the slot on the old host and failed on the new one. Before, a job without a snapshot was not claimed, and the scheduler applies such a change only once the new host answers | A job whose configuration points at other data is not claimed for a snapshot until the scheduler has applied the change. Unit test, `s5d.py` |

### Harness changes in round four

- `s20.py` is new.
- `s5d.py`: a table that is selected for streaming again is read by the streaming job. The scenario waited for the message that the table waits for a full sync.
- `s12.py`: after its slot is invalidated the streaming job fails once and reads the tables again by itself. The scenario waited for a job that stays failed until a full sync, and now checks that the index converges without one. Not rerun.

### Mistakes of this run

- The first three starts of `s20.py` ran the service from a copy of the package that `make` had installed into the virtual environment, without this branch's changes. Nothing was claimed, which showed it. `pip install --no-deps -e .` in the worktree fixed it, and every result of this round is from after that.
- A first start of `s20.py` failed in its setup and left its service running. Two more services then ran on the same connector until all three were killed.
- Uncommitted files of the worktree were stashed for about ten seconds while `s20.py blocked` ran, to test a commit on its own. Its service had started before and is not restarted by that scenario.
- `s20.py blocked` on PostgreSQL 18 ended in its setup the first time, on a version conflict between the harness and the service writing the connector document. The rerun passed 10 of 10.

### Not run in round four

- PostgreSQL 14, 15 and 16. On 13 and 18 only the five scenarios above.
- A standby as source, a failover during a snapshot, PgBouncer, a managed service.
- The streaming job endpoints of the Elasticsearch prototype. `own_snapshot` is stored inside `start_position`, which the unit tests send through the API store against a fake of the endpoints. No prototype node was available.
- A table larger than 2 million rows, and rows wider than about 150 bytes.
- `s12.py`, the soak, the topology and scale scenarios, and the rest of round three outside the core ladder.
- A snapshot while a full sync is unfinished, a full sync that starts during a snapshot, and more than 1,000 markers on one stream: unit tests only.
- Two services on one connector during a snapshot.

## Round five: full stack regression pass (2026-12-20)

Full regression pass on PostgreSQL 13, 17 and 18 on `poc/postgresql-snapshot-while-streaming` after adding the `SlotInUseError` scheduling fix (`4b532a2e`) and merging the SQL Server advanced-rule key-count test (`91d8128a`) across the stack. This round also ran `s12.py`, `s19.py`, the 60-minute soak `s13.py`, and six failover variants of `t1_failover.py` on PostgreSQL 17 with streaming-job snapshots enabled.

In short: one low-severity framework defect fixed (`4b532a2e`), two harness fixes (`2b93bd5a`, `c8b3d098`). 65 passing scenario runs, 1,945 checks on the final code, 0 failed, 99 kills of the service.

### Setup of round five

| | |
| --- | --- |
| Code | `poc/postgresql-snapshot-while-streaming` at `5f0cdaee` (includes `4b532a2e` and `91d8128a`) for the 13, 17 and 18 passes; `10e5eda4` for the `s5a.py 3` rerun on 17; `40232930` for five `t1_failover.py` variants and `c8b3d098` for `t1_failover.py repoint` |
| Elasticsearch | 9.6.0 in Docker, stock, security off, 1 GB heap, direct job writes (`ALLOW_ES_VERSION_MISMATCH=true`) |
| PostgreSQL | 13.23, 17.12 and 18.7 in Docker (`max_slot_wal_keep_size=64MB` and `checkpoint_timeout=30s` for `s20.py wal`, `s19.py` and `s12.py`; `1GB` or `2GB` for the other runs) |
| Load | Ran next to MongoDB or MySQL lanes on a second Elasticsearch node |

### Results of round five

| Scenarios | PostgreSQL | Runs | Checks | Failed | Result |
| --- | --- | --- | --- | --- | --- |
| Core ladder (`s1.py` `types`/`names`/`coll`, `s2.py`, `s3.py`, `s4.py`, `s6.py`) | 13, 17, 18 | 7 each | 356 each | 0 | pass (`s1.py types` with `PGH_DECONFLICTED=1`) |
| Snapshot while streaming (`s20.py`: `churn`, `kill 8`, `add`, `existing`, `quiet`, `blocked`, `wal`) | 17 | 7 | 43 | 0 | pass. `churn`: 109 s, 13,278 tx, 474,465 rows; `kill 8`: 194 s, 8 kills, 638,055 rows; `add`: 55 s, median 0.8 s / max 1.4 s; `existing`: 14 s, 2,000 deleted; `quiet`: 35 s, 300,000 rows; `blocked`: 10 of 10; `wal`: 189 s, 392 MB WAL, max 18.8 MB retained, always `reserved` |
| Snapshot while streaming (`s20.py`: `churn`, `kill 6`, `wal`) | 13, 18 | 3 each | 19 each | 0 | pass. 13: `churn` 85 s / 11,286 tx, `kill 6` 163 s, `wal` 179 s / 369 MB WAL / max 19.5 MB retained. 18: `churn` 80 s / 10,655 tx, `kill 6` 162 s, `wal` (with `vacuum`) 179 s / 433 MB WAL / max 20.7 MB retained |
| Faults, discovery and job ladder (`s17.py`, `s16.py ladder 10`, `s5a.py 3`, `s7.py 3`, `s5b.py 2`, `s5d.py`) | 13, 17, 18 | 6 each | 186 / 185 / 187 | 0 | pass. 15 kills per version in `s5a.py 3`, 10 in `s16.py ladder 10`. On 17, `s5a.py 3` passed 51 of 51 on `10e5eda4` after `2b93bd5a` (first run failed 1 of 51) |
| Job lifecycle (`s16.py`: `deleted`, `pause`, `changes`, `dead 3`) | 17 | 4 | 109 | 0 | pass. `deleted` (19 of 19) verified `4b532a2e`: `restart count None` on both rounds, slot dropped and recreated cleanly |
| WAL-limit handover and invalidated slot (`s19.py`, `s12.py 2`) | 17 | 2 | 41 | 0 | pass. `s19.py` (13 of 13): slot lost at 95 s / 103 MB WAL, full sync failed at 122 s with 1,199,990 of 2,000,000 rows read, second full sync equal at 1,998,000 rows. `s12.py 2` (28 of 28): streaming job recovered from invalidated slot without a full sync |
| Soak (`s13.py 60 7`) | 17 | 1 | 36 | 0 | pass, see below |
| Failover (`t1_failover.py`: plain, `failover-slot`, `failover-slot lagging-standby write-past`, `held-back`, `held-back no-standby`, `repoint`) | 17 | 6 | 52 | 0 | pass: `held-back` (5 of 5) continued without a full sync in 0.2 s; `held-back no-standby` (7 of 7) reported lag 30.0 s then 70.0 s with `synchronized_standby_slots` warning and converged in 0.2 s once `pg_receivewal` attached; plain (9 of 9), `failover-slot` (11 of 11) and `lagging-standby write-past` (12 of 12) raised the resync error and converged after full sync; `repoint` (8 of 8 on `c8b3d098`) cleared the old position on `port changed` and read the tables on the new primary in place in 1.3 s |
| **Total** | **13, 17, 18** | **65** | **1,945** | **0** | **17: 33 runs / 822 checks; 13: 16 / 561; 18: 16 / 562** |

### Soak of round five

`s13.py 60 7` on PostgreSQL 17.12 (`5f0cdaee`): 60 minutes, 70,173 write transactions, 15 DDL statements, 9 faults (2 Elasticsearch restarts, 1 PostgreSQL restart, 1 PostgreSQL pause, 1 WAL sender termination, 1 backend termination, 1 replication stall, 1 full stall, 1 service `SIGKILL`), 2 full and 11 incremental syncs completed next to streaming, 36 of 36 checks, 1,596,309 rows across all 7 tables equal after the final full sync, one streaming job (generation 6, write epoch 45), one replication slot.

### Defect fixed in round five

| # | Severity | Defect | Found by | Root cause | Fix |
| --- | --- | --- | --- | --- | --- |
| 47 | low | Deleting a streaming job document while its worker ran caused the recreated job on the same service to fail its first claim with `SlotInUseError` and wait for the restart delay before taking snapshots | `s16.py deleted` in round four (`8fefef21` noted the transient failure) | The recreated job keeps the same id, so the service claimed it immediately while its own previous run still read the replication slot for up to five seconds between checks | `4b532a2e` on `poc/streaming-framework`: the service waits for its own unfinished run of a job (up to the takeover timeout) before claiming it again. Unit tests in `tests/services/test_streaming_sync_job_execution.py`. Live: `s16.py deleted` 19 of 19 with `restart count None` on both rounds |

### Harness changes in round five

- `s5a.py` (`2b93bd5a`): read the saved snapshot checkpoint after the pause before restarting instead of immediately after `SIGKILL`, avoiding a race with an in-flight checkpoint save (first run on 17 failed 1 of 51; rerun passed 51 of 51).
- `t1_failover.py` (`c8b3d098`): in `repoint`, expect the streaming job to clear its position on `port changed` and read the tables on the new primary in place (first run failed 1 of 9 on the old check that no streaming job runs without a position; rerun passed 8 of 8).

### Not run in round five

- PostgreSQL 14, 15 and 16.
- `s5c.py`, `s8.py`, `s8b.py`, `s9.py`, `s10.py`, `s11.py`, `s14.py`, `s15.py`; `t2_standby.py` to `t7_conflict.py`; scale scenarios `x1.py` to `x8.py`; dead-letter suite; prototype Elasticsearch endpoints.

