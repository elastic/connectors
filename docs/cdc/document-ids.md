# Decision record: document ids of the SQL connectors

Status: **open**. The check described under "What is in place" is implemented. The change of the id scheme under "Proposed scheme" is not, it needs a decision about existing indices.

## The problem

The SQL connectors build a document id from names and primary key values, joined by `_`:

| Connector | Id of a row | Id of a row of an advanced rule query |
| --- | --- | --- |
| PostgreSQL, Microsoft SQL Server | `<database>_<schema>_<table>_<key 1>_<key 2>...` | `<database>_<schema>_<table a>_<table b>_<id column 1>...`, tables sorted |
| MySQL | `<table>_<key 1>_<key 2>...` | `<table a>_<table b>_<id column 1>...`, tables sorted |
| Oracle | `<database>_<table>_<key 1>_<key 2>..._` | none |

Key values are encoded: `%` becomes `%25`, `_` becomes `%5F`, NULL becomes `%null`. Names are not. A `_` in a name therefore reads the same as the separator, and two tables can build the same id:

| Table | Key | Row | Id |
| --- | --- | --- | --- |
| `user` | `(role text, id integer)` | `('role', 5)` | `db_public_user_role_5` |
| `user_role` | `(id integer)` | `5` | `db_public_user_role_5` |

One document replaces the other without an error, in full, incremental and streaming syncs. A full sync then deletes neither, so the index has one document for two rows. Round one of the PostgreSQL hardening showed it with 1 of 3 rows left ([postgresql-test-report.md](postgresql-test-report.md)).

Ids of more than 512 bytes are replaced by their MD5 hash in the framework. Equal ids have equal hashes, so that changes nothing.

## What is in place

A sync that could lose rows this way does not run. Before a full, incremental or streaming sync reads anything, the connector compares the ids of the tables it syncs ([`check_document_ids`](../../app/connectors_service/connectors/sources/shared/database/generic_database.py)). An id is a list of parts separated by `_`. Two tables can collide when their lists can be equal part by part:

- a part of a name equals the same part of the other name, or
- a part of a name is a value the key column in that position of the other table can have, or
- two key columns in the same position can have a value with the same text.

What a key column can hold is taken from its type. A table name part `role` can't be the value of an `integer` or `uuid` column, a part of 12 characters can't be the value of a `varchar(10)`, an `integer` and a `uuid` never print the same. PostgreSQL knows integers, numbers, booleans, uuids, date and time types and character types with a length. The other connectors tell numbers from everything else. A type the check does not know can hold anything.

The sync fails with `DocumentIdCollisionError`, which names both tables and an id both can produce:

```
Rows of different tables can get the same document id: table 'user' and table 'user_role' (both can produce
'db_public_user_role_1'). The id is the table name and the primary key values joined by '_', and one document
would replace the other, so nothing is synced. Rename one table of each pair, or sync them with separate
connectors into separate indices.
```

With advanced sync rules the check compares the queries: one on the tables `a` and `b` against one on the table `a_b`. Queries on the same tables share ids as before.

What the check costs: one catalog query in PostgreSQL, and in the other connectors one per table whose name continues the name of another table.

What it does not cover:

- **It refuses on possibility.** `user (role text, id integer)` next to `user_role (id integer)` fails although no row has the role `'role'` today. A row that gets it later would be lost without a word, which is what the check exists to prevent. A multi-tenant schema with keys such as `(tenant text, id)` next to tables named `<table>_<something>` with a one-column key will hit this.
- **Two connectors that write to one index** are not compared with each other. Neither are databases or schemas of different connectors, such as database `a` with schema `b_c` and database `a_b` with schema `c`. The function compares whole prefixes, so a source that reads several schemas in one sync is covered.
- **Tables that are not synced together.** A table that is added to the selection later is checked by the first sync that reads it.

## Proposed scheme

Encode every part of an id the way key values are encoded today, and join the tables of a query with a character that is encoded too:

```
id      = part ( "_" part )*
part    = encode(database) | encode(schema) | tables | encode(key value)
tables  = encode(table) ( "," encode(table) )*          tables sorted
encode  = "%" -> "%25", "_" -> "%5F", "," -> "%2C", NULL -> "%null"
```

- PostgreSQL and SQL Server: `encode(database)_encode(schema)_tables_encode(key 1)_...`
- MySQL: `tables_encode(key 1)_...`
- Oracle: `encode(database)_tables_encode(key 1)_..._`, with the trailing `_` it has today

Why it has no collisions within one connector: no encoded part contains `_`, so an id splits into its parts in one way. The number of parts before the key is fixed per connector, so the table part is always the same part. `encode` is reversible, so different tables give different table parts and different key values give different key parts. A list of tables can't equal one table name, because a name can't contain an unencoded `,`.

The table `user_role` gets `db_public_user%5Frole_5`, the row `('role', 5)` of `user` keeps `db_public_user_role_5`.

Ids that do not change: those of tables whose database, schema and table name contain none of `_`, `%` and `,`, and that are not written by a query over several tables.

## Migration cost

- **Which ids change.** Every document of a table with `_` in its database, schema or table name. With snake case names that is most tables of most databases. Every document of a query over more than one table.
- **A full sync repairs an index.** It writes every row under its new id and deletes the documents it did not write, which are the ones with old ids. Until it completes the index holds both, so searches return duplicates and the index is up to twice as large for the duration of that sync.
- **Incremental and streaming syncs must not run before that full sync.** They would write rows under new ids next to their old documents and never delete those. The scheme therefore has to be stored with the checkpoints of a connector (`sync_cursor`), and a job that finds positions of the old scheme has to ask for a full sync: `StreamingResyncRequired` for streaming, a failed incremental job with the same message.
- **Interrupted full syncs** of the old scheme can't be continued and start over.
- **Everything outside the connector that refers to `_id`** breaks: applications that store document ids, curations and pinned documents, click analytics keyed by id, documents updated by other writers.
- **The four connectors share `hash_id` and `encode_id_value`.** MySQL has its own copy (`generate_id`). All four change together or the function takes the scheme as an argument.

## Options

| | What | For | Against |
| --- | --- | --- | --- |
| A | Keep the scheme, keep the check | No id changes | Schemas the check refuses can't be synced into one index |
| B | New scheme for new connectors, chosen when the connector is created and stored on it. Existing connectors keep theirs and the check | No existing index changes. New connectors can't collide | Two schemes to maintain and test. A setting that has to be stored where a user can't change it by accident |
| C | New scheme for everyone with a major version, the first sync after the upgrade is forced to be a full sync | One scheme | Every index is rewritten once, ids referenced elsewhere break |
| D | B, plus a documented way to move an existing connector to the new scheme (clear its positions, run a full sync) | As B, and a way out for connectors the check refuses | As B |

Recommendation: **D**. It fixes the cause for everything new, never changes an id without someone asking for it, and gives the schemas that the check refuses a way to sync.

## Decision

Decided on 16 December 2026. The code on this branch does not do this yet.

- Deconflicted ids are behind a flag per connector.
- The flag is on for new connectors and off for connectors that already exist.
- With the flag off nothing changes: ids are the released ones, and a sync whose tables can give rows the same id is refused.
- Turning the flag on for an existing connector changes its ids. The next sync is a full sync that removes the documents with old ids.

This is option D with the flag on by default for new connectors. It answers question 1 below. Question 2 is settled by the implementation, which has to tell a new connector from an existing one without flipping existing ones. Question 3 is still open.

## What the owner has to decide

1. Whether ids of existing indices may change at all, and if so with which release.
2. Where the scheme of a connector is stored: a configuration field, or a field of the connector document the service sets when it first syncs.
3. Whether MySQL ids get the database name while they change anyway. Today two MySQL connectors on different databases with equal table names can't share an index.
