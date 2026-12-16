# Document ids of the SQL connectors

PostgreSQL, MySQL, Microsoft SQL Server and Oracle build document ids in one of two ways. The configuration field **Deconflicted document ids** (`deconflicted_ids`) of a connector chooses. Connectors that exist keep the ids they have, new connectors get ids that rows of different tables can't share. That was decided on 16 December 2026.

## The problem

The ids of the released connectors join names and primary key values with `_`:

| Connector | Id of a row | Id of a row of an advanced rule query |
| --- | --- | --- |
| PostgreSQL, Microsoft SQL Server | `<database>_<schema>_<table>_<key 1>_<key 2>...` | `<database>_<schema>_<table a>_<table b>_<id column 1>...`, tables sorted |
| MySQL | `<table>_<key 1>_<key 2>...` | `<table a>_<table b>_<id column 1>...`, tables sorted |
| Oracle | `<database>_<table>_<key 1>_<key 2>..._` | none |

Key values are encoded: `%` becomes `%25`, `_` becomes `%5F`, NULL becomes `%null`. Names are not. A `_` in a name reads the same as the separator, and two tables can build the same id:

| Table | Key | Row | Id |
| --- | --- | --- | --- |
| `user` | `(role text, id integer)` | `('role', 5)` | `db_public_user_role_5` |
| `user_role` | `(id integer)` | `5` | `db_public_user_role_5` |

One document replaces the other without an error, in full, incremental and streaming syncs. A full sync then deletes neither, so the index has one document for two rows. Round one of the PostgreSQL hardening showed it with 1 of 3 rows left ([postgresql-test-report.md](postgresql-test-report.md)).

Ids of more than 512 bytes are replaced by their MD5 hash in the framework. Equal ids have equal hashes, so that changes nothing. A released id never equals the hash of another one, because every id has a `_` and a hash has none. Two ids of more than 512 bytes share a document only if their MD5 hashes are equal, which someone who chooses key values can arrange.

The encoding of key values is newer than the last release, which joined them as they are and left NULL out. Ids of keys without `_`, `%` and NULL are the released ones.

## Deconflicted ids

Every part of the id is encoded, names included, and the tables of a query are joined with a character that is encoded too:

```
id      = part ( "_" part )*
part    = encode(name) | tables | encode(key value)
tables  = encode(table) ( "," encode(table) )*          tables sorted
encode  = "%" -> "%25", "_" -> "%5F", "," -> "%2C", NULL -> "%null"
```

| Connector | Id |
| --- | --- |
| PostgreSQL, Microsoft SQL Server | `encode(database)_encode(schema)_tables_encode(key 1)_...` |
| MySQL | `tables_encode(key 1)_...` |
| Oracle | `encode(database)_tables_encode(key 1)_..._`, with the `_` at the end that the released ids have |

The table `user_role` gets `db_public_user%5Frole_5`, the row `('role', 5)` of `user` keeps `db_public_user_role_5`. The key columns are in the order the released ids have them.

An id of more than 512 bytes, the most Elasticsearch takes, becomes `hash:<SHA-256 of the id>`, 69 characters. The connector builds it with the id, so full, incremental and streaming syncs and deletes get the same one, and the framework has nothing left to hash. No id that is written out equals a hashed one, because it has a `_`.

Why this scheme:

- **No two rows of a connector share an id.** No encoded part contains `_`, so an id splits into its parts in one way. The number of names before the table part is fixed per connector. `encode` can be reversed, so different names give different parts and different key values give different key parts. A list of tables can't equal one table name, because a name has no `,` after encoding. In PostgreSQL and SQL Server the same holds across schemas and databases: database `a` with schema `b_c` and database `a_b` with schema `c` differ.
- **The id of a row depends only on its names and its key.** It does not change when tables are added, when a column changes its type or when the selection changes. A hash of the parts has the same property, but its ids can't be read or built by hand, and ids of more than 512 bytes are hashed anyway.
- **Few ids change.** The ids of a table stay as they are when its database, schema and table name have no `_`, `%` or `,`, and so do the ids of a query on one such table.

MySQL ids have no database, as the released ones. Two MySQL connectors on different databases with equal table names can't share an index with either setting. Whether the database is added is not decided.

## The setting

| `deconflicted_ids` | Ids | Tables whose released ids can be equal |
| --- | --- | --- |
| `false` | The released ones | The sync fails before it reads, see [The check](#the-check) |
| `true` | Deconflicted | Synced |

### Which connectors get it

The default of the field is `true`. A connector gets a value once, when the field is first written to its configuration:

| Who writes the field | When | Value |
| --- | --- | --- |
| The service | The configuration of the connector is empty. It writes the whole default configuration | `true` |
| The service | The configuration has fields and this one is missing. It adds the field | `false` |
| Whoever creates the connector | The configuration they write contains the field | What they wrote |

What that means for a connector:

| Connector | Value |
| --- | --- |
| Synced before the field existed | `false` |
| Configured before the field existed and never synced | `false`. It can't be told from one that synced into an index whose connector document was created again |
| Created in Kibana as a self-managed connector. Kibana creates it without a configuration | `true` |
| Created in Kibana as an Elastic managed connector, by a Kibana whose definition of the connector has the field with `"value": true` | `true` |
| Created by a Kibana whose definition does not have the field | `false` |
| Created with the `connectors` CLI, which writes the whole default configuration | `true`, or what the file given with `--from-file` says |
| Created through the connector API with a configuration that has some fields and not this one | `false`. Include `"deconflicted_ids": {"value": true}` to get `true` |
| Service type changed in Kibana, which empties the configuration | `true` |

A source lists the fields that get another value than their default in a connector that exists (`existing_connector_values`), and `Connector.validated_doc` uses it when it adds missing fields. A sync job has a copy of the configuration. A job whose copy does not have the field fails with `Connector has missing configuration fields`, so no sync runs before the service has written the value.

### Changing it

Changing the setting changes document ids. It costs one full sync of everything the connector syncs, and until that sync completes the index has documents with both ids.

1. Incremental syncs fail with `'Deconflicted document ids' is on and no full sync has completed with that setting`. They index nothing.
2. A running streaming job ends as `canceled`, as for every changed setting. The job that follows it fails with `StreamingResyncRequired`, and the positions of its streams are removed. No streaming job starts until a full sync has stored new positions.
3. Nothing starts a full sync for this. The next scheduled one, or one that is started by hand, reads every row and writes it under its new id. An interrupted full sync from before the change is not continued. When it completes it deletes the documents it did not write, which are the ones with the old ids, in the streams it read to their end. It stores new positions, for PostgreSQL in a new replication slot with a new snapshot. A warning in its log says that the ids change.
4. Streaming starts again by itself when `scheduling.streaming.enabled` is set. Incremental syncs work again.

The same happens when the setting is turned off again. With `false`, tables whose released ids can be equal fail the full sync, and the index keeps the documents it has.

A connector with deconflicted ids that has never completed a full sync fails incremental syncs the same way: the first sync has to be a full sync.

How the connector knows: a completed full sync with deconflicted ids stores `"deconflicted_ids": true` in `sync_cursor` and in the checkpoint state of every table. An incremental sync compares the value in `sync_cursor` with the setting, a streaming sync the value in the state of the tables it streams.

What a full sync does not repair:

- Documents of a table it keeps because it can't read it: a table the user lost its privileges on, or one that lost its primary key ([CHECKPOINTS.md](../CHECKPOINTS.md#full-sync)). They keep their old ids until a full sync reads the table again. An incremental sync that reads the table before that indexes its rows a second time.
- A full sync that fails or is canceled after the change leaves the documents it wrote. Run it again. If the setting is changed back instead, incremental and streaming syncs continue and those documents stay until a full sync completes.
- Everything outside the connector that refers to `_id`: applications that store document ids, curations and pinned documents, click analytics keyed by id, documents updated by other writers.

## The check

With released ids a sync that could lose rows does not run. Before a full, incremental or streaming sync reads anything, the connector compares the ids of the tables it syncs ([`check_document_ids`](../../app/connectors_service/connectors/sources/shared/database/generic_database.py)). An id is a list of parts separated by `_`. Two tables can collide when their lists can be equal part by part:

- a part of a name equals the same part of the other name, or
- a part of a name is a value the key column in that position of the other table can have, or
- two key columns in the same position can have a value with the same text.

What a key column can hold is taken from its type. A table name part `role` can't be the value of an `integer` or `uuid` column, a part of 12 characters can't be the value of a `varchar(10)`, an `integer` and a `uuid` never print the same. PostgreSQL knows integers, numbers, booleans, uuids, date and time types and character types with a length. The other connectors tell numbers from everything else. A type the check does not know can hold anything.

The sync fails with `DocumentIdCollisionError`, which names both tables and an id both can produce:

```
Rows of different tables can get the same document id: table 'user' and table 'user_role' (both can produce
'db_public_user_role_1'). The id is the table name and the primary key values joined by '_', and one document
would replace the other, so nothing is synced. Rename one table of each pair, sync them with separate
connectors into separate indices, or turn on 'Deconflicted document ids'.
```

Turning the setting on has the cost described under [Changing it](#changing-it).

With advanced sync rules the check compares the queries: one on the tables `a` and `b` against one on the table `a_b`. Queries on the same tables share ids, with both settings.

What the check costs: one catalog query in PostgreSQL, and in the other connectors one per table whose name continues the name of another table.

What it does not cover:

- **It refuses on possibility.** `user (role text, id integer)` next to `user_role (id integer)` fails although no row has the role `'role'` today. A row that gets it later would be lost without a word, which is what the check exists to prevent. A multi-tenant schema with keys such as `(tenant text, id)` next to tables named `<table>_<something>` with a one-column key will hit this.
- **Two connectors that write to one index** are not compared with each other. Neither are databases or schemas of different connectors, such as database `a` with schema `b_c` and database `a_b` with schema `c`.
- **Tables that are not synced together.** A table that is added to the selection later is checked by the first sync that reads it.

## Tests

- Unit tests run every source through the job runner with tables and an index in memory: the released ids of connectors that exist, deconflicted ids in full, incremental and streaming syncs, a changed setting in both directions, and the value a connector gets when the service prepares it. They are in `tests/sources/test_sql_checkpointing.py` (MySQL, SQL Server, Oracle), `test_postgresql_checkpointing.py`, `test_postgresql_streaming.py`, `test_mysql_streaming.py`, `test_mssql_cdc.py` and `tests/protocol/test_deconflicted_ids_default.py`.
- `s15.py` of the [PostgreSQL harness](../../app/connectors_service/tests/sources/fixtures/postgresql/hardening/README.md) runs the same against PostgreSQL 17, Elasticsearch 8.19.14 and the service. The results are in [postgresql-test-report.md](postgresql-test-report.md#after-round-two-document-ids).
- MySQL, SQL Server and Oracle did not run against a database.
