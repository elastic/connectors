# MongoDB streaming syncs

The MongoDB connector can keep an index in step with a collection through a [streaming sync](../STREAMING.md) on a change stream. This page describes how it works, what the server has to provide, how it fails and what it does not do. The tests behind these statements are in the [test report](mongodb-test-report.md).

Streaming is a proof of concept. Read [Limits](#limits) before relying on it.

## How it works

One connector syncs one collection. The stream is named `<database>.<collection>`.

The connector talks to MongoDB with the asynchronous client of PyMongo (`pymongo.AsyncMongoClient`), called the driver on this page. One client serves a job and is closed when the job ends. Every read of a full sync and of a change stream, including the command that opens the stream, has a time limit of 2 minutes.

### Full sync

1. The connector opens a causally consistent session and sends `ping`. The `operationTime` of the answer is the start position.
2. It reads the collection in `_id` order through the `_id` index, in chunks of 1000 documents, and writes every document. Each chunk is one `find` that starts after the last `_id` and is read in one answer of the server, at most 16 MB. After each chunk it yields a [checkpoint](../CHECKPOINTS.md) with the last `_id`, the start position and the number of documents read.
3. When the read ends it deletes the documents of the index it did not read, except documents without `_sync_snapshot` ([CHECKPOINTS.md](../CHECKPOINTS.md#deleting-documents)), and yields the position of the stream with its final checkpoint. It stays in the cursor of the connector, and the next claim of the streaming job of the connector, `<connector id>-streaming`, takes it as `streams.<stream>.start_position.state` and clears `position`.

The position is taken before the read, so every change the read can have missed is at or after it. With a read preference that allows secondaries, the session makes a secondary that is behind wait until it has the start position.

What happens to the changes made while the read runs depends on whether streaming is in use:

| Streaming | Changes during the full sync | Start position |
| --- | --- | --- |
| In use: the stream is selected with the sync mode `streaming`, the streaming job has a position, or the last full sync was of this kind and left a resume token | The full sync reads the change stream itself, see [Change stream during a full sync](#change-stream-during-a-full-sync) | `{"resume_token": {...}}`, where the full sync stopped reading the stream |
| Not known to be in use | Not read. A streaming sync that is started later repeats them from the start position | `{"cluster_time": [seconds, increment]}`, the start position |

#### Change stream during a full sync

The full sync opens the change stream at the start position, in the session of the read, and takes turns: one chunk of the collection, then the changes the stream has at that moment, then the checkpoint, which also holds the resume token.

- A change is applied like in a streaming sync: `insert`, `update` and `replace` index the document as it is now, `delete` deletes it.
- A change is only read from the stream when every chunk that was read before it is already handed to Elasticsearch, and a chunk is only requested when the changes before it are. Operations on one id are applied in the order they were handed over, so a change never ends up under an older copy of its document.
- The read of the next chunk waits, through the session, for a secondary that does not have the last change of the stream yet.
- After a chunk the stream gets three times as long as the chunk took, at least half a second. When more changes arrive than that, the stream falls behind the read. It does not hold the read up.
- When the read ends, the stream is read until it passed the time of the last chunk, for at most 60 seconds. The index then holds every write the read saw and every change before it. After 60 seconds the sync logs a warning and completes, and the streaming sync applies the rest.
- The sweep at the end only deletes documents that neither the read nor a change wrote.

The oplog only has to keep the changes since the last saved position: `elasticsearch.bulk.checkpoint.interval` seconds (30) while the sync runs, and the time between two attempts of an interrupted sync. The duration of the full sync does not matter. Streaming continues from the token the full sync left and repeats nothing.

This ends the sync, without deleting anything, and makes the next full sync start from the beginning:

- The saved token left the oplog while the sync was interrupted (`ChangeStreamHistoryLost`).
- The collection was dropped or renamed, or its database dropped, while the sync ran.

A change stream that fails for another reason (an election, a restart) is opened again after its last change at the next chunk, for up to 5 minutes. A user without `changeStream` fails such a full sync at once with the missing action.

#### Resuming

A full sync that was interrupted is continued by the next full sync, if the configuration, sync rules and pipeline did not change:

- It reads on after the saved `_id`. The position is saved every `elasticsearch.bulk.checkpoint.interval` seconds (30) or 50,000 documents, checked every 5 seconds. What was written after the last save is read twice: up to 69,000 documents in the tests, whatever the size of the collection. A clean stop saves the position first.
- The start position stays the one of the first attempt. A change stream from there has every change that any of the attempts missed, also in the part an earlier attempt read. A full sync that reads the change stream continues it after the saved token and applies what changed in between, also to the part an earlier attempt read.
- Documents are deleted once, when the read reached the end. Until then nothing is deleted, whatever interrupted the sync.
- A sync that was interrupted after its read ended only deletes.

A chunk whose read loses its server (election, restart) is read again, for up to 5 minutes. Then the sync fails and the next one continues from the saved `_id`. No cursor stays open between two chunks, so a read that is held up for hours, for example by Elasticsearch, has no cursor the server could remove.

The saved `_id` is [canonical Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/), so it comes back with the BSON type of every value. Every chunk starts with `min` on the hinted `_id` index. An index bound follows the BSON comparison order over all types: a collection with numbers, strings, embedded documents, ObjectIds and dates as `_id` is continued at any point, also between two types. `$gt` would only compare within the type of the saved value.

What is resumed:

| Read | Resumed |
| --- | --- |
| Collection, also sharded through `mongos`, with a default collation, clustered or capped | Yes |
| Advanced rule `find` without `filter`, `skip` and `limit`, for example with a `projection` that keeps `_id` | Yes |
| Advanced rule `find` with a `filter`, `skip` or `limit` | No, it starts again. Reading in `_id` order would replace the plan of the query with a scan of the whole `_id` index |
| Advanced rule `aggregate` | No, it starts again. The `_id` of its results need not be unique or ordered |
| View, time series collection | No, it starts again. They have no `_id` index |

#### Read order

Reading along the `_id` index costs one index lookup per document. With everything in the cache of the server the read takes 2% of a full sync, in any order.

For ObjectIds and other ids that grow with time the order of the index is the order the documents were written in, which is how they lie in the files. For random ids (UUIDs, hashes, random strings) it is a random order in the files:

| Collection with random ids | Read along `_id` |
| --- | --- |
| Data and `_id` index fit into the WiredTiger cache | As fast as any other read |
| They fit into the memory of the machine, the cache is smaller | 12,000 to 18,000 documents per second in the test, enough for a full sync. The cache is turned over the whole time, which other clients of the server notice |
| They do not fit into memory | One read from disk per document: about 200 documents per second in the test, 650 to 970 times slower than reading the files front to back. A full sync of 1,500,000 documents ran at 221 to 712 documents per second this way and at 3,400 to 3,800 with `read_order: natural` |

For the last case the connector has the setting **Full sync read order** (`read_order`):

| `read_order` | Full sync |
| --- | --- |
| `_id` (default) | As described above: in chunks along the `_id` index, resumable, and reading the change stream when streaming is in use |
| `natural` | Reads the collection as it is stored, with one cursor. Nothing marks a place in that order, so the sync saves no progress: an interrupted sync starts again from the first document, also when the cursor is lost to an election, a restart or the 10 minutes a cursor may stay idle. It does not read the change stream and stores the time it started at, so the oplog has to cover the sync for streaming to continue, see [Oplog window](#oplog-window). A scan in natural order returns every document that exists throughout the scan once |

Other ways out of the slow case: give the server memory for the collection and its `_id` index, or read from a secondary (`readPreference=secondary` in the host), which moves the load off the primary and not away.

#### Position

A full sync stores no position, which means streaming can't start, when:

- the server is not a replica set member or `mongos`,
- the collection is a view, a time series collection, a `system.` collection or in the `admin`, `config` or `local` database,
- advanced sync rules are active. The change stream has every change of the collection and can't continue a snapshot of what a rule selects,
- the setting **Document ids with the BSON type** is off, see [Document ids](#document-ids),
- streaming is not in use and the start position left the oplog before the sync ended, see [Oplog window](#oplog-window).

### Oplog window

A full sync that reads the change stream itself needs an oplog that covers the time between two saved positions, see [Change stream during a full sync](#change-stream-during-a-full-sync). To start streaming on a large collection, select the stream with the sync mode `streaming` before the first full sync.

The rest of this section is about full syncs of connectors that are not known to stream. A streaming sync that is started after such a full sync continues from its start position, so the oplog has to keep that position until the full sync, all its attempts and the time between them are over and the stream has started.

The full sync checks this when it starts, once a minute and when it ends:

- It reads the first and the last entry of `local.oplog.rs`. Their distance is the window. At the start it logs the window and how long ago the sync started.
- From the documents read and `estimatedDocumentCount` it estimates how long the read still takes. If start to estimated end is more than 80% of the window it logs a warning with the window, the progress and the size the oplog should have. The warning is repeated every 10 minutes.
- An oplog that still begins with the initiation of the replica set has not removed anything yet. Its window is unknown and nothing is estimated.
- When the first entry is newer than the start position, the server is asked whether a change stream can start there (an `aggregate` with `$changeStream` and a time limit of 5 seconds). Without access to the oplog, which is always the case through `mongos`, this question is asked every 5 minutes and when the sync ends, and nothing is estimated.

When the position is gone the sync logs a warning, reads on, deletes what it did not read and stores no position. Full syncs of connectors that don't stream work as before. A streaming sync then needs another full sync: select the stream with the sync mode `streaming` first, or make the oplog cover the duration of a full sync with [`replSetResizeOplog`](https://www.mongodb.com/docs/manual/reference/command/replSetResizeOplog/), by size or with `minRetentionHours`.

### Streaming sync

The connector opens `watch` on the collection with `fullDocument: "updateLookup"`. It starts after the resume token in `position` of the streaming job. Without a position, which is the case after a full sync, it starts where the full sync left the stream: after its resume token or at its cluster time.

| Change event | Operation |
| --- | --- |
| `insert`, `update`, `replace` | Index the document as it is now |
| `update` of a document that was deleted since | Nothing, its `delete` event follows |
| `delete` | Delete by `_id` |
| `drop`, `rename`, `dropDatabase`, `invalidate` | The job fails and the position is cleared, see [Failure modes](#failure-modes) |
| Anything else | Ignored |

The stream only asks for `operationType`, `documentKey` and `fullDocument`. With the changed fields left out, an update of a document near the 16 MB limit still fits into one event.

A position with the resume token, `{"resume_token": {...}}`, follows every 500 changes, every poll that emptied the stream and every 2 seconds on an idle collection. The token of an idle stream still advances, so an idle connector does not fall out of the oplog. The position is saved to `position` on the streaming job at most every `elasticsearch.bulk.checkpoint.interval` seconds (30) and when the job stops. The connector document is not written.

The stream applied about 5,500 changes per second on the test machine. When changes arrive faster it falls behind and catches up later, the memory of the service does not grow.

Operations are sent to Elasticsearch when a position follows them. On a replica set a change is searchable about 0.5 seconds after the write plus the refresh interval of the index. On a sharded cluster `mongos` only releases an event once every shard has moved past its time, which takes up to 10 seconds on a quiet shard.

Delivery is at least once. After a crash the changes since the last saved position are applied again. This is harmless: writes replace the document, operations on one id are applied in order and deleting a missing document is not an error.

### Streaming and full syncs

They take turns on one connector, see [Streaming and full syncs](../STREAMING.md#streaming-and-full-syncs). The streaming job is suspended while a full sync waits or runs and continues from the start position the full sync left. That full sync read the change stream itself, so the streaming job continues where the full sync stopped reading it.

Schedule full syncs next to streaming. A full sync repairs what the stream can't see (see [Limits](#limits)) and is the only way back after a lost position.

## Server requirements

- A replica set or a sharded cluster. Tested with MongoDB 6.0, 7.0 and 8.0, each as replica set and as sharded cluster.
- An oplog that covers the longest time the stream can be away: a service outage, the time between two attempts of an interrupted full sync, and the 5 minutes a failing change stream is retried. See [Oplog window](#oplog-window).
- For sharded clusters connect to `mongos`. Every shard has to be reachable for full and streaming syncs.
- TLS: `ssl_enabled` with the certificate authority in `ssl_ca` for a private CA. A `mongodb+srv://` host works, `ssl_enabled` decides about TLS for it too. The certificate authority is kept in a temporary file while the client is open, because the driver reads it again when it resolves a `mongodb+srv://` host, and is removed when the client is closed.
- Client certificates (x.509) have no configuration field. They work through the options of the host, with the key file on the machine of the connector service and user and password left empty: `mongodb://host/?authMechanism=MONGODB-X509&authSource=%24external&tlsCertificateKeyFile=/path/client.pem`.

### Privileges

| Sync | Actions | Built-in role with them |
| --- | --- | --- |
| Full sync | `find` on the collection | `read` on the database |
| Streaming sync | `find` and `changeStream` on the collection | `read` on the database |
| Oplog estimate of a full sync, optional | `find` on `local.oplog.rs` | `read` on `local` |

```js
db.getSiblingDB("admin").createRole({
  role: "connectorSync",
  privileges: [
    { resource: { db: "shop", collection: "orders" }, actions: ["find", "changeStream"] },
    { resource: { db: "local", collection: "oplog.rs" }, actions: ["find"] },
  ],
  roles: [],
});
```

`listCollections` is not needed. A user without `changeStream` can run full syncs, they store a position, and a streaming sync fails at once with the missing action. A missing or revoked privilege, a wrong password and a certificate that can't be verified fail the sync or the connector's validation. None of them deletes a document.

## What is indexed

### Document ids

The setting **Document ids with the BSON type** (`typed_document_ids`) selects how the Elasticsearch `_id` is made from the MongoDB `_id`.

| `typed_document_ids` | Ids | Streaming |
| --- | --- | --- |
| On, the default for new connectors | Typed ids, see below. Two documents of a collection never get the same Elasticsearch `_id` | Yes |
| Off, set on every connector that existed before this setting | [Released ids](#released-ids): the text of the `_id`, as in earlier versions | No |

#### Typed ids

Two documents of a collection never get the same Elasticsearch `_id`. The two exceptions are in [Limits](#limits), both are logged.

| `_id` in MongoDB | Elasticsearch `_id` | Example |
| --- | --- | --- |
| ObjectId | Its 24 hex characters | `65f0c0ffee0000000000abcd` |
| String | The string | `order-17`, `123`, `user:5` |
| String that reads like another id: 24 lowercase hex characters, the empty string, or starting with one of the prefixes below | `string:` and the string | `string:65f0c0ffee0000000000abcd`, `string:`, `string:int:1`, `string:hash:x` |
| 32 and 64 bit integer | `int:` and the digits | `int:1` |
| Double | `double:` and its shortest text | `double:1.5` |
| Decimal128 | `decimal:` and its text | `decimal:1.50` |
| Boolean | `bool:true`, `bool:false` | |
| Null | `null:` | |
| Date | `date:` and the milliseconds since 1970, whatever `datetime_conversion` is | `date:1577836800000` |
| UUID (binary subtype 4) | `uuid:` and its text | `uuid:12345678-1234-5678-1234-567812345678` |
| Embedded document | `object:` and its canonical Extended JSON, fields in their order | `object:{"tenant":{"$numberInt":"7"},"key":"k1"}` |
| Other binary, timestamp, MinKey, MaxKey, JavaScript | `binData:`, `timestamp:`, `minKey:`, `maxKey:`, `javascript:` and the canonical Extended JSON | `timestamp:{"$timestamp":{"t":5,"i":1}}` |
| Any of the above that is longer than 512 bytes, the most Elasticsearch takes | `hash:` and the SHA-256 of that id as 64 hex characters | `hash:9f86d0…` |

The reserved prefixes are `string`, `int`, `long`, `double`, `decimal`, `bool`, `null`, `date`, `uuid`, `objectId`, `symbol`, `undefined`, `object`, `array`, `binData`, `timestamp`, `regex`, `javascript`, `minKey`, `maxKey`, `dbPointer`, `bson` and `hash`, each followed by a colon.

The connector hashes an id that is too long itself, on every path: a full sync, the change stream of a full sync and a streaming sync build the id from the `_id` alone, a delete event included. A string `_id` can't equal a hashed id, because a string that starts with `hash:` gets `string:` in front. Two different ids over 512 bytes only share a document if their SHA-256 is equal.

Numbers that are equal are one `_id` for MongoDB (`1`, `1.0` and `NumberLong(1)` can't exist together), so the type in the id never separates two documents of a collection. A document that is replaced by one with the other number type gets the other id, through a delete and an insert.

#### Released ids

With the setting off the ids are the ones of the versions before it, byte for byte: the text of the value.

| `_id` | Elasticsearch `_id` |
| --- | --- |
| ObjectId | Its 24 hex characters |
| String | The string |
| Number | Its text: `1`, `1.5`, `1.0` |
| Decimal128 | Its text: `2.50` |
| Date | ISO 8601 text, `2020-01-01T00:00:00`. With `datetime_conversion` `DATETIME_MS`, and for dates outside the years 1 to 9999 with `DATETIME_AUTO`, the milliseconds |
| UUID | Its text |
| Other binary | Base64 text |
| Timestamp | ISO 8601 text |
| Boolean `true` | `True` |
| Embedded document | Its Python text: `{'tenant': 7, 'key': 'k1'}` |
| MinKey, MaxKey | `MinKey()`, `MaxKey()` |
| Longer than 512 bytes | The MD5 of the text as 32 hex characters |
| `0`, `0.0`, `false`, `null`, `""`, an empty embedded document, a legacy UUID | Never indexed |

Documents whose ids have the same text share one Elasticsearch document, and the one that is read last wins: `1` and `"1"`, an ObjectId and its hex string, a date and its ISO text, a UUID and its text, a string over 512 bytes and the string of its MD5.

Full syncs work as in earlier versions. Streaming is refused, for every collection: a stream that deletes `1` would delete the document of `"1"`, and ruling that out for a collection means knowing the type and the length of every `_id` it has and will get. With the setting off:

- a full sync stores no position and never reads the change stream,
- the streaming job is not started and writes nothing: without a position no stream has a snapshot, so the job waits as `pending`, and the scheduler puts "streaming needs the setting 'Document ids with the BSON type', which is off" into its `error` field, its events and the log,
- the catalog offers the stream with the sync mode `full` only.

#### New and existing connectors

| Connector | `typed_document_ids` |
| --- | --- |
| Created after the upgrade, in Kibana or with `PUT _connector`: its configuration is empty until the service fills it in | On |
| Created with the connector CLI of this version | On, the CLI asks for it |
| Has a configuration without this field when the service first sees it: every connector that was configured by an earlier version, whether it ever synced or not | Off |
| Created through the API with a configuration that leaves the field out | Off. The service can't tell it from the previous case. Send the field, or turn it on before the first sync |
| A sync job that was created before the service added the field to its connector | Runs with it off |

The service only writes the field where it is missing and never changes a stored value. A connector that was created by an earlier version and whose configuration is still empty, because no service ever saw it, counts as new: it never synced.

The rule is the one of the SQL connectors for `deconflicted_ids`: a source lists the value of such a field for connectors that exist in `existing_connector_values()`, and the service uses it when it adds a missing field. See [document-ids.md](document-ids.md).

#### Changing the setting

Changing the setting changes the Elasticsearch `_id` of every document whose `_id` is not an ObjectId or a plain string. The change is a changed configuration: a running job ends, an interrupted full sync starts again from the first document.

Off to on:

- Streaming stays off until a full sync with the setting on completed, because no position is stored. A streaming job before that fails with "Run a full sync" and writes nothing.
- The full sync writes every document with a changed id under its new id. The documents with the old ids are deleted when the whole collection was read, if a full sync of this version wrote them. Until then both copies are in the index, searches return those documents twice, and no document is missing. Documents a released version wrote have no `_sync_snapshot` and are never deleted by a full sync: run one full sync with the setting off before turning it on, which writes every document with the field, or delete the old ids by hand afterwards. The sync logs how many documents have no `_sync_snapshot`.
- A full sync that fails or whose worker is killed deletes nothing. The next full sync continues it and deletes the old ids when it ends.
- Every document of the index that the sync did not write and that has `_sync_snapshot` is deleted. Documents without the field are kept: those of a released version, and documents another writer put into the index.
- Documents with the `_id` `0`, `false`, `null` or `""` are indexed for the first time.
- One exception to "no document is missing": a string `_id` that reads like the new id of another document of the collection, for example the string `int:1` next to the number 1. The number takes over the Elasticsearch document `int:1` when it is read, and the string is written as `string:int:1` when the read reaches the strings. In between the string document is not in the index.

| `_id` | Id after turning the setting on |
| --- | --- |
| ObjectId | Unchanged |
| String | Unchanged, except strings of 24 lowercase hex characters, the empty string and strings that start with a reserved prefix and a colon (`int:`, `date:`, `string:` ...), which get `string:` in front, and strings over 512 bytes, whose MD5 becomes `hash:` and a SHA-256 |
| Number, boolean, date, UUID, binary, Decimal128, timestamp, embedded document | Changed to the prefixed form: `1` becomes `int:1`, `2020-01-01T00:00:00` becomes `date:1577836800000` |
| `0`, `false`, `null`, `""` | New. They were never indexed |

On to off:

- The streaming job is suspended because the configuration changed, its position is cleared and its stream goes back to `snapshot: pending`. It then waits as `pending` with the message above in `error`.
- The next full sync writes every document under its released id, deletes the documents with the typed ids when it ends and stores no position. Documents whose released ids are equal end up as one document, and the documents that are never indexed with released ids are deleted.
- Turning it on again is "off to on".

#### Upgrading

Release note:

> **MongoDB connector: new setting "Document ids with the BSON type".** The Elasticsearch `_id` of a MongoDB document was the text of its `_id`, so `1` and `"1"`, an ObjectId and its hex string, or a date and its ISO text shared one Elasticsearch document, deleting one deleted the other, and documents with the `_id` `0`, `false`, `null` or `""` were never indexed. With the new setting the id carries the BSON type: the number 1 is `int:1`, a date is `date:<milliseconds>`, a UUID is `uuid:<text>`, an embedded document is `object:<Extended JSON>`. ObjectIds and plain strings keep their ids. The setting is on for new connectors and off for connectors that exist: their ids do not change. Streaming syncs need the setting on. Turning it on for a connector with data changes the ids of the documents whose `_id` is not an ObjectId or a plain string: run a full sync, it writes them under the new ids and deletes the copies with the old ids when it ends. Until it ends searches return those documents twice. Anything that addresses documents by their Elasticsearch `_id` has to use the new ids.

What the upgrade does to a connector that exists:

- The service adds `typed_document_ids` with the value off and `read_order` with its default when it first sees the connector. The ids stay, and a full sync rewrites every document under the id it had. One thing changes: a full sync only deletes documents that have `_sync_snapshot`, which a sync of this version writes. A document a released version wrote and whose MongoDB document is gone before the first full sync of this version stays in the index. That sync logs how many such documents there are, delete them with a query on `must_not: exists: _sync_snapshot` once it completed.
- A sync job that was created before that runs with the setting off and the default read order. A full sync that was interrupted before that starts again from the first document, because the new settings count as a changed configuration.
- The sync cursor of a connector from before this version has no `checkpoint` key and needs no migration.

### Values

| BSON value | Indexed as |
| --- | --- |
| ObjectId | Text |
| Date | ISO 8601 text. Outside the years 1 to 9999 see below |
| Timestamp | ISO 8601 text |
| Decimal128 | Number, `null` for NaN, Infinity and values beyond a double |
| Double NaN and Infinity | `null` |
| Binary subtype 4 (UUID) | UUID text |
| Binary subtype 3 (legacy UUID) | `null`, with a warning |
| Other binary | Base64 text |
| Regular expression | Its pattern |
| MinKey, MaxKey | `null` |
| DBRef | Object with `$ref`, `$id`, `$db` |
| JavaScript code | Text |
| String that is no UTF-8 | The invalid bytes become U+FFFD |

A date outside the years 1 to 9999 never fails a sync. `datetime_conversion` decides how it is indexed:

| `datetime_conversion` | Out-of-range date | Other dates |
| --- | --- | --- |
| `DATETIME` (default) | `0001-01-01T00:00:00` or `9999-12-31T23:59:59.999000`, with a warning that names the document, for the first 100 documents of a job | ISO 8601 text |
| `DATETIME_CLAMP` | The same without the warning | ISO 8601 text |
| `DATETIME_AUTO` | Epoch milliseconds as a number | ISO 8601 text |
| `DATETIME_MS` | Epoch milliseconds as a number | Epoch milliseconds as a number |

With `DATETIME_AUTO` a field holds text in most documents and a number in a few. If the first document that is indexed has the number, Elasticsearch maps the field as `long` and rejects the documents with text. Map such fields as `date` before the first sync, or keep the default.

## Failure modes

| Event | What happens |
| --- | --- |
| Service stops (SIGINT, SIGTERM) | The job is suspended with its positions saved. The next service start continues it. |
| Service is killed | The job stays `in_progress`. A service takes it over 60 seconds after its last report and continues from the saved position. |
| Two service instances | One of them claims a job. A frozen worker that wakes up after its job was taken over stops without writing documents, positions or job state, see [operations.md](operations.md#write-path-fencing). |
| Primary steps down, is killed or frozen | The driver and the connector open the stream again where it stopped. No job failed in 28 runs. |
| A shard or `mongos` is down | The stream is opened again with a growing pause for up to 5 minutes, then the job fails. A full sync fails and deletes nothing. |
| A full sync is requested while the source waits for its server | The streaming job is suspended after 30 seconds without a checkpoint, at its last acknowledged position. |
| Elasticsearch answers 429, drops answers or is slow | Requests and single documents are retried. The stream waits, memory stays flat. |
| Elasticsearch answers 5xx for longer than the retries of a bulk request last | The streaming job fails with the answer of Elasticsearch, its position stays before the operations that were not applied, and the scheduler starts it again with its delay. A full sync fails and the next one continues it. In the test with 503 for 136 seconds the index was equal to the collection 7 seconds after the writes ended. |
| Elasticsearch is unreachable for more than 60 seconds | The job can't report. Another service takes it over like the job of a dead worker and continues from the saved position, and the worker that ran it stops. The service that still runs the job does not take it over itself. |
| A full sync fails or its worker dies | Nothing is deleted and the stored position stays valid. The suspended streaming job continues. The next full sync continues after the last saved `_id`. |
| MongoDB restarts or elects a primary during a full sync | The read continues after the last document for up to 5 minutes, then the sync fails. A connection that the driver opened while the server was starting supports no sessions, the read then continues with a new client. |
| MongoDB is restarting when a full sync starts | The sync fails at its first command, which is not retried. Nothing is deleted, the next full sync runs or continues. |
| The connection to MongoDB stops carrying data in both directions (a firewall that drops packets) | The driver notices after about a minute. The stream is opened again and the chunk read again for up to 5 minutes, then the job fails. Nothing is deleted, the next attempt continues. |
| Only the requests of the connector no longer arrive | A read gives up after 2 minutes, then the same retries. |
| The server certificate expires, or is replaced by one of another CA | Jobs go on with the connections they have. A job that opens a connection fails with the TLS error: a full sync at its start, a streaming job after its 5 minutes of retries. Nothing is deleted. A new `ssl_ca` is a changed configuration: the streaming job ends and the next one uses it. A certificate of the same CA that is rotated in is picked up without a failed job. |
| A cursor or a session of the connector is removed by the server (idle timeout, `killCursors`, `killAllSessions`) | A full sync has no cursor open between two chunks and continues. A change stream is opened again after its last change. |
| The start position of a full sync that does not read the change stream leaves the oplog | The full sync completes without a position. See [Oplog window](#oplog-window). |
| The saved token of a full sync that reads the change stream leaves the oplog while the sync is interrupted | The full sync fails, nothing is deleted, the next one starts from the beginning. |
| The collection is dropped or renamed while a full sync reads its change stream | The same. |
| The user lacks `find` or `changeStream`, or the role is revoked | The sync fails at once and names the action. Nothing is deleted. A streaming job is started again with the delay below and continues when the privilege is back. |
| Elasticsearch rejects a document (mapping conflict, depth, field limit) | The document is skipped and recorded on the job, the previous copy stays. The job fails when more than 1000 operations were rejected within 5 minutes and they are more than 15% of its operations in that time, see [operations.md](operations.md#rejected-documents). |
| Collection dropped or renamed, database dropped | The job fails with "Run a full sync", `position` is cleared and the stream goes back to `snapshot: pending`. The next completed full sync takes a new snapshot. |
| Resume token no longer in the oplog | Same. |
| Sync rules, pipeline or the password change | The reader is suspended and continues from its position with the new settings, in a new generation of the job. |
| Another configuration field changes (host, database, collection and the others) | The same, and `position` is cleared: the stream waits for a full sync. |
| Streaming is turned off (`scheduling.streaming.enabled` cleared, or the job canceled) | The job ends as `canceled` and keeps its position until `release_at`, 24 hours by default. Turned on again before that, it continues from the resume token if the oplog still has it. See [Turning streaming off](../STREAMING.md#turning-streaming-off). |
| Advanced sync rules are added | The reader restarts, fails with "Run a full sync" and the position is cleared. Streaming stays off until a full sync without advanced rules. |
| A date outside the years 1 to 9999, a string that is no UTF-8 | The document is indexed, see [Values](#values). |

A failed streaming job ends as `error`, and the scheduler starts the same job again at `restart.next_attempt_at`: 15 seconds after the failure, doubled for every failure in a row, up to 15 minutes. The delay is on the job document. A job that ran for 15 minutes counts from zero again. A job whose stream waits for a snapshot is not started before a full sync ran.

## Limits

Data:

- With the setting **Document ids with the BSON type** off, documents whose `_id` values have the same text share one Elasticsearch document, a string `_id` over 512 bytes shares one with the string of its MD5, and documents with the `_id` `0`, `false`, `null` or `""` are not indexed, see [Released ids](#released-ids). This is the behavior of earlier versions.
- Embedded documents used as `_id` with the same fields in another order are different ids in MongoDB and in the index.
- With a legacy `uuidRepresentation` in the connection string the driver hands out legacy UUIDs (binary subtype 3) as UUIDs. A legacy UUID and a UUID with the same value then share an id, and a full sync logs a warning about the option. Without the option they differ.
- A string `_id` that is no UTF-8 is read with U+FFFD in place of the invalid bytes, for its Elasticsearch id and for the position a full sync continues from. Two such ids can collide, and a full sync that is interrupted exactly at such a document can continue at the wrong place. The first 10 such ids of a job are logged as warnings.
- Without streaming, a document that changes after a full sync read it is corrected by the next full sync, as before. An interrupted full sync makes that time longer: the part it read before the interruption is not read again.
- A full sync reads with majority read concern: the first read, every chunk of a continued one, advanced rule queries, and reads from a secondary. The connection string cannot weaken it. The read waits while the primary has no majority and never returns a write that a failover rolls back, which no change event would correct. A standalone server accepts majority read concern (checked on 6.0, 7.0 and 8.0). A server that refuses it (code 148) fails the full sync with a message that says so, and there is no fallback to `local`. Streaming syncs only see majority-committed changes.
- A collection that is dropped and created again while a full sync is interrupted is continued at the saved `_id`. With streaming the drop ends the stream and the next full sync repairs the index, without streaming the full sync after the next does.
- The top-level fields `id`, `_timestamp`, `_sync_stream` and `_sync_snapshot` of a document are overwritten by the framework. A `_timestamp` that is not a date makes Elasticsearch reject the document.
- Elasticsearch rejects documents with an empty field name, with top-level fields named like metadata fields (`_id`, `_index`, `_source`, `_routing`), with more than 20 levels of nesting, with a field that is a value in one document and an object in another, and beyond the field limit of the index. They are counted in `bulk_item_responses.result_errors` and logged. Nothing retries them.
- Text documents over `elasticsearch.bulk.max_text_document_size` (3 MiB) are dropped.
- Legacy UUIDs (binary subtype 3) are indexed as `null`.

Streaming:

- One collection per connector.
- Streaming needs the setting **Document ids with the BSON type**. Connectors from before that setting have it off and have to change their ids first, see [Changing the setting](#changing-the-setting).
- When the setting is turned off and on again and no full sync completed in between, and no streaming job ran while it was off, the stored position stays and streaming continues from it. Copies under released ids that an interrupted full sync wrote in between stay in the index until the next full sync.
- Views, time series collections, `system.` collections and the collections of the `admin`, `config` and `local` databases can't be streamed: MongoDB opens no change stream on them. Discovery offers them the sync mode full only, their full sync stores no position, and the streaming job of such a connector waits as `pending` and is never started. Capped collections can, MongoDB 6.0 and later report the documents the cap removes.
- Advanced sync rules can't be combined with streaming.
- A basic rule change applies to changes from then on. Documents that are already indexed keep their state until the next full sync.
- `updateLookup` reads the document when the event is processed. Intermediate versions are never indexed.
- A full sync only reads the change stream when it knows that streaming is in use. The first full sync of a connector whose stream is not selected with the sync mode `streaming` does not, and the oplog then has to cover that full sync, its interruptions and the replay after it. This is checked, see [Oplog window](#oplog-window). Through `mongos` and without access to the oplog there is no estimate, only the check whether the position is still there.
- A full sync that reads the change stream applies changes at the rate of a streaming sync, about 5,000 per second. On a collection that changes faster the stream falls behind while the sync runs, and falls out of an oplog that is shorter than the full sync.
- When such a full sync ends because its position was lost, a document that was deleted and inserted again can be missing from the index: the delete was applied and the insert was not read. The next full sync writes it.
- A full sync with a read preference of secondary waits without a time limit for a secondary that does not catch up.
- A full sync of a collection with random ids that does not fit into the memory of the server is slow in `_id` order, see [Read order](#read-order). With `read_order: natural` it is fast, not resumable, and needs an oplog that covers it.
- A bulk request of a worker that lost its job can bring a document back when it arrives more than `index.gc_deletes` after the new worker deleted that document. The job sets that to 30 minutes. Everything else such a worker still holds is not sent or rejected by Elasticsearch, see [operations.md](operations.md#what-remains).
- A document that Elasticsearch rejects is skipped and recorded on the job. It is missing or stale in the index until it changes again or a full sync runs, see [operations.md](operations.md#rejected-documents).
- The lag in `sync_health` is an upper bound. The time of the stream is that of the newest oplog entry the server scanned, which on an idle replica set is up to 10 seconds old.

Operation:

- Takeover after a crash takes `service.streaming_takeover_timeout` (60 seconds). A full sync whose worker was killed is failed after `service.idle_job_timeout` (5 minutes) plus the interval of the job cleanup, then the next full sync continues it. Streaming is paused that long.
- `scheduling.streaming.enabled` can only be set by writing to `.elastic-connectors`. Without selected streams it has to be set before the full sync that streaming starts from.
