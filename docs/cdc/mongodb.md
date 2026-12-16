# MongoDB streaming syncs

The MongoDB connector can keep an index in step with a collection through a [streaming sync](../STREAMING.md) on a change stream. This page describes how it works, what the server has to provide, how it fails and what it does not do. The tests behind these statements are in the [test report](mongodb-test-report.md).

Streaming is a proof of concept. Read [Limits](#limits) before relying on it.

## How it works

One connector syncs one collection. The stream is named `<database>.<collection>`.

### Full sync

1. The connector opens a causally consistent session and sends `ping`. The `operationTime` of the answer is the start position.
2. It reads the collection in `_id` order through the `_id` index and writes every document. Every 1000 documents it yields a [checkpoint](../CHECKPOINTS.md) with the last `_id`, the start position and the number of documents read.
3. When the read ends it deletes the documents of the index it did not read, and stores `{"cluster_time": [seconds, increment]}` as the position of the stream.

The position is taken before the read, so every change the read can have missed is at or after it. With a read preference that allows secondaries, the session makes a secondary that is behind wait until it has the start position.

#### Resuming

A full sync that was interrupted is continued by the next full sync, if the configuration, sync rules and pipeline did not change:

- It reads on after the saved `_id`. The position is saved every `elasticsearch.bulk.checkpoint.interval` seconds (30) or 50,000 documents, checked every 5 seconds. What was written after the last save is read twice: up to 69,000 documents in the tests, whatever the size of the collection. A clean stop saves the position first.
- The start position stays the one of the first attempt. A change stream from there has every change that any of the attempts missed, also in the part an earlier attempt read.
- Documents are deleted once, when the read reached the end. Until then nothing is deleted, whatever interrupted the sync.
- A sync that was interrupted after its read ended only deletes.

A read that loses its server or its cursor (election, restart, a cursor the server removed) continues after the last document it read, for up to 5 minutes. Then the sync fails and the next one continues from the saved `_id`.

The saved `_id` is [canonical Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/), so it comes back with the BSON type of every value. The read continues with `min` on the hinted `_id` index. An index bound follows the BSON comparison order over all types: a collection with numbers, strings, embedded documents, ObjectIds and dates as `_id` is continued at any point, also between two types. `$gt` would only compare within the type of the saved value.

What is resumed:

| Read | Resumed |
| --- | --- |
| Collection, also sharded through `mongos`, with a default collation, clustered or capped | Yes |
| Advanced rule `find` without `filter`, `skip` and `limit`, for example with a `projection` that keeps `_id` | Yes |
| Advanced rule `find` with a `filter`, `skip` or `limit` | No, it starts again. Reading in `_id` order would replace the plan of the query with a scan of the whole `_id` index |
| Advanced rule `aggregate` | No, it starts again. The `_id` of its results need not be unique or ordered |
| View, time series collection | No, it starts again. They have no `_id` index |

Reading along the `_id` index costs one index lookup per document. In the test a full sync of 2,000,000 small documents took 12% longer than the unordered read. For ObjectIds and other ids that grow with time this is the order the documents were written in. A collection with random ids that is much larger than the cache of the server is read slower than before.

#### Position

A full sync stores no position, which means streaming can't start, when:

- the server is not a replica set member or `mongos`,
- the collection is a view or a time series collection,
- advanced sync rules are active. The change stream has every change of the collection and can't continue a snapshot of what a rule selects,
- the start position left the oplog before the sync ended, see [Oplog window](#oplog-window).

### Oplog window

Streaming continues from the start position of the full sync, so the oplog has to keep that position until the full sync, all its attempts and the time between them are over and the stream has started.

The full sync checks this when it starts, once a minute and when it ends:

- It reads the first and the last entry of `local.oplog.rs`. Their distance is the window. At the start it logs the window and how long ago the sync started.
- From the documents read and `estimatedDocumentCount` it estimates how long the read still takes. If start to estimated end is more than 80% of the window it logs a warning with the window, the progress and the size the oplog should have. The warning is repeated every 10 minutes.
- An oplog that still begins with the initiation of the replica set has not removed anything yet. Its window is unknown and nothing is estimated.
- When the first entry is newer than the start position, the server is asked whether a change stream can start there (an `aggregate` with `$changeStream` and a time limit of 5 seconds). Without access to the oplog, which is always the case through `mongos`, this question is asked every 5 minutes and when the sync ends, and nothing is estimated.

When the position is gone:

| Streaming | Full sync |
| --- | --- |
| In use: the stream is selected with the sync mode `streaming`, or the last stored position was written by a streaming sync | Fails at once with what was lost and how to enlarge the oplog. Nothing is deleted. The unfinished snapshot is dropped, the next full sync starts from the beginning with a new position |
| Not known to be in use | Logs the warning, reads on, deletes what it did not read and stores no position. Full syncs of connectors that don't stream work as before |

To get a large collection started, make the oplog cover the duration of a full sync with [`replSetResizeOplog`](https://www.mongodb.com/docs/manual/reference/command/replSetResizeOplog/), by size or with `minRetentionHours`.

Not implemented: reading the change stream while the snapshot runs, which would shrink the window that is needed to the time between two reads of the stream. A full sync can only index, the framework has no delete operation in `get_docs`, and both the sweep at the end and the order of stream and snapshot writes on one document would have to be defined for it. It is the way to remove the constraint and belongs in the framework.

### Streaming sync

The connector opens `watch` on the collection with `fullDocument: "updateLookup"`, starting at the stored cluster time or after the stored resume token.

| Change event | Operation |
| --- | --- |
| `insert`, `update`, `replace` | Index the document as it is now |
| `update` of a document that was deleted since | Nothing, its `delete` event follows |
| `delete` | Delete by `_id` |
| `drop`, `rename`, `dropDatabase`, `invalidate` | The job fails and the position is removed, see [Failure modes](#failure-modes) |
| Anything else | Ignored |

The stream only asks for `operationType`, `documentKey` and `fullDocument`. With the changed fields left out, an update of a document near the 16 MB limit still fits into one event.

A checkpoint with the resume token follows every 500 changes, every poll that emptied the stream and every 2 seconds on an idle collection. The token of an idle stream still advances, so an idle connector does not fall out of the oplog. Positions are saved to the connector at most every `elasticsearch.bulk.checkpoint.interval` seconds (30) and when the job stops.

The stream applied about 5,500 changes per second on the test machine. When changes arrive faster it falls behind and catches up later, the memory of the service does not grow.

Operations are sent to Elasticsearch when a checkpoint follows them. On a replica set a change is searchable about 0.5 seconds after the write plus the refresh interval of the index. On a sharded cluster `mongos` only releases an event once every shard has moved past its time, which takes up to 10 seconds on a quiet shard.

Delivery is at least once. After a crash the changes since the last saved position are applied again. This is harmless: writes replace the document, operations on one id are applied in order and deleting a missing document is not an error.

### Streaming and full syncs

They take turns on one connector, see [Streaming and full syncs](../STREAMING.md#streaming-and-full-syncs). A streaming job is suspended while a full sync waits or runs and continues from the position the full sync stored. It replays every change made while the full sync ran.

Schedule full syncs next to streaming. A full sync repairs what the stream can't see (see [Limits](#limits)) and is the only way back after a lost position.

## Server requirements

- A replica set or a sharded cluster. Tested with MongoDB 6.0, 7.0 and 8.0.
- An oplog that covers the longest time the stream can be away: a full sync with its interruptions plus the replay after it, a service outage, and the 5 minutes a failing change stream is retried. See [Oplog window](#oplog-window).
- For sharded clusters connect to `mongos`. Every shard has to be reachable for full and streaming syncs.
- TLS: `ssl_enabled` with the certificate authority in `ssl_ca` for a private CA. A `mongodb+srv://` host works, `ssl_enabled` decides about TLS for it too.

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

Two documents of a collection never get the same Elasticsearch `_id`. The two exceptions are in [Limits](#limits), both are logged.

| `_id` in MongoDB | Elasticsearch `_id` | Example |
| --- | --- | --- |
| ObjectId | Its 24 hex characters | `65f0c0ffee0000000000abcd` |
| String | The string | `order-17`, `123`, `user:5` |
| String that reads like another id: 24 lowercase hex characters, the empty string, or starting with one of the prefixes below | `string:` and the string | `string:65f0c0ffee0000000000abcd`, `string:`, `string:int:1` |
| 32 and 64 bit integer | `int:` and the digits | `int:1` |
| Double | `double:` and its shortest text | `double:1.5` |
| Decimal128 | `decimal:` and its text | `decimal:1.50` |
| Boolean | `bool:true`, `bool:false` | |
| Null | `null:` | |
| Date | `date:` and the milliseconds since 1970, whatever `datetime_conversion` is | `date:1577836800000` |
| UUID (binary subtype 4) | `uuid:` and its text | `uuid:12345678-1234-5678-1234-567812345678` |
| Embedded document | `object:` and its canonical Extended JSON, fields in their order | `object:{"tenant":{"$numberInt":"7"},"key":"k1"}` |
| Other binary, timestamp, MinKey, MaxKey, JavaScript | `binData:`, `timestamp:`, `minKey:`, `maxKey:`, `javascript:` and the canonical Extended JSON | `timestamp:{"$timestamp":{"t":5,"i":1}}` |

The reserved prefixes are `string`, `int`, `long`, `double`, `decimal`, `bool`, `null`, `date`, `uuid`, `objectId`, `symbol`, `undefined`, `object`, `array`, `binData`, `timestamp`, `regex`, `javascript`, `minKey`, `maxKey`, `dbPointer` and `bson`, each followed by a colon. Ids over 512 bytes are hashed.

Numbers that are equal are one `_id` for MongoDB (`1`, `1.0` and `NumberLong(1)` can't exist together), so the type in the id never separates two documents of a collection. A document that is replaced by one with the other number type gets the other id, through a delete and an insert.

#### Upgrading

Ids from before this scheme were the text of the value: `1` for the number 1, `2020-01-01T00:00:00` for a date, `{'a': 1}` for an embedded document. `1` and `"1"`, an ObjectId and its hex string, a date and its text shared one Elasticsearch document, and deleting one deleted the other.

| `_id` | Id after the upgrade |
| --- | --- |
| ObjectId | Unchanged |
| String | Unchanged, except strings of 24 lowercase hex characters and strings that start with a reserved prefix and a colon, which get `string:` in front |
| Number, boolean, date, UUID, binary, Decimal128, timestamp, embedded document | Changed to the prefixed form |
| `0`, `false`, `null`, `""` | New. They were never indexed |

For a collection with changed ids the first full sync after the upgrade writes every such document under its new id and deletes the documents with the old ids when it ends. While it runs both copies are in the index, so searches return those documents twice. Anything that addresses documents by their Elasticsearch `_id` has to use the new ids. Collections with only ObjectIds and plain strings see no change. Run that full sync before streaming: a stream does not find the documents with the old ids.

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
| Elasticsearch is unreachable for more than 60 seconds | The job can't report. Another service takes it over like the job of a dead worker and continues from the saved position, and the worker that ran it stops. The service that still runs the job does not take it over itself. |
| A full sync fails or its worker dies | Nothing is deleted and the stored position stays valid. The suspended streaming job continues. The next full sync continues after the last saved `_id`. |
| MongoDB restarts or elects a primary during a full sync | The read continues after the last document for up to 5 minutes, then the sync fails. |
| The start position of a full sync leaves the oplog | The full sync fails at once when streaming is in use, otherwise it completes without a position. See [Oplog window](#oplog-window). |
| The user lacks `find` or `changeStream`, or the role is revoked | The sync fails at once and names the action. Nothing is deleted. A streaming job is started again with the delay below and continues when the privilege is back. |
| Elasticsearch rejects a document (mapping conflict, depth, field limit) | The document is skipped and counted, the previous copy stays. After 10 rejections in a row or 15% of the last 100 the job fails. |
| Collection dropped or renamed, database dropped | The job fails with "Run a full sync", the position is removed. The next completed full sync stores a new one. |
| Resume token no longer in the oplog | Same. |
| Configuration, sync rules or pipeline of the connector change | The job ends as `canceled`. The next job uses the new settings. |
| Advanced sync rules are added | The job ends, the next one removes the position. Streaming stays off until a full sync without advanced rules. |
| A date outside the years 1 to 9999, a string that is no UTF-8 | The document is indexed, see [Values](#values). |

A failed streaming job is only started again when `scheduling.streaming.enabled` is set on the connector. The scheduler waits 15 seconds after a failure, doubled for every failure in the last hour, up to 15 minutes. A job started on demand stays failed.

## Limits

Data:

- Embedded documents used as `_id` with the same fields in another order are different ids in MongoDB and in the index.
- With a legacy `uuidRepresentation` in the connection string the driver hands out legacy UUIDs (binary subtype 3) as UUIDs. A legacy UUID and a UUID with the same value then share an id, and a full sync logs a warning about the option. Without the option they differ.
- A string `_id` that is no UTF-8 is read with U+FFFD in place of the invalid bytes, for its Elasticsearch id and for the position a full sync continues from. Two such ids can collide, and a full sync that is interrupted exactly at such a document can continue at the wrong place. The first 10 such ids of a job are logged as warnings.
- Without streaming, a document that changes after a full sync read it is corrected by the next full sync, as before. An interrupted full sync makes that time longer: the part it read before the interruption is not read again.
- A full sync reads with the read concern of the connection string, `local` by default. A write that is rolled back after the sync read it stays in the index until the next full sync. `readConcernLevel=majority` avoids it.
- A collection that is dropped and created again while a full sync is interrupted is continued at the saved `_id`. With streaming the drop ends the stream and the next full sync repairs the index, without streaming the full sync after the next does.
- The top-level fields `id`, `_timestamp`, `_sync_stream` and `_sync_snapshot` of a document are overwritten by the framework. A `_timestamp` that is not a date makes Elasticsearch reject the document.
- Elasticsearch rejects documents with an empty field name, with top-level fields named like metadata fields (`_id`, `_index`, `_source`, `_routing`), with more than 20 levels of nesting, with a field that is a value in one document and an object in another, and beyond the field limit of the index. They are counted in `bulk_item_responses.result_errors` and logged. Nothing retries them.
- Text documents over `elasticsearch.bulk.max_text_document_size` (3 MiB) are dropped.
- Legacy UUIDs (binary subtype 3) are indexed as `null`.

Streaming:

- One collection per connector.
- Views and time series collections can't be streamed. Capped collections can, MongoDB 6.0 and later report the documents the cap removes.
- Advanced sync rules can't be combined with streaming.
- A basic rule change applies to changes from then on. Documents that are already indexed keep their state until the next full sync.
- `updateLookup` reads the document when the event is processed. Intermediate versions are never indexed.
- The oplog has to cover a full sync, its interruptions and the replay after it. This is checked, see [Oplog window](#oplog-window), and not removed. Through `mongos` and without access to the oplog there is no estimate, only the check whether the position is still there.
- A full sync only fails fast on a lost position when it knows that streaming is in use. After a stream lost its position and before the first streaming job, select the stream with the sync mode `streaming` to get the failure, otherwise the full sync completes without a position and logs why.
- A full sync with a read preference of secondary waits without a time limit for a secondary that does not catch up.
- A bulk request of a worker that lost its job can bring a document back when it arrives more than `index.gc_deletes` after the new worker deleted that document. The job sets that to 30 minutes. Everything else such a worker still holds is not sent or rejected by Elasticsearch, see [operations.md](operations.md#what-remains).
- A document that Elasticsearch rejects is skipped and recorded on the job. It is missing or stale in the index until it changes again or a full sync runs, see [operations.md](operations.md#rejected-documents).
- The lag in `sync_health` is an upper bound. The time of the stream is that of the newest oplog entry the server scanned, which on an idle replica set is up to 10 seconds old.

Operation:

- Takeover after a crash takes `service.streaming_takeover_timeout` (60 seconds). A full sync whose worker was killed is failed after `service.idle_job_timeout` (5 minutes) plus the interval of the job cleanup, then the next full sync continues it. Streaming is paused that long.
- `scheduling.streaming.enabled` can only be set by writing to `.elastic-connectors`.
