# MongoDB streaming syncs

The MongoDB connector can keep an index in step with a collection through a [streaming sync](../STREAMING.md) on a change stream. This page describes how it works, what the server has to provide, how it fails and what it does not do. The tests behind these statements are in the [test report](mongodb-test-report.md).

Streaming is a proof of concept. Read [Limits](#limits) before relying on it.

## How it works

One connector syncs one collection. The stream is named `<database>.<collection>`.

### Full sync

1. The connector opens a causally consistent session and sends `ping`. The `operationTime` of the answer is the start position.
2. It reads the collection with `find` in that session and writes every document.
3. When the read ends it deletes the documents of the index it did not read, and stores `{"cluster_time": [seconds, increment]}` as the position of the stream.

A read that fails ends the sync as failed and deletes nothing. The position is taken before the read, so every change the read can have missed is at or after it. With a read preference that allows secondaries, the session makes a secondary that is behind wait until it has the start position.

A full sync stores no position, which means streaming can't start, when:

- the server is not a replica set member or `mongos`,
- the collection is a view or a time series collection,
- advanced sync rules are active. The change stream has every change of the collection and can't continue a snapshot of what a rule selects.

A full sync is not resumable. If it is interrupted the next one reads the collection from the start.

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

- A replica set or a sharded cluster. Tested with MongoDB 7.0, change stream handling also with 6.0 and 8.0.
- The connector's user needs `find` on the collection, `changeStream` on the collection for streaming, and `listCollections` on the database to tell a collection from a view.
- An oplog that covers the longest time the stream can be away: the duration of a full sync plus the replay after it, a service outage, and the 5 minutes a failing change stream is retried. If the position is older than the oplog, streaming fails until the next full sync.
- For sharded clusters connect to `mongos`. Every shard has to be reachable for full and streaming syncs.
- `datetime_conversion` should be `DATETIME_AUTO` or `DATETIME_CLAMP` when the collection can hold dates outside the years 1 to 9999. With the default a single such document fails every full sync and stalls the stream.

## What is indexed

The Elasticsearch `_id` is the text of the document's `_id`: an ObjectId as its 24 hex characters, a number as its digits, an embedded document as its Python representation such as `{'a': 1, 'b': 2}`. Ids over 512 bytes are hashed.

| BSON value | Indexed as |
| --- | --- |
| ObjectId | Text |
| Date | ISO 8601 text, or epoch milliseconds when out of range and `datetime_conversion` allows it |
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
| A full sync fails | Nothing is deleted and the stored position stays valid. The suspended streaming job continues. |
| Elasticsearch rejects a document (mapping conflict, depth, field limit) | The document is skipped and counted, the previous copy stays. After 10 rejections in a row or 15% of the last 100 the job fails. |
| Collection dropped or renamed, database dropped | The job fails with "Run a full sync", the position is removed. The next completed full sync stores a new one. |
| Resume token no longer in the oplog | Same. |
| Configuration, sync rules or pipeline of the connector change | The job ends as `canceled`. The next job uses the new settings. |
| Advanced sync rules are added | The job ends, the next one removes the position. Streaming stays off until a full sync without advanced rules. |
| A date outside the supported range with the default `datetime_conversion` | Every attempt fails on the same event until the setting is changed. |

A failed streaming job is only started again when `scheduling.streaming.enabled` is set on the connector. The scheduler waits 15 seconds after a failure, doubled for every failure in the last hour, up to 15 minutes. A job started on demand stays failed.

## Limits

Data:

- Documents of one collection whose `_id` values have the same text share one Elasticsearch document: `1` and `"1"`, an ObjectId and its hex string, an embedded document and the text of its representation. The last write wins and a delete of either removes the document.
- A document with the `_id` `""` is skipped.
- Embedded documents used as `_id` with the same fields in another order are different ids in MongoDB and in the index.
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
- The oplog has to cover a full sync and the replay after it. A collection whose full sync outlasts the oplog can't be streamed, and nothing detects this beforehand.
- A full sync with a read preference of secondary waits without a time limit for a secondary that does not catch up.
- A bulk request of a worker that lost its job can bring a document back when it arrives more than `index.gc_deletes` after the new worker deleted that document. The job sets that to 30 minutes. Everything else such a worker still holds is not sent or rejected by Elasticsearch, see [operations.md](operations.md#what-remains).
- A document that Elasticsearch rejects is skipped and recorded on the job. It is missing or stale in the index until it changes again or a full sync runs, see [operations.md](operations.md#rejected-documents).
- The lag in `sync_health` is an upper bound. The time of the stream is that of the newest oplog entry the server scanned, which on an idle replica set is up to 10 seconds old.

Operation:

- Takeover after a crash takes `service.streaming_takeover_timeout` (60 seconds), and recovery from a full sync whose worker was killed takes `service.idle_job_timeout` (5 minutes) plus the interval of the job cleanup. Streaming is paused that long.
- `scheduling.streaming.enabled` can only be set by writing to `.elastic-connectors`.
