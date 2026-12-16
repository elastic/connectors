# Change data capture

A streaming sync applies the changes of a source to the index as they happen. This page is the contract between the framework and a data source that streams: what the source yields, what the framework tells the source, and who removes what streaming leaves on the source.

- [STREAMING.md](../STREAMING.md) describes the `streaming` job type: how a job starts, stops and is taken over, and how it shares a connector with full syncs.
- [CHECKPOINTS.md](../CHECKPOINTS.md) describes checkpoints, which carry the positions.
- [postgresql.md](postgresql.md), [mssql.md](mssql.md), [mysql.md](mysql.md) and [mongodb.md](mongodb.md) describe the implementations.
- [operations.md](operations.md) describes fencing, rejected documents, lag and health, and the settings.

## The contract in one example

```python
class MyDataSource(BaseDataSource):
    checkpointing_enabled = True
    streaming_sync_enabled = True

    async def get_docs(self, filtering=None):
        position = await self.start_position()
        async for row in self.rows():
            yield {"_id": row.id, STREAM_FIELD: "orders", **row.fields}, None
        yield Checkpoint("orders", {"position": position}, complete=True)

    async def get_docs_streaming(self, filtering=None):
        checkpoint = self.checkpoint("orders")
        if checkpoint is None or checkpoint.state is None:
            raise StreamingResyncRequired("orders", "no full sync stored a position")
        async for change in self.changes(after=checkpoint.state["position"]):
            if change.truncate:
                yield StreamTruncated("orders")
            elif change.deleted:
                yield {"_id": change.id, STREAM_FIELD: "orders"}, None, OP_DELETE
            else:
                yield {"_id": change.id, STREAM_FIELD: "orders", **change.fields}, None, OP_INDEX
            if change.ends_transaction:
                yield Checkpoint(
                    "orders",
                    {"position": change.position},
                    complete=True,
                    source_time=change.committed_at,
                )

    async def checkpoints_saved(self, checkpoints):
        await self.discard_history_before(checkpoints[0].state["position"])

    async def release_streaming_resources(self):
        await self.drop_what_streaming_created(self.connector_id)
```

## What a streaming source yields

| Item | Effect |
| --- | --- |
| `(document, lazy download, OP_INDEX)` | The document is written. `_id` is the id the full sync gives the same row, `STREAM_FIELD` names its stream. |
| `(document, None, OP_DELETE)` | The document with this `_id` is deleted. Deleting a document that is not there is not an error. |
| `Checkpoint(stream, state, complete=True, source_time=...)` | The position of `stream`. Everything yielded before it, in all streams, is covered by it. `source_time` is how far the source was read, see [Lag](#lag-source_time). |
| `StreamTruncated(stream)` | Every document of `stream` is deleted, after the operations yielded before it were applied. Operations yielded after it are applied after the delete. |

Rules for the source:

- Yield a checkpoint only where the stream can continue without losing or splitting a unit of work. For a database log that is the end of a transaction.
- Yield a checkpoint every few seconds, also when nothing changed. Operations are sent to Elasticsearch when a checkpoint follows them or a bulk request is full, and a job that makes way for a content sync stops at a checkpoint.
- The generator can be closed anywhere, not only at a checkpoint: when the job is suspended or canceled, when the settings of the connector changed, and when a content sync waits and no checkpoint came for 30 seconds. The job then continues from the last saved position, so a source must not block the event loop in a read and must close its connections when the generator is closed.
- Repeating operations is allowed. After a crash the job continues from the last saved position and yields everything after it again.
- Operations on one document id are applied in the order they were yielded.
- A source with one position for several streams, such as one log position for all tables of a database, stores it in the state of every stream and yields a checkpoint for every stream each time. The state of a stream is replaced as a whole, so the source merges its position into whatever else the state holds.

## Positions

The framework saves the last acknowledged checkpoint of every stream to `sync_cursor.checkpoint.streams` on the connector document. A checkpoint is acknowledged when every operation yielded before it has a final outcome in Elasticsearch: it was applied, or it was rejected and counted. A save happens at most every `elasticsearch.bulk.checkpoint.interval` seconds (30), earlier after `elasticsearch.bulk.checkpoint.max_docs` acknowledged operations (50000), and when the job stops.

A full sync stores the first position: the state of its final checkpoint is where the first streaming job starts. The source has to take that position so that the stream contains every change the full sync did not read.

A document that Elasticsearch rejects does not hold the position back: it is skipped and recorded on the job, and the position is saved after the record. An index that can't be written and operations that keep failing with 429 or a 5xx status fail the job instead, with the position before them. See [operations.md](operations.md#rejected-documents).

## Lag: `source_time`

`source_time` on a checkpoint is the commit time of the last change yielded before it, or the current time of the backend when the backend has nothing more to send. It is a timezone-aware `datetime` or seconds since the epoch. The framework subtracts it from the current time once the checkpoint is acknowledged and publishes the result as the lag of the job, see [operations.md](operations.md#lag-and-health).

- Take the time from the backend: a commit timestamp, or a message in which the backend says it is idle, such as a keepalive or a heartbeat. A source that uses its own clock while it waits reports no lag during an outage of the backend.
- Leave it out when the source can't tell. The last value of the stream stays, so the lag grows until the source knows more.
- It is not stored and not part of what makes two checkpoints equal.

## Acknowledged positions: `checkpoints_saved`

```python
async def checkpoints_saved(self, checkpoints):
```

Sources whose backend keeps history for the connector need to know which history is no longer needed. A PostgreSQL replication slot retains WAL until the consumer confirms a position, and confirming a position that is not stored yet loses changes when the job dies.

The framework calls `checkpoints_saved` during a streaming job, each time after it saved positions to the connector document. `checkpoints` are the saved `Checkpoint`s of all streams of the connector. When it is called:

- every operation yielded before these checkpoints has a final outcome in Elasticsearch,
- the positions are stored, so a job that starts after a crash continues from them or from later ones,
- the framework never asks the source for anything before them, short of a full sync.

The source can let the backend discard everything before the saved positions. Details:

- It is called from the job's control loop, concurrently with `get_docs_streaming`. It must not block for long.
- The last call can arrive after the generator of `get_docs_streaming` was closed, when a stopping job saves its final positions. A source ignores the call then.
- An exception is logged and the job continues. The next save calls it again with newer positions.
- Positions that are read but not saved are never reported. With the default interval the backend keeps up to 30 seconds of history more than strictly needed.
- It is not called for full and incremental syncs.

## Resync: `StreamingResyncRequired`

`get_docs_streaming` raises `StreamingResyncRequired(stream, reason)` when the stored position can't be continued: the backend no longer has the history, or the stream is no longer the one the position belongs to. `stream` is one stream name or a list of them.

The job ends in `error` with a message that ends in "Run a full sync.", and the framework sets the position of the named streams to `null`. The scheduler only starts a streaming job while a stream has a position, and with selected streams only while one that is selected for streaming has one. A connector with `scheduling.streaming.enabled` whose streams all lost their position waits for the next completed full sync, which stores new positions. Streams that still have a position keep streaming in the next job if the source can stream a subset.

A source raises it for lost history and for changes that make the index wrong in a way the stream can't repair. It does not raise it for failures that pass, such as a lost connection: those fail the job or are retried by the source, and the position stays.

## Cleanup: `release_streaming_resources`

```python
async def release_streaming_resources(self):
```

Removes what streaming syncs of this connector left on the backend, such as a replication slot. The method can be called several times and when nothing exists, and it uses `self.connector_id` to find what belongs to the connector.

The framework calls it in two situations.

**Streaming was turned off.** The scheduler calls it on its regular pass over a connector when the source supports streaming, streaming is off and the connector has no streaming job that is pending, in progress, suspended or canceling. Streaming is off when

- the connector has selected streams and none has the sync mode `streaming`, or
- the connector has no selected streams and `scheduling.streaming.enabled` is not set.

It is called once per connector and service process, and again after streaming was on in between. A running streaming job notices a changed selection within seconds, is suspended and resumed with the new selection, see "Changed settings" in [STREAMING.md](../STREAMING.md). If nothing is selected for streaming anymore it fails, and the scheduler's next pass releases the resources.

**The connector was deleted while one of its jobs ran.** A full, incremental or streaming job that finds its connector document gone, or marked as deleted by the connector API, ends in `error` and calls the method before it closes the source. A streaming job that was suspended at that moment notices when a service resumes it.

What the framework cannot detect, and what therefore leaves resources behind:

| Situation | Why | What to do |
| --- | --- | --- |
| The connector is deleted while it has no job that runs or is resumed later: the streaming job was canceled or failed, streaming is paused, or the service never runs again | The scheduler does not visit deleted connectors, and no job is left to notice | Remove the resources by hand. Sources name them after the connector id, see the page of the source |
| The configuration is changed to another server or database | The running job ends as `canceled` and the method runs with the current configuration, the old server is unknown | Turn streaming off, wait for the release, then change the configuration. Otherwise remove the resources on the old server by hand |
| The service is shut down for good, or no service serves the connector anymore | No process is left to call the method | Turn streaming off first, or remove the resources by hand |
| A connector with a stream selected for streaming has `scheduling.streaming.enabled` cleared and its streaming job canceled | This is a pause: the resources are what lets streaming continue without a full sync | Select another sync mode for the streams to turn streaming off. A source should document what a pause costs on the backend |
| The release itself fails, for example because the backend is down | It is logged and tried again on the next scheduler pass, but only while the service runs and the connector exists | Check the log |

A backend should be protected against abandoned resources independently of the connector, for example with `max_slot_wal_keep_size` on PostgreSQL.

## Connector id: `set_connector_id`

The framework hands the id of the connector to the source before it validates, discovers, syncs or releases. A source derives the names of what it creates on the backend from `self.connector_id`, so that two connectors on one backend do not share state and an operator can tell which connector a leftover belongs to.

## What the framework guarantees

- A position is only saved, and only reported through `checkpoints_saved`, when everything before it has an outcome in Elasticsearch.
- Streaming and content syncs of one connector never write at the same time, see [STREAMING.md](../STREAMING.md).
- A streaming job only deletes documents the source reported as deleted or truncated, and documents a basic sync rule excludes when the source yields them.

What it does not guarantee:

- Exactly-once. Changes after the last saved position are applied again after a crash. A source has to make that harmless.
- A single reader at every moment. A job that could not report for `service.streaming_takeover_timeout` (60 seconds), because its worker hung or Elasticsearch did not answer, is taken over by another service. A service does not take over a job it runs itself. The first worker stops without writing positions or job state once it reads the `worker_id` of the other on the job, which it checks every 5 seconds, or at its next report or bulk request. Until then both can read from the source, and when it can't reach Elasticsearch it reads on. Only one of them writes: see [operations.md](operations.md#write-path-fencing). A backend that allows one reader per position, as a replication slot does, refuses the second reader meanwhile: the source retries or the job fails and is started again.
- An immediate restart. A streaming job that fails for a reason other than a lost position is created again when `scheduling.streaming.enabled` is set, after the delay described in [STREAMING.md](../STREAMING.md): 15 seconds, doubled for every failure in the last hour, up to 15 minutes. What the backend keeps for the connector grows during that time.

## Checklist for a new source

1. The full sync reads its start position before its first row, or reads at a snapshot that belongs to the position.
2. Streaming yields the ids of the full sync. Test that with the same rows through both paths.
3. Checkpoints at transaction boundaries and when idle, with a `source_time` from the backend. Reads that can be cancelled.
4. `StreamingResyncRequired` when the history is gone, with a reason an operator can act on.
5. `checkpoints_saved` if the backend keeps history per consumer.
6. `release_streaming_resources` if streaming creates anything on the backend, with names derived from the connector id.
7. Clear errors when the backend is not set up for streaming, before anything is created on it.
