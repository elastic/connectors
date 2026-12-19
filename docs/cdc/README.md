# Change data capture

A streaming sync applies the changes of a source to the index as they happen. This page is the contract between the framework and a data source that streams: what the source yields, what the framework tells the source, and who removes what streaming leaves on the source.

- [STREAMING.md](../STREAMING.md) describes the `streaming` job type: how a job starts, stops and is taken over, and how it shares a connector with full syncs.
- [CHECKPOINTS.md](../CHECKPOINTS.md) describes checkpoints, which full and incremental syncs save and which carry the start position of a stream.
- [postgresql.md](postgresql.md), [mssql.md](mssql.md), [mysql.md](mysql.md) and [mongodb.md](mongodb.md) describe the implementations.
- [operations.md](operations.md) describes fencing, rejected documents, lag and health, and the settings.
- [endpoint-store-test-report.md](endpoint-store-test-report.md) has the runs of a streaming job that is stored through the `_connector` endpoints of the Elasticsearch prototype.
- [mysql-test-report.md](mysql-test-report.md) and [mssql-test-report.md](mssql-test-report.md) have the first hardening campaigns of the MySQL and SQL Server sources through the service.

## The contract in one example

```python
class MyDataSource(BaseDataSource):
    checkpointing_enabled = True
    streaming_sync_enabled = True
    position_safe_fields = ("fetch_size", "password")

    async def get_docs(self, filtering=None):
        position = await self.start_position()
        async for row in self.rows():
            yield {"_id": row.id, STREAM_FIELD: "orders", **row.fields}, None
        yield Checkpoint("orders", {"position": position}, complete=True)

    async def get_docs_streaming(self, filtering=None):
        start = self.checkpoint("orders")
        if start is None or start.state is None:
            raise StreamingResyncRequired("orders", "no full sync read the stream")
        position = self.streaming_position() or start.state["position"]
        async for change in self.changes(after=position):
            if change.truncate:
                yield StreamTruncated("orders")
            elif change.deleted:
                yield {"_id": change.id, STREAM_FIELD: "orders"}, None, OP_DELETE
            else:
                yield {"_id": change.id, STREAM_FIELD: "orders", **change.fields}, None, OP_INDEX
            if change.ends_transaction:
                yield StreamPosition(change.position, source_time=change.committed_at)

    async def position_saved(self, position):
        await self.discard_history_before(position)

    async def release_streaming_resources(self):
        await self.drop_what_streaming_created(self.connector_id)
```

## What a streaming source yields

| Item | Effect |
| --- | --- |
| `(document, lazy download, OP_INDEX)` | The document is written. `_id` is the id the full sync gives the same row, `STREAM_FIELD` names its stream. |
| `(document, None, OP_DELETE)` | The document with this `_id` is deleted. Deleting a document that is not there is not an error. |
| `StreamPosition(state, source_time=...)` | The position of the reader. Everything yielded before it, in all streams, is covered by it. `source_time` is how far the source was read, see [Lag](#lag-source_time). |
| `StreamTruncated(stream)` | Every document of `stream` is deleted, after the operations yielded before it were applied. Operations yielded after it are applied after the delete. |

What a streaming source is given before `get_docs_streaming` runs:

| Call | Value |
| --- | --- |
| `self.streaming_position()` | The state of the last saved `StreamPosition`. `None` when the reader starts from the snapshots: after a full sync, and the first time. |
| `self.checkpoint(stream)` | The checkpoint a full sync completed the stream with, for every stream whose snapshot is done. `None` for a stream that waits for a full sync. |

Rules for the source:

- One reader follows one change log, so the job has one position. A position must be a point every stream was read through. A source that reads one change table per stream keeps the place in each of them in its position, as SQL Server does.
- Yield a position only where the reader can continue without losing or splitting a unit of work. For a database log that is the end of a transaction.
- Yield a position every few seconds, also when nothing changed. Operations are sent to Elasticsearch when a position follows them or a bulk request is full, and a job that makes way for a content sync stops at a position.
- The generator can be closed anywhere: when the job is suspended or canceled, when the settings of the connector changed, and when a content sync waits and no position came for 30 seconds. The job then continues from the last saved position, so a source must not block the event loop in a read and must close its connections when the generator is closed.
- Repeating operations is allowed. After a crash the job continues from the last saved position and yields everything after it again.
- Operations on one document id are applied in the order they were yielded.
- List in `position_safe_fields` the configuration fields that can change without making the position invalid, such as a password or a batch size. A change of any other field clears the position and asks for new snapshots.

## Positions

The framework saves the state of the last acknowledged `StreamPosition` to `position` on the streaming job of the connector, the document `<connector id>-streaming` in the sync jobs index. A position is acknowledged when every operation yielded before it has a final outcome in Elasticsearch: it was applied, or it was rejected and counted. A save happens at most every `elasticsearch.bulk.checkpoint.interval` seconds (30), earlier after `elasticsearch.bulk.checkpoint.max_docs` acknowledged operations (50000), and when the job stops. The connector document is not written.

A full sync takes the snapshots and leaves the state of the final checkpoint of every stream in `sync_cursor.checkpoint.streams` on the connector, with its id in `completed_snapshot`. The next claim of the streaming job takes the states of a full sync it has not seen: `streams.<name>.start_position` is `{"snapshot": <id>, "state": <state>}` with `snapshot: done`, and `position` is cleared. The reader then starts from the start positions. Only the worker of the streaming job and the scheduler write the streaming job. The source has to take them so that the stream contains every change the full sync did not read. The full sync keeps its own position in `sync_cursor` on the connector, see [CHECKPOINTS.md](../CHECKPOINTS.md).

A document that Elasticsearch rejects does not hold the position back: it is skipped and recorded on the job, and the position is saved in the same write as the record. An index that can't be written and operations that keep failing with 429 or a 5xx status fail the job instead, with the position before them. See [operations.md](operations.md#rejected-documents).

## Lag: `source_time`

`source_time` on a position is the commit time of the last change yielded before it, or the current time of the backend when the backend has nothing more to send. It is a timezone-aware `datetime` or seconds since the epoch. The framework subtracts it from the current time once the position is acknowledged and publishes the result as the lag of the job, see [operations.md](operations.md#lag-and-health).

- Take the time from the backend: a commit timestamp, or a message in which the backend says it is idle, such as a keepalive or a heartbeat. A source that uses its own clock while it waits reports no lag during an outage of the backend.
- Set `caught_up=True` on a position when the source read everything it was sent and the backend's own position is not ahead. The lag is then 0 instead of the age of the last message, which stays visible as `source_time`.
- Leave it out when the source can't tell. The last value stays, so the lag grows until the source knows more.
- It is not stored and not part of what makes two positions equal.

## Acknowledged positions: `position_saved`

```python
async def position_saved(self, position):
```

Sources whose backend keeps history for the connector need to know which history is no longer needed. A PostgreSQL replication slot retains WAL until the consumer confirms a position, and confirming a position that is not stored yet loses changes when the job dies.

The framework calls `position_saved` during a streaming job, each time after it saved the position to the job document. `position` is the saved state. When it is called:

- every operation yielded before the position has a final outcome in Elasticsearch,
- the position is stored, so a job that starts after a crash continues from it or from a later one,
- the framework never asks the source for anything before it, short of a full sync.

The source can let the backend discard everything before the saved position. Details:

- It is called from the job's control loop, concurrently with `get_docs_streaming`. It must not block for long.
- The last call can arrive after the generator of `get_docs_streaming` was closed, when a stopping job saves its final position. A source ignores the call then.
- An exception is logged and the job continues. The next save calls it again with a newer position.
- A position that is read but not saved is never reported. With the default interval the backend keeps up to 30 seconds of history more than strictly needed.
- It is not called for full and incremental syncs.

## Resync: `StreamingResyncRequired`

`get_docs_streaming` raises `StreamingResyncRequired(stream, reason)` when a stream can't continue from the stored position: the backend no longer has the history, or the stream is no longer the one the snapshot was taken of. `stream` is one stream name or a list of them.

The job ends in `error` with a message that ends in "Run a full sync.". The named streams go back to `snapshot: pending` and keep the id of the full sync they had, so only a later full sync brings them back. `position` is cleared when no stream is left that it is good for. The scheduler moves a failed job back to `pending` only while a stream has a snapshot, so a connector whose streams all wait for one waits for the next completed full sync. Streams that still have a snapshot keep streaming from `position` in the next run if the source can stream a subset.

A source raises it for lost history and for changes that make the index wrong in a way the stream can't repair. It does not raise it for failures that pass, such as a lost connection: those fail the job or are retried by the source, and the position stays.

## Cleanup: `release_streaming_resources`

```python
async def release_streaming_resources(self):
```

Removes what streaming syncs of this connector left on the backend, such as a replication slot. The method can be called several times and when nothing exists, and it uses `self.connector_id` and `self.cluster_uuid` to find what belongs to the connector. It must not remove something a job is still reading: raise instead, the scheduler calls again.

The framework calls it in these situations.

| Situation | Who calls it | When |
| --- | --- | --- |
| Streaming is off and the connector has no streaming job | The scheduler | Once per connector and service process |
| A streaming job that was turned off was not turned on again in time | The scheduler | On its first pass after `release_at`, after it cleared `position` and set every stream to `snapshot: pending` |
| No stream is selected for streaming anymore | The scheduler | At once, there is nothing to resume |
| The configuration changed in a field that is not in `position_safe_fields` | The worker that claims the job, or the scheduler when the job is not running | Before the job gets the new configuration. The source is built with the configuration the position was read with, so the server it pointed at is released |
| The streaming job document was missing and is created again | The scheduler | After it created the document, unless a full or incremental sync is waiting or running |
| The connector was deleted while one of its jobs ran | The job | A full, incremental or streaming job that finds its connector document gone, or marked as deleted by the connector API, ends in `error` and calls the method before it closes the source |

Streaming is off when `scheduling.streaming.enabled` is not set on the connector, or the connector has selected streams and none has the sync mode `streaming`.

**Turning streaming off is a pause with a deadline.** Clearing `scheduling.streaming.enabled`, or canceling the streaming job, ends the job as `canceled`. The position and what the source holds for it are kept until `release_at` on the job: `service.streaming_pause_retention` seconds later (24 hours), or `scheduling.streaming.pause_retention` seconds if the connector document has it. Setting the flag again before that continues from `position`. After the deadline the resources are released and streaming needs a full sync. A source should document what a pause costs on the backend. See "Turning streaming off" in [STREAMING.md](../STREAMING.md).

What the framework cannot detect, and what therefore leaves resources behind:

| Situation | Why | What to do |
| --- | --- | --- |
| The connector is deleted while none of its jobs runs: the streaming job is canceled, failed or suspended, or the service never runs again | The scheduler does not visit deleted connectors, and no job is left to notice | Remove the resources by hand. Sources name them after the connector id and the cluster, see the page of the source |
| The configuration is changed to another server while that server can't be reached | The release with the old configuration fails, it is logged and not tried again | Remove the resources on the old server by hand |
| The service is shut down for good, or no service serves the connector anymore | No process is left to call the method | Turn streaming off and wait for the release first, or remove the resources by hand |
| The release itself fails, for example because the backend is down | A paused job keeps `release_at` and the scheduler tries again on its next pass, but only while the service runs and the connector exists | Check the log |

A backend should be protected against abandoned resources independently of the connector, for example with `max_slot_wal_keep_size` on PostgreSQL.

## Connector id and cluster: `set_connector_id`, `set_cluster_uuid`

The framework hands the id of the connector to the source before it validates, discovers, syncs or releases. Before a content sync and before a release it also hands over the `cluster_uuid` that `GET /` of Elasticsearch reports, `None` when Elasticsearch reports none or refuses the request. A source derives the names of what it creates on the backend from `self.connector_id` and `self.cluster_uuid`: two connectors on one backend do not share state, neither do two deployments that have a connector with the same id, such as a restored or a staging cluster that points at the same database, and an operator can tell which connector a leftover belongs to. Without a cluster UUID a source refuses to set up streaming.

## What the framework guarantees

- A position is only saved, and only reported through `position_saved`, when everything before it has an outcome in Elasticsearch.
- A position is only saved by the worker that holds the job: the save carries the sequence number the job document was read with, see [operations.md](operations.md#write-path-fencing).
- Streaming and content syncs of one connector never write at the same time, see [STREAMING.md](../STREAMING.md).
- A streaming job only deletes documents the source reported as deleted or truncated, and documents a basic sync rule excludes when the source yields them.

What it does not guarantee:

- Exactly-once. Changes after the last saved position are applied again after a crash. A source has to make that harmless.
- A single reader at every moment. A job that could not report for `service.streaming_takeover_timeout` (60 seconds), because its worker hung or Elasticsearch did not answer, is taken over by another service. A service does not take over a job it runs itself. The first worker stops without writing the position or job state once it reads the `worker_id` of the other on the job, which it checks every 5 seconds, or at its next report or bulk request. Until then both can read from the source, and when it can't reach Elasticsearch it reads on. Only one of them writes: see [operations.md](operations.md#write-path-fencing). A backend that allows one reader per position, as a replication slot does, refuses the second reader meanwhile: the source retries or the job fails and is started again.
- An immediate restart. A streaming job that fails ends as `error` and the scheduler moves it back to `pending` at `restart.next_attempt_at`: 15 seconds after the failure, doubled for every failure in a row, up to 15 minutes. The delay is stored on the job, so it survives a restart of the services. A job that ran for 15 minutes counts its failures from zero again. What the backend keeps for the connector grows while the job waits.

## Checklist for a new source

1. The full sync reads its start position before its first row, or reads at a snapshot that belongs to the position.
2. Streaming yields the ids of the full sync. Test that with the same rows through both paths.
3. One `StreamPosition` at transaction boundaries and when idle, with a `source_time` from the backend. Reads that can be cancelled.
4. A position that every stream was read through. Start from `self.streaming_position()`, and from the start positions of the streams without one.
5. `StreamingResyncRequired` when the history is gone, with a reason an operator can act on.
6. `position_saved` if the backend keeps history per consumer.
7. `release_streaming_resources` if streaming creates anything on the backend, with names derived from the connector id and the cluster UUID. It leaves alone what is still being read.
8. `position_safe_fields` with the configuration fields that do not decide which data the position belongs to.
9. Clear errors when the backend is not set up for streaming, before anything is created on it.
