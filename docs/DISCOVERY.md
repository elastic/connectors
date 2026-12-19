# Stream discovery and selection

A data source can report the streams it can sync. The service publishes them as a catalog on the connector document, the user selects streams and a sync mode per stream in Kibana, and content syncs follow the selection. Sources that don't implement `discover` sync as before.

## Data source contract

```python
from connectors_sdk.catalog import Catalog, Field, Stream
from connectors_sdk.source import BaseDataSource


class MyDataSource(BaseDataSource):
    async def discover(self):
        return Catalog(
            [
                Stream(
                    name="table:public.orders",
                    fields=[Field("id", "bigint"), Field("updated_at", "timestamp")],
                    primary_key=["id"],
                    supported_sync_modes=["full", "incremental"],
                    default_cursor_field="updated_at",
                )
            ]
        )

    async def get_docs(self, filtering=None):
        selected_streams = self.selected_streams()
        if selected_streams is None:
            ...  # no selection, sync what the configuration says
        for name, selected in (selected_streams or {}).items():
            ...
```

- `discover()` is called on a configured source after `ping()` succeeded. A stream `name` must be the name the source uses in its `Checkpoint`s and in `STREAM_FIELD`.
- `self.selected_streams()` returns the selection by stream name, `self.selected_stream(name)` one `SelectedStream(name, sync_mode, cursor_field)` or `None`. The framework sets it before a content sync, next to the checkpoints. `self.selected_streams()` is `None` when the connector has no selection, and the source then decides from its configuration what to sync. It is an empty dictionary when the selection is empty, and the source then syncs no stream.
- `stream_mappings()` can return Elasticsearch field mappings for the documents of the selected streams. They are added before a content sync for fields the index doesn't map yet.

## Connector document

The scheduler discovers after it validated the configuration and pinged the source: when the connector has no catalog, when its configuration changed, and otherwise every `service.catalog_discovery_interval` seconds (300). A failed discovery is logged and tried again after the interval.

A stream that was in the catalog and that a discovery does not return, for example a table the user briefly may not read, is not removed at once. Its entry stays as it was last discovered, with

```json
"unreadable": {
  "reason": "The data source did not report the stream, it was removed or cannot be read",
  "last_seen_at": "2026-12-15T19:15:03.290006+00:00",
  "missed_discoveries": 1
}
```

- The entry is removed when the stream is missing from `service.catalog_missing_stream_discoveries` discoveries in a row (3), or at the next discovery after the user deselected it or the configuration changed.
- A discovery that returns the stream again publishes it without `unreadable`.
- `selected_streams` is never changed by a discovery, and a failed discovery leaves the catalog as it is.

```json
{
  "catalog": {
    "discovered_at": "2026-12-15T19:15:03.290006+00:00",
    "streams": [
      {
        "name": "table:public.orders",
        "fields": [{ "name": "id", "type": "bigint" }, { "name": "updated_at", "type": "timestamp with time zone" }],
        "primary_key": ["id"],
        "supported_sync_modes": ["full", "incremental"],
        "default_cursor_field": "updated_at"
      }
    ]
  },
  "selected_streams": [
    { "name": "table:public.orders", "sync_mode": "incremental", "cursor_field": "updated_at" }
  ]
}
```

The catalog is written with `PUT _connector/{id}/_catalog`. If Elasticsearch doesn't have that endpoint it is written to the connector document directly. `selected_streams` is written by Kibana and read when a job starts.

| `selected_streams` | Meaning |
| --- | --- |
| Absent or `null` | No selection. The configuration of the source decides what to sync, as before stream selection existed |
| `[]` | A selection of no stream. The SQL sources read nothing, and the next full sync deletes the documents of every stream that was synced before, exactly as for one deselected stream. MongoDB keeps reading its collection in full syncs. The streaming job is stopped as when streaming is turned off |
| A list of streams | Only these streams are synced |

To go back to the configuration, remove the field or set it to `null`.

A full sync resumes an unfinished snapshot only if the selection is the same as when the snapshot started.

While a content sync of a checkpointing source runs, the checkpoint and the number of documents of every stream are copied to `streams.<name>` of the sync job with `PUT _connector/_sync_job/{id}/_checkpoint`, if Elasticsearch has that endpoint.

## PostgreSQL

Every table of the configured schema that the user may `SELECT` from and that has a primary key is a stream named `table:<schema>.<table>`, the name its checkpoints already use. Views, partitioned tables and tables without a primary key are not in the catalog.

- `incremental` is offered when the table has a date, timestamp or numeric column.
- `default_cursor_field` is the column from `cursor_column` or `table_cursor_columns` if the table has it, otherwise a date or timestamp column named like `updated_at` or `modified_at`, otherwise none.
- `streaming` is offered when the server has `wal_level = logical`, the user may use replication and the replica identity of the table contains its primary key, see [cdc/postgresql.md](cdc/postgresql.md).

With a selection:

| | Full sync | Incremental sync |
| --- | --- | --- |
| Stream selected as `full` | Read | Skipped, a full sync picks up its changes |
| Stream selected as `incremental` | Read, and the highest value of `cursor_field` is saved | Rows above the saved value of `cursor_field` are read |
| Stream selected as `streaming` | Read in the snapshot of a new replication slot, whose start is saved as the position of the stream | Skipped, a streaming sync applies its changes |
| Table that is not selected | Not read. If it was synced before, its documents are deleted and its checkpoint becomes `{"retired": true}` | Not read, its documents stay until the next full sync |
| Selected table that was dropped | Its documents are deleted | Skipped with a warning |
| Selected table the user may not read anymore | Its documents are kept, with a warning | Skipped with a warning |

- The selection replaces the `tables` field, and `cursor_field` replaces `cursor_column` and `table_cursor_columns`. `cursor_overlap` still applies.
- Advanced sync rules ignore the selection.
- An empty selection (`[]`) selects no table. A full sync reads nothing and deletes the documents of every table that a completed sync read before, an incremental sync reads nothing and deletes nothing, and the streaming job is stopped as when streaming is turned off. If no sync completed before, the full sync deletes nothing and logs that. Without a selection (the field is absent or `null`) the `tables` field decides.
- Columns of selected tables are mapped before the sync: `smallint`, `integer`, `bigint` as `long`, `real`, `double precision`, `numeric` as `double`, `boolean` as `boolean`, `date` and `timestamp` as `date`, `uuid` as `keyword`. Other types are mapped dynamically.

## MySQL

Every table of the configured database that the user may read and that has a primary key is a stream named `table:<table>`. `incremental` is offered when the table has a date, time stamp or numeric column, and `default_cursor_field` is chosen as for PostgreSQL.

A selection is followed as for PostgreSQL, also an empty one, with these differences:

- A user who cannot see every table of the database gets a failed full sync when a selected table disappears, because a dropped table and a hidden one look the same. Deselecting a table always works, also deselecting all of them.
- No field mappings are added for the selected streams.

## MongoDB

The configured collection is one stream named `<database>.<collection>`, with `_id` as primary key. Its fields are the top-level fields of the first 100 documents with their BSON types. `streaming` is offered when the deployment is a replica set.

Full syncs read the collection whatever is selected, also with an empty selection, so deselecting the collection deletes no documents. The selection only decides about streaming: with a selection, a streaming sync runs and is kept alive only if the stream is selected with the sync mode `streaming`. An empty selection therefore stops streaming.

## Microsoft SQL Server

Every table of the configured schema that the user may read and that has a primary key is a stream named `table:<schema>.<table>`. `incremental` and `default_cursor_field` are chosen as for PostgreSQL. `streaming` is offered when the table has a capture instance of change data capture and the user may read the `cdc` schema.

A selection is followed as for MySQL. A stream selected as `streaming` is read by full syncs, skipped by incremental syncs and followed by a [streaming sync](cdc/mssql.md).

## Planned

Decided on 16 December 2026. The code on this branch does not do this yet.

- **The service wakes up when the connector indices change.** The 30 second sleep between polls becomes a request that Elasticsearch holds until one of the indices is written, so a configuration change leads to a new catalog within about a second. This comes as its own change, with a fallback to sleeping.
- **Refresh on request.** A `discovery` object on the connector document with `requested_at`, `state` and `error`, set through `POST _connector/{connector_id}/_discover`. The service runs discovery when the request is newer than the catalog and writes the outcome, so a failed discovery is visible and not only logged.
- **Connection test on request.** A `connection_test` object with the same shape, set through `POST _connector/{connector_id}/_test_connection`. It tests the saved configuration.
