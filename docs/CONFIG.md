# Configuration

Configuration lives in `config.yml`.
This file is created when you first run `make install`, and is "git ignored" to help prevent committing secrets.
The default configs can all be seen in the [`config.yml.example`](../config.yml.example), which is not intended to be modified.

## Run the connector service on-prem

To run a self-managed connector client on your own infrastructure, you have two options:

- [Run from source](https://www.elastic.co/guide/en/elasticsearch/reference/current/es-build-connector.html#build-connector-service-source) or [Use Docker](DOCKER.md)

You'll need to carry out the following steps:

1. In Kibana, find _Content crawlers_ (Kibana 9.7 and later) or _Connectors_ (earlier versions) using the global search field, click _New Content Crawler_ (_New Connector_ in earlier versions), and select the service type of the connector you wish to use.
2. Create an API key to work with the connector. Use the `Generate API key` button under `Configuration` tab.
3. Configure your connector service application. You need to configure the following fields, and leave the rest as default.
   1. `elasticsearch.host`: Configure this to the Elasticsearch endpoint.
   2. `elasticsearch.api_key`: Configure the API key generated in step 2. If you run multiple connector clients, or customized connectors in one connector service, you can configure the API key of any connector here. This is recommended over utilizing `elasticsearch.username/password` so that access can be automatically and narrowly scoped.
   3. `connectors`: Configure per-connector configuration here. It should at least contain `connector_id` (You can find the `connector_id` on the connector's `Configuration` tab in Kibana) and `service_type`. You can also configure the `api_key` if the global `elasticsearch` configuration does not have access to the content index of this connector. One example:

   ```yaml
   connectors:
     -
       connector_id: <connector_id>
       service_type: <service_type>
       api_key: <api_key>
    ```
4. Run the connector service application with
    ```shell
    make run
    ```

### ℹ️ **NOTE: API keys for self-managed connectors**

As of `v8.10.0` you can configure multiple connectors in your `config.yml` file.

The Kibana UI enables you to create API keys that are scoped to a specific index/connector.
If you don't create an API key for a specific connector, the top-level `elasticsearch.api_key` or `elasticsearch.username:elasticsearch.password` value is used.

If these top-level Elasticsearch credentials are not sufficiently privileged to write to individual connector indices, you'll need to create these additional, scoped API keys.

#### Example configuration

Use this example as a guide:

```yaml
# Replace the values for `api_key`, `connector_id`, and `service_type` with the values you printed in Kibana.

elasticsearch:
  api_key: <key1>
  # Used to write data to .elastic-connectors and .elastic-connectors-sync-jobs
  # Any connectors without a specific `api_key` value will default to using this key
connectors:
  - connector_id: 1234
    service_type: <service_type>
    api_key: <key2>
    # Used to write data to the `search-*` index associated with connector 1234
    # You may have multiple connectors in your config file!
  - connector_id: 5678
    service_type: <service_type>
    api_key: <key3>
  # Used to write data to the `search-*` index associated with connector 5678
  - connector_id: abcd
    service_type: <service_type>
  # No explicit api key specified, so this connector will used <key1>
```

### Polling intervals

The service polls Elasticsearch for connectors and sync jobs every `service.idling` seconds (3 by default). A requested sync starts within that time, and so does the validation of a changed configuration or of edited sync rules.

| Setting | Default | Meaning |
|---|---|---|
| `service.idling` | `3` | Seconds between two polls of the connector and sync job indices |
| `service.idling_after_error` | `30` | Seconds to wait after a poll that failed. A connector whose scheduling failed and a sync job that failed to start are skipped for this time, while the other connectors and jobs keep being polled. `service.idling` is used when it is longer |
| `service.data_source_check_interval` | `30` | Seconds between two checks of a connector's data source: configuration validation and ping |

The data source is checked on its own interval, so a shorter `service.idling` only adds requests to Elasticsearch. An idle service process sends about 105 requests per minute to Elasticsearch with one connector and about 495 with ten, where it sent about 20 and 95 with `service.idling: 30`. Set `service.idling` to a higher value to poll less often.

### Bulk ingest

Sync jobs stream documents through an in-memory queue and flush batches to the Elasticsearch `_bulk` API when either the entry count or byte size limit is reached.

| Setting | Default | Meaning |
|---|---|---|
| `elasticsearch.bulk.chunk_size` | `4000` | Maximum number of bulk entries (NDJSON lines) per bulk request: 2 per index or update document (up to 2,000 documents), 1 per delete |
| `elasticsearch.bulk.chunk_max_mem_size` | `5` | Maximum size in MiB of a single bulk request before flushing, even if `chunk_size` is not reached |
| `elasticsearch.bulk.max_concurrency` | `10` | Maximum number of concurrent in-flight bulk requests |
| `elasticsearch.bulk.queue_max_size` | `4096` | Maximum number of documents buffered in the in-memory bulk queue |
| `elasticsearch.bulk.queue_max_mem_size` | `25` | Maximum memory size in MiB of the in-memory bulk queue |

## Connector service on Elastic Cloud

When you have an Enterprise Search deployment on Elastic Cloud (post 8.5.0), the connector service is **automatically deployed**.
The connector service runs in native mode on Elastic Cloud, and the Elasticsearch connection configurations (i.e. `host`, `username`, `password`) are automatically configured.
A special Cloud user (`cloud-internal-enterprise_search-server`) is used for the Elasticsearch connection.
This user has proper privileges on the connector index (`.elastic-connectors`), the connector job index (`.elastic-connectors-sync-jobs`) and the connector content indices (`search-*`).

To run self-managed connector clients, you will need to run the connector service on-prem, as described in the first section.
