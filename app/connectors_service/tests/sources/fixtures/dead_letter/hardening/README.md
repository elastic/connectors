# Dead letter data stream harness

Live scenarios for the dead letter data stream of a connector and for failures of the destination: a real PostgreSQL 17, a real Elasticsearch with security, and the real connector service with the API key a connector gets. The results of the last runs are in [docs/cdc/operations.md](../../../../../../../docs/cdc/operations.md#dead-letter-data-stream).

## Setup

```sh
cd app/connectors_service
make .venv/bin/elastic-ingest .venv/bin/pytest

docker run -d --name dlq-es -p 127.0.0.1:19900:9200 -e discovery.type=single-node -e xpack.security.enabled=true \
  -e xpack.security.http.ssl.enabled=false -e ELASTIC_PASSWORD=dlqpass123 -e xpack.license.self_generated.type=trial \
  -e ES_JAVA_OPTS="-Xms1g -Xmx1g" docker.elastic.co/elasticsearch/elasticsearch:8.19.14
docker run -d --name dlq-pg -p 127.0.0.1:19901:5432 -e POSTGRES_PASSWORD=dlqpass postgres:17 -c wal_level=logical

cd tests/sources/fixtures/dead_letter/hardening
PY=../../../../../.venv/bin/python
```

Environment: `DLQ_ES_URL`, `DLQ_ES_USER`, `DLQ_ES_PASSWORD`, `DLQ_PG_HOST`, `DLQ_PG_PORT`, `DLQ_PG_PASSWORD`, `DLQ_LOGS` (service logs and configuration files), `DLQ_SERVICE_DIR`.

## Scenarios

| Command | What it runs |
| --- | --- |
| `$PY s1_main.py` | Feature off, on with the API key Kibana creates, with the index privileges and no template, with the template; retention and size cap through the connector API; streaming; a write block on the data stream; feature off again |
| `$PY s2_burst.py 3 mixed` | Full syncs of 80,000 rows with 10,000 rejected, with the feature off and on in turn. `all` instead of `mixed`: 10,000 rows that are all rejected |
| `$PY s3_kill.py 2` | The service is killed while a streaming job writes entries, twice: job counter against entries and `dedupe_key` |
| `$PY s4_access.py` | In process, with real API keys: what the stock key has on `<index>-dlq`, two keys that can't read each other's data stream, who else reads it, a key that installs the template, a deleted data stream, a template of a user that wins, names that are taken, a shared data stream, document level security |
| `$PY s5_pipeline.py` | A connector whose ingest pipeline does not exist, full sync and streaming |
| `$PY s6_kill_blocked.py 3 block` | The service is killed while the data stream has a write block: every rejected row has an entry or is in the failure count on the job. `pause` instead of `block` pauses the Elasticsearch container (`DLQ_ES_CONTAINER`, `dlq-es`) around the kill |
| `$PY s7_hold.py hang` | In process, against a server of its own on port 19905: how long a position waits for a data stream that does not answer. Also `503` and `refuse` |
| `$PY s8_access_control.py` | In process, with real API keys: which restricted identity sees which entry, identities that can't be stored whole, an entry without a document |
| `$PY s9_generation.py` | A setting changes while a streaming job writes entries: the counters of the next generation of the job |
| `$PY m1_full.py 20000 2000` | MongoDB as the source: full syncs of 20,000 documents with 2,000 rejected, feature off, on, on again and off: counters, one entry per rejected document, the content of the entries, the index |
| `$PY m2_stream_kill.py 2 legacy` | MongoDB: the service is killed while a streaming job writes entries, twice: every rejected change has an entry, one `dedupe_key` per change, the index against the collection, the counters of the streaming job. `tail` selects the stream with sync mode `streaming` |
| `$PY m3_block.py 4` | MongoDB: a write block on the data stream while streaming: counted as failed on the job, the stream continues |
| `$PY m4_same_batch.py 50` | MongoDB: several changes of one document in one bulk request, which document the entry holds |

The MongoDB scenarios start `mongo:7` as a single-member replica set through the MongoDB harness (`MDBH_PREFIX`, `MDBH_PORT_BASE`, port offset 10) and append their results to `results.jsonl` in `DLQ_LOGS`.

A scenario prints `ok` or `FAIL` per check and ends with `ALL CHECKS PASSED` or the list of failed checks. `harness.py` has the role descriptors (`connector_role`) and what an administrator installs (`install_template`).
