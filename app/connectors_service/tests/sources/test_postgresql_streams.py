#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Discovery of PostgreSQL tables as streams, and sync jobs that follow the selected streams."""

import asyncio
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.source import STREAM_FIELD, DataSourceConfiguration

from connectors.catalog import CatalogPublisher
from connectors.protocol import JobStatus
from connectors.sources.postgresql import PostgreSQLDataSource
from connectors.sources.postgresql.client import Column
from connectors.sources.postgresql.datasource import field_mapping
from tests.sources.test_postgresql_checkpointing import (
    FakeDatabase,
    FakeTable,
    configuration,
    create_job,
    full_sync,
    ids,
    incremental_sync,
    row,
    run_job,
    stream,
    table,
)
from tests.test_checkpointing import (
    INDEX,
    FakeElasticsearch,
    FakeIndex,
    crash,
    real_sleep,
    snapshot_streams,
    streams,
    until,
)


@pytest.fixture(autouse=True)
def no_waiting():
    async def _yield(*_):
        await real_sleep(0)

    with patch.object(asyncio, "sleep", _yield):
        yield


@pytest.fixture(autouse=True)
def small_pages():
    with patch("connectors.sources.postgresql.datasource.CHECKPOINT_ROWS", 2):
        yield


@pytest.fixture
def es():
    fake = FakeElasticsearch()
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch("connectors.sync_job_runner.ESManagementClient", return_value=fake),
    ):
        yield fake


@pytest.fixture
def database():
    fake = FakeDatabase()
    with patch(
        "connectors.sources.postgresql.datasource.PostgreSQLClient", fake.client
    ):
        yield fake


@pytest.fixture
def connector_index():
    return FakeIndex(
        {
            "index_name": INDEX,
            "service_type": "postgresql",
            "status": "connected",
            "last_sync_status": "completed",
            "features": {
                "incremental_sync": {"enabled": True},
                "sync_rules": {"basic": {"enabled": True}},
            },
            "sync_cursor": None,
        }
    )


def select(connector_index, *selected):
    connector_index.source["selected_streams"] = list(selected)


def full(table_name):
    return {"name": stream(table_name), "sync_mode": "full"}


def incremental(table_name, cursor_field="updated_at"):
    return {
        "name": stream(table_name),
        "sync_mode": "incremental",
        "cursor_field": cursor_field,
    }


def columns(key=("id",), **types):
    categories = {
        "integer": "N",
        "bigint": "N",
        "numeric(12,2)": "N",
        "text": "S",
        "timestamp with time zone": "D",
        "time without time zone": "D",
        "date": "D",
        "uuid": "U",
    }
    return [
        Column(name, type_, categories[type_], key.index(name) if name in key else None)
        for name, type_ in types.items()
    ]


def source(**config):
    return PostgreSQLDataSource(
        configuration=DataSourceConfiguration(configuration(**config))
    )


async def discovered(database, **config):
    catalog = await source(**config).discover()
    return {stream_.name: stream_ for stream_ in catalog.streams}


async def test_discover_lists_readable_tables_with_fields_and_primary_key(database):
    database.data = {
        "orders": FakeTable(
            columns={"id": "bigint", "total": "numeric(12,2)", "note": "text"}
        ),
        "secret": table(),
    }
    database.data["orders"].columns = columns(
        id="bigint", total="numeric(12,2)", note="text"
    )
    database.hidden = {"secret"}

    catalog = await source(cursor_column="").discover()

    assert catalog.to_dict(discovered_at="now")["streams"] == [
        {
            "name": "table:public.orders",
            "fields": [
                {"name": "id", "type": "bigint"},
                {"name": "total", "type": "numeric(12,2)"},
                {"name": "note", "type": "text"},
            ],
            "primary_key": ["id"],
            "supported_sync_modes": ["full", "incremental"],
        }
    ]


async def test_discover_leaves_out_tables_without_primary_key(database):
    database.data = {"keyed": table(), "keyless": table(key=())}

    assert list(await discovered(database)) == [stream("keyed")]


async def test_discover_offers_incremental_only_with_an_orderable_column(database):
    database.data = {"labels": table(), "events": table()}
    database.data["labels"].columns = columns(key=("code",), code="text", name="text")
    database.data["events"].columns = columns(
        id="uuid", at="time without time zone", day="date"
    )

    catalog = await discovered(database, cursor_column="")

    assert catalog[stream("labels")].supported_sync_modes == ["full"]
    assert catalog[stream("events")].supported_sync_modes == ["full", "incremental"]
    assert catalog[stream("events")].default_cursor_field is None


async def test_table_that_is_briefly_unreadable_stays_in_the_published_catalog(
    database,
):
    database.data = {"orders": table(), "items": table()}
    connector = Mock()
    connector.id = "1"
    connector.catalog = None
    connector.selected_streams = [full("orders"), full("items")]
    connector.configuration = DataSourceConfiguration(configuration())
    connector.index.api.connector_update_catalog = AsyncMock()
    publisher = CatalogPublisher(interval=0)

    async def publish():
        assert await publisher.publish(connector, source())
        connector.catalog = connector.index.api.connector_update_catalog.await_args[0][
            1
        ]
        return {stream_["name"]: stream_ for stream_ in connector.catalog["streams"]}

    readable = await publish()
    seen_at = connector.catalog["discovered_at"]
    database.hidden = {"items"}
    hidden = await publish()
    database.hidden = set()
    restored = await publish()

    assert list(hidden) == [stream("orders"), stream("items")]
    assert hidden[stream("items")]["unreadable"]["missed_discoveries"] == 1
    assert hidden[stream("items")]["unreadable"]["last_seen_at"] == seen_at
    assert hidden[stream("items")]["primary_key"] == ["id"]
    assert restored == readable


@pytest.mark.parametrize(
    "names, expected",
    [
        (("created_at", "updated_at"), "updated_at"),
        (("modified_at", "last_updated"), "modified_at"),
        (("created_at", "row_modification_time"), "row_modification_time"),
        (("created_at", "shipped_at"), None),
    ],
)
async def test_discover_guesses_the_cursor_from_timestamp_names(
    database, names, expected
):
    database.data = {"orders": table()}
    database.data["orders"].columns = columns(
        id="integer",
        updated="text",
        **dict.fromkeys(names, "timestamp with time zone"),
    )

    catalog = await discovered(database, cursor_column="")

    assert catalog[stream("orders")].default_cursor_field == expected


async def test_discover_prefers_the_configured_cursor_column(database):
    database.data = {"a": table(), "b": table()}
    for table_ in database.data.values():
        table_.columns = columns(
            id="integer", version="integer", updated_at="timestamp with time zone"
        )

    catalog = await discovered(
        database, cursor_column="version", table_cursor_columns="b:id"
    )

    assert catalog[stream("a")].default_cursor_field == "version"
    assert catalog[stream("b")].default_cursor_field == "id"


@pytest.mark.parametrize(
    "type_, category, mapping",
    [
        ("smallint", "N", {"type": "long"}),
        ("bigint", "N", {"type": "long"}),
        ("numeric(12,2)", "N", {"type": "double"}),
        ("double precision", "N", {"type": "double"}),
        ("boolean", "B", {"type": "boolean"}),
        ("timestamp with time zone", "D", {"type": "date"}),
        ("date", "D", {"type": "date"}),
        ("uuid", "U", {"type": "keyword"}),
        ("jsonb", "U", None),
        ("time without time zone", "D", None),
        ("money", "N", None),
        ("integer[]", "A", None),
        ("text", "S", None),
    ],
)
def test_field_mapping(type_, category, mapping):
    assert field_mapping(Column("c", type_, category, None)) == mapping


@pytest.mark.parametrize("stored", ["absent", None])
async def test_without_a_selection_every_configured_table_is_synced(
    es, connector_index, database, stored
):
    database.data = {"a": table(1), "b": table(1), "c": table(1)}
    if stored is None:
        connector_index.source["selected_streams"] = None

    await full_sync(connector_index, tables=["a", "b"])

    assert set(es.docs) == ids("a", 1) | ids("b", 1)
    assert es.mappings == {}

    database.data["a"].rows.append(row(2, updated_at=5))
    await incremental_sync(connector_index, tables=["a", "b"])

    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1)


async def test_empty_selection_selects_no_table(es, connector_index, database):
    database.data = {"a": table(1), "b": table(1)}
    select(connector_index)

    await full_sync(connector_index)

    assert database.read_ids == []
    assert es.docs == {}

    await incremental_sync(connector_index)

    assert database.read_ids == []
    assert es.docs == {}


async def test_deselecting_every_table_deletes_their_documents_like_deselecting_one(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    await full_sync(connector_index)

    select(connector_index)
    database.data["a"].rows.append(row(2, updated_at=5))
    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert database.read_ids == []
    assert set(es.docs) == ids("a", 1) | ids("b", 1)

    await full_sync(connector_index)

    assert database.read_ids == []
    assert es.docs == {}
    assert {
        stream_["state"]["retired"] for stream_ in streams(connector_index).values()
    } == {True}


async def test_empty_selection_keeps_the_documents_of_a_full_sync_that_completed_no_table(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4, 5, 6)}
    es.hold("xe_public_a_5")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: stream("a") in snapshot_streams(connector_index))
    await crash(job, connector_index, es)

    select(connector_index)
    database.read_ids.clear()
    await full_sync(connector_index)

    assert database.read_ids == []
    assert set(es.docs) == ids("a", 1, 2, 3, 4)


async def test_full_sync_reads_only_the_selected_tables(es, connector_index, database):
    database.data = {"a": table(1, 2), "b": table(1), "c": table(1)}
    select(connector_index, full("a"), incremental("c"))

    await full_sync(connector_index, tables="b")

    assert set(es.docs) == ids("a", 1, 2) | ids("c", 1)
    assert set(streams(connector_index)) == {stream("a"), stream("c")}


async def test_full_sync_saves_the_cursor_of_incremental_streams_only(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    select(connector_index, full("a"), incremental("b"))

    await full_sync(connector_index)

    assert streams(connector_index)[stream("a")]["state"]["cursor"] is None
    assert streams(connector_index)[stream("b")]["state"]["cursor"] == {
        "column": "updated_at",
        "value": "1",
        "pk": None,
    }


async def test_incremental_sync_reads_changes_of_incremental_streams_only(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2), "c": table(1, 2)}
    select(connector_index, full("a"), incremental("b"))
    await full_sync(connector_index)

    for name in database.data:
        database.data[name].rows.append(row(3, updated_at=5))
    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert {read.split("_")[0] for read in database.read_ids} == {"b"}
    assert "b_3" in database.read_ids
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2, 3)


async def test_selected_cursor_field_wins_over_the_configured_cursor_column(
    es, connector_index, database
):
    database.data = {"a": table(1, 2)}
    select(connector_index, incremental("a", cursor_field="id"))
    await full_sync(connector_index, cursor_column="updated_at")

    database.data["a"].rows.append(row(3, updated_at=0))
    database.read_ids.clear()
    await incremental_sync(connector_index, cursor_column="updated_at")

    # The first incremental sync starts at the highest value the full sync saw.
    assert database.read_ids == ["a_2", "a_3"]
    assert streams(connector_index)[stream("a")]["state"]["cursor"] == {
        "column": "id",
        "value": "3",
        "pk": [],
    }


async def test_incremental_stream_without_its_cursor_field_is_skipped(
    es, connector_index, database
):
    database.data = {"a": table(1)}
    select(connector_index, incremental("a", cursor_field="gone"))
    await full_sync(connector_index)

    database.read_ids.clear()
    await incremental_sync(connector_index)

    assert database.read_ids == []


async def test_deselected_stream_is_retired_by_the_next_full_sync(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2)}
    select(connector_index, full("a"), full("b"))
    await full_sync(connector_index)

    select(connector_index, full("a"))
    await incremental_sync(connector_index)
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2)

    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1, 2)
    assert streams(connector_index)[stream("b")] == {
        "stream": stream("b"),
        "state": {"retired": True},
        "complete": True,
    }

    await full_sync(connector_index)
    assert set(streams(connector_index)) == {stream("a")}


async def test_selected_table_the_user_may_not_read_anymore_keeps_its_documents(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    select(connector_index, full("a"), full("b"))
    await full_sync(connector_index)

    database.hidden = {"b"}
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1) | ids("b", 1)


async def test_selected_table_that_was_dropped_is_retired(
    es, connector_index, database
):
    database.data = {"a": table(1), "b": table(1)}
    select(connector_index, full("a"), full("b"))
    await full_sync(connector_index)

    del database.data["b"]
    await full_sync(connector_index)

    assert set(es.docs) == ids("a", 1)


async def test_selection_of_another_schema_syncs_nothing(es, connector_index, database):
    database.data = {"a": table(1)}
    select(connector_index, {"name": "table:other.a", "sync_mode": "full"})

    await full_sync(connector_index)

    assert es.docs == {}


async def test_changed_selection_does_not_resume_the_unfinished_full_sync(
    es, connector_index, database
):
    database.data = {"a": table(1, 2, 3, 4, 5, 6), "b": table(1)}
    select(connector_index, full("a"), full("b"))
    es.hold("xe_public_a_5")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: stream("a") in snapshot_streams(connector_index))
    await crash(job, connector_index, es)

    select(connector_index, full("a"))
    database.read_ids.clear()
    await full_sync(connector_index)

    assert database.read_ids == [f"a_{key}" for key in range(1, 7)]
    assert set(es.docs) == ids("a", 1, 2, 3, 4, 5, 6)


async def test_unchanged_selection_resumes_the_unfinished_full_sync(
    es, connector_index, database
):
    database.data = {"a": table(1, 2), "b": table(1, 2, 3, 4, 5, 6)}
    select(connector_index, full("a"), full("b"))
    es.hold("xe_public_b_5")
    runner, _ = create_job(connector_index)
    job = asyncio.create_task(runner.execute())
    await until(lambda: stream("b") in snapshot_streams(connector_index))
    await crash(job, connector_index, es)

    database.read_ids.clear()
    await full_sync(connector_index)

    assert database.read_ids == [f"b_{key}" for key in range(1, 7)]
    assert set(es.docs) == ids("a", 1, 2) | ids("b", 1, 2, 3, 4, 5, 6)


async def test_selected_streams_get_explicit_mappings(es, connector_index, database):
    database.data = {"orders": table(1), "other": table(1)}
    database.data["orders"].columns = columns(
        id="integer", name="text", updated_at="timestamp with time zone"
    )
    select(connector_index, incremental("orders"))

    await full_sync(connector_index)

    assert es.mappings == {
        "public_orders_id": {"type": "long"},
        "public_orders_updated_at": {"type": "date"},
    }


async def test_advanced_rules_ignore_the_selection(es, connector_index, database):
    database.data = {"a": table(1), "b": table(1)}
    database.query_results = {"SELECT * FROM b": (["id", "name"], [(1, "row 1")])}
    select(connector_index, full("a"))

    _, job_index = await run_job(
        connector_index,
        filtering={
            "advanced_snippet": {
                "value": [{"tables": ["b"], "query": "SELECT * FROM b"}]
            }
        },
    )

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert {doc[STREAM_FIELD][:6] for doc in es.docs.values()} == {"query:"}
