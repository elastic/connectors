#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
from unittest.mock import AsyncMock, Mock, patch

import pytest
from connectors_sdk.catalog import Catalog, Field, SelectedStream, Stream
from connectors_sdk.source import (
    BaseDataSource,
    DataSourceConfiguration,
)
from elasticsearch import ApiError

from connectors.catalog import (
    CatalogPublisher,
    selection_fingerprint,
    supports_discovery,
)

CATALOG = Catalog(
    [Stream("table:public.orders", [Field("id", "bigint")], primary_key=["id"])]
)
STREAMS = [
    {
        "name": "table:public.orders",
        "fields": [{"name": "id", "type": "bigint"}],
        "primary_key": ["id"],
        "supported_sync_modes": ["full"],
    }
]


def api_error(status, message):
    return ApiError(message, meta=Mock(status=status), body={"error": message})


NO_ENDPOINT = api_error(
    400, "no handler found for uri [/_connector/1/_catalog] and method [PUT]"
)


class DiscoveringSource(BaseDataSource):
    discover = AsyncMock(return_value=CATALOG)

    @classmethod
    def get_default_configuration(cls):
        return {}


class PlainSource(BaseDataSource):
    @classmethod
    def get_default_configuration(cls):
        return {}


@pytest.fixture
def data_source():
    DiscoveringSource.discover = AsyncMock(return_value=CATALOG)
    return DiscoveringSource(configuration=DataSourceConfiguration({}))


def connector(catalog=None, host="db"):
    connector = Mock()
    connector.id = "1"
    connector.catalog = catalog
    connector.configuration = DataSourceConfiguration({"host": {"value": host}})
    connector.index.api.connector_update_catalog = AsyncMock()
    connector.index.update = AsyncMock()
    return connector


def test_only_a_source_that_overrides_discover_has_a_catalog():
    assert supports_discovery(DiscoveringSource)
    assert not supports_discovery(PlainSource)


async def test_catalog_is_published_through_the_catalog_endpoint(data_source):
    connector_ = connector()

    assert await CatalogPublisher().publish(connector_, data_source)

    connector_.index.api.connector_update_catalog.assert_awaited_once()
    connector_id, catalog = connector_.index.api.connector_update_catalog.await_args[0]
    assert connector_id == "1"
    assert catalog["streams"] == STREAMS
    assert catalog["discovered_at"]
    connector_.index.update.assert_not_awaited()


async def test_catalog_is_written_to_the_document_when_the_endpoint_is_missing(
    data_source,
):
    publisher = CatalogPublisher(interval=0)
    connector_ = connector()
    connector_.index.api.connector_update_catalog.side_effect = NO_ENDPOINT

    assert await publisher.publish(connector_, data_source)
    assert await publisher.publish(connector_, data_source)

    connector_.index.api.connector_update_catalog.assert_awaited_once()
    assert connector_.index.update.await_count == 2
    assert connector_.index.update.await_args[1]["doc"]["catalog"]["streams"] == STREAMS


async def test_source_without_discover_publishes_nothing():
    connector_ = connector()
    source = PlainSource(configuration=DataSourceConfiguration({}))

    assert not await CatalogPublisher().publish(connector_, source)

    connector_.index.api.connector_update_catalog.assert_not_awaited()


async def test_discovery_waits_for_the_interval(data_source):
    publisher = CatalogPublisher(interval=300)
    with patch("connectors.catalog.time.monotonic", return_value=1000):
        assert await publisher.publish(connector(), data_source)
    with patch("connectors.catalog.time.monotonic", return_value=1299):
        assert not await publisher.publish(connector(catalog={}), data_source)
    with patch("connectors.catalog.time.monotonic", return_value=1300):
        assert await publisher.publish(connector(catalog={}), data_source)

    assert data_source.discover.await_count == 2


async def test_discovery_runs_again_when_the_configuration_changed(data_source):
    publisher = CatalogPublisher(interval=300)

    assert await publisher.publish(connector(), data_source)
    assert await publisher.publish(connector(catalog={}, host="other"), data_source)
    assert not await publisher.publish(connector(catalog={}, host="other"), data_source)


async def test_discovery_runs_again_when_the_connector_lost_its_catalog(data_source):
    publisher = CatalogPublisher(interval=300)

    assert await publisher.publish(connector(), data_source)
    assert await publisher.publish(connector(catalog=None), data_source)


async def test_failed_discovery_is_logged_and_waits_for_the_interval(data_source):
    publisher = CatalogPublisher(interval=300)
    data_source.discover.side_effect = Exception("permission denied")
    connector_ = connector(catalog={})

    assert not await publisher.publish(connector_, data_source)
    assert not await publisher.publish(connector_, data_source)

    connector_.log_warning.assert_called_once()
    assert data_source.discover.await_count == 1


async def test_failed_first_discovery_waits_for_the_interval(data_source):
    publisher = CatalogPublisher(interval=300)
    data_source.discover.side_effect = Exception("permission denied")
    connector_ = connector(catalog=None)

    assert not await publisher.publish(connector_, data_source)
    assert not await publisher.publish(connector_, data_source)

    assert data_source.discover.await_count == 1


async def test_failed_catalog_write_does_not_raise(data_source):
    connector_ = connector()
    connector_.index.api.connector_update_catalog.side_effect = api_error(
        500, "internal"
    )

    assert not await CatalogPublisher().publish(connector_, data_source)

    connector_.index.update.assert_not_awaited()


def test_selection_fingerprint_ignores_the_order_of_the_streams():
    a = SelectedStream("a", "incremental", "updated_at")
    b = SelectedStream("b")

    assert selection_fingerprint({"a": a, "b": b}) == selection_fingerprint(
        {"b": b, "a": a}
    )
    assert selection_fingerprint({"a": a}) != selection_fingerprint(
        {"a": SelectedStream("a", "incremental", "id")}
    )
