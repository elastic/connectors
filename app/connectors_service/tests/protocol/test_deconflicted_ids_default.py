#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Which connectors of the SQL sources get deconflicted document ids when the service prepares them."""

from unittest.mock import AsyncMock, Mock

import pytest
from connectors_sdk.source import (
    DEFAULT_CONFIGURATION,
    BaseDataSource,
    DataSourceConfiguration,
)

from connectors.cli.connector import Connector as CLIConnector
from connectors.config import _default_config
from connectors.dead_letter import framework_configuration
from connectors.protocol import Connector
from connectors.utils import get_source_klass

SOURCES = _default_config()["sources"]
SQL_SERVICE_TYPES = ["postgresql", "mysql", "mssql", "oracle"]
FIELD = "deconflicted_ids"
SYNCED = {
    "status": "connected",
    "last_synced": "2026-01-02T03:04:05+00:00",
    "last_sync_status": "completed",
    "last_indexed_document_count": 1000,
    "sync_cursor": {"checkpoint": {"streams": [], "snapshot": None}},
}


def defaults(service_type):
    source_klass = get_source_klass(SOURCES[service_type])
    configuration = source_klass.get_simple_configuration()
    for name, field in framework_configuration(source_klass).items():
        configuration.setdefault(name, DEFAULT_CONFIGURATION | field)
    return configuration


def configuration_before_the_field(service_type):
    """What a service or a Kibana without the field stored for a connector."""
    configuration = defaults(service_type)
    del configuration[FIELD]
    return configuration


async def prepared(service_type, configuration, **fields):
    """The connector document after the service prepared it."""
    source = {"service_type": service_type, "configuration": configuration} | fields
    connector_doc = {"_id": "1", "_seq_no": 1, "_primary_term": 1, "_source": source}

    async def update(doc_id, doc, **_):
        source["configuration"] = source["configuration"] | doc.pop("configuration", {})
        source.update(doc)

    index = Mock()
    index.fetch_response_by_id = AsyncMock(return_value=connector_doc)
    index.update = AsyncMock(side_effect=update)
    connector = Connector(elastic_index=index, doc_source=connector_doc)
    await connector.prepare(
        {"connector_id": "1", "service_type": service_type}, SOURCES
    )
    return source


def source_value(service_type, configuration):
    klass = get_source_klass(SOURCES[service_type])
    return klass(DataSourceConfiguration(configuration))._deconflicted_ids


@pytest.mark.parametrize("service_type", SQL_SERVICE_TYPES)
@pytest.mark.parametrize(
    "fields",
    [
        pytest.param(SYNCED, id="synced"),
        pytest.param({"status": "configured", "last_synced": None}, id="never synced"),
        pytest.param(
            {"status": "needs_configuration", "is_native": True},
            id="created by a Kibana without the field",
        ),
    ],
)
async def test_connector_that_exists_keeps_the_released_ids(service_type, fields):
    stored = configuration_before_the_field(service_type)
    stored["host"]["value"] = "db.example.com"

    connector = await prepared(service_type, stored, **fields)

    configuration = connector["configuration"]
    assert configuration[FIELD] == defaults(service_type)[FIELD] | {"value": False}
    assert configuration["host"]["value"] == "db.example.com"
    assert source_value(service_type, configuration) is False
    assert connector["status"] == fields["status"]


@pytest.mark.parametrize("service_type", SQL_SERVICE_TYPES)
async def test_connector_with_an_empty_configuration_gets_deconflicted_ids(
    service_type,
):
    connector = await prepared(service_type, {}, status="created")

    assert connector["configuration"] == defaults(service_type)
    assert connector["configuration"][FIELD]["value"] is True
    assert connector["status"] == "needs_configuration"
    assert source_value(service_type, connector["configuration"]) is True


@pytest.mark.parametrize("service_type", SQL_SERVICE_TYPES)
@pytest.mark.parametrize("value", [True, False])
async def test_connector_created_with_the_field_keeps_its_value(service_type, value):
    stored = defaults(service_type)
    stored[FIELD]["value"] = value

    connector = await prepared(service_type, stored, status="configured")

    assert connector["configuration"][FIELD]["value"] is value
    assert source_value(service_type, connector["configuration"]) is value


@pytest.mark.parametrize("service_type", SQL_SERVICE_TYPES)
async def test_partial_configuration_without_the_field_gets_the_released_ids(
    service_type,
):
    stored = {"host": {"value": "db.example.com"}, "port": {"value": 5432}}

    connector = await prepared(service_type, stored, status="created")

    configuration = connector["configuration"]
    assert configuration.keys() == defaults(service_type).keys()
    assert configuration[FIELD]["value"] is False
    assert configuration["host"]["value"] == "db.example.com"
    assert configuration["host"]["label"] == "Host"


@pytest.mark.parametrize("service_type", SQL_SERVICE_TYPES)
async def test_partial_configuration_with_the_field_keeps_its_value(service_type):
    stored = {"host": {"value": "db.example.com"}, FIELD: {"value": True}}

    connector = await prepared(service_type, stored, status="created")

    configuration = connector["configuration"]
    assert configuration[FIELD] == defaults(service_type)[FIELD]
    assert source_value(service_type, configuration) is True


@pytest.mark.parametrize("service_type", SQL_SERVICE_TYPES)
def test_cli_creates_connectors_with_deconflicted_ids(service_type):
    configuration = CLIConnector(
        {"host": "http://nowhere.com:9200"}
    ).service_type_configuration(SOURCES[service_type])

    assert configuration[FIELD]["value"] is True


class Fruit(BaseDataSource):
    @classmethod
    def get_default_configuration(cls):
        return {
            "old": {"type": "str", "value": "kept"},
            "new": {"type": "str", "value": "for new connectors"},
            "other": {"type": "str", "value": "default"},
        }

    @classmethod
    def existing_connector_values(cls):
        return {"new": "for connectors that exist", "old": "ignored"}


async def test_missing_field_gets_the_value_for_connectors_that_exist():
    sources = {"fruit": "tests.protocol.test_deconflicted_ids_default:Fruit"}
    stored = Fruit.get_simple_configuration()
    del stored["new"]
    del stored["other"]
    source = {"service_type": "fruit", "configuration": stored}
    connector_doc = {"_id": "1", "_seq_no": 1, "_primary_term": 1, "_source": source}
    index = Mock()
    index.fetch_response_by_id = AsyncMock(return_value=connector_doc)
    index.update = AsyncMock()

    connector = Connector(elastic_index=index, doc_source=connector_doc)
    await connector.prepare({"connector_id": "1", "service_type": "fruit"}, sources)

    expected = Fruit.get_simple_configuration()
    assert index.update.await_args.kwargs["doc"]["configuration"] == {
        "new": expected["new"] | {"value": "for connectors that exist"},
        "other": expected["other"],
    }
    assert Fruit.get_simple_configuration()["new"]["value"] == "for new connectors"


def test_sources_change_no_value_for_connectors_that_exist_by_default():
    assert BaseDataSource.existing_connector_values() == {}


@pytest.mark.parametrize("service_type", SQL_SERVICE_TYPES)
async def test_configuration_with_only_framework_fields_is_a_new_connector(
    service_type,
):
    source_klass = get_source_klass(SOURCES[service_type])
    stored = {
        name: DEFAULT_CONFIGURATION | field
        for name, field in framework_configuration(source_klass).items()
    }
    assert stored

    connector = await prepared(service_type, stored, status="created")

    assert connector["configuration"] == defaults(service_type)
    assert connector["configuration"][FIELD]["value"] is True


@pytest.mark.parametrize("service_type", SQL_SERVICE_TYPES)
@pytest.mark.parametrize("value", [True, False])
async def test_connector_that_gains_the_framework_fields_keeps_its_value(
    service_type, value
):
    source_klass = get_source_klass(SOURCES[service_type])
    stored = source_klass.get_simple_configuration()
    stored[FIELD]["value"] = value

    connector = await prepared(service_type, stored, **SYNCED)

    configuration = connector["configuration"]
    assert configuration.keys() == defaults(service_type).keys()
    assert configuration[FIELD]["value"] is value


@pytest.mark.parametrize("service_type", SQL_SERVICE_TYPES)
async def test_connector_from_before_both_gets_the_released_ids(service_type):
    stored = get_source_klass(SOURCES[service_type]).get_simple_configuration()
    del stored[FIELD]

    connector = await prepared(service_type, stored, **SYNCED)

    configuration = connector["configuration"]
    assert configuration.keys() == defaults(service_type).keys()
    assert configuration[FIELD]["value"] is False
