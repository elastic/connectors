#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import pytest
from connectors_sdk.source import ConfigurableFieldValueError, DataSourceConfiguration

from connectors.sources.mssql import MSSQLDataSource
from connectors.sources.oracle import OracleDataSource
from connectors.sources.postgresql import PostgreSQLDataSource
from tests.sources.support import create_source

SOURCES = [PostgreSQLDataSource, MSSQLDataSource, OracleDataSource]


def fill_required_fields(source):
    for field in source.configuration._config.values():
        if field.required and field.is_value_empty():
            field.value = [field.name] if field.field_type == "list" else field.name


@pytest.mark.asyncio
@pytest.mark.parametrize("source_class", SOURCES)
@pytest.mark.parametrize("fetch_size", [0, -1])
async def test_validate_config_rejects_a_stored_nonpositive_fetch_size(
    source_class, fetch_size
):
    async with create_source(source_class, port=1, fetch_size=fetch_size) as source:
        fill_required_fields(source)
        # A connector saved before the field had a validation has none stored.
        source.configuration.get_field("fetch_size").validations = []

        with pytest.raises(ConfigurableFieldValueError) as error:
            await source.validate_config()

    assert str(error.value) == (
        f"'Rows fetched per request' (fetch_size) is {fetch_size} and must be greater than 0. "
        "Set it to a positive number, or clear it to use the default of 50."
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("source_class", SOURCES)
async def test_validate_config_rejects_a_new_nonpositive_fetch_size(source_class):
    async with create_source(source_class, port=1, fetch_size=0) as source:
        fill_required_fields(source)

        with pytest.raises(
            ConfigurableFieldValueError, match="should be greater than 0"
        ):
            await source.validate_config()


@pytest.mark.asyncio
@pytest.mark.parametrize("source_class", SOURCES)
@pytest.mark.parametrize("fetch_size", [None, 1, 50])
async def test_validate_config_accepts_an_empty_or_positive_fetch_size(
    source_class, fetch_size
):
    async with create_source(source_class, port=1, fetch_size=fetch_size) as source:
        fill_required_fields(source)

        await source.validate_config()

    assert source.configuration["fetch_size"] == (fetch_size or 50)


@pytest.mark.asyncio
@pytest.mark.parametrize("source_class", SOURCES)
async def test_validate_config_accepts_a_configuration_without_the_field(source_class):
    configuration = source_class.get_default_configuration()
    del configuration["fetch_size"]
    configuration["port"]["value"] = 1
    source = source_class(configuration=DataSourceConfiguration(configuration))
    fill_required_fields(source)

    try:
        await source.validate_config()
    finally:
        await source.close()
