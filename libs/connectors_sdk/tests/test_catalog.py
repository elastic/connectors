#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import pytest

from connectors_sdk.catalog import Catalog, Field, SelectedStream, Stream
from connectors_sdk.source import BaseDataSource, DataSourceConfiguration


class DataSource(BaseDataSource):
    @classmethod
    def get_default_configuration(cls):
        return {}


def source():
    return DataSource(configuration=DataSourceConfiguration({}))


def test_catalog_is_published_in_the_shape_the_connector_document_stores():
    catalog = Catalog(
        [
            Stream(
                name="table:public.orders",
                fields=[Field("id", "bigint"), Field("updated_at", "timestamp")],
                primary_key=["id"],
                supported_sync_modes=["full", "incremental"],
                default_cursor_field="updated_at",
            ),
            Stream(name="table:public.notes"),
        ]
    )

    assert catalog.to_dict(discovered_at="2026-12-15T10:00:00+00:00") == {
        "discovered_at": "2026-12-15T10:00:00+00:00",
        "streams": [
            {
                "name": "table:public.orders",
                "fields": [
                    {"name": "id", "type": "bigint"},
                    {"name": "updated_at", "type": "timestamp"},
                ],
                "primary_key": ["id"],
                "supported_sync_modes": ["full", "incremental"],
                "default_cursor_field": "updated_at",
            },
            {
                "name": "table:public.notes",
                "fields": [],
                "primary_key": [],
                "supported_sync_modes": ["full"],
            },
        ],
    }


@pytest.mark.asyncio
async def test_source_has_no_catalog_and_no_mappings_by_default():
    with pytest.raises(NotImplementedError):
        await source().discover()

    assert await source().stream_mappings() == {}


def test_source_has_no_selection_by_default():
    assert source().selected_streams() is None
    assert source().selected_stream("table:public.orders") is None


def test_empty_selection_is_a_selection_of_no_stream():
    data_source = source()

    data_source.set_selected_streams([])

    assert data_source.selected_streams() == {}
    assert data_source.selected_stream("table:public.orders") is None


def test_selection_is_handed_over_as_stored_on_the_connector():
    data_source = source()

    data_source.set_selected_streams(
        [
            {"name": "a", "sync_mode": "incremental", "cursor_field": "updated_at"},
            {"name": "b", "sync_mode": "full"},
            {"name": "c"},
            {"sync_mode": "full"},
            SelectedStream("d", "streaming"),
        ]
    )

    assert data_source.selected_streams() == {
        "a": SelectedStream("a", "incremental", "updated_at"),
        "b": SelectedStream("b", "full"),
        "c": SelectedStream("c", "full"),
        "d": SelectedStream("d", "streaming"),
    }
    assert data_source.selected_stream("a").cursor_field == "updated_at"


def test_selection_is_cleared():
    data_source = source()
    data_source.set_selected_streams([{"name": "a"}])

    data_source.set_selected_streams(None)

    assert data_source.selected_streams() is None
