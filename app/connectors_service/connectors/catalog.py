#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Publishes the stream catalog of a data source to its connector document.

The connector document gets

    "catalog": {
        "discovered_at": "...",
        "streams": [
            {
                "name": "...",
                "fields": [{"name": "...", "type": "..."}],
                "primary_key": ["..."],
                "supported_sync_modes": ["full", "incremental"],
                "default_cursor_field": "..."
            }
        ]
    }

A stream the last discovery did not return keeps its entry for a while, with

    "unreadable": {"reason": "...", "last_seen_at": "...", "missed_discoveries": 1}

and the user's choice is read from `selected_streams` next to it:

    [{"name": "...", "sync_mode": "incremental", "cursor_field": "..."}]
"""

import hashlib
import json
import time

from connectors_sdk.source import BaseDataSource
from connectors_sdk.utils import iso_utc
from elasticsearch import ApiError

from connectors.config import (
    DEFAULT_CATALOG_DISCOVERY_INTERVAL,
    DEFAULT_CATALOG_MISSING_STREAM_DISCOVERIES,
)

UNREADABLE = "unreadable"
NOT_DISCOVERED = (
    "The data source did not report the stream, it was removed or cannot be read"
)


def supports_discovery(source_klass):
    return getattr(source_klass, "discover", None) not in (
        None,
        BaseDataSource.discover,
    )


def is_missing_endpoint(error):
    return error.status_code in (400, 404, 405) and "no handler found" in str(error)


def selection_fingerprint(selected_streams):
    """The selection in a form that is the same for the same choices in any order."""
    return sorted(
        (stream.to_dict() for stream in selected_streams.values()),
        key=lambda stream: stream["name"],
    )


def keep_missing_streams(catalog, previous, selected_streams, limit):
    """Adds the streams of the previous catalog that the discovery did not return, until they were missing `limit` times in a row or the user deselected them."""
    found = {stream["name"] for stream in catalog["streams"]}
    selected = (
        None
        if selected_streams is None
        else {stream.get("name") for stream in selected_streams}
    )
    kept = []
    for stream in (previous or {}).get("streams") or []:
        name = stream.get("name")
        if name in found or (selected is not None and name not in selected):
            continue
        unreadable = stream.get(UNREADABLE) or {}
        missed = int(unreadable.get("missed_discoveries") or 0) + 1
        if missed >= limit:
            continue
        kept.append(
            stream
            | {
                UNREADABLE: {
                    "reason": NOT_DISCOVERED,
                    "last_seen_at": unreadable.get("last_seen_at")
                    or previous.get("discovered_at"),
                    "missed_discoveries": missed,
                }
            }
        )
    catalog["streams"].extend(kept)
    return [stream["name"] for stream in kept]


class CatalogPublisher:
    """Discovers the streams of a connector when its configuration changed or `interval` seconds passed."""

    def __init__(
        self,
        interval=DEFAULT_CATALOG_DISCOVERY_INTERVAL,
        missing_stream_discoveries=DEFAULT_CATALOG_MISSING_STREAM_DISCOVERIES,
    ):
        self.interval = interval
        self.missing_stream_discoveries = missing_stream_discoveries
        self._discovered = {}
        self._endpoint_available = None

    def _configuration_fingerprint(self, connector):
        return hashlib.sha256(
            json.dumps(
                connector.configuration.to_dict(), sort_keys=True, default=str
            ).encode()
        ).hexdigest()

    def _due(self, connector, fingerprint):
        if connector.id not in self._discovered:
            return True
        last_fingerprint, discovered_at, failed = self._discovered[connector.id]
        if connector.catalog is None and not failed:
            return True
        return (
            last_fingerprint != fingerprint
            or time.monotonic() - discovered_at >= self.interval
        )

    async def publish(self, connector, data_source):
        """Never raises: a connector without a catalog still syncs from its configuration."""
        if not supports_discovery(type(data_source)):
            return False

        try:
            fingerprint = self._configuration_fingerprint(connector)
            if not self._due(connector, fingerprint):
                return False

            # The streams of another configuration are gone for a reason.
            last = self._discovered.get(connector.id)
            reconfigured = last is not None and last[0] != fingerprint
            # A failed discovery waits for the next interval too.
            self._discovered[connector.id] = (fingerprint, time.monotonic(), True)
            discovered = await data_source.discover()
            catalog = discovered.to_dict(discovered_at=iso_utc())
            missing = keep_missing_streams(
                catalog,
                None if reconfigured else connector.catalog,
                connector.selected_streams,
                self.missing_stream_discoveries,
            )
            await self._write(connector, catalog)
            self._discovered[connector.id] = (fingerprint, time.monotonic(), False)
            connector.log_info(
                f"Published a catalog of {len(discovered.streams)} streams"
            )
            if missing:
                connector.log_warning(
                    f"The data source did not report {', '.join(missing)}, the catalog keeps them as unreadable"
                )
            return True
        except Exception as e:
            connector.log_warning(
                f"Could not discover the streams of the data source: {e}",
                exc_info=True,
            )
            return False

    async def _write(self, connector, catalog):
        if self._endpoint_available is not False:
            try:
                await connector.index.api.connector_update_catalog(
                    connector.id, catalog
                )
                self._endpoint_available = True
                return
            except ApiError as e:
                if not is_missing_endpoint(e):
                    raise
                connector.log_debug(
                    "Elasticsearch has no catalog endpoint, writing the catalog to the connector document"
                )
                self._endpoint_available = False

        await connector.index.update(doc_id=connector.id, doc={"catalog": catalog})
