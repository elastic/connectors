#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""What is stored on the streaming job document of a connector, see docs/STREAMING.md.

A connector has one streaming job, the document `<connector id>-streaming`. It holds
the position of the reader, the lease and write epoch of its worker, the restart
state and one entry per stream:

    "streams": {
        "<name>": {
            "definition": "<hash of name, key, cursor field and sync mode>",
            "snapshot": "pending" | "done",
            "start_position": <the state a full sync completed the stream with>,
            "status": "...",
            "indexed_document_count": 0,
            "deleted_document_count": 0,
            "rejected_document_count": 0
        }
    }
"""

import copy
import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from connectors_sdk.catalog import SYNC_MODE_STREAMING
from connectors_sdk.utils import iso_utc

STREAMING_JOB_SUFFIX = "-streaming"
# The name the position of the reader has among the checkpoints the sink acknowledges.
POSITION_STREAM = "_position"
SNAPSHOT_PENDING = "pending"
SNAPSHOT_DONE = "done"
MAX_EVENTS = 20
# The counters of a sync job are mapped as integers, a higher value makes Elasticsearch reject the document.
MAX_COUNTER = 2**31 - 1
RESTART_DELAY = 15
RESTART_MAX_DELAY = 900
# A job that ran this long without failing starts counting its failures again.
RESTART_RESET_AFTER = 900
MAX_ERROR_LENGTH = 1000

INDEXED_DOCUMENT_COUNT = "indexed_document_count"
INDEXED_DOCUMENT_VOLUME = "indexed_document_volume"
DELETED_DOCUMENT_COUNT = "deleted_document_count"
REJECTED_DOCUMENT_COUNT = "rejected_document_count"
REJECTED_DOCUMENTS = "rejected_documents"
JOB_COUNTERS = (
    INDEXED_DOCUMENT_COUNT,
    INDEXED_DOCUMENT_VOLUME,
    DELETED_DOCUMENT_COUNT,
    REJECTED_DOCUMENT_COUNT,
)
STREAM_COUNTERS = (
    INDEXED_DOCUMENT_COUNT,
    DELETED_DOCUMENT_COUNT,
    REJECTED_DOCUMENT_COUNT,
)
BASIC_RULE_FIELDS = ("id", "policy", "field", "rule", "value", "order")

RUNNING = ("in_progress", "canceling")


def streaming_job_id(connector_id):
    return f"{connector_id}{STREAMING_JOB_SUFFIX}"


def restart_delay(failures):
    """Seconds before the attempt that follows the given number of failures in a row."""
    return min(RESTART_DELAY * 2 ** max(failures - 1, 0), RESTART_MAX_DELAY)


def saturate(value):
    return min(int(value or 0), MAX_COUNTER)


def parse_time(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def after(seconds):
    return iso_utc(datetime.now(tz=timezone.utc) + timedelta(seconds=seconds))


def passed(value):
    moment = parse_time(value)
    return moment is not None and moment <= datetime.now(tz=timezone.utc)


def next_write_epoch(*floors):
    """Streaming claims take the odd epochs, so they never share one with a claim that counts on the connector document."""
    epoch = max(int(floor or 0) for floor in floors) + 1
    return epoch + (epoch + 1) % 2


def streaming_enabled(connector):
    return connector.streaming_sync_scheduling.get("enabled", False) is True


def _catalog_keys(connector):
    catalog = connector.catalog or {}
    return {
        stream.get("name"): stream.get("primary_key")
        for stream in catalog.get("streams") or []
    }


def stream_definition(name, key=None, cursor_field=None, sync_mode=SYNC_MODE_STREAMING):
    return hashlib.sha256(
        json.dumps([name, key, cursor_field, sync_mode], default=str).encode()
    ).hexdigest()


def wanted_definitions(connector):
    """The definition of every stream the connector selects for streaming, `None` when it has no selection and streams whatever a full sync prepared."""
    selected = connector.selected_streams
    if not selected:
        return None
    keys = _catalog_keys(connector)
    return {
        stream["name"]: stream_definition(
            stream["name"],
            keys.get(stream["name"]),
            stream.get("cursor_field") or None,
            SYNC_MODE_STREAMING,
        )
        for stream in selected
        if stream.get("name") and stream.get("sync_mode") == SYNC_MODE_STREAMING
    }


def has_streaming_streams(connector):
    wanted = wanted_definitions(connector)
    return wanted is None or bool(wanted)


def connector_snapshot(connector):
    return {
        "id": connector.id,
        "filtering": connector.filtering.get_active_filter().transform_filtering(),
        "index_name": connector.index_name,
        "language": connector.language,
        "pipeline": connector.pipeline.data,
        "service_type": connector.service_type,
        "configuration": connector.configuration.to_dict(),
        "selected_streams": connector.selected_streams,
    }


def _settings(configuration, filtering, pipeline):
    # Elasticsearch formats the dates of a rule its own way in the copy, so only what a rule does is compared.
    return (
        {key: configuration[key] for key in configuration.to_dict()},
        [
            [rule.get(name) for name in BASIC_RULE_FIELDS]
            for rule in filtering.basic_rules
        ],
        filtering.get_advanced_rules(),
        dict(pipeline),
    )


def _differs(one, other):
    return json.dumps(one, sort_keys=True, default=str) != json.dumps(
        other, sort_keys=True, default=str
    )


def empty_counters(names):
    return dict.fromkeys(names, 0)


def pending_stream(definition):
    return {
        "definition": definition,
        "snapshot": SNAPSHOT_PENDING,
        "start_position": None,
        "status": "pending",
        "error": None,
    } | empty_counters(STREAM_COUNTERS)


def event(generation, from_status, to_status, reason):
    return {
        "generation": generation,
        "from": from_status,
        "to": to_status,
        "reason": str(reason)[:MAX_ERROR_LENGTH],
    }


@dataclass
class Refresh:
    """What has to change on the streaming job so it matches its connector."""

    doc: dict = field(default_factory=dict)
    streams: dict = field(default_factory=dict)
    reasons: list = field(default_factory=list)
    # The configuration points at other data, so the position and the snapshots are worthless.
    invalidated: bool = False
    # The streams as they are after the refresh.
    result: dict = field(default_factory=dict)

    @property
    def changed(self):
        return bool(self.reasons)

    @property
    def reason(self):
        return ", ".join(self.reasons)

    def startable(self):
        return any(
            stream.get("snapshot") == SNAPSHOT_DONE for stream in self.result.values()
        )

    def reading(self, status):
        """The status of every stream that is read from here on."""
        for name, stream in self.result.items():
            if stream.get("snapshot") == SNAPSHOT_DONE:
                self.streams[name] = (self.streams.get(name) or {}) | {
                    "status": status,
                    "error": None,
                }

    def new_generation(self, generation):
        """A new generation counts from zero."""
        self.doc.update(
            {"generation": generation}
            | empty_counters(JOB_COUNTERS)
            | {REJECTED_DOCUMENTS: []}
        )
        for name in self.result:
            self.streams[name] = self.streams.get(name, {}) | empty_counters(
                STREAM_COUNTERS
            )
        return generation


def plan_refresh(job, connector, source_klass):
    """Compares the settings and the selection the job was last started with to the connector."""
    refresh = Refresh(result=copy.deepcopy(job.streams))

    stored = _settings(job.configuration, job.filtering, job.pipeline)
    current = _settings(
        connector.configuration,
        connector.filtering.get_active_filter(),
        connector.pipeline,
    )
    for name, old, new in zip(
        ("configuration", "sync rules", "sync rules", "pipeline"),
        stored,
        current,
        strict=True,
    ):
        if _differs(old, new) and f"the {name} changed" not in refresh.reasons:
            refresh.reasons.append(f"the {name} changed")

    safe = set(getattr(source_klass, "position_safe_fields", ()))
    unsafe = sorted(
        key
        for key in set(stored[0]) | set(current[0])
        if key not in safe and _differs(stored[0].get(key), current[0].get(key))
    )
    if unsafe and (
        job.position is not None
        or any(s.get("snapshot") == SNAPSHOT_DONE for s in job.streams.values())
    ):
        refresh.invalidated = True
        refresh.reasons.append(
            f"new snapshots are needed because {', '.join(unsafe)} changed"
        )
        refresh.doc.update({"position": None, "checkpointed_at": None})
        for name, stream in job.streams.items():
            refresh.streams[name] = pending_stream(stream.get("definition"))
            refresh.result[name] = refresh.streams[name]

    wanted = wanted_definitions(connector)
    if wanted is not None:
        added, redefined, removed = [], [], []
        for name in job.streams:
            if name not in wanted:
                refresh.streams[name] = None
                refresh.result.pop(name, None)
                removed.append(name)
        for name, definition in wanted.items():
            stream = job.streams.get(name)
            if stream is not None and stream.get("definition") == definition:
                continue
            (added if stream is None else redefined).append(name)
            refresh.streams[name] = pending_stream(definition)
            refresh.result[name] = refresh.streams[name]
        for label, names in (
            ("selected", added),
            ("changed", redefined),
            ("no longer selected", removed),
        ):
            if names:
                refresh.reasons.append(f"{', '.join(sorted(names))} {label}")

    if refresh.changed or _differs(
        job.get("connector", "selected_streams", default=[]),
        connector.selected_streams,
    ):
        refresh.doc["connector"] = connector_snapshot(connector)
    return refresh


def seed_streams(job, connector, checkpoints):
    """The stream entries after a full sync completed with the given final checkpoints by stream.

    Returns the changes to `streams`. A stream the full sync left a state for can be streamed from it.
    """
    wanted = wanted_definitions(connector)
    keys = _catalog_keys(connector)
    if wanted is None:
        wanted = {
            name: stream_definition(name, keys.get(name))
            for name, checkpoint in checkpoints.items()
            if checkpoint.complete and isinstance(checkpoint.state, dict)
        }
    streams: dict = {name: None for name in job.streams if name not in wanted}
    for name, definition in wanted.items():
        checkpoint = checkpoints.get(name)
        entry = pending_stream(definition)
        if (
            checkpoint is not None
            and checkpoint.complete
            and isinstance(checkpoint.state, dict)
        ):
            entry |= {
                "snapshot": SNAPSHOT_DONE,
                "start_position": checkpoint.state,
            }
        streams[name] = entry
    return streams


def apply_write(source, params, now):
    """Applies the parameters of the write script to a copy of the document held in memory, `now` is a datetime."""
    source.update(copy.deepcopy(params.get("doc") or {}))
    if params.get("streams"):
        streams = source.get("streams")
        if not isinstance(streams, dict):
            streams = source["streams"] = {}
        for name, changes in params["streams"].items():
            if changes is None:
                streams.pop(name, None)
            elif isinstance(streams.get(name), dict):
                streams[name].update(copy.deepcopy(changes))
            else:
                streams[name] = copy.deepcopy(changes)
    if params.get("event"):
        events = source.get("events")
        if not isinstance(events, list):
            events = source["events"] = []
        events.append(copy.deepcopy(params["event"]) | {"at": iso_utc(now)})
        del events[: -params["max_events"]]
    if params.get("lease") is not None:
        source["last_seen"] = iso_utc(now)
        source["lease_expires_at"] = iso_utc(
            now + timedelta(milliseconds=params["lease"])
        )


async def release_resources(source_klass, configuration, connector_id, logger_):
    """Lets the source remove what streaming left on the backend that `configuration` points at."""
    source = source_klass(configuration=configuration)
    source.set_logger(logger_)
    source.set_connector_id(connector_id)
    try:
        await source.release_streaming_resources()
        return True
    except Exception as e:
        logger_.warning(
            f"Failed to release the streaming resources of the data source: {e}",
            exc_info=True,
        )
        return False
    finally:
        await source.close()
