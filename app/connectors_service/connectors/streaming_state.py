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
            "start_position": {
                "snapshot": "<id of the full sync that read the stream>",
                "state": <the state that full sync completed the stream with>,
                "destination": "<the index that full sync wrote to, as the checkpoints name it>"
            },
            "status": "...",
            "indexed_document_count": 0,
            "deleted_document_count": 0,
            "rejected_document_count": 0
        }
    }

A source with `streaming_snapshot_enabled` takes the snapshot of a pending stream in the
streaming job itself. While it does, `start_position` of the stream also has

    "own_snapshot": {
        "marker": "<stamped on every document of the stream until the snapshot is done>",
        "sweep": ["<the markers the documents of the stream had before>"],
        "rejected": false,
        "state": <the last acknowledged checkpoint of the stream>
    }
"""

import copy
import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from connectors_sdk.catalog import SYNC_MODE_STREAMING
from connectors_sdk.utils import iso_utc

from connectors.dead_letter import (
    DEAD_LETTER_COUNTERS,
    DEAD_LETTER_DATA_STREAM,
    DEAD_LETTER_ENABLED,
    DEAD_LETTER_MAX_DOCUMENT_SIZE,
    DEAD_LETTER_RETENTION,
)

# Where rejected documents go does not change what the source reads.
DEAD_LETTER_SETTINGS = (
    DEAD_LETTER_ENABLED,
    DEAD_LETTER_DATA_STREAM,
    DEAD_LETTER_RETENTION,
    DEAD_LETTER_MAX_DOCUMENT_SIZE,
)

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
    """The writers of the streaming job take the odd epochs, so they never share one with a claim that counts on the connector document."""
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


def wanted_definitions(connector, keys=None):
    """The definition of every stream the connector selects for streaming, `None` for a connector without a selection, which streams the streams a full sync prepared.

    `keys` are the primary keys by stream, those of the catalog unless given.
    """
    selected = connector.selected_streams
    if selected is None:
        return None
    if keys is None:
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


def start_position(snapshot_id, state=None, destination=None):
    return {"snapshot": snapshot_id, "state": state, "destination": destination}


def snapshot_of(stream):
    """The id of the full sync a stream entry was last compared with."""
    return ((stream or {}).get("start_position") or {}).get("snapshot")


def destination_of(stream):
    """The index the full sync wrote to that a stream entry starts from."""
    return ((stream or {}).get("start_position") or {}).get("destination")


def own_snapshot_of(stream):
    """The progress of the snapshot the streaming job takes of a stream itself, `None` if it takes none."""
    return ((stream or {}).get("start_position") or {}).get("own_snapshot")


def with_own_snapshot(stream, own):
    """The start position of a pending stream with the progress `own` of its snapshot."""
    return start_position(snapshot_of(stream)) | {"own_snapshot": own}


def snapshots_while_streaming(source_klass):
    return getattr(source_klass, "streaming_snapshot_enabled", False) is True


def full_sync_unfinished(connector):
    """Whether a full sync was interrupted and continues. Its sweep deletes documents that do not carry its marker."""
    checkpoint = (connector.sync_cursor or {}).get("checkpoint") or {}
    return bool(checkpoint.get("snapshot"))


def pending_stream(definition, snapshot_id=None):
    """A stream that waits for the next full sync. `snapshot_id` is the last one, which it does not start from."""
    return {
        "definition": definition,
        "snapshot": SNAPSHOT_PENDING,
        "start_position": start_position(snapshot_id),
        "status": "pending",
        "error": None,
    } | empty_counters(STREAM_COUNTERS)


def completed_snapshot(connector):
    """The id of the last completed full sync of the connector, the state it left for every stream it read to the end and the index it wrote to."""
    checkpoint = (connector.sync_cursor or {}).get("checkpoint") or {}
    snapshot_id = checkpoint.get("completed_snapshot")
    if snapshot_id is None:
        # The streams are then the ones of incremental syncs, which take no snapshot.
        return None, {}, None
    states = {
        stream["stream"]: stream["state"]
        for stream in checkpoint.get("streams") or []
        if stream.get("complete") and isinstance(stream.get("state"), dict)
    }
    return snapshot_id, states, checkpoint.get("destination")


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
    # The dead letter counters the job has, which follow the rejected documents they are a part of.
    dead_letter_counters: tuple = ()
    # The streaming job takes the snapshots of pending streams itself.
    takes_snapshots: bool = False

    @property
    def changed(self):
        return bool(self.reasons)

    @property
    def reason(self):
        return ", ".join(self.reasons)

    def read(self, stream):
        # After a change that points at other data the scheduler first releases what the job held, once the new source answers.
        return stream.get("snapshot") == SNAPSHOT_DONE or (
            self.takes_snapshots and not self.invalidated
        )

    def startable(self):
        return any(self.read(stream) for stream in self.result.values())

    def reading(self, status):
        """The status of every stream that is read from here on."""
        for name, stream in self.result.items():
            if self.read(stream):
                self.streams[name] = (self.streams.get(name) or {}) | {
                    "status": status,
                    "error": None,
                }

    def new_generation(self, generation):
        """A new generation counts from zero."""
        self.doc.update(
            {"generation": generation}
            | empty_counters(JOB_COUNTERS)
            | empty_counters(self.dead_letter_counters)
            | {REJECTED_DOCUMENTS: []}
        )
        for name in self.result:
            self.streams[name] = self.streams.get(name, {}) | empty_counters(
                STREAM_COUNTERS
            )
        return generation


def plan_refresh(job, connector, source_klass, forget=False):
    """Compares the job to its connector: settings, selection and the snapshots of the last completed full sync.

    The streaming job takes the snapshots over from the cursor of the connector, where the full
    sync left them. With `forget` it starts from none of them, for a job that lost its position.
    """
    refresh = Refresh(
        result=copy.deepcopy(job.streams),
        dead_letter_counters=tuple(
            key for key in DEAD_LETTER_COUNTERS if job.get(key) is not None
        ),
    )
    snapshot_id, states, destination = completed_snapshot(connector)
    refresh.takes_snapshots = snapshots_while_streaming(
        source_klass
    ) and not full_sync_unfinished(connector)
    if snapshots_while_streaming(source_klass):
        # A stream the full sync read without preparing it for streaming stays pending.
        states = {
            name: state
            for name, state in states.items()
            if source_klass.can_stream_from(state)
        }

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

    if job.index_name != connector.index_name:
        # The worker that claims the job under the new name finds that its snapshots are of another index.
        refresh.reasons.append("the index changed")

    safe = {*getattr(source_klass, "position_safe_fields", ()), *DEAD_LETTER_SETTINGS}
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
        forget = True
        refresh.reasons.append(
            f"new snapshots are needed because {', '.join(unsafe)} changed"
        )
        refresh.doc.update({"position": None, "checkpointed_at": None})

    wanted = wanted_definitions(connector)
    if wanted is None:
        keys = _catalog_keys(connector)
        # A cursor without a completed full sync does not say which streams there are.
        names = job.streams if snapshot_id is None else states
        wanted = {name: stream_definition(name, keys.get(name)) for name in names}
        undiscovered = {name: stream_definition(name) for name in names}
    else:
        # What the streams are for a catalog that lists none of them.
        undiscovered = wanted_definitions(connector, keys={}) or {}
    # A stream joins with the snapshot of a full sync the job has not seen. One that is selected later waits for the next.
    unseen = not forget and snapshot_id not in {
        snapshot_of(stream) for stream in job.streams.values()
    }
    added, redefined, removed, seeded = [], [], [], []
    for name in job.streams:
        if name not in wanted:
            refresh.streams[name] = None
            refresh.result.pop(name, None)
            removed.append(name)
    discovered = _catalog_keys(connector)
    for name, definition in wanted.items():
        stream = job.streams.get(name)
        if stream is not None and name not in discovered:
            # A catalog without the stream does not say that its key changed.
            definition = stream.get("definition") or definition
        entry = None
        if stream is None and not (unseen and name in states):
            added.append(name)
            entry = pending_stream(definition, snapshot_id)
        elif (
            stream is not None
            and stream.get("definition") == undiscovered[name]
            and definition != undiscovered[name]
            and not forget
        ):
            # The stream got its entry before the catalog listed it, which is no change of its key.
            entry = stream | {"definition": definition}
        elif stream is not None and stream.get("definition") != definition:
            redefined.append(name)
            entry = pending_stream(definition, snapshot_id)
        elif forget:
            if (
                stream.get("snapshot") != SNAPSHOT_PENDING
                or snapshot_of(stream) != snapshot_id
            ):
                entry = pending_stream(definition, snapshot_id)
        elif stream is None or (
            # A cursor without a completed full sync has no snapshots to compare the streams with.
            snapshot_id is not None and snapshot_of(stream) != snapshot_id
        ):
            entry = pending_stream(definition, snapshot_id)
            if name in states:
                seeded.append(name)
                entry |= {
                    "snapshot": SNAPSHOT_DONE,
                    "start_position": start_position(
                        snapshot_id, states[name], destination
                    ),
                }
            elif stream is not None and stream.get("snapshot") == SNAPSHOT_PENDING:
                entry = None
        if entry is not None:
            refresh.streams[name] = entry
            refresh.result[name] = entry
    if seeded:
        # The reader starts again where the full sync read the streams.
        refresh.doc.update({"position": None, "checkpointed_at": None})
        refresh.reasons.append(
            f"a full sync took the snapshots of {len(seeded)} streams"
        )
    for name, stream in list(refresh.result.items()):
        # The progress of a snapshot is worth nothing once the reader starts elsewhere or runs without the stream.
        if own_snapshot_of(stream) is not None and (
            seeded or not refresh.takes_snapshots
        ):
            changes = {"start_position": start_position(snapshot_of(stream))}
            refresh.streams[name] = changes
            refresh.result[name] = stream | changes
    for label, names in (
        ("selected", added),
        ("changed", redefined),
        ("no longer selected", removed),
    ):
        if names:
            refresh.reasons.append(f"{', '.join(sorted(names))} {label}")

    if refresh.changed or _differs(
        job.get("connector", "selected_streams"),
        connector.selected_streams,
    ):
        refresh.doc["connector"] = connector_snapshot(connector)
    return refresh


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


async def release_resources(
    source_klass, configuration, connector_id, cluster_uuid, logger_
):
    """Lets the source remove what streaming left on the backend that `configuration` points at."""
    source = source_klass(configuration=configuration)
    source.set_logger(logger_)
    source.set_connector_id(connector_id)
    source.set_cluster_uuid(cluster_uuid)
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
