#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Resumable state of a content sync for data sources that yield `Checkpoint`s.

The state is stored under `CHECKPOINT_KEY` of the connector's `sync_cursor`:

    {
        "destination": "...",
        "streams": [{"stream": "...", "state": ..., "complete": true}],
        "completed_snapshot": "...",
        "snapshot": {
            "id": "...",
            "fingerprint": "...",
            "streams": [...],
            "unwritten_ids": ["..."],
            "sweepable": true,
            "written": true
        }
    }

`streams` is where the next incremental sync starts. `completed_snapshot` is the id
of the full sync that last completed, by which a streaming job tells that `streams`
has new snapshots to start from. `snapshot` is the progress of an unfinished full
sync and is `null` otherwise. Streams are lists because
Elasticsearch merges objects on a partial update and replaces lists.
`destination` identifies the index that `streams` and `snapshot` were saved for:
`<index name>/<UUIDs>`, or the index name alone where Elasticsearch names no UUIDs.
A full sync that completes on such an index adds `destination_documents`, the
number of documents it left there.
"""

import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime

from connectors_sdk.source import STREAM_FIELD, Checkpoint

from connectors.protocol import JobType

CHECKPOINT_KEY = "checkpoint"
SNAPSHOT_FIELD = "_sync_snapshot"
# The marker of documents written while no snapshot is unfinished.
NO_SNAPSHOT = "none"
CHECKPOINT_FIELDS_MAPPING = {
    SNAPSHOT_FIELD: {"type": "keyword"},
    STREAM_FIELD: {"type": "keyword"},
}
MAX_UNWRITTEN_IDS = 10_000


@dataclass
class Snapshot:
    id: str
    fingerprint: str
    streams: dict = field(default_factory=dict)
    unwritten_ids: set = field(default_factory=set)
    sweepable: bool = True
    written: bool = False


def has_uuids(destination):
    # An index name has no slash.
    return destination is not None and "/" in destination


def same_index(stored, current):
    """Whether what was saved for the destination `stored` continues on `current`.

    Destinations are compared by name when one of them has no UUIDs. One that was stored as `None` continues on any index without UUIDs.
    """
    if current is None:
        return False
    if stored is None:
        return not has_uuids(current)
    if has_uuids(stored) and has_uuids(current):
        return stored == current
    return stored.partition("/")[0] == current.partition("/")[0]


def destination_documents(cursor, destination):
    """The number of documents the last completed full sync left in `destination`, `None` if it stored none."""
    stored = (cursor or {}).get(CHECKPOINT_KEY) or {}
    if stored.get("destination") != destination:
        return None
    return stored.get("destination_documents")


def unfinished_snapshot_id(cursor, destination):
    """The id of the full sync that was interrupted while it wrote to `destination`, `None` if there is none.

    A streaming sync that runs before that full sync continues stamps its documents with it, as the full sync does.
    """
    stored = (cursor or {}).get(CHECKPOINT_KEY) or {}
    snapshot = stored.get("snapshot")
    if not snapshot or destination is None:
        return None
    if stored.get("destination") != destination:
        return None
    return snapshot.get("id")


def _load_streams(raw):
    return {
        stream["stream"]: Checkpoint(
            stream["stream"], stream["state"], stream["complete"]
        )
        for stream in raw or []
    }


def _dump_streams(streams):
    return [
        {
            "stream": checkpoint.stream,
            "state": checkpoint.state,
            "complete": checkpoint.complete,
        }
        for checkpoint in streams.values()
    ]


def _epoch_seconds(source_time):
    if isinstance(source_time, datetime):
        return source_time.timestamp()
    return float(source_time)


class SyncCheckpoints:
    """Tracks the acknowledged checkpoints of one sync job.

    Arguments:
    - `cursor` -- the connector's `sync_cursor` when the job starts
    - `job_type` -- a full sync is a snapshot, which resumes the unfinished snapshot in `cursor`
    - `fingerprint` -- identifies the job settings, a snapshot started with other settings is not resumed
    - `destination` -- identifies the index the job writes to, `None` if it does not exist yet.
      Checkpoints saved for another destination are dropped, because the index does not hold what they say was synced.
      So are checkpoints saved for an index without UUIDs, which may have been created again since.
    - `resume` -- when `False` a full sync always starts a new snapshot
    """

    def __init__(
        self, cursor, job_type, fingerprint, destination, resume=True, unfinished=None
    ):
        cursor = dict(cursor or {})
        stored = cursor.pop(CHECKPOINT_KEY, None) or {}
        self.destination = destination
        self.destination_documents = destination_documents(
            {CHECKPOINT_KEY: stored}, destination
        )
        self.invalidated = any(
            stored.get(key) for key in ("streams", "snapshot", "completed_snapshot")
        ) and (not has_uuids(destination) or stored.get("destination") != destination)
        if self.invalidated:
            stored = {}
        self._source_cursor = cursor
        self._full = job_type == JobType.FULL
        self._committed = _load_streams(stored.get("streams"))
        self._completed_snapshot = stored.get("completed_snapshot")
        self._snapshot = None
        # The id of the full sync a job without a cursor runs next to, see `unfinished_snapshot_id`.
        self._unfinished = unfinished
        self.resumed = False
        self._discarded = False
        self.acknowledged_operations = 0
        self.version = 0
        self.acknowledged_at = None
        # How far the source was read at the last acknowledged checkpoint of every stream that reports it.
        self._source_times = {}
        # Streams whose snapshot the streaming job takes itself: the marker of their documents,
        # and the markers of the documents the end of the snapshot deletes.
        self.stream_markers = {}
        self.stream_sweeps = {}
        # Asked whether a document of a stream was rejected since its snapshot started.
        self.stream_rejected: Callable[[str], bool] = lambda stream: False

        snapshot = stored.get("snapshot")
        if snapshot is not None:
            self._snapshot = Snapshot(
                id=snapshot["id"],
                fingerprint=snapshot["fingerprint"],
                streams=_load_streams(snapshot["streams"]),
                unwritten_ids=set(snapshot["unwritten_ids"]),
                sweepable=snapshot["sweepable"],
                written=snapshot["written"],
            )

        if self._full:
            self.resumed = (
                resume
                and self._snapshot is not None
                and self._snapshot.fingerprint == fingerprint
            )
            if not self.resumed:
                self._snapshot = Snapshot(id=uuid.uuid4().hex, fingerprint=fingerprint)

    def start_over(self):
        """Gives up the unfinished snapshot: the full sync reads everything again."""
        self._snapshot = Snapshot(
            id=uuid.uuid4().hex, fingerprint=self._snapshot.fingerprint
        )
        self.resumed = False

    @property
    def is_snapshot(self):
        return self._full

    @property
    def streams(self):
        return self._snapshot.streams if self._full else self._committed

    @property
    def synced_streams(self):
        """The checkpoints of the last sync, whose streams may have documents in the index."""
        return dict(self._committed)

    @property
    def snapshot_id(self):
        return self._unfinished if self._snapshot is None else self._snapshot.id

    @property
    def marker(self):
        """Stamped on every document, a full sync only deletes documents that have one."""
        return self.snapshot_id or NO_SNAPSHOT

    def marker_of(self, stream):
        return self.stream_markers.get(stream) or self.marker

    def stream_sweep_query(self, stream):
        """Matches the documents of a stream that were in the index before the streaming job took its snapshot
        and that neither the snapshot nor a change wrote since, `None` if there can be none."""
        markers = self.stream_sweeps.get(stream)
        if not markers:
            return None
        return {
            "bool": {
                "filter": [
                    {"term": {STREAM_FIELD: stream}},
                    {"terms": {SNAPSHOT_FIELD: markers}},
                ]
            }
        }

    @property
    def unwritten_ids(self):
        return set() if self._snapshot is None else self._snapshot.unwritten_ids

    def acknowledge(self, checkpoint, operations):
        """Called once every operation emitted before `checkpoint` has a final outcome in Elasticsearch."""
        self.streams[checkpoint.stream] = checkpoint
        self.acknowledged_operations = operations
        self.version += 1
        self.acknowledged_at = time.time()
        if checkpoint.source_time is not None:
            self._source_times[checkpoint.stream] = _epoch_seconds(
                checkpoint.source_time
            )
        elif checkpoint.state is None:
            self._source_times.pop(checkpoint.stream, None)

    def applied_source_time(self):
        """Every change the source committed up to this time is applied, `None` if no stream reports it."""
        return min(self._source_times.values(), default=None)

    def written(self):
        if self._snapshot is not None:
            self._snapshot.written = True

    def unwritten(self, doc_id):
        """Records a document whose write did not land, so the sweep keeps its previous copy."""
        snapshot = self._snapshot
        if snapshot is None or doc_id in snapshot.unwritten_ids:
            return
        if len(snapshot.unwritten_ids) < MAX_UNWRITTEN_IDS:
            snapshot.unwritten_ids.add(doc_id)
        else:
            snapshot.sweepable = False

    def wrote_nothing(self):
        """A full sync that tried to write documents and has none in the index says nothing about what is stale."""
        snapshot = self._snapshot
        return (
            snapshot is not None
            and not snapshot.written
            and (bool(snapshot.unwritten_ids) or not snapshot.sweepable)
        )

    def expects_snapshot_documents(self):
        return self._snapshot is not None and self._snapshot.written

    def sweep_query(self):
        """Matches the documents a full sync may delete once its generator finished, `None` if there are none.

        Covers the whole index when every stream is complete, otherwise the complete streams.
        Documents without a marker are never matched.
        """
        snapshot = self._snapshot
        if not snapshot.sweepable:
            return None

        complete = [c.stream for c in snapshot.streams.values() if c.complete]
        if not complete:
            return None
        marked: list[dict] = [{"exists": {"field": SNAPSHOT_FIELD}}]
        if len(complete) < len(snapshot.streams):
            marked.append({"terms": {STREAM_FIELD: complete}})
        return {
            "bool": {
                "filter": marked,
                "must_not": [{"term": {SNAPSHOT_FIELD: snapshot.id}}],
            }
        }

    def discard_snapshot(self):
        """Makes the next full sync start a new snapshot."""
        self._discarded = True

    def cursor(self):
        """The sync cursor of an unfinished job."""
        snapshot = None if self._discarded else self._snapshot
        return self._cursor(self._source_cursor, self._committed, snapshot)

    def final_cursor(self, source_cursor):
        """The sync cursor of a job that completed, which ends a snapshot."""
        if self._full:
            self._completed_snapshot = self._snapshot.id
            return self._cursor(source_cursor, self._snapshot.streams, None)
        return self._cursor(source_cursor, self._committed, self._snapshot)

    def _cursor(self, source_cursor, streams, snapshot):
        # A snapshot without acknowledged checkpoints has nothing to resume.
        if snapshot is not None and not snapshot.streams:
            snapshot = None
        if snapshot is not None:
            snapshot = {
                "id": snapshot.id,
                "fingerprint": snapshot.fingerprint,
                "streams": _dump_streams(snapshot.streams),
                "unwritten_ids": sorted(snapshot.unwritten_ids),
                "sweepable": snapshot.sweepable,
                "written": snapshot.written,
            }
        checkpoint = {
            "destination": self.destination,
            "streams": _dump_streams(streams),
            "snapshot": snapshot,
        }
        if self._completed_snapshot is not None:
            checkpoint["completed_snapshot"] = self._completed_snapshot
        if self.destination_documents is not None:
            checkpoint["destination_documents"] = self.destination_documents
        return (source_cursor or {}) | {CHECKPOINT_KEY: checkpoint}
