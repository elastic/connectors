#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The streams a data source can sync, and the streams a user selected."""

from dataclasses import asdict, dataclass, field

SYNC_MODE_FULL = "full"
SYNC_MODE_INCREMENTAL = "incremental"
SYNC_MODE_STREAMING = "streaming"


@dataclass(frozen=True)
class Field:
    """`type` is the type name of the source, for example `timestamp with time zone`."""

    name: str
    type: str


@dataclass(frozen=True)
class Stream:
    """An independent part of a source, such as a table.

    `name` is the stream name the source uses in its `Checkpoint`s and in `STREAM_FIELD`.
    """

    name: str
    fields: list[Field] = field(default_factory=list)
    primary_key: list[str] = field(default_factory=list)
    supported_sync_modes: list[str] = field(default_factory=lambda: [SYNC_MODE_FULL])
    default_cursor_field: str | None = None

    def to_dict(self):
        stream = asdict(self)
        if self.default_cursor_field is None:
            del stream["default_cursor_field"]
        return stream


@dataclass(frozen=True)
class Catalog:
    streams: list[Stream] = field(default_factory=list)

    def to_dict(self, discovered_at):
        return {
            "discovered_at": discovered_at,
            "streams": [stream.to_dict() for stream in self.streams],
        }


@dataclass(frozen=True)
class SelectedStream:
    name: str
    sync_mode: str = SYNC_MODE_FULL
    cursor_field: str | None = None

    @classmethod
    def from_dict(cls, selected):
        return cls(
            name=selected["name"],
            sync_mode=selected.get("sync_mode") or SYNC_MODE_FULL,
            cursor_field=selected.get("cursor_field") or None,
        )

    def to_dict(self):
        return asdict(self)
