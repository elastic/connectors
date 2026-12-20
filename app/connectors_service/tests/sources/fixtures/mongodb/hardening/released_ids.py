#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Oracle for the ids of the released connector, which `typed_document_ids: false` keeps, and for typed ids of any length.

Written from the tables in docs/cdc/mongodb.md, without code of the connector.
"""

import base64
import datetime as dt
import hashlib
import uuid

import bson
from bson import ObjectId

MAX_ID_BYTES = 512


def _text_value(value):
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, bson.datetime_ms.DatetimeMS):
        return int(value)
    if isinstance(value, bson.Decimal128):
        return value.to_decimal()
    if isinstance(value, uuid.UUID):
        return value
    if isinstance(value, bson.Binary) and value.subtype == 4:
        return uuid.UUID(bytes=bytes(value))
    if isinstance(value, bson.Binary) and value.subtype == 3:
        return None
    if isinstance(value, (bytes, bson.Binary)):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, bson.Timestamp):
        return value.as_datetime().isoformat()
    if isinstance(value, dict):
        return {k: _text_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_text_value(v) for v in value]
    return value


def released_id(value):
    """The Elasticsearch `_id` of the released connector for a MongoDB `_id`, `None` for a document it never indexes."""
    value = _text_value(value)
    if not value:
        return None
    text = str(value)
    if len(text.encode()) > MAX_ID_BYTES:
        return hashlib.md5(text.encode()).hexdigest()  # noqa: S324
    return text


def typed_id(expected_id):
    """Wraps the typed id oracle of the harness with the two rules for ids over 512 bytes."""

    def id_of(value):
        if isinstance(value, str) and value.startswith("hash:"):
            return "string:" + value
        text = expected_id(value)
        if len(text.encode()) > MAX_ID_BYTES:
            return "hash:" + hashlib.sha256(text.encode()).hexdigest()
        return text

    return id_of


class ReleasedDiff:
    """Compares an index with a collection under released ids.

    Documents whose ids have the same text share one index document, which holds the one that was read last, so any of them is accepted.
    """

    def __init__(self, docs, index, key="k"):
        """`docs` are the MongoDB documents, `index` maps the Elasticsearch `_id` to the source."""
        expected = {}
        self.never_indexed = []
        for doc in docs:
            doc_id = released_id(doc["_id"])
            if doc_id is None:
                self.never_indexed.append(doc[key])
            else:
                expected.setdefault(doc_id, []).append(doc)
        self.expected_ids = set(expected)
        self.source_count = len(docs)
        self.index_count = len(index)
        self.missing = sorted(expected.keys() - index.keys())
        self.resurrected = sorted(index.keys() - expected.keys())
        self.shared = sorted(i for i, group in expected.items() if len(group) > 1)
        self.stale = sorted(
            i
            for i in expected.keys() & index.keys()
            if not any(
                all(index[i].get(f) == doc.get(f) for f in (key, "v"))
                for doc in expected[i]
            )
        )

    @property
    def ok(self):
        return not (self.missing or self.resurrected or self.stale)

    def summary(self):
        return {
            "mongo": self.source_count,
            "index": self.index_count,
            "missing": len(self.missing),
            "resurrected": len(self.resurrected),
            "stale": len(self.stale),
            "shared_ids": len(self.shared),
            "never_indexed": len(self.never_indexed),
            "samples": {
                name: getattr(self, name)[:3]
                for name in ("missing", "resurrected", "stale")
                if getattr(self, name)
            },
        }
