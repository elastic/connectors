#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Elasticsearch ids and resume positions of MongoDB `_id` values.

`document_id` gives two different `_id` values of a collection two different ids:

- an ObjectId is its 24 hex characters,
- a string is itself, unless it reads like the id of another value: then it is `string:<text>`,
- every other value is `<BSON type>:<text>`, such as `int:1` or `date:1700000000000`,
- an id over 512 bytes, the most Elasticsearch takes, is `hash:<SHA-256 of that id>`.

`released_document_id` gives the ids of the versions before that: the text of the value, which `1` and `"1"` share.
"""

import base64
import hashlib
import re
from datetime import datetime
from uuid import UUID

from bson import (
    Binary,
    DatetimeMS,
    DBRef,
    Decimal128,
    MaxKey,
    MinKey,
    ObjectId,
    Regex,
    Timestamp,
    json_util,
)
from bson.binary import OLD_UUID_SUBTYPE, UUID_SUBTYPE, UuidRepresentation
from bson.code import Code
from bson.codec_options import CodecOptions, DatetimeConversion
from bson.json_util import JSONMode, JSONOptions

STRING_TAG = "string"
TYPE_TAGS = (
    (dict, "object"),
    ((list, tuple), "array"),
    ((Binary, bytes), "binData"),
    (Timestamp, "timestamp"),
    (Regex, "regex"),
    (Code, "javascript"),
    (MinKey, "minKey"),
    (MaxKey, "maxKey"),
    (DBRef, "dbPointer"),
)
OTHER_TAG = "bson"
HASH_TAG = "hash"
ID_SIZE_LIMIT = 512
RESERVED_TAGS = (
    STRING_TAG,
    "int",
    "long",
    "double",
    "decimal",
    "bool",
    "null",
    "date",
    "uuid",
    "objectId",
    "symbol",
    "undefined",
    OTHER_TAG,
    HASH_TAG,
    *(tag for _, tag in TYPE_TAGS),
)
CLAMP_DATES = CodecOptions(datetime_conversion=DatetimeConversion.DATETIME_CLAMP)
RESERVED_STRING = re.compile(
    rf"\A(?:[0-9a-f]{{24}}\Z|(?:{'|'.join(RESERVED_TAGS)}):)", re.DOTALL
)


def _json_options(uuid_representation):
    return JSONOptions(
        json_mode=JSONMode.CANONICAL,
        uuid_representation=uuid_representation,
        datetime_conversion=DatetimeConversion.DATETIME_AUTO,
    )


def _canonical(value, uuid_representation=UuidRepresentation.STANDARD):
    return json_util.dumps(
        value,
        json_options=_json_options(uuid_representation),
        separators=(",", ":"),
        ensure_ascii=False,
    )


def document_id(value):
    """The Elasticsearch id of the document with the `_id` `value`, as the driver decoded it."""
    typed = _typed_id(value)
    encoded = typed.encode("utf-8")
    if len(encoded) <= ID_SIZE_LIMIT:
        return typed
    # The framework would replace it with an MD5 that a string `_id` can equal.
    return f"{HASH_TAG}:{hashlib.sha256(encoded).hexdigest()}"


def _typed_id(value):
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, str) and not isinstance(value, Code):
        if value == "" or RESERVED_STRING.match(value):
            return f"{STRING_TAG}:{value}"
        return value
    if isinstance(value, bool):
        return f"bool:{'true' if value else 'false'}"
    if isinstance(value, int):
        return f"int:{value}"
    if isinstance(value, float):
        return f"double:{value!r}"
    if isinstance(value, Decimal128):
        return f"decimal:{value}"
    if value is None:
        return "null:"
    if isinstance(value, (datetime, DatetimeMS)):
        if isinstance(value, datetime):
            value = DatetimeMS(value)
        return f"date:{int(value)}"
    if isinstance(value, UUID):
        return f"uuid:{value}"
    if isinstance(value, Binary) and value.subtype == UUID_SUBTYPE and len(value) == 16:
        return f"uuid:{value.as_uuid()}"
    tag = next((tag for types, tag in TYPE_TAGS if isinstance(value, types)), OTHER_TAG)
    try:
        return f"{tag}:{_canonical(value)}"
    except TypeError:
        return f"{OTHER_TAG}:{value!r}"


def _released_value(value, epoch_dates):
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, (list, tuple)):
        return [_released_value(item, epoch_dates) for item in value]
    if isinstance(value, dict):
        return {key: _released_value(item, epoch_dates) for key, item in value.items()}
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal128):
        return value.to_decimal()
    if isinstance(value, DBRef):
        return _released_value(value.as_doc().to_dict(), epoch_dates)
    if isinstance(value, DatetimeMS):
        if epoch_dates:
            return int(value)
        return value.as_datetime(CLAMP_DATES).isoformat()
    if isinstance(value, Binary):
        if value.subtype == UUID_SUBTYPE:
            return value.as_uuid()
        if value.subtype == OLD_UUID_SUBTYPE:
            return None
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, Timestamp):
        return value.as_datetime().isoformat()
    return value


def released_document_id(value, epoch_dates=False):
    """The Elasticsearch id that the versions before `document_id` gave the document with the `_id` `value`.

    `None` for the values those versions never indexed. `epoch_dates` says whether the driver hands out dates as milliseconds.
    """
    value = _released_value(value, epoch_dates)
    return str(value) if value else None


def encode_position(value, uuid_representation):
    """An `_id` as text a checkpoint can store, with the BSON type of every value in it."""
    return _canonical({"_id": value}, uuid_representation)


def decode_position(text, uuid_representation):
    return json_util.loads(text, json_options=_json_options(uuid_representation))["_id"]
