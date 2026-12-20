#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Ladder step 1: data shapes. One connector and collection per case, so a case that kills a sync does not hide the others.

    python s1_shapes.py [case ...]

Per case: seed documents -> full sync -> oracle; streaming job -> insert the same shapes again, update and delete some -> oracle,
and a control document written last shows whether the stream still moves.
"""

import datetime as dt
import sys
import time
import uuid

import bson
import harness as h
from bson import (
    Binary,
    Code,
    DBRef,
    Decimal128,
    Int64,
    MaxKey,
    MinKey,
    ObjectId,
    Regex,
    Timestamp,
)
from bson.binary import UuidRepresentation
from bson.codec_options import CodecOptions, DatetimeConversion
from pymongo.errors import PyMongoError

OID = ObjectId("65f000000000000000000001")


def bad_utf8(tag):
    """A document with a string that is no UTF-8, which only raw BSON can hold."""
    from bson.raw_bson import RawBSONDocument

    lenient = CodecOptions(
        document_class=RawBSONDocument, unicode_decode_error_handler="replace"
    )
    return [
        RawBSONDocument(
            bson.encode({"_id": f"{tag}-badutf8", "s": "aXb", "ok": 1}).replace(
                b"aXb", b"a\xffb"
            ),
            codec_options=lenient,
        )
    ]


def plain(tag):
    return [{"_id": f"{tag}-plain-{i}", "name": f"plain {i}", "n": i} for i in range(3)]


CASES = {
    "plain": lambda tag: [],
    "decimal": lambda tag: [
        {"_id": f"{tag}-d1", "d": Decimal128("12345.6789")},
        {"_id": f"{tag}-d2", "d": Decimal128("1E+400")},
        {"_id": f"{tag}-d3", "d": Decimal128("0.0000000000000000000000000000000001")},
    ],
    "decimal_nan": lambda tag: [
        {"_id": f"{tag}-dn", "d": Decimal128("NaN")},
        {"_id": f"{tag}-di", "d": Decimal128("Infinity")},
    ],
    "double_nan": lambda tag: [
        {"_id": f"{tag}-fn", "f": float("nan")},
        {"_id": f"{tag}-fi", "f": float("inf")},
    ],
    "date_range": lambda tag: [
        {"_id": f"{tag}-ok", "t": dt.datetime(2024, 5, 1, 12, 0, 0)},
        {"_id": f"{tag}-far", "t": bson.DatetimeMS(253402300800000 + 86400000)},
        {"_id": f"{tag}-neg", "t": bson.DatetimeMS(-62135596800000 - 86400000)},
    ],
    "date_range_auto": lambda tag: CASES["date_range"](tag),
    "binary": lambda tag: [
        {"_id": f"{tag}-b0", "b": Binary(b"\x00\x01\xff", 0)},
        {"_id": f"{tag}-b4", "b": Binary.from_uuid(uuid.UUID(int=7))},
        {"_id": f"{tag}-b3", "b": Binary(uuid.UUID(int=8).bytes, 3)},
        {"_id": f"{tag}-b5", "b": Binary(b"0123456789abcdef", 5)},
        {"_id": f"{tag}-b128", "b": Binary(b"user", 128)},
    ],
    "regex": lambda tag: [{"_id": f"{tag}-re", "r": Regex("^a.*", "i")}],
    "code": lambda tag: [
        {"_id": f"{tag}-code", "c": Code("function() { return 1; }")},
        {"_id": f"{tag}-codews", "c": Code("x", {"a": 1})},
    ],
    "minmax": lambda tag: [
        {"_id": f"{tag}-min", "k": MinKey()},
        {"_id": f"{tag}-max", "k": MaxKey()},
    ],
    "timestamp": lambda tag: [{"_id": f"{tag}-ts", "ts": Timestamp(1700000000, 5)}],
    "int64": lambda tag: [
        {"_id": f"{tag}-big", "n": Int64(2**63 - 1)},
        {"_id": f"{tag}-small", "n": Int64(-(2**63))},
        {"_id": f"{tag}-53", "n": Int64(2**53 + 1)},
    ],
    "dbref": lambda tag: [
        {"_id": f"{tag}-ref", "ref": DBRef("other", OID, "otherdb", extra="x")},
        {"_id": f"{tag}-ref2", "ref": DBRef("other", 5)},
    ],
    "nested": lambda tag: [
        {
            "_id": f"{tag}-arr",
            "a": [[1, 2], [3, [4, [5]]]],
            "m": [1, "two", 3.0, None, {"k": [ObjectId("65f000000000000000000002")]}],
            "e": [],
            "o": {},
        },
        {"_id": f"{tag}-objarr", "a": [{"x": 1}, {"x": "s"}]},
    ],
    "deep": lambda tag: [
        {
            "_id": f"{tag}-deep",
            "d": __import__("functools").reduce(
                lambda acc, _: {"l": acc}, range(60), 1
            ),
        }
    ],
    "big5mb": lambda tag: [{"_id": f"{tag}-5mb", "pad": "x" * (5 * 1024 * 1024)}],
    "big16mb": lambda tag: [
        {"_id": f"{tag}-16mb", "pad": "x" * (16 * 1024 * 1024 - 200)}
    ],
    "id_types": lambda tag: [
        {"_id": hash(tag) % 10**6 + 10, "kind": "int"},
        {"_id": Int64(2**40 + hash(tag) % 1000), "kind": "long"},
        {"_id": 1.5 + hash(tag) % 1000, "kind": "double"},
        {"_id": dt.datetime(2024, 1, 1 + hash(tag) % 20), "kind": "date"},
        {"_id": Binary(tag.encode(), 0), "kind": "binary"},
        {"_id": Binary.from_uuid(uuid.uuid5(uuid.NAMESPACE_DNS, tag)), "kind": "uuid"},
        {"_id": Decimal128(f"{hash(tag) % 1000}.50"), "kind": "decimal"},
        {"_id": {"a": tag, "b": 2}, "kind": "compound"},
        {"_id": {"a": {"x": tag}, "b": [1, 2]}, "kind": "compound nested"},
        {"_id": Timestamp(1700000000 + hash(tag) % 1000, 1), "kind": "timestamp"},
        {"_id": ObjectId(), "kind": "objectid"},
    ],
    "id_falsy": lambda tag: (
        [
            {"_id": 0, "kind": "zero"},
            {"_id": "", "kind": "empty string"},
            {"_id": False, "kind": "false"},
            {"_id": None, "kind": "null"},
        ]
        if tag == "full"
        else [{"_id": 0.5, "kind": "half"}]
    ),
    "id_collide": lambda tag: (
        [
            {"_id": 1, "kind": "int 1"},
            {"_id": "1", "kind": "str 1"},
            {"_id": OID, "kind": "objectid"},
            {"_id": str(OID), "kind": "str of objectid"},
            {"_id": {"a": 1, "b": 2}, "kind": "compound ab"},
            {"_id": {"b": 2, "a": 1}, "kind": "compound ba"},
            {"_id": "{'a': 1, 'b': 2}", "kind": "repr of compound"},
            {"_id": True, "kind": "bool true"},
            {"_id": "True", "kind": "str True"},
            {"_id": dt.datetime(2024, 1, 1), "kind": "date"},
            {"_id": "2024-01-01T00:00:00", "kind": "str of date"},
        ]
        if tag == "full"
        else [{"_id": 2, "kind": "int 2"}, {"_id": "2", "kind": "str 2"}]
    ),
    "id_collide_more": lambda tag: (
        [
            {"_id": None, "kind": "null"},
            {"_id": "None", "kind": "str None"},
            {"_id": "null:", "kind": "str null:"},
            {"_id": False, "kind": "false"},
            {"_id": "False", "kind": "str False"},
            {"_id": "bool:false", "kind": "str bool:false"},
            {"_id": 0, "kind": "zero"},
            {"_id": "0", "kind": "str 0"},
            {"_id": "int:0", "kind": "str int:0"},
            {"_id": "", "kind": "empty"},
            {"_id": "string:", "kind": "str string:"},
            {"_id": Binary.from_uuid(uuid.UUID(int=9)), "kind": "uuid"},
            {"_id": str(uuid.UUID(int=9)), "kind": "str of uuid"},
            {"_id": Binary(b"ab", 0), "kind": "binary"},
            {"_id": "YWI=", "kind": "base64 of binary"},
            {"_id": Binary(b"ab", 128), "kind": "binary 128"},
            {"_id": bson.DatetimeMS(2**55), "kind": "far date"},
            {"_id": 2**55, "kind": "its milliseconds"},
            {"_id": str(2**55), "kind": "str of its milliseconds"},
            {"_id": bson.DatetimeMS(2**56), "kind": "farther date"},
            {"_id": {"a": 1}, "kind": "object"},
            {"_id": 'object:{"a":{"$numberInt":"1"}}', "kind": "str of its id"},
            {"_id": {"a": "1"}, "kind": "object str"},
            {"_id": Decimal128("1.50"), "kind": "decimal"},
            {"_id": "1.50", "kind": "str decimal"},
            {"_id": 2.5, "kind": "double"},
            {"_id": "2.5", "kind": "str double"},
            {"_id": Timestamp(1700000000, 1), "kind": "timestamp"},
            {"_id": "2023-11-14T22:13:20+00:00", "kind": "str of timestamp"},
        ]
        if tag == "full"
        else [
            {"_id": 3, "kind": "int 3"},
            {"_id": "3", "kind": "str 3"},
            {"_id": "int:3", "kind": "str int:3"},
        ]
    ),
    "bad_utf8": bad_utf8,
    "id_long": lambda tag: [
        {"_id": f"{tag}-" + "L" * 600, "kind": "long a"},
        {"_id": f"{tag}-" + "L" * 599 + "M", "kind": "long b"},
    ],
    "field_dots": lambda tag: [
        {"_id": f"{tag}-dot", "a.b": 1, "c": {"d.e": 2}},
        {"_id": f"{tag}-dol", "$set": 1, "x$y": 2, "q": {"$gt": 1}},
    ],
    "field_dot_conflict": lambda tag: [
        {"_id": f"{tag}-dc1", "a.b": 1},
        {"_id": f"{tag}-dc2", "a": "scalar"},
    ],
    "field_empty": lambda tag: [{"_id": f"{tag}-empty", "": 1}],
    "field_reserved": lambda tag: [
        {"_id": f"{tag}-id", "id": "user id field"},
        {"_id": f"{tag}-ts", "_timestamp": "user timestamp"},
        {"_id": f"{tag}-stream", "_sync_stream": "user stream"},
    ],
    "field_meta": lambda tag: [
        {"_id": f"{tag}-meta", "_source": {"a": 1}},
        {"_id": f"{tag}-routing", "_routing": "r"},
        {"_id": f"{tag}-index", "_index": "i"},
    ],
    "field_unicode": lambda tag: [
        {
            "_id": f"{tag}-uni",
            "ключ": "значение",
            "emoji\U0001f600": "\U0001f600",
            "sp ace": 1,
            "x" * 300: 1,
        }
    ],
    "mapping_conflict": lambda tag: [
        {"_id": f"{tag}-m1", "f": 1},
        {"_id": f"{tag}-m2", "f": "text"},
        {"_id": f"{tag}-m3", "f": {"o": 1}},
    ],
    "reject_storm": lambda tag: (
        [{"_id": f"{tag}-s0", "f": 1}]
        + [{"_id": f"{tag}-s{i}", "f": {"o": i}} for i in range(1, 40)]
    ),
    "stream_reject_storm": lambda tag: (
        [{"_id": f"{tag}-s0", "f": 1}]
        + (
            [{"_id": f"{tag}-s{i}", "f": {"o": i}} for i in range(1, 40)]
            if tag == "stream"
            else []
        )
    ),
}
CONFIG = {"date_range_auto": {"datetime_conversion": "DATETIME_AUTO"}}
# Reads keep the raw values, the collection is only read by the oracle.
RAW = CodecOptions(
    datetime_conversion=DatetimeConversion.DATETIME_AUTO,
    uuid_representation=UuidRepresentation.UNSPECIFIED,
    unicode_decode_error_handler="replace",
)


def indexed_value(value, dates=h.canon):
    """What "Values" in docs/cdc/mongodb.md says a BSON value is indexed as, written without code of the connector."""
    import math

    if isinstance(value, Regex):
        return value.pattern
    if isinstance(value, Code):
        return str(value)
    if isinstance(value, (MinKey, MaxKey)):
        return None
    if isinstance(value, Timestamp):
        return value.as_datetime().isoformat()
    if isinstance(value, DBRef):
        return {k: indexed_value(v, dates) for k, v in value.as_doc().items()}
    if isinstance(value, Binary) and value.subtype == 3:
        return None
    if isinstance(value, Binary) and value.subtype == 4:
        return str(uuid.UUID(bytes=bytes(value)))
    if isinstance(value, Decimal128):
        number = float(value.to_decimal())
        return number if math.isfinite(number) else None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {k: indexed_value(v, dates) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [indexed_value(v, dates) for v in value]
    return dates(value)


# With the default date handling a date outside the years 1 to 9999 is indexed as the nearest date.
CANON = {"date_range": lambda value: indexed_value(value, h.canon_clamped)}
# Documents Elasticsearch rejects or the service drops, by the end of their `_id`, see "Limits" in docs/cdc/mongodb.md.
MISSING = {
    "date_range_auto": {"ok"},
    "nested": {"arr", "objarr"},
    "deep": {"deep"},
    "big5mb": {"5mb"},
    "big16mb": {"16mb"},
    "field_dot_conflict": {"dc2"},
    "field_empty": {"empty"},
    "field_reserved": {"ts"},
    "field_meta": {"meta", "routing", "index"},
    "mapping_conflict": {"m2", "m3"},
    "reject_storm": {f"s{i}" for i in range(1, 40)},
    "stream_reject_storm": {f"s{i}" for i in range(1, 40)},
}
# Documents whose top-level fields the framework overwrites.
STALE = {"field_reserved": {"id", "stream"}}


def as_documented(name, diff, source):
    """Whether the index differs from the collection in exactly the documents the limits name."""

    def expected(suffixes):
        return sorted(
            doc_id
            for doc_id in source
            if isinstance(doc_id, str)
            and doc_id.split("-", 1)[0] in ("full", "stream")
            and doc_id.split("-", 1)[-1] in suffixes
        )

    return (
        diff.missing == expected(MISSING.get(name, ()))
        and diff.stale == expected(STALE.get(name, ()))
        and not diff.resurrected
        and not diff.duplicate
    )


def connector_id(value):
    return h.expected_id(value)


def insert_all(coll, docs):
    inserted = 0
    for doc in docs:
        try:
            coll.insert_one(doc)
            inserted += 1
        except PyMongoError as e:
            h.log(f"  could not insert {str(doc.get('_id'))[:40]!r}: {str(e)[:120]}")
    return inserted


def main():
    names = sys.argv[1:] or list(CASES)
    topology = h.start_single()
    conns = {}
    for name in names:
        conn = h.Conn(f"{h.PREFIX}-s1-{name.replace('_', '-')}", topology, "s1", name)
        conn.reset()
        coll = conn.coll.with_options(codec_options=RAW)
        coll.drop()
        insert_all(coll, CASES[name]("full") + plain("full"))
        conns[name] = conn

    service = h.Service(
        "s1",
        [c.id for c in conns.values()],
        service={
            "max_concurrent_content_syncs": 10,
            "max_concurrent_streaming_syncs": 40,
        },
    ).start(truncate_log=True)
    rows = {}
    try:
        for name, conn in conns.items():
            conn.configure(wait=False, streaming=True, **CONFIG.get(name, {}))
        for conn in conns.values():
            conn.wait_connected()
        full_jobs = {name: conn.create_job("full") for name, conn in conns.items()}
        for name, conn in conns.items():
            job = conn.wait_job(full_jobs[name], ("completed", "error"), 600)
            source = h.mongo_state(
                conn.coll.with_options(codec_options=RAW),
                connector_id,
                canon_of=CANON.get(name, indexed_value),
            )
            diff = h.Diff(source, h.index_state(conn.index))
            rows[name] = {
                "full": job["status"],
                "full_error": (job.get("error") or "")[:300],
                "full_diff": diff,
                "full_ok": as_documented(name, diff, source),
                "full_rejected": job.get("rejected_document_count"),
            }
            h.log(f"{name}: full {job['status']} {job.get('error') or ''} | {diff}")

        streaming = {}
        for name, conn in conns.items():
            if (
                rows[name]["full"] == "completed"
                and conn.position()
                and conn.position()[0]["state"]
            ):
                streaming[name] = conn.start_streaming()
        time.sleep(3)
        for name in streaming:
            coll = conns[name].coll.with_options(codec_options=RAW)
            docs = CASES[name]("stream")
            insert_all(coll, docs)
            # touch every document once more and delete the first, so update and delete events of the shape are seen too
            for doc in docs:
                try:
                    coll.update_one({"_id": doc["_id"]}, {"$set": {"touched": True}})
                except PyMongoError as e:
                    h.log(f"  could not update: {str(e)[:120]}")
            if docs:
                coll.delete_one({"_id": docs[0]["_id"]})
        # Long enough for a position to be saved at the last change of the shape, whose resume token differs by `_id` type.
        time.sleep(6)
        for name in streaming:
            coll = conns[name].coll.with_options(codec_options=RAW)
            insert_all(coll, [{"_id": "control-after", "name": "control"}])
        time.sleep(30)
        for name, job_id in streaming.items():
            conn = conns[name]
            job = conn.job(job_id)
            source = h.mongo_state(
                conn.coll.with_options(codec_options=RAW),
                connector_id,
                canon_of=CANON.get(name, indexed_value),
            )
            diff = h.Diff(source, h.index_state(conn.index))
            control = (
                h.es.options(ignore_status=404)
                .exists(index=conn.index, id="control-after")
                .body
            )
            jobs = conn.jobs("streaming")
            rows[name].update(
                stream=job["status"],
                stream_error=(job.get("error") or "")[:300],
                stream_diff=diff,
                stream_ok=as_documented(name, diff, source),
                stream_rejected=job.get("rejected_document_count"),
                control=control,
                stream_jobs=len(jobs),
            )
            h.log(
                f"{name}: streaming {job['status']} {job.get('error') or ''} control={control} | {diff}"
            )
    finally:
        service.stop()

    print("\ncase | full | full oracle | streaming | control doc | stream oracle")
    for name, row in rows.items():
        fd, sd = row["full_diff"], row.get("stream_diff")
        print(
            f"{name} | {row['full']} | {fd.summary()} | {row.get('stream', '-')} | {row.get('control', '-')} | {sd.summary() if sd else '-'}"
        )
        passed = (
            row["full"] == "completed"
            and row["full_ok"]
            and row.get("stream") == "in_progress"
            and row.get("control")
            and row.get("stream_ok")
        )
        h.record(f"s1.{name}", passed, full=row["full"], full_error=row["full_error"], full_diff=fd.summary(), stream=row.get("stream"),
                 stream_error=row.get("stream_error"), control=row.get("control"), stream_diff=sd.summary() if sd else None,
                 full_rejected=row.get("full_rejected"), stream_rejected=row.get("stream_rejected"),
                 differs=None if passed else str(sd or fd)[:300])  # fmt: skip


if __name__ == "__main__":
    main()
