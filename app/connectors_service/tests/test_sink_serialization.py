#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The sink serializes bulk request lines itself. These tests hold it to what
the elasticsearch client sends when it is given the same lines as dicts."""

import dataclasses
import datetime
import enum
import json
import uuid
from collections import OrderedDict, namedtuple
from decimal import Decimal
from unittest.mock import AsyncMock, Mock

import pytest
from elastic_transport import JsonSerializer, SerializationError
from elasticsearch.serializer import NdjsonSerializer

from connectors.es.sink import (
    END_DOCS,
    EXTRACTOR_ERROR,
    OP_DELETE,
    OP_INDEX,
    OP_UPDATE,
    Extractor,
    Sink,
    bulk_operation,
    serialize,
)
from connectors.protocol import JobType
from connectors.protocol.connectors import INDEXED_DOCUMENT_VOLUME
from connectors.utils import MemQueue
from tests.commons import AsyncIterator

CLIENT_SERIALIZER = NdjsonSerializer()

Point = namedtuple("Point", ["x", "y"])


class Color(enum.Enum):
    RED = "red"


class Level(enum.IntEnum):
    HIGH = 3


class Name(str):
    pass


@dataclasses.dataclass
class Record:
    name: str


CORPUS = {
    "plain": {"id": "1", "title": "a title", "count": 3, "ratio": 0.25, "ok": True},
    "empty": {},
    "nulls": {"a": None, "b": [None, {"c": None}]},
    "the word null in a string": {"a": "null and void"},
    "nested": {"a": {"b": {"c": [1, [2, [3, {"d": "e"}]]]}}},
    "non-ascii": {"el": "Ελληνικά", "zh": "数据库", "emoji": "🙂🚀", "fr": "naïve"},
    "escapes": {"s": 'quote " backslash \\ newline \n tab \t nul \x00 del \x7f'},
    "line separators": {"s": "a b c"},
    "lone surrogate": {"s": "broken \ud83d text"},
    "non-ascii key": {"clé": 1},
    "int keys": {1: "a", 2: {3: "b"}},
    "float key": {1.5: "a"},
    "bool and None keys": {True: "a", None: "b"},
    "int at 64-bit edges": {"min": -(2**63), "max": 2**63 - 1, "umax": 2**64 - 1},
    "int beyond 64 bits": {"big": 2**64, "small": -(2**64), "huge": 10**40},
    "floats": {"a": 1e16, "b": 1.5e-7, "c": -0.0, "d": 1e308, "e": 0.1 + 0.2},
    "nan": {"x": float("nan")},
    "infinity": {"x": float("inf"), "y": [float("-inf")]},
    "nan next to null": {"x": None, "y": {"z": [1.0, float("nan")]}},
    "decimal": {"x": Decimal("3.14"), "y": Decimal("1E+3")},
    "decimal nan": {"x": Decimal("NaN")},
    "decimal infinity": {"x": Decimal("Infinity")},
    "datetime": {"x": datetime.datetime(2024, 1, 2, 3, 4, 5)},
    "datetime with microseconds": {"x": datetime.datetime(2024, 1, 2, 3, 4, 5, 678)},
    "datetime with timezone": {
        "x": datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
        "y": datetime.datetime(
            2024,
            1,
            2,
            tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30)),
        ),
    },
    "date": {"x": datetime.date(2024, 1, 2)},
    "uuid": {"x": uuid.UUID("12345678-1234-5678-1234-567812345678")},
    "tuple": {"x": (1, "a", (2, 3))},
    "namedtuple": {"x": Point(1, 2)},
    "ordered dict": {"x": OrderedDict([("b", 1), ("a", 2)])},
    "str subclass": {"x": Name("a name")},
    "int enum": {"x": Level.HIGH},
    "action line": {"index": {"_index": "search-idx", "_id": 'id "with" quotes é'}},
    "update line": {"doc": {"id": "1", "v": None}, "doc_as_upsert": True},
    "wide": {f"field_{i}": "x" * 500 for i in range(40)},
    "deep": json.loads("[" * 300 + "]" * 300),
}

# The client can't serialize these and neither can the sink.
REJECTED = {
    "set": {"x": {1, 2}},
    "bytes": {"x": b"abc"},
    "object": {"x": object()},
    "time": {"x": datetime.time(1, 2, 3)},
    "timedelta": {"x": datetime.timedelta(seconds=1)},
    "dataclass": {"x": Record("a")},
    "tuple key": {(1, 2): "a"},
    "complex": {"x": 1j},
}


@pytest.mark.parametrize("document", CORPUS.values(), ids=CORPUS.keys())
def test_serializes_to_what_the_client_sends(document):
    expected = CLIENT_SERIALIZER.json_dumps(document)
    actual = serialize(document)

    assert isinstance(actual, bytes)
    assert b"\n" not in actual
    # `parse_constant` keeps NaN and Infinity apart from each other and from null.
    assert json.loads(actual, parse_constant=str) == json.loads(
        expected, parse_constant=str
    )


@pytest.mark.parametrize(
    "name",
    [
        "lone surrogate",
        "int keys",
        "float key",
        "bool and None keys",
        "int beyond 64 bits",
        "nan",
        "infinity",
        "nan next to null",
        "decimal nan",
        "decimal infinity",
        "namedtuple",
        "deep",
    ],
)
def test_values_orjson_refuses_are_written_by_the_client_serializer(name):
    assert serialize(CORPUS[name]) == CLIENT_SERIALIZER.json_dumps(CORPUS[name])


@pytest.mark.parametrize(
    "document, expected",
    [
        ({"x": float("nan")}, b'{"x":NaN}'),
        ({"x": float("inf")}, b'{"x":Infinity}'),
        ({"x": Decimal("-Infinity")}, b'{"x":-Infinity}'),
        ({"x": None}, b'{"x":null}'),
    ],
)
def test_nan_and_infinity_are_not_written_as_null(document, expected):
    assert serialize(document) == expected


@pytest.mark.parametrize("document", REJECTED.values(), ids=REJECTED.keys())
def test_rejects_what_the_client_rejects(document):
    with pytest.raises(TypeError):
        CLIENT_SERIALIZER.json_dumps(document)

    with pytest.raises(SerializationError):
        serialize(document)


def test_rejects_a_document_that_contains_itself():
    document = {"id": "1"}
    document["self"] = document

    with pytest.raises(ValueError):
        CLIENT_SERIALIZER.json_dumps(document)

    with pytest.raises(SerializationError):
        serialize(document)


def test_enum_without_a_json_type_is_written_by_its_value():
    """orjson writes the value of an enum member. The client fails on one, so
    no connector that works today sends one."""
    with pytest.raises(TypeError):
        CLIENT_SERIALIZER.json_dumps({"x": Color.RED})

    assert serialize({"x": Color.RED}) == b'{"x":"red"}'


def test_numpy_values_are_written_as_the_client_writes_them():
    """The size check used to fail the sync on these for documents without an
    attachment, although the client can send them."""
    numpy = pytest.importorskip("numpy")
    document = {
        "i": numpy.int64(7),
        "f": numpy.float32(0.5),
        "b": numpy.bool_(True),
        "a": numpy.array([1, 2, 3]),
        "nan": numpy.float64("nan"),
    }

    with pytest.raises(SerializationError):
        JsonSerializer().json_dumps(document)

    assert serialize(document) == CLIENT_SERIALIZER.json_dumps(document)


def _sink(docs, **kwargs):
    queue = Mock()
    queue.get = AsyncMock(
        side_effect=[(0, [bulk_operation(doc) for doc in docs]), (0, END_DOCS)]
    )
    client = Mock()
    client.bulk_insert = AsyncMock(return_value={"errors": False, "items": []})
    return Sink(
        client=client,
        queue=queue,
        chunk_size=kwargs.pop("chunk_size", 500),
        pipeline={"name": "pipeline"},
        chunk_mem_size=kwargs.pop("chunk_mem_size", 3),
        max_concurrency=1,
        max_retries=3,
        retry_interval=0,
        error_monitor=Mock(),
        **kwargs,
    )


def _queued(op_type, doc_id, doc=None):
    queued = {"_op_type": op_type, "_index": "search-idx", "_id": doc_id}
    if doc is not None:
        queued["doc"] = doc
    return queued


@pytest.mark.asyncio
async def test_request_body_is_what_the_client_builds_from_dicts():
    docs = [
        _queued(OP_INDEX, "1", {"id": "1", "title": "naïve 🙂", "n": None}),
        _queued(OP_DELETE, "2"),
        _queued(OP_UPDATE, "3", {"id": "3", "when": datetime.date(2024, 1, 2)}),
        _queued(OP_INDEX, "4", {"id": "4", "x": float("nan"), 5: 2**70}),
    ]
    sink = _sink(docs)

    await sink.run()

    payloads = sink.client.bulk_insert.await_args.args[0]
    assert all(payload.endswith(b"\n") for payload in payloads)
    assert CLIENT_SERIALIZER.dumps(payloads) == CLIENT_SERIALIZER.dumps(
        [
            {"index": {"_index": "search-idx", "_id": "1"}},
            {"id": "1", "title": "naïve 🙂", "n": None},
            {"delete": {"_index": "search-idx", "_id": "2"}},
            {"update": {"_index": "search-idx", "_id": "3"}},
            {"doc": {"id": "3", "when": "2024-01-02"}, "doc_as_upsert": True},
            {"index": {"_index": "search-idx", "_id": "4"}},
            {"id": "4", "x": float("nan"), 5: 2**70},
        ]
    )


@pytest.mark.asyncio
async def test_indexed_volume_is_the_serialized_size_of_the_documents():
    first = {"id": "1", "body": "é" * 1000}
    second = {"id": "2", "body": "x" * 10}
    sink = _sink(
        [
            _queued(OP_INDEX, "1", first),
            _queued(OP_UPDATE, "2", second),
            _queued(OP_DELETE, "3"),
        ]
    )
    sink.client.bulk_insert.return_value = {
        "errors": False,
        "items": [
            {"index": {"_id": "1", "result": "created", "status": 201}},
            {"update": {"_id": "2", "result": "updated", "status": 200}},
            {"delete": {"_id": "3", "result": "deleted", "status": 200}},
        ],
    }

    await sink.run()

    assert sink.counters.get(INDEXED_DOCUMENT_VOLUME) == len(
        CLIENT_SERIALIZER.json_dumps(first)
    ) + len(CLIENT_SERIALIZER.json_dumps({"doc": second, "doc_as_upsert": True}))


@pytest.mark.asyncio
async def test_bulk_request_size_is_capped_in_serialized_bytes():
    # Each document is a little over 400 KiB on the wire, whatever size the
    # queue reported for it.
    docs = [
        _queued(OP_INDEX, str(i), {"id": str(i), "body": "x" * 400 * 1024})
        for i in range(5)
    ]
    sink = _sink(docs, chunk_mem_size=1)

    await sink.run()

    sizes = [
        sum(len(payload) for payload in call.args[0])
        for call in sink.client.bulk_insert.await_args_list
    ]
    assert [len(call.args[0]) for call in sink.client.bulk_insert.await_args_list] == [
        2,
        2,
        1,
    ]
    assert all(size <= 1024 * 1024 for size in sizes)


def test_bulk_operation_of_an_index():
    operation = bulk_operation(_queued(OP_INDEX, "1", {"id": "1", "t": "é"}))

    assert operation == (
        OP_INDEX,
        "1",
        "search-idx",
        b'{"index":{"_index":"search-idx","_id":"1"}}\n'
        + '{"id":"1","t":"é"}\n'.encode(),
        len('{"id":"1","t":"é"}'.encode()),
        False,
    )


def test_bulk_operation_of_an_update_is_an_upsert():
    operation = bulk_operation(
        _queued(OP_UPDATE, "1", {"id": "1", "_attachment": "eA=="})
    )

    source = b'{"doc":{"id":"1","_attachment":"eA=="},"doc_as_upsert":true}'
    assert operation.payload == (
        b'{"update":{"_index":"search-idx","_id":"1"}}\n' + source + b"\n"
    )
    assert operation.source_size == len(source)
    assert operation.has_attachment is True


def test_bulk_operation_of_a_delete_is_one_line():
    operation = bulk_operation(_queued(OP_DELETE, "1"))

    assert operation.payload == b'{"delete":{"_index":"search-idx","_id":"1"}}\n'
    assert operation.source_size == 0


def test_bulk_operation_rejects_an_unknown_operation():
    with pytest.raises(TypeError):
        bulk_operation(_queued("create", "1", {"id": "1"}))


async def _run_extractor(docs, queue, **kwargs):
    client = Mock()
    client.yield_existing_documents_metadata = Mock(return_value=AsyncIterator([]))
    extractor = Extractor(client, queue, "search-idx", **kwargs)
    await extractor.run(AsyncIterator(docs), JobType.FULL)
    return extractor


@pytest.mark.asyncio
async def test_queue_is_charged_the_serialized_size():
    queue = MemQueue(maxsize=10, maxmemsize=1024 * 1024)
    docs = [({"_id": "1", "_timestamp": "t", "body": "é" * 1000}, None, OP_INDEX)]

    await _run_extractor(docs, queue)

    size, [operation] = queue.get_nowait()
    assert size == len(operation.payload)
    assert operation.payload.endswith(
        b'\n{"_timestamp":"t","body":"' + "é".encode() * 1000 + b'","id":"1"}\n'
    )


@pytest.mark.asyncio
async def test_extractor_fails_when_a_document_cannot_be_serialized(patch_logger):
    queue = MemQueue(maxsize=10, maxmemsize=1024 * 1024)
    docs = [
        ({"_id": "1"}, None, OP_INDEX),
        ({"_id": "2", "bad": object()}, None, OP_INDEX),
        ({"_id": "3"}, None, OP_INDEX),
    ]

    extractor = await _run_extractor(docs, queue)

    assert isinstance(extractor.error, SerializationError)
    assert "Unable to serialize" in str(extractor.error)
    queued = [queue.get_nowait()[1] for _ in range(queue.qsize())]
    assert [[operation.doc_id for operation in queued[0]], queued[1]] == [
        ["1"],
        EXTRACTOR_ERROR,
    ]


@pytest.mark.asyncio
async def test_extractor_fails_when_a_downloaded_document_cannot_be_serialized():
    async def download(doit=True, timestamp=None):
        return {"_attachment": "eA==", "bad": object()}

    queue = MemQueue(maxsize=10, maxmemsize=1024 * 1024)
    docs = [({"_id": "1", "_timestamp": "t"}, download, OP_INDEX)]

    extractor = await _run_extractor(docs, queue)

    assert isinstance(extractor.error, SerializationError)
    assert queue.get_nowait()[1] == EXTRACTOR_ERROR
