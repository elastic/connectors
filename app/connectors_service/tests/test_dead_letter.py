#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The dead letter data stream of a connector: settings, document shape, size cap and what happens when it can't be written."""

import asyncio
import json
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import Mock, patch

import pytest
from connectors_sdk.source import DataSourceConfiguration
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elastic_transport import ConnectionError as TransportConnectionError
from elasticsearch import (
    ApiError,
    AuthorizationException,
    BadRequestError,
    NotFoundError,
)

from connectors import dead_letter
from connectors.checkpoints import SyncCheckpoints
from connectors.dead_letter import (
    DEAD_LETTER_DATA_STREAM,
    DEAD_LETTER_ENABLED,
    DEAD_LETTER_MAX_DOCUMENT_SIZE,
    DEAD_LETTER_RETENTION,
    DEFAULT_MAX_DOCUMENT_SIZE,
    INDEX_PRIVILEGES,
    DeadLetterQueue,
    DeadLetterSettings,
    approximate_size,
    clip_document,
    dead_letter_queue,
    default_data_stream_name,
    framework_configuration,
    index_template,
    invalid_name_reason,
    template_name,
)
from connectors.es.sink import OP_DELETE, OP_INDEX
from connectors.protocol import Connector, JobStatus, JobType
from connectors.rejections import DOCUMENT_TOO_LARGE, RejectedDocuments
from tests.test_checkpointing import (
    FakeCheckpointingSource,
    FakeElasticsearch,
    FakeIndex,
    FakeSourceWithoutCheckpoints,
    create_job,
    real_sleep,
    rows,
    until,
)
from tests.test_fencing import new_sink, queue_of
from tests.test_streaming import (
    STREAM,
    FakeStreamingSource,
    position,
    start,
    stop,
    stored_position,
)

NAME = "search-c1-dlq"
TEMPLATE = "connectors-dlq-search-c1-dlq"
ERROR = {"type": "document_parsing_exception", "reason": "failed to parse"}


def api_error(status, error_type="some_exception", reason="no", klass=None):
    meta = ApiResponseMeta(
        status=status,
        http_version="1.1",
        headers=HttpHeaders(),
        duration=0.0,
        node=NodeConfig("http", "nowhere", 9200),
    )
    klass = klass or {
        400: BadRequestError,
        403: AuthorizationException,
        404: NotFoundError,
    }.get(status, ApiError)
    return klass(
        reason,
        meta,
        {"error": {"type": error_type, "reason": reason}, "status": status},
    )


class FakeCluster:
    """Stands in for the Elasticsearch client of the queue, with one data stream."""

    def __init__(self, exists=True, template=True, retention="7d"):
        self.exists = exists
        self.template = template
        self.retention = retention
        self.docs = []
        self.requests = []
        self.calls = []
        self.bulk_errors = []
        self.item_status = {}
        self.template_error = None
        self.lifecycle_error = None
        self.get_error = None
        self.hold = None
        self.closed = False
        self.missing_privileges = ()
        self.create_error = None
        self.created_from = None
        self.overlapping = []
        self.templates = {}
        self.privileges_error = None
        self.privilege_checks = []
        self.targets = []
        self.client = self
        self.indices = self
        self.security = self

    def options(self, **kwargs):
        return self

    async def close(self):
        self.closed = True

    async def has_privileges(self, cluster, index):
        ((names, privileges),) = [(i["names"], i["privileges"]) for i in index]
        self.privilege_checks.append((names, privileges, cluster))
        if self.privileges_error is not None:
            raise self.privileges_error
        return {
            "has_all_requested": not self.missing_privileges,
            "cluster": {
                privilege: privilege not in self.missing_privileges
                for privilege in cluster
            },
            "index": {
                names[0]: {
                    privilege: privilege not in self.missing_privileges
                    for privilege in privileges
                }
            },
        }

    async def get_data_stream(self, name, expand_wildcards=None):
        self.calls.append("get_data_stream")
        if self.get_error is not None:
            raise self.get_error
        if not self.exists:
            raise api_error(404, "index_not_found_exception")
        return {
            "data_streams": [
                {
                    "name": name,
                    "template": self.created_from or template_name(name),
                    "lifecycle": {"data_retention": self.retention},
                }
            ]
        }

    async def get_index_template(self, name):
        self.calls.append("get_index_template")
        if not self.template:
            raise api_error(404, "resource_not_found_exception")
        body = (
            self.template if isinstance(self.template, dict) else index_template(NAME)
        )
        return {"index_templates": [{"name": name, "index_template": body}]}

    async def simulate_index_template(self, name):
        self.calls.append("simulate_index_template")
        return {"overlapping": self.overlapping}

    async def create_data_stream(self, name):
        self.calls.append("create_data_stream")
        if self.create_error is not None:
            raise self.create_error
        if not self.template:
            raise api_error(
                400,
                "illegal_argument_exception",
                f"no matching index template found for data stream [{name}]",
            )
        self.exists = True
        self.retention = "7d"

    async def put_index_template(self, name, **body):
        self.calls.append("put_index_template")
        if self.template_error is not None:
            raise self.template_error
        self.template = body
        self.templates[name] = body

    async def put_data_lifecycle(self, name, data_retention, expand_wildcards=None):
        self.calls.append("put_data_lifecycle")
        if self.lifecycle_error is not None:
            raise self.lifecycle_error
        self.retention = data_retention

    async def bulk(self, index, body, require_data_stream):
        assert require_data_stream is True
        self.calls.append("bulk")
        self.targets.append(index)
        docs = [json.loads(line) for line in body[1::2]]
        assert all(action == b'{"create":{}}' for action in body[0::2])
        self.requests.append(docs)
        if self.hold is not None:
            await self.hold.wait()
        if self.bulk_errors:
            error = self.bulk_errors.pop(0)
            if error is not None:
                raise error
        items = []
        for doc in docs:
            statuses = self.item_status.get(doc["document_id"]) or []
            status = statuses.pop(0) if statuses else 201
            if status == 201:
                self.docs.append(doc)
                items.append({"create": {"status": 201}})
            else:
                items.append(
                    {"create": {"status": status, "error": {"type": "refused"}}}
                )
        return {"items": items}


def new_queue(cluster=None, logger=None, stored=None, write_epoch=7, **options):
    settings = DeadLetterSettings(
        True,
        options.pop("retention", "7d"),
        options.pop("max_document_size", DEFAULT_MAX_DOCUMENT_SIZE),
        options.pop("data_stream", None),
    )
    return DeadLetterQueue(
        {"dead_letter": {"retry_interval": 0, "close_timeout": 1} | options},
        options.pop("connector_id", "c1"),
        options.pop("sync_job_id", "job-1"),
        options.pop("index_name", "search-c1"),
        settings,
        logger or Mock(),
        write_epoch=write_epoch,
        stored=stored,
        client=cluster or FakeCluster(),
    )


def entry(doc_id="1", operation=OP_INDEX, **fields):
    return {
        "id": doc_id,
        "operation": operation,
        "stream": "t",
        "status": 400,
        "type": "document_parsing_exception",
        "reason": "failed to parse",
        "at": "2026-01-02T03:04:05+00:00",
    } | fields


def configuration(**values):
    return DataSourceConfiguration(
        {
            name: {"type": type(value).__name__, "value": value}
            for name, value in values.items()
        }
    )


def test_feature_is_off_without_the_setting():
    assert DeadLetterSettings.from_configuration(configuration()).enabled is False
    job = Mock(configuration=configuration(host="db"))

    assert dead_letter_queue(job, Mock(id="c1"), {}) is None


def test_settings_come_from_the_configuration_of_the_job():
    settings = DeadLetterSettings.from_configuration(
        configuration(
            **{
                DEAD_LETTER_ENABLED: True,
                DEAD_LETTER_RETENTION: " 30d ",
                DEAD_LETTER_MAX_DOCUMENT_SIZE: 2048,
                DEAD_LETTER_DATA_STREAM: " rejected-orders ",
            }
        )
    )

    assert (
        settings.enabled,
        settings.retention,
        settings.max_document_size,
        settings.data_stream,
    ) == (True, "30d", 2048, "rejected-orders")


def test_empty_settings_fall_back_to_the_defaults():
    settings = DeadLetterSettings.from_configuration(
        configuration(
            **{
                DEAD_LETTER_ENABLED: True,
                DEAD_LETTER_RETENTION: "",
                DEAD_LETTER_MAX_DOCUMENT_SIZE: 0,
                DEAD_LETTER_DATA_STREAM: "",
            }
        )
    )

    assert (settings.retention, settings.max_document_size, settings.data_stream) == (
        "7d",
        DEFAULT_MAX_DOCUMENT_SIZE,
        None,
    )


async def test_queue_of_a_job_continues_the_counts_of_a_resumed_job():
    stored = {"dead_letter_document_count": 5, "dead_letter_failed_count": 2}
    job = Mock(
        id="job-1",
        index_name="search-c1",
        configuration=configuration(**{DEAD_LETTER_ENABLED: True}),
    )
    job.get = stored.get

    with patch.object(dead_letter, "ESClient", return_value=FakeCluster()):
        fresh = dead_letter_queue(job, Mock(id="c1"), {}, write_epoch=3)
        resumed = dead_letter_queue(job, Mock(id="c1"), {}, continues=True)

    assert isinstance(fresh, DeadLetterQueue)
    assert isinstance(resumed, DeadLetterQueue)
    assert (fresh.written_count, fresh.failed_count) == (0, 0)
    assert (resumed.written_count, resumed.failed_count) == (5, 2)
    assert fresh.name == NAME
    await fresh.close()
    await resumed.close()


def test_only_sources_that_record_rejections_get_the_fields():
    fields = framework_configuration(FakeCheckpointingSource)

    assert framework_configuration(FakeSourceWithoutCheckpoints) == {}
    assert list(fields) == [
        DEAD_LETTER_ENABLED,
        DEAD_LETTER_DATA_STREAM,
        DEAD_LETTER_RETENTION,
        DEAD_LETTER_MAX_DOCUMENT_SIZE,
    ]
    assert fields[DEAD_LETTER_ENABLED]["value"] is False
    assert fields[DEAD_LETTER_RETENTION]["value"] == "7d"
    assert fields[DEAD_LETTER_DATA_STREAM]["value"] == ""
    assert fields[DEAD_LETTER_DATA_STREAM]["required"] is False


@pytest.mark.parametrize(
    "current",
    [
        {},
        {"host": {"type": "str", "value": "db", "label": "Host"}},
    ],
)
def test_connector_gets_the_fields_in_its_configuration(current):
    class Source(FakeCheckpointingSource):
        @classmethod
        def get_default_configuration(cls):
            return {"host": {"type": "str", "value": "", "label": "Host"}}

    connector = Connector(Mock(), {"_id": "c1", "_source": {"configuration": current}})

    added = connector.validated_doc(Source)["configuration"]

    assert added[DEAD_LETTER_ENABLED]["value"] is False
    assert added[DEAD_LETTER_ENABLED]["display"] == "toggle"
    assert added[DEAD_LETTER_RETENTION]["value"] == "7d"
    assert added[DEAD_LETTER_MAX_DOCUMENT_SIZE]["value"] == DEFAULT_MAX_DOCUMENT_SIZE
    # Every property Kibana expects of a field is there.
    assert added[DEAD_LETTER_RETENTION]["sensitive"] is False


def test_connector_keeps_the_settings_it_has():
    class Source(FakeCheckpointingSource):
        @classmethod
        def get_default_configuration(cls):
            return {}

    current = {
        name: field | {"value": True if name == DEAD_LETTER_ENABLED else field["value"]}
        for name, field in Connector(
            Mock(), {"_id": "c1", "_source": {"configuration": {}}}
        )
        .validated_doc(Source)["configuration"]
        .items()
    }
    connector = Connector(Mock(), {"_id": "c1", "_source": {"configuration": current}})

    assert connector.validated_doc(Source) == {}


def test_source_without_checkpoints_gets_no_fields():
    connector = Connector(Mock(), {"_id": "c1", "_source": {"configuration": {}}})

    added = connector.validated_doc(FakeSourceWithoutCheckpoints)["configuration"]

    assert DEAD_LETTER_ENABLED not in added


def test_data_stream_is_named_after_the_content_index_unless_configured():
    assert default_data_stream_name("orders") == "orders-dlq"
    assert new_queue(index_name="orders").name == "orders-dlq"
    assert new_queue(index_name="orders", data_stream="rejected").name == "rejected"
    assert new_queue(index_name="renamed").name == "renamed-dlq"


@pytest.mark.parametrize(
    "name, expected",
    [
        ("orders-dlq", None),
        ("rejected_orders.2", None),
        ("orders", "content index"),
        ("", "empty"),
        (".elastic-connectors-dlq", "start with a dot"),
        (".search-acl-filter-orders", "start with a dot"),
        (".ds-orders", "start with a dot"),
        ("-orders", "starts with"),
        ("_orders", "starts with"),
        ("+orders", "starts with"),
        ("Orders-dlq", "upper case"),
        ("orders dlq", "characters"),
        ("orders*", "characters"),
        ("orders,other", "characters"),
        ("orders:dlq", "characters"),
        ("x" * 300, "longer than"),
    ],
)
def test_name_of_the_data_stream_is_validated(name, expected):
    reason = invalid_name_reason(name, "orders")

    assert (reason is None) if expected is None else (expected in reason)


@pytest.mark.parametrize(
    "configured", [".elastic-connectors-x", "search-c1", "Has Upper", "a,b"]
)
async def test_invalid_name_is_reported_and_nothing_is_created(configured):
    cluster = FakeCluster(exists=False)
    logger = Mock()
    queue = new_queue(cluster, logger, data_stream=configured)

    queue.offer(entry("1"), {"n": 1})
    await until(lambda: queue.failed_count == 1)
    await queue.close()

    assert cluster.calls == []
    assert cluster.privilege_checks == []
    assert configured in queue.to_doc()["dead_letter_error"]
    assert "dead_letter_data_stream" in queue.to_doc()["dead_letter_error"]
    assert logger.error.call_count == 1


async def test_name_taken_by_an_index_or_alias_is_reported():
    cluster = FakeCluster(exists=False)
    cluster.create_error = api_error(
        400,
        "illegal_argument_exception",
        "data stream [search-c1-dlq] conflicts with index",
    )
    queue = new_queue(cluster)

    queue.offer(entry("1"), {"n": 1})
    await until(lambda: queue.failed_count == 1)
    await queue.close()

    assert "bulk" not in cluster.calls
    assert "an index or alias may have it" in queue.error
    assert "conflicts with index" in queue.error


async def test_name_that_is_an_alias_is_reported():
    cluster = FakeCluster()
    cluster.get_error = api_error(
        400, "illegal_argument_exception", "The provided expression matches an alias"
    )
    queue = new_queue(cluster)

    queue.offer(entry("1"), {"n": 1})
    await until(lambda: queue.failed_count == 1)
    await queue.close()

    assert "an index or alias may have it" in queue.error
    assert cluster.calls == ["get_data_stream"]


async def test_template_of_a_user_with_a_higher_priority_is_reported_not_fought():
    cluster = FakeCluster(exists=False)
    cluster.overlapping = [{"name": TEMPLATE, "index_patterns": [NAME]}]
    queue = new_queue(cluster)

    queue.offer(entry("1"), {"n": 1})
    await until(lambda: queue.failed_count == 1)
    await queue.close()

    assert "create_data_stream" not in cluster.calls
    assert (
        "another index template matches the name with a higher priority" in queue.error
    )


async def test_data_stream_made_from_another_template_is_reported_and_left_alone():
    cluster = FakeCluster(exists=True)
    cluster.created_from = "logs-of-a-user"
    cluster.missing_privileges = ("manage_index_templates",)
    queue = new_queue(cluster, retention="1d")

    queue.offer(entry("1"), {"n": 1})
    await until(lambda: queue.failed_count == 1)
    await queue.close()

    assert cluster.calls == ["get_data_stream"]
    assert "created from the index template 'logs-of-a-user'" in queue.error


async def test_outdated_template_is_updated():
    cluster = FakeCluster(exists=True)
    cluster.template = index_template(NAME) | {"version": 0}
    queue = new_queue(cluster)

    queue.offer(entry("1"), {"n": 1})
    await queue.close()

    assert cluster.templates == {TEMPLATE: index_template(NAME)}
    assert queue.written_count == 1


async def test_template_installed_by_an_administrator_is_enough():
    cluster = FakeCluster(exists=False, template=True)
    cluster.missing_privileges = ("manage_index_templates",)
    queue = new_queue(cluster)

    queue.offer(entry("1"), {"n": 1})
    await queue.close()

    assert cluster.calls == [
        "get_data_stream",
        "create_data_stream",
        "get_data_stream",
        "bulk",
    ]
    assert (queue.written_count, queue.error) == (1, None)


async def test_two_connectors_can_share_a_data_stream():
    cluster = FakeCluster()
    first = new_queue(cluster, data_stream="shared-dlq", connector_id="c1")
    second = new_queue(
        cluster,
        data_stream="shared-dlq",
        connector_id="c2",
        sync_job_id="job-2",
        index_name="search-c2",
    )

    first.offer(entry("t-1"), {"title": "a"})
    second.offer(entry("t-1"), {"title": "a"})
    await first.close()
    await second.close()

    assert cluster.targets == ["shared-dlq", "shared-dlq"]
    assert [doc["connector_id"] for doc in cluster.docs] == ["c1", "c2"]
    assert [doc["index_name"] for doc in cluster.docs] == ["search-c1", "search-c2"]
    assert cluster.docs[0]["dedupe_key"] != cluster.docs[1]["dedupe_key"]


def test_template_is_an_append_only_data_stream_with_fixed_mappings():
    template = index_template("orders-dlq")
    mappings = template["template"]["mappings"]

    assert template["index_patterns"] == ["orders-dlq"]
    assert template_name("orders-dlq") == "connectors-dlq-orders-dlq"
    assert template["priority"] == 1000
    assert template["data_stream"] == {}
    assert template["template"]["lifecycle"] == {"data_retention": "7d"}
    assert mappings["dynamic"] is False
    assert mappings["properties"]["document"] == {"type": "object", "enabled": False}
    assert mappings["properties"]["@timestamp"] == {"type": "date"}
    assert mappings["properties"]["_allow_access_control"]["fields"] == {
        "keyword": {"type": "keyword"}
    }
    assert set(mappings["properties"]) >= {
        "connector_id",
        "sync_job_id",
        "stream",
        "document_id",
        "operation",
        "reason_type",
        "reason",
        "status",
        "write_epoch",
        "dedupe_key",
        "document_truncated",
    }


def test_small_document_is_stored_whole():
    document = {
        "title": "a",
        "n": 1,
        "nested": {"list": [1, "two", None, True]},
        "at": datetime(2026, 1, 2, tzinfo=timezone.utc),
        "price": Decimal("1.5"),
    }

    serialized, clipped, truncated = clip_document(document, 1000)

    assert truncated is False
    assert json.loads(serialized) == {
        "title": "a",
        "n": 1,
        "nested": {"list": [1, "two", None, True]},
        "at": "2026-01-02T00:00:00+00:00",
        "price": 1.5,
    }
    assert clipped == document


@pytest.mark.parametrize(
    "document",
    [
        {"id": 1, "body": "x" * 5_000_000, "after": "kept out"},
        {"id": 1, "body": "é" * 100_000},
        {"id": 1, "body": '"\n\\' * 100_000},
        {"id": 1, "body": "\x00" * 100_000},
        {f"field_{number}": "value" * 10 for number in range(10_000)},
        {"id": 1, "list": [{"n": number, "text": "abc"} for number in range(50_000)]},
        {"id": 1, "deep": {"deeper": {"deepest": ["y" * 50_000] * 10}}},
        {"id": 1, "blob": b"\x01" * 1_000_000},
        {"k" * 100_000: 1},
    ],
)
def test_large_document_is_cut_to_the_limit(document):
    serialized, clipped, truncated = clip_document(document, 2000)

    assert truncated is True
    assert len(serialized) <= 2000
    assert json.loads(serialized) == json.loads(json.dumps(clipped, default=str))


def test_cut_document_keeps_what_came_before_the_large_field():
    serialized, _, truncated = clip_document(
        {"id": 7, "title": "kept", "body": "x" * 1_000_000, "tail": "dropped"}, 500
    )
    stored = json.loads(serialized)

    assert truncated is True
    assert (stored["id"], stored["title"]) == (7, "kept")
    assert set(stored["body"]) == {"x"}
    assert "tail" not in stored


def test_cutting_does_not_copy_a_large_value():
    huge = "x" * 50_000_000
    with patch.object(dead_letter, "_dumps", wraps=dead_letter._dumps) as dumps:
        serialized, clipped, _ = clip_document({"body": huge}, 1000)

    assert len(clipped["body"]) <= 1000
    assert all(len(str(call.args[0])) < 5000 for call in dumps.call_args_list)
    assert len(serialized) <= 1000


async def test_rejection_is_appended_with_every_field():
    cluster = FakeCluster()
    queue = new_queue(cluster)

    queue.offer(
        entry("t-1"),
        {"id": "t-1", "title": "row", "_sync_stream": "t", "_timestamp": "now"},
    )
    await queue.close()

    assert cluster.docs == [
        {
            "@timestamp": "2026-01-02T03:04:05+00:00",
            "connector_id": "c1",
            "sync_job_id": "job-1",
            "index_name": "search-c1",
            "stream": "t",
            "document_id": "t-1",
            "operation": "index",
            "status": 400,
            "reason_type": "document_parsing_exception",
            "reason": "failed to parse",
            "write_epoch": 7,
            "dedupe_key": cluster.docs[0]["dedupe_key"],
            "document_size": 39,
            "document_truncated": False,
            "document": {
                "id": "t-1",
                "title": "row",
                "_sync_stream": "t",
                "_timestamp": "now",
            },
        }
    ]
    assert queue.to_doc() == {
        "dead_letter_data_stream": NAME,
        "dead_letter_document_count": 1,
        "dead_letter_failed_count": 0,
        "dead_letter_withheld_count": 0,
        "dead_letter_error": None,
    }
    assert cluster.closed


async def test_reason_keeps_its_cause_behind_a_long_value():
    cluster = FakeCluster()
    rejected = RejectedDocuments(Mock(), dead_letter=new_queue(cluster))
    error = {
        "type": "document_parsing_exception",
        "reason": "failed to parse field [v]. Preview of field's value: '"
        + "x" * 40_000,
        "caused_by": {"reason": "Document contains at least one immense term"},
    }

    rejected.add("t-1", OP_INDEX, "t", error, 400, document={"v": "x"})
    rejected.add(
        "t-2", OP_INDEX, "t", {"type": "x", "reason": "short"}, 400, document={"v": 1}
    )
    rejected.add("t-3", OP_INDEX, "t", "not a dictionary", 400, document={"v": 1})
    await rejected.close()

    long, short, text = (doc["reason"] for doc in cluster.docs)
    assert len(long) == 2000
    assert long.startswith("failed to parse field [v]")
    assert long.endswith(": Document contains at least one immense term")
    assert (short, text) == ("short", "not a dictionary")
    (record, _, _) = rejected.to_doc()["rejected_documents"]
    assert len(record["reason"]) == 500 and "immense" not in record["reason"]


async def test_privileges_are_checked_on_the_data_stream_only():
    cluster = FakeCluster()
    queue = new_queue(cluster)

    queue.offer(entry("t-1"), {"title": "row"})
    await queue.close()

    assert cluster.privilege_checks == [
        ([NAME], INDEX_PRIVILEGES, ["manage_index_templates"])
    ]
    assert INDEX_PRIVILEGES == [
        "create_doc",
        "view_index_metadata",
        "create_index",
        "manage_data_stream_lifecycle",
    ]
    assert cluster.targets == [NAME]


@pytest.mark.parametrize(
    "missing, exists, named",
    [
        (
            ("create_doc", "view_index_metadata", "create_index"),
            True,
            "'create_doc', 'view_index_metadata'",
        ),
        (("create_doc",), True, "'create_doc'"),
        (("view_index_metadata",), False, "'view_index_metadata'"),
        (("create_index",), False, "'create_index'"),
    ],
)
async def test_missing_privilege_is_reported_with_the_lines_to_add(
    missing, exists, named
):
    cluster = FakeCluster(exists=exists)
    cluster.missing_privileges = missing
    logger = Mock()
    queue = new_queue(cluster, logger)
    rejected = RejectedDocuments(Mock(), dead_letter=queue)

    for number in range(3):
        rejected.add(str(number), OP_INDEX, "t", ERROR, 400, document={"n": number})
    await until(lambda: queue.failed_count == 3)
    await rejected.close()

    doc = rejected.to_doc()
    assert doc["rejected_document_count"] == 3
    assert len(doc["rejected_documents"]) == 3
    assert doc["dead_letter_failed_count"] == 3
    assert doc["dead_letter_document_count"] == 0
    assert named in doc["dead_letter_error"]
    assert (
        '"index": [{"names": ["search-c1-dlq"], "privileges": ["create_doc", "view_index_metadata", "create_index", "manage_data_stream_lifecycle"]}]'
        in doc["dead_letter_error"]
    )
    assert "bulk" not in cluster.calls
    assert "create_data_stream" not in cluster.calls
    assert "put_index_template" not in cluster.calls
    assert doc["dead_letter_error"] in logger.error.call_args.args[0]


async def test_create_privilege_is_not_needed_for_a_data_stream_that_exists():
    cluster = FakeCluster(exists=True)
    cluster.missing_privileges = ("create_index", "manage_index_templates")
    queue = new_queue(cluster)

    queue.offer(entry("1"), {"n": 1})
    await queue.close()

    assert queue.written_count == 1
    assert queue.error is None


async def test_privileges_that_can_not_be_checked_are_found_out_by_trying():
    cluster = FakeCluster(exists=False)
    cluster.privileges_error = api_error(500, "illegal_state_exception", "no")
    queue = new_queue(cluster)

    queue.offer(entry("1"), {"n": 1})
    await queue.close()

    assert queue.written_count == 1
    assert queue.error is None


async def test_privilege_granted_later_is_noticed():
    cluster = FakeCluster()
    cluster.missing_privileges = ("create_doc",)
    queue = new_queue(cluster)

    with patch.object(dead_letter.time, "monotonic", return_value=1000.0):
        queue.offer(entry("1"), {"n": 1})
        await until(lambda: queue.failed_count == 1)
        assert "create_doc" in queue.to_doc()["dead_letter_error"]

    cluster.missing_privileges = ()
    with patch.object(
        dead_letter.time,
        "monotonic",
        return_value=1000.0 + dead_letter.SETUP_RETRY_INTERVAL + 1,
    ):
        queue.offer(entry("2"), {"n": 2})
        await until(lambda: queue.written_count == 1)
    await queue.close()

    assert queue.to_doc()["dead_letter_error"] is None


async def test_job_start_reports_what_is_missing_before_any_rejection():
    cluster = FakeCluster(exists=False)
    cluster.missing_privileges = tuple(INDEX_PRIVILEGES)
    queue = new_queue(cluster)
    rejected = RejectedDocuments(Mock(), dead_letter=queue)
    before = rejected.version

    queue.start()
    await until(lambda: queue.error is not None)

    assert rejected.version > before
    assert "create_doc" in rejected.to_doc()["dead_letter_error"]
    assert rejected.to_doc()["rejected_document_count"] == 0
    await rejected.close()


def test_size_of_a_document_is_counted_without_copying_it():
    document = {"id": 1, "body": "x" * 1000, "list": ["ab", {"k": b"123"}], "n": None}

    assert approximate_size(document) == 2 + 8 + 4 + 1000 + 4 + 2 + 1 + 3 + 1 + 8


async def test_rejected_delete_is_appended_without_a_document():
    cluster = FakeCluster()
    queue = new_queue(cluster)

    queue.offer(entry("t-1", OP_DELETE, stream=None))
    await queue.close()

    (doc,) = cluster.docs
    assert doc["operation"] == "delete"
    assert "document" not in doc
    assert "document_truncated" not in doc
    assert doc["dedupe_key"]


async def test_entry_without_a_document_is_for_unrestricted_readers_only():
    cluster = FakeCluster()
    queue = new_queue(cluster)
    error = {
        "type": "version_conflict_engine_exception",
        "reason": "Preview of field's value: 'secret of the document'",
    }

    queue.offer(
        entry("t-1", OP_DELETE, reason=error["reason"], type=error["type"]),
        None,
        error,
    )
    await queue.close()

    (doc,) = cluster.docs
    assert doc["_allow_access_control"] == ["dead_letter:withheld"]
    assert doc["document_withheld"] == "no_document"
    assert doc["reason"] is None
    assert doc["reason_type"] == "version_conflict_engine_exception"
    assert "secret" not in json.dumps(doc)
    assert queue.to_doc()["dead_letter_withheld_count"] == 0


@pytest.mark.parametrize("max_document_size", [1, 20, 40, 200])
async def test_identities_are_never_cut(max_document_size):
    cluster = FakeCluster()
    queue = new_queue(cluster, max_document_size=max_document_size)
    allowed = [
        "user:alice@example.com",
        "group:engineering-leads",
        "user:bob@example.com",
        "é" * 5000,
    ]

    queue.offer(
        entry("t-1"),
        {"_allow_access_control": allowed, "id": "t-1", "body": "x" * 10_000},
    )
    await queue.close()

    (doc,) = cluster.docs
    assert doc["_allow_access_control"] == allowed
    assert doc["document"]["_allow_access_control"] == allowed
    assert doc["document_truncated"] is True
    assert "document_withheld" not in doc


async def test_identity_given_as_one_string_is_stored_as_it_is():
    cluster = FakeCluster()
    queue = new_queue(cluster)

    queue.offer(entry("t-1"), {"_allow_access_control": "user:alice", "id": 1})
    queue.offer(entry("t-2"), {"_allow_access_control": [], "id": 2})
    queue.offer(entry("t-3"), {"_allow_access_control": None, "id": 3})
    await queue.close()

    one, empty, none = cluster.docs
    assert one["_allow_access_control"] == ["user:alice"]
    # The content index shows a document with an empty list to every reader as well.
    assert empty["_allow_access_control"] == []
    assert "_allow_access_control" not in none


@pytest.mark.parametrize(
    "identities, withheld",
    [
        (["user:alice", "x" * 32_767], "access_control_too_large"),
        (["é" * 16_384], "access_control_too_large"),
        (["user:" + "x" * 1000] * 1100, "access_control_too_large"),
        (["user:alice", 7], "access_control_invalid"),
        (["user:alice", ["user:bob"]], "access_control_invalid"),
        ({"user": "alice"}, "access_control_invalid"),
        (7, "access_control_invalid"),
    ],
)
async def test_identities_that_can_not_be_stored_whole_fail_closed(
    identities, withheld
):
    cluster = FakeCluster()
    logger = Mock()
    queue = new_queue(cluster, logger)
    error = {
        "type": "document_parsing_exception",
        "reason": "Preview of field's value: 'secret'",
    }

    queue.offer(
        entry("t-1", reason=error["reason"]),
        {"_allow_access_control": identities, "title": "secret"},
        error,
    )
    await queue.close()

    (doc,) = cluster.docs
    assert doc["_allow_access_control"] == ["dead_letter:withheld"]
    assert doc["document_withheld"] == withheld
    assert "document" not in doc
    assert doc["reason"] is None
    assert "secret" not in json.dumps(doc)
    assert (doc["document_id"], doc["stream"], doc["reason_type"]) == (
        "t-1",
        "t",
        "document_parsing_exception",
    )
    assert queue.to_doc()["dead_letter_withheld_count"] == 1
    assert queue.written_count == 1
    assert "can't be stored whole" in logger.warning.call_args.args[0]


async def test_identities_at_the_limits_are_stored():
    cluster = FakeCluster()
    queue = new_queue(cluster)
    allowed = ["x" * 32_766, *["user:" + "y" * 995] * 1000]

    queue.offer(entry("t-1"), {"_allow_access_control": allowed, "id": 1})
    await queue.close()

    (doc,) = cluster.docs
    assert doc["_allow_access_control"] == allowed


async def test_identifying_fields_are_never_cut():
    cluster = FakeCluster()
    long = "i" * 3000
    queue = new_queue(
        cluster,
        max_document_size=10,
        connector_id="c" * 3000,
        sync_job_id="j" * 3000,
        index_name="n" * 200,
    )

    queue.offer(entry(long, stream="s" * 3000), {"id": long, "body": "x" * 1000})
    await queue.close()

    (doc,) = cluster.docs
    assert doc["document_id"] == long
    assert doc["stream"] == "s" * 3000
    assert doc["connector_id"] == "c" * 3000
    assert doc["sync_job_id"] == "j" * 3000
    assert doc["index_name"] == "n" * 200
    assert len(doc["dedupe_key"]) == 64
    assert doc["document_truncated"] is True


def test_field_name_is_left_out_and_not_cut():
    serialized, clipped, truncated = clip_document(
        {"id": 1, "department_of_alice": "x", "department": "y"}, 20
    )

    assert truncated is True
    assert set(clipped) <= {"id", "department_of_alice", "department"}
    assert json.loads(serialized) == clipped


async def test_access_control_is_kept_on_the_entry_and_in_a_cut_document():
    cluster = FakeCluster()
    queue = new_queue(cluster, max_document_size=200)
    allowed = ["user:alice", "group:engineering"]

    queue.offer(
        entry("t-1"),
        {"id": "t-1", "body": "x" * 10_000, "_allow_access_control": allowed},
    )
    queue.offer(entry("t-2"), {"id": "t-2", "_allow_access_control": allowed})
    await queue.close()

    cut, whole = cluster.docs
    assert cut["document_truncated"] is True
    assert cut["_allow_access_control"] == allowed
    assert cut["document"]["_allow_access_control"] == allowed
    assert whole["_allow_access_control"] == allowed
    assert whole["document"]["_allow_access_control"] == allowed
    assert whole["document"]["id"] == "t-2"


async def test_stored_document_respects_the_size_of_the_connector():
    cluster = FakeCluster()
    queue = new_queue(cluster, max_document_size=300)

    queue.offer(entry("big"), {"id": "big", "body": "x" * 200_000_000})
    await queue.close()

    (doc,) = cluster.docs
    assert doc["document_truncated"] is True
    assert len(json.dumps(doc["document"])) <= 300 + 10
    assert doc["document"]["id"] == "big"


async def test_dedupe_key_is_the_same_for_the_same_rejection_read_again():
    cluster = FakeCluster()
    queue = new_queue(cluster)
    other_job = new_queue(cluster)
    other_job._sync_job_id = "job-2"

    queue.offer(entry("t-1"), {"title": "a", "_timestamp": "first read"})
    queue.offer(
        entry("t-1", at="2026-02-02T00:00:00+00:00"),
        {"_timestamp": "second read", "title": "a"},
    )
    queue.offer(entry("t-1"), {"title": "changed"})
    queue.offer(entry("t-2"), {"title": "a"})
    queue.offer(entry("t-1", OP_DELETE))
    queue.offer(entry("t-1", OP_DELETE))
    other_job.offer(entry("t-1"), {"title": "a"})
    await queue.close()
    await other_job.close()

    keys = [doc["dedupe_key"] for doc in cluster.docs]
    assert keys[0] == keys[1]
    assert keys[4] == keys[5]
    assert len({keys[0], keys[2], keys[3], keys[4], keys[6]}) == 5


async def test_appends_are_batched_in_order():
    cluster = FakeCluster()
    queue = new_queue(cluster, batch_size=100)

    for number in range(250):
        queue.offer(entry(str(number)), {"n": number})
    await queue.close()

    assert [len(request) for request in cluster.requests] == [100, 100, 50]
    assert [doc["document_id"] for doc in cluster.docs] == [
        str(number) for number in range(250)
    ]
    assert queue.written_count == 250


async def test_batch_is_limited_by_its_size():
    cluster = FakeCluster()
    queue = new_queue(cluster, batch_max_mem_size=0.1)

    for number in range(4):
        queue.offer(entry(str(number)), {"body": "x" * 60_000})
    await queue.close()

    assert [len(request) for request in cluster.requests] == [1, 1, 1, 1]


async def test_offer_returns_while_elasticsearch_does_not_answer():
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()
    queue = new_queue(cluster)

    queue.offer(entry("1"), {"n": 1})
    await until(lambda: cluster.requests)
    for number in range(2, 50):
        queue.offer(entry(str(number)), {"n": number})

    assert len(cluster.requests) == 1
    assert queue.written_count == 0
    cluster.hold.set()
    await queue.close()
    assert queue.written_count == 49
    assert [len(request) for request in cluster.requests] == [1, 48]


async def test_queue_holds_a_limited_number_of_bytes():
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()
    logger = Mock()
    queue = new_queue(cluster, logger, queue_max_mem_size=0.05)

    for number in range(100):
        queue.offer(entry(str(number)), {"body": "x" * 1000})
    buffered = queue._buffered_size

    assert buffered <= 0.05 * 1024 * 1024
    assert 0 < queue.failed_count < 100
    assert "bytes wait to be written" in logger.warning.call_args.args[0]
    cluster.hold.set()
    await queue.close()
    assert queue.written_count + queue.failed_count == 100
    assert queue._buffered_size == 0


async def test_data_stream_that_exists_is_used_as_it_is():
    cluster = FakeCluster(exists=True, retention="7d")
    queue = new_queue(cluster)

    queue.offer(entry())
    queue.offer(entry())
    await queue.close()

    assert cluster.calls == ["get_data_stream", "get_index_template", "bulk"]


async def test_data_stream_is_created_on_first_use():
    cluster = FakeCluster(exists=False)
    queue = new_queue(cluster)

    queue.offer(entry())
    await queue.close()

    assert cluster.calls == [
        "get_data_stream",
        "put_index_template",
        "simulate_index_template",
        "create_data_stream",
        "get_data_stream",
        "bulk",
    ]
    assert queue.written_count == 1


async def test_feature_that_is_on_creates_nothing_without_a_rejection():
    cluster = FakeCluster(exists=False)
    queue = new_queue(cluster)

    await queue.close()

    assert cluster.calls == []
    assert queue.to_doc()["dead_letter_document_count"] == 0


async def test_template_is_installed_when_the_client_may():
    cluster = FakeCluster(exists=False, template=None)
    queue = new_queue(cluster)

    queue.offer(entry())
    await queue.close()

    assert cluster.calls.index("put_index_template") < cluster.calls.index(
        "create_data_stream"
    )
    assert cluster.templates == {TEMPLATE: index_template(NAME)}
    assert cluster.templates[TEMPLATE]["allow_auto_create"] is False
    assert queue.written_count == 1


async def test_missing_template_that_can_not_be_installed_fails_the_append_only():
    cluster = FakeCluster(exists=False, template=None)
    cluster.template_error = api_error(403, "security_exception", "unauthorized")
    logger = Mock()
    queue = new_queue(cluster, logger)

    for number in range(3):
        queue.offer(entry(str(number)))
    await until(lambda: queue.failed_count == 3)
    for number in range(3, 600):
        queue.offer(entry(str(number)))
    await queue.close()

    assert queue.failed_count == 600
    assert queue.written_count == 0
    assert cluster.calls.count("put_index_template") == 1
    assert "bulk" not in cluster.calls
    messages = [call.args[0] for call in logger.error.call_args_list]
    assert any(
        TEMPLATE in message and '"manage_index_templates" to "cluster"' in message
        for message in messages
    )
    assert TEMPLATE in queue.to_doc()["dead_letter_error"]


async def test_setup_is_tried_again_after_a_while():
    cluster = FakeCluster(exists=False, template=None)
    cluster.template_error = api_error(403, "security_exception", "unauthorized")
    queue = new_queue(cluster)

    with patch.object(dead_letter.time, "monotonic", return_value=1000.0):
        queue.offer(entry("1"))
        await until(lambda: queue.failed_count == 1)
        queue.offer(entry("2"))
        await until(lambda: queue.failed_count == 2)
        assert cluster.calls.count("get_data_stream") == 1

    cluster.template_error = None
    with patch.object(
        dead_letter.time,
        "monotonic",
        return_value=1000.0 + dead_letter.SETUP_RETRY_INTERVAL + 1,
    ):
        queue.offer(entry("3"))
        await until(lambda: queue.written_count == 1)
    await queue.close()

    assert [doc["document_id"] for doc in cluster.docs] == ["3"]
    assert queue.failed_count == 2


async def test_retention_of_the_connector_is_applied():
    cluster = FakeCluster(exists=True, retention="7d")
    logger = Mock()
    queue = new_queue(cluster, logger, retention="30d")

    queue.offer(entry())
    await queue.close()

    assert cluster.retention == "30d"
    assert cluster.calls == [
        "get_data_stream",
        "get_index_template",
        "put_data_lifecycle",
        "bulk",
    ]


async def test_retention_is_applied_to_a_new_data_stream():
    cluster = FakeCluster(exists=False)
    queue = new_queue(cluster, retention="1d")

    queue.offer(entry())
    await queue.close()

    assert cluster.retention == "1d"


async def test_retention_that_can_not_be_set_does_not_stop_the_appends():
    cluster = FakeCluster(exists=True, retention="7d")
    cluster.lifecycle_error = api_error(403, "security_exception", "unauthorized")
    logger = Mock()
    queue = new_queue(cluster, logger, retention="30d")

    queue.offer(entry())
    await queue.close()

    assert cluster.retention == "7d"
    assert queue.written_count == 1
    assert "stays at 7d" in logger.warning.call_args.args[0]
    assert "stays at 7d" in queue.to_doc()["dead_letter_error"]


@pytest.mark.parametrize("status", [401, 403, 404])
async def test_refused_append_is_counted_and_not_retried(status):
    cluster = FakeCluster()
    cluster.bulk_errors = [api_error(status, "security_exception", "unauthorized")]
    logger = Mock()
    queue = new_queue(cluster, logger)

    queue.offer(entry("1"))
    queue.offer(entry("2"))
    await until(lambda: queue.failed_count == 2)

    assert cluster.calls.count("bulk") == 1
    assert queue.written_count == 0
    assert "Could not write 2 rejected documents" in logger.warning.call_args.args[0]

    queue.offer(entry("3"))
    await queue.close()
    assert queue.written_count == 1
    assert queue.to_doc()["dead_letter_failed_count"] == 2


@pytest.mark.parametrize(
    "error",
    [
        api_error(429, "es_rejected_execution_exception"),
        api_error(503, "unavailable_shards_exception"),
        TransportConnectionError("Elasticsearch is gone"),
        asyncio.TimeoutError(),
    ],
)
async def test_busy_cluster_is_retried_a_limited_number_of_times(error):
    cluster = FakeCluster()
    cluster.bulk_errors = [error] * 100
    queue = new_queue(cluster, max_retries=3)

    queue.offer(entry("1"))
    await until(lambda: queue.failed_count == 1)

    assert cluster.calls.count("bulk") == 4
    queue.offer(entry("2"))
    await queue.drain()
    assert cluster.calls.count("bulk") == 4
    assert queue.failed_count == 2
    await queue.close()


async def test_append_succeeds_on_a_retry():
    cluster = FakeCluster()
    cluster.bulk_errors = [api_error(429), api_error(503)]
    queue = new_queue(cluster)

    queue.offer(entry("1"))
    await until(lambda: queue.written_count == 1)
    await queue.close()

    assert queue.failed_count == 0
    assert cluster.calls.count("bulk") == 3


async def test_only_the_refused_entries_of_a_request_are_retried():
    cluster = FakeCluster()
    cluster.item_status = {"2": [429, 429], "3": [400], "4": [429] * 10}
    queue = new_queue(cluster, max_retries=2)

    for number in range(1, 6):
        queue.offer(entry(str(number)))
    await until(lambda: queue.written_count + queue.failed_count == 5)
    await queue.close()

    assert [
        [doc["document_id"] for doc in request] for request in cluster.requests
    ] == [
        ["1", "2", "3", "4", "5"],
        ["2", "4"],
        ["2", "4"],
    ]
    assert sorted(doc["document_id"] for doc in cluster.docs) == ["1", "2", "5"]
    assert (queue.written_count, queue.failed_count) == (3, 2)


async def test_entries_refused_for_a_missing_stream_set_it_up_again():
    cluster = FakeCluster()
    cluster.item_status = {"1": [404]}
    queue = new_queue(cluster)

    queue.offer(entry("1"))
    await until(lambda: queue.failed_count == 1)
    queue.offer(entry("2"))
    await queue.close()

    assert [call for call in cluster.calls if call != "get_index_template"] == [
        "get_data_stream",
        "bulk",
        "get_data_stream",
        "bulk",
    ]
    assert queue.written_count == 1


async def test_entry_that_can_not_be_serialized_is_counted():
    class Unserializable(dict):
        def items(self):
            msg = "broken"
            raise RuntimeError(msg)

    cluster = FakeCluster()
    queue = new_queue(cluster)

    queue.offer(entry("1"), Unserializable(a=1))
    queue.offer(entry("2"), {"value": object()})
    await queue.close()

    assert queue.failed_count == 1
    assert [doc["document_id"] for doc in cluster.docs] == ["2"]


async def test_close_gives_up_on_a_cluster_that_does_not_answer():
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()
    queue = new_queue(cluster, close_timeout=0.05, batch_size=2)

    for number in range(5):
        queue.offer(entry(str(number)))
    await until(lambda: cluster.requests)
    await queue.close()

    assert queue.failed_count == 5
    assert queue.written_count == 0
    assert cluster.closed

    queue.offer(entry("late"))
    assert queue.failed_count == 6
    await queue.close()


async def test_close_does_not_wait_for_retries():
    cluster = FakeCluster()
    cluster.bulk_errors = [api_error(429)] * 100
    queue = new_queue(cluster, max_retries=50, retry_interval=0)
    queue._closing = True

    queue.offer(entry("1"))
    await queue.close()

    assert cluster.calls.count("bulk") == 1
    assert queue.failed_count == 1


async def test_failures_are_logged_once_per_interval():
    cluster = FakeCluster()
    cluster.get_error = api_error(403, "security_exception", "unauthorized")
    logger = Mock()
    queue = new_queue(cluster, logger, batch_size=1)

    with patch.object(dead_letter.time, "monotonic", return_value=500.0):
        for number in range(200):
            queue.offer(entry(str(number)))
        await until(lambda: queue.failed_count == 200)
    await queue.close()

    assert queue.failed_count == 200
    assert logger.warning.call_count == 1
    assert logger.error.call_count == 1
    assert cluster.calls == ["get_data_stream"]


async def test_rejection_is_recorded_on_the_job_whatever_the_queue_does():
    cluster = FakeCluster()
    cluster.bulk_errors = [api_error(403)] * 10
    queue = new_queue(cluster)
    rejected = RejectedDocuments(Mock(), dead_letter=queue)
    before = rejected.version

    rejected.add("t-1", OP_INDEX, "t", ERROR, 400, document={"title": "a"})
    recorded = rejected.version
    await until(lambda: queue.failed_count == 1)

    doc = rejected.to_doc()
    assert doc["rejected_document_count"] == 1
    assert [record["id"] for record in doc["rejected_documents"]] == ["t-1"]
    assert doc["dead_letter_failed_count"] == 1
    assert doc["dead_letter_document_count"] == 0
    assert doc["dead_letter_data_stream"] == NAME
    assert before < recorded < rejected.version
    await rejected.close()


async def test_record_without_a_queue_is_what_it_was():
    rejected = RejectedDocuments(Mock())

    rejected.add("t-1", OP_INDEX, "t", ERROR, 400, document={"title": "a"})
    await rejected.close()

    assert set(rejected.to_doc()) == {"rejected_document_count", "rejected_documents"}


async def test_queue_that_raises_does_not_reach_the_sink():
    queue = new_queue()
    with patch.object(queue, "_line", side_effect=RuntimeError("broken")):
        rejected = RejectedDocuments(Mock(), dead_letter=queue)
        rejected.add("t-1", OP_INDEX, "t", ERROR, 400, document={"title": "a"})

    assert rejected.count == 1
    assert queue.failed_count == 1
    await rejected.close()


async def test_sink_hands_over_the_rejected_document():
    client = FakeElasticsearch()
    client.rejected = {"b"}
    cluster = FakeCluster()
    rejected = RejectedDocuments(Mock(), dead_letter=new_queue(cluster))
    sink = new_sink(
        client,
        queue_of(
            ("a", {"title": "fine", "_sync_stream": "t"}),
            ("b", {"title": "refused", "_sync_stream": "t"}),
            ("c", {"title": "fine", "_sync_stream": "t"}),
        ),
        checkpoints=SyncCheckpoints(
            None, JobType.INCREMENTAL, "fingerprint", "destination"
        ),
        rejected=rejected,
    )

    await sink.run()
    await rejected.close()

    assert set(client.docs) == {"a", "c"}
    (doc,) = cluster.docs
    assert (doc["document_id"], doc["stream"], doc["status"]) == ("b", "t", 400)
    assert doc["document"] == {"title": "refused", "_sync_stream": "t"}
    assert rejected.to_doc()["rejected_document_count"] == 1


async def test_sink_hands_over_a_document_that_is_too_large():
    cluster = FakeCluster()
    rejected = RejectedDocuments(Mock(), dead_letter=new_queue(cluster))
    sink = new_sink(
        FakeElasticsearch(),
        queue_of(("big", {"body": "x" * 2_000_000, "_sync_stream": "t"})),
        max_text_document_size=1,
        checkpoints=SyncCheckpoints(
            None, JobType.INCREMENTAL, "fingerprint", "destination"
        ),
        rejected=rejected,
    )

    await sink.run()
    await rejected.close()

    (doc,) = cluster.docs
    assert doc["reason_type"] == DOCUMENT_TOO_LARGE
    assert doc["document_truncated"] is True
    assert len(json.dumps(doc["document"])) <= DEFAULT_MAX_DOCUMENT_SIZE


async def test_sink_is_not_held_up_by_a_queue_that_can_not_write():
    client = FakeElasticsearch()
    client.rejected = {"a", "b"}
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()
    queue = new_queue(cluster, close_timeout=0.05)
    rejected = RejectedDocuments(Mock(), dead_letter=queue)
    sink = new_sink(
        client,
        queue_of(*((key, {"title": key}) for key in "abcd")),
        checkpoints=SyncCheckpoints(
            None, JobType.INCREMENTAL, "fingerprint", "destination"
        ),
        rejected=rejected,
    )

    await sink.run()

    assert set(client.docs) == {"c", "d"}
    assert rejected.count == 2
    await rejected.close()
    assert rejected.to_doc()["dead_letter_failed_count"] == 2


@pytest.fixture
def no_waiting():
    async def _yield(*_):
        await real_sleep(0)

    with patch.object(asyncio, "sleep", _yield):
        yield


@pytest.fixture
def source(monkeypatch):
    for attribute, value in (("tables", {}), ("changes", []), ("unreadable", ())):
        monkeypatch.setattr(FakeCheckpointingSource, attribute, value)
    return FakeCheckpointingSource


@pytest.fixture
def es():
    fake = FakeElasticsearch()
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch("connectors.sync_job_runner.ESManagementClient", return_value=fake),
    ):
        yield fake


@pytest.fixture
def connector_index():
    return FakeIndex(
        {
            "index_name": "search-fake",
            "service_type": "fake_checkpointing",
            "status": "connected",
            "last_sync_status": "completed",
            "features": {"incremental_sync": {"enabled": True}},
            "sync_cursor": None,
        }
    )


def enabled_job(connector_index, **values):
    runner, job_index = create_job(connector_index)
    job_index.source["connector"]["configuration"] = {
        name: {"type": type(value).__name__, "value": value}
        for name, value in ({DEAD_LETTER_ENABLED: True} | values).items()
    }
    return runner, job_index


async def test_job_without_the_setting_never_builds_a_client(
    es, connector_index, source, no_waiting
):
    source.tables = {"t": rows(1, 2, 3)}
    es.rejected = {"t-2"}
    runner, job_index = create_job(connector_index)

    with patch.object(dead_letter, "ESClient") as client:
        await runner.execute()

    client.assert_not_called()
    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["rejected_document_count"] == 1
    assert not [key for key in job_index.source if key.startswith("dead_letter")]


async def test_job_with_the_setting_appends_its_rejections(
    es, connector_index, source, no_waiting
):
    source.tables = {"t": rows(1, 2, 3)}
    es.rejected = {"t-2", "t-3"}
    cluster = FakeCluster(exists=False)
    runner, job_index = enabled_job(connector_index, **{DEAD_LETTER_RETENTION: "2d"})

    with patch.object(dead_letter, "ESClient", return_value=cluster) as client:
        await runner.execute()

    client.assert_called_once_with(runner.es_config)
    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["rejected_document_count"] == 2
    assert job_index.source["dead_letter_document_count"] == 2
    assert job_index.source["dead_letter_failed_count"] == 0
    assert job_index.source["dead_letter_data_stream"] == "search-fake-dlq"
    assert job_index.source["dead_letter_error"] is None
    assert sorted(doc["document_id"] for doc in cluster.docs) == ["t-2", "t-3"]
    assert {doc["sync_job_id"] for doc in cluster.docs} == {"job"}
    assert {doc["write_epoch"] for doc in cluster.docs} == {runner._write_epoch()}
    assert cluster.docs[0]["document"]["title"].startswith("row ")
    assert cluster.retention == "2d"
    assert cluster.closed


async def test_job_completes_when_the_data_stream_can_not_be_written(
    es, connector_index, source, no_waiting
):
    source.tables = {"t": rows(1, 2, 3)}
    es.rejected = {"t-2"}
    cluster = FakeCluster()
    cluster.bulk_errors = [api_error(403, "security_exception", "unauthorized")] * 10
    runner, job_index = enabled_job(connector_index)

    with patch.object(dead_letter, "ESClient", return_value=cluster):
        await runner.execute()

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert set(es.docs) == {"t-1", "t-3"}
    assert job_index.source["rejected_document_count"] == 1
    assert [r["id"] for r in job_index.source["rejected_documents"]] == ["t-2"]
    assert job_index.source["dead_letter_failed_count"] == 1
    assert job_index.source["dead_letter_document_count"] == 0


@pytest.mark.parametrize("rejected_ids", [set(), {"t-2"}])
async def test_job_reports_the_missing_privileges_and_completes(
    es, connector_index, source, no_waiting, rejected_ids
):
    source.tables = {"t": rows(1, 2, 3)}
    es.rejected = rejected_ids
    cluster = FakeCluster(exists=False)
    cluster.missing_privileges = (*INDEX_PRIVILEGES, "manage_index_templates")
    runner, job_index = enabled_job(connector_index)

    with patch.object(dead_letter, "ESClient", return_value=cluster):
        await runner.execute()

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert len(es.docs) == 3 - len(rejected_ids)
    assert job_index.source["rejected_document_count"] == len(rejected_ids)
    assert job_index.source["dead_letter_failed_count"] == len(rejected_ids)
    assert job_index.source["dead_letter_document_count"] == 0
    assert '"names": ["search-fake-dlq"]' in job_index.source["dead_letter_error"]
    assert cluster.calls == []


async def test_job_uses_the_configured_data_stream(
    es, connector_index, source, no_waiting
):
    source.tables = {"t": rows(1, 2)}
    es.rejected = {"t-2"}
    cluster = FakeCluster(exists=False, template=None)
    runner, job_index = enabled_job(
        connector_index, **{DEAD_LETTER_DATA_STREAM: "rejected-rows"}
    )

    with patch.object(dead_letter, "ESClient", return_value=cluster):
        await runner.execute()

    assert job_index.source["dead_letter_data_stream"] == "rejected-rows"
    assert cluster.targets == ["rejected-rows"]
    assert list(cluster.templates) == ["connectors-dlq-rejected-rows"]
    assert cluster.templates["connectors-dlq-rejected-rows"]["index_patterns"] == [
        "rejected-rows"
    ]


async def test_job_completes_when_the_client_can_not_be_built(
    es, connector_index, source, no_waiting
):
    source.tables = {"t": rows(1, 2)}
    es.rejected = {"t-2"}
    runner, job_index = enabled_job(connector_index)

    with patch.object(dead_letter, "ESClient", side_effect=RuntimeError("no client")):
        await runner.execute()

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["rejected_document_count"] == 1
    assert job_index.source["dead_letter_failed_count"] == 1


async def test_drain_waits_for_the_entries_that_were_offered():
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()
    queue = new_queue(cluster)

    await queue.drain()
    queue.offer(entry("1"), {"n": 1})
    drained = asyncio.create_task(queue.drain())
    await until(lambda: cluster.requests)
    for _ in range(100):
        await real_sleep(0)
    assert not drained.done()

    cluster.hold.set()
    await drained
    assert queue.written_count == 1
    await queue.close()
    await queue.drain()


async def test_drain_does_not_wait_for_entries_offered_after_it_started():
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()
    queue = new_queue(cluster, batch_size=1)

    queue.offer(entry("1"), {"n": 1})
    drained = asyncio.create_task(queue.drain())
    await until(lambda: cluster.requests)
    queue.offer(entry("2"), {"n": 2})
    queue.offer(entry("3"), {"n": 3})
    cluster.hold.set()
    cluster.hold = asyncio.Event()

    await drained
    assert queue.written_count == 1
    cluster.hold.set()
    await queue.close()
    assert queue.written_count == 3


@pytest.mark.parametrize(
    "error",
    [
        api_error(429, "es_rejected_execution_exception"),
        TransportConnectionError("Elasticsearch is gone"),
        asyncio.TimeoutError(),
    ],
)
async def test_drain_returns_once_the_retries_are_used_up(error):
    cluster = FakeCluster()
    cluster.bulk_errors = [error] * 100
    queue = new_queue(cluster, max_retries=3)

    queue.offer(entry("1"), {"n": 1})
    await queue.drain()

    assert (queue.written_count, queue.failed_count) == (0, 1)
    assert cluster.calls.count("bulk") == 4
    assert "did not take entries after 3 retries" in queue.to_doc()["dead_letter_error"]
    await queue.close()


async def test_entries_behind_a_request_that_was_given_up_fail_at_once():
    cluster = FakeCluster()
    cluster.bulk_errors = [api_error(503)] * 100
    queue = new_queue(cluster, max_retries=2, batch_size=10)

    with patch.object(dead_letter.time, "monotonic", return_value=1000.0):
        for number in range(100):
            queue.offer(entry(str(number)), {"n": number})
        await queue.drain()
        assert queue.failed_count == 100
        assert cluster.calls.count("bulk") == 3

    cluster.bulk_errors = []
    with patch.object(
        dead_letter.time,
        "monotonic",
        return_value=1000.0 + dead_letter.SETUP_RETRY_INTERVAL + 1,
    ):
        queue.offer(entry("later"), {"n": 0})
        await queue.drain()
    assert queue.written_count == 1
    assert queue.to_doc()["dead_letter_error"] is None
    await queue.close()


async def test_drain_returns_when_the_queue_is_closed():
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()
    queue = new_queue(cluster, close_timeout=0.05)

    queue.offer(entry("1"), {"n": 1})
    drained = asyncio.create_task(queue.drain())
    await until(lambda: cluster.requests)
    await queue.close()
    await drained

    assert queue.failed_count == 1


async def test_position_waits_for_a_slow_data_stream_without_a_time_limit(
    es, connector_index, source, no_waiting
):
    source.tables = {"t": rows(1, 2, 3)}
    es.rejected = {"t-2"}
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()
    runner, job_index = enabled_job(connector_index)

    with patch.object(dead_letter, "ESClient", return_value=cluster):
        job = asyncio.create_task(runner.execute())
        await until(lambda: cluster.requests)
        reports = len(job_index.reports)
        for _ in range(3000):
            await real_sleep(0)
        assert connector_index.cursor_writes() == []
        assert not job.done()
        # The job keeps reporting, which is what renews its lease.
        assert len(job_index.reports) > reports
        cluster.hold.set()
        await job

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["dead_letter_document_count"] == 1


async def test_position_is_saved_after_the_failure_is_on_the_job(
    es, connector_index, source, no_waiting
):
    source.tables = {"t": rows(1, 2, 3)}
    es.rejected = {"t-2"}
    cluster = FakeCluster()
    cluster.bulk_errors = [api_error(503)] * 100
    runner, job_index = enabled_job(connector_index)
    order = []
    report = job_index.update_by_script
    update = connector_index.update_by_script

    async def job_script(doc_id, script, **kwargs):
        result = await report(doc_id, script, **kwargs)
        if job_index.source.get("dead_letter_failed_count"):
            order.append("failure on the job")
        return result

    async def connector_script(doc_id, script, **kwargs):
        if "cursor" in script["params"]:
            order.append("position")
        return await update(doc_id, script, **kwargs)

    job_index.update_by_script = job_script
    connector_index.update_by_script = connector_script

    with patch.object(dead_letter, "ESClient", return_value=cluster):
        await runner.execute()

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["dead_letter_failed_count"] == 1
    assert "position" in order
    assert order.index("failure on the job") < order.index("position")


async def test_position_is_not_saved_when_the_failure_can_not_be_recorded(
    es, connector_index, source, no_waiting
):
    source.tables = {"t": rows(1, 2, 3)}
    es.rejected = {"t-2"}
    cluster = FakeCluster()
    cluster.bulk_errors = [api_error(403)] * 100
    runner, job_index = enabled_job(connector_index)
    report = job_index.update_by_script

    async def job_script(doc_id, script, **kwargs):
        if script["params"].get("doc", {}).get("dead_letter_failed_count"):
            raise api_error(503, "unavailable_shards_exception")
        return await report(doc_id, script, **kwargs)

    job_index.update_by_script = job_script

    with patch.object(dead_letter, "ESClient", return_value=cluster):
        with pytest.raises(ApiError):
            await runner.execute()

    assert connector_index.cursor_writes() == []


async def test_position_is_saved_after_the_entry_was_written(
    es, connector_index, source, no_waiting
):
    source.tables = {"t": rows(1, 2, 3)}
    es.rejected = {"t-2"}
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()
    runner, job_index = enabled_job(connector_index)

    with patch.object(dead_letter, "ESClient", return_value=cluster):
        job = asyncio.create_task(runner.execute())
        await until(lambda: cluster.requests)
        for _ in range(50):
            await real_sleep(0)
        assert connector_index.cursor_writes() == []
        cluster.hold.set()
        await job

    assert job_index.source["status"] == JobStatus.COMPLETED.value
    assert job_index.source["dead_letter_document_count"] == 1
    assert connector_index.cursor_writes()


@pytest.mark.parametrize("ends", ["running", "suspended"])
async def test_streaming_position_is_saved_after_the_entry_was_written(
    es, no_waiting, monkeypatch, ends
):
    monkeypatch.setattr(FakeStreamingSource, "started_from", [])
    monkeypatch.setattr(FakeStreamingSource, "saved", [])
    monkeypatch.setattr(
        FakeStreamingSource,
        "changes",
        [(1, OP_INDEX, {"title": "one"}), (2, OP_INDEX, {"title": "two"})],
    )
    connector_index = FakeIndex(
        {
            "index_name": "search-fake",
            "service_type": FakeStreamingSource.service_type,
            "status": "connected",
            "last_sync_status": "completed",
            "features": {},
            "sync_cursor": None,
            "configuration": {DEAD_LETTER_ENABLED: {"type": "bool", "value": True}},
            "pipeline": {"name": "pipeline"},
            "scheduling": {"streaming": {"enabled": True}},
        }
    )
    job = stored_position(connector_index, 0)
    es.rejected = {f"{STREAM}-2"}
    cluster = FakeCluster()
    cluster.hold = asyncio.Event()

    with patch.object(dead_letter, "ESClient", return_value=cluster):
        _, _, task = start(connector_index)
        await until(lambda: cluster.requests)
        for _ in range(200):
            await real_sleep(0)
        assert position(connector_index) is None
        if ends == "suspended":
            stopping = asyncio.create_task(stop(task))
            for _ in range(200):
                await real_sleep(0)
            assert position(connector_index) is None
            cluster.hold.set()
            await stopping
        else:
            cluster.hold.set()
            await until(lambda: position(connector_index) == {"offset": 2})
            await stop(task)

    assert position(connector_index) == {"offset": 2}
    assert job["rejected_document_count"] == 1
    assert job["dead_letter_document_count"] == 1
    assert [doc["document_id"] for doc in cluster.docs] == [f"{STREAM}-2"]


async def test_queue_keeps_nothing_per_document():
    cluster = FakeCluster()
    queue = new_queue(cluster)

    for number in range(5000):
        queue.offer(entry(str(number)), {"n": number})
        if number % 500 == 0:
            await until(lambda: not queue._buffer)
    await queue.close()

    assert queue.written_count == 5000
    assert queue._buffered_size == 0
    assert not queue._buffer
    assert not [
        value
        for value in vars(queue).values()
        if isinstance(value, list | dict | set) and len(value) > 10
    ]
