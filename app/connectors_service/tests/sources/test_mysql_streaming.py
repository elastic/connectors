#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs streaming sync jobs of the MySQL source through the real job runner, extractor and
sink, with tables and an Elasticsearch index in memory and a scripted binary log."""

import asyncio
from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import aiomysql
import pytest
from connectors_sdk.filtering.validation import Filter
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    DataSourceConfiguration,
    StreamPosition,
)
from pymysql.constants import ER

from connectors.checkpoints import NO_SNAPSHOT
from connectors.protocol import JobStatus, JobType
from connectors.sources.mysql import MySqlDataSource
from connectors.sources.mysql.binlog import (
    DELETE,
    INSERT,
    UPDATE,
    BinlogError,
    BinlogResyncRequired,
    BinlogTranslator,
    Commit,
    RowChange,
    RowChanges,
    file_position,
)
from connectors.sources.mysql.client import MySQLClient
from connectors.sources.mysql.datasource import time_text
from connectors.sources.mysql.streaming import (
    BinlogConfigurationError,
    check_privileges,
    check_server,
    current_position,
    missing_privileges,
    start_position,
    streaming_problems,
    uncommitted_transactions,
)
from connectors.sources.shared.database.generic_database import deconflicted_id
from tests.sources.test_mysql_binlog import FakeSchema, query
from tests.sources.test_sql_checkpointing import (
    MYSQL,
    FakeTable,
    connector,
    row,
    table,
)
from tests.test_checkpointing import (
    FakeElasticsearch,
    real_sleep,
    take_snapshots,
    until,
)

SERVER = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
START = {"gtid": f"{SERVER}:1-5"}
STREAMABLE = {
    "version": "8.3.0",
    "log_bin": "ON",
    "binlog_format": "ROW",
    "binlog_row_image": "FULL",
    "binlog_row_metadata": "FULL",
    "binlog_row_value_options": "",
    "binlog_transaction_compression": "OFF",
    "gtid_mode": "ON",
    "gtid_executed": f"{SERVER}:1-5",
    "server_uuid": SERVER,
}
GRANTS = ["GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `admin`@`%`"]


def gtid(last):
    return {"gtid": f"{SERVER}:1-{last}"}


class FakeReader:
    """Stands in for `BinlogReader`: hands over the items of a script, raises its exceptions and is idle after it."""

    script = []
    opened = []
    idle_at = None
    caught_up = False

    def __init__(self, **settings):
        self.settings = settings
        self.items = list(self.script)
        self.closed = False
        FakeReader.opened.append(self)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        self.closed = True

    def pending(self):
        return bool(self.items) and not callable(self.items[0])

    async def get(self, seconds):
        await real_sleep(0)
        if not self.items:
            return None
        # A function in the script keeps the reader idle until it returns true.
        if callable(self.items[0]):
            if not self.items[0]():
                return None
            self.items.pop(0)
            return None
        item = self.items.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


@pytest.fixture(autouse=True)
def no_waiting():
    async def _yield(*_, **__):
        await real_sleep(0)

    with patch.object(asyncio, "sleep", _yield):
        yield


@pytest.fixture(name="es")
def fake_elasticsearch():
    fake = FakeElasticsearch()
    with (
        patch("connectors.es.sink.ESManagementClient", return_value=fake),
        patch("connectors.sync_job_runner.ESManagementClient", return_value=fake),
    ):
        yield fake


@pytest.fixture(name="mysql")
def mysql_connector(monkeypatch):
    monkeypatch.setattr(FakeReader, "script", [])
    monkeypatch.setattr(FakeReader, "opened", [])
    with (
        connector(MYSQL) as sync,
        patch("connectors.sources.mysql.datasource.BinlogReader", FakeReader),
        patch("connectors.sources.mysql.datasource.BINLOG_IDLE_CHECKPOINT_SECONDS", 0),
    ):
        database = sync.database
        database.variables = dict(STREAMABLE)
        database.grants = AsyncMock(return_value=GRANTS)
        database.gtid_subsets = AsyncMock(return_value=(True, True))
        database.gtid_intersection = AsyncMock(return_value=START["gtid"])
        database.binary_log_status = AsyncMock(return_value=("binlog.000002", 154))
        database.binary_logs = AsyncMock(return_value={"binlog.000002"})
        database.data = {"orders": table(1, 2, 3), "events": table(1)}
        yield sync


def start(sync, **kwargs):
    runner, job_index = sync.create_job(job_type=JobType.STREAMING, **kwargs)
    job_index.content_sync_waiting_or_running = AsyncMock(return_value=False)
    # A failed job is started again by the scheduler.
    job_index.source["status"] = JobStatus.PENDING.value
    return job_index, asyncio.create_task(runner.execute())


async def stop(task):
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def changes(table_name, *rows, primary_key=("id",)):
    return RowChanges(table_name, list(primary_key), list(rows), 1_700_000_000)


def positions(sync):
    return {
        stream: (state["state"] or {}).get("binlog")
        for stream, state in sync.streams().items()
    }


async def test_full_sync_stores_the_gtid_set_it_started_at(es, mysql):
    await mysql.full()

    assert positions(mysql) == {"table:orders": START, "table:events": START}
    state = mysql.streams()["table:orders"]["state"]
    assert state["pk"] == ["3"]
    assert state["cursor"]["column"] == "updated_at"
    mysql.database.binary_log_status.assert_not_awaited()


@pytest.mark.parametrize(
    "variables",
    [
        {"gtid_mode": "OFF", "gtid_executed": ""},
        {"gtid_mode": "ON_PERMISSIVE"},
        {"gtid_executed": f"{SERVER}:1-5,{SERVER}:tag:1"},
        {"gtid_executed": ""},
    ],
)
async def test_full_sync_stores_a_file_position_without_usable_gtids(
    es, mysql, variables
):
    mysql.database.variables |= variables
    await mysql.full()

    assert positions(mysql)["table:orders"] == file_position(
        SERVER, "binlog.000002", 154, snapshot=True
    )


@pytest.mark.parametrize(
    "variables, status, reason",
    [
        ({"log_bin": "OFF"}, None, "binary log is off"),
        ({"version": "11.4.14-MariaDB"}, ("mysqld-bin.000002", 4), "MariaDB"),
        ({"gtid_mode": "OFF"}, None, "REPLICATION CLIENT"),
    ],
)
async def test_full_sync_without_a_readable_position_stores_none(
    es, mysql, variables, status, reason
):
    mysql.database.variables |= variables
    mysql.database.binary_log_status = AsyncMock(return_value=status)
    await mysql.full()

    assert positions(mysql) == {"table:orders": None, "table:events": None}
    assert len(es.docs) == 4


async def test_full_sync_survives_a_server_that_refuses_the_position(es, mysql):
    mysql.database.global_variables = AsyncMock(side_effect=aiomysql.Error("no"))
    await mysql.full()

    assert positions(mysql) == {"table:orders": None, "table:events": None}


async def source(sync, **config):
    data_source = MySqlDataSource(DataSourceConfiguration(sync.configuration(**config)))
    data_source.set_logger(Mock())
    return data_source


async def test_resumed_full_sync_keeps_the_position_of_the_interrupted_sync(mysql):
    data_source = await source(mysql)
    data_source.set_checkpoints(
        {"table:orders": Checkpoint("table:orders", {"pk": ["2"], "binlog": gtid(3)})}
    )
    assert await data_source._snapshot_binlog_position(mysql.database) == gtid(3)

    # Rows the interrupted sync read are older than a position that is read now.
    data_source.set_checkpoints(
        {"table:orders": Checkpoint("table:orders", {"pk": ["2"]})}
    )
    assert await data_source._snapshot_binlog_position(mysql.database) is None


async def test_incremental_sync_keeps_the_binlog_position(es, mysql):
    await mysql.full()
    mysql.database.data["orders"].rows.append(row(4, updated_at=5))
    mysql.database.variables["gtid_executed"] = f"{SERVER}:1-9"
    await mysql.incremental()

    state = mysql.streams()["table:orders"]["state"]
    assert state["cursor"]["value"] == "5"
    assert state["binlog"] == START


async def test_discover_offers_streaming_when_the_server_can_be_streamed(mysql):
    data_source = await source(mysql)
    catalog = await data_source.discover()
    assert all("streaming" in s.supported_sync_modes for s in catalog.streams)

    mysql.database.variables["binlog_format"] = "MIXED"
    catalog = await data_source.discover()
    assert not any("streaming" in s.supported_sync_modes for s in catalog.streams)


async def test_streaming_writes_the_documents_of_a_full_sync(es, mysql):
    await mysql.full()
    synced = dict(es.docs["orders_2"])
    FakeReader.script = [
        changes(
            "orders",
            RowChange(INSERT, None, row(4)),
            RowChange(UPDATE, row(2), row(2)),
            RowChange(UPDATE, row(3), row(3, name="changed")),
            RowChange(DELETE, row(1), None),
        ),
        Commit(gtid(6)),
        changes("events", RowChange(UPDATE, row(1), row(7, name="moved"))),
        Commit(gtid(7)),
    ]
    job_index, task = start(mysql)

    await until(lambda: positions(mysql)["table:events"] == gtid(7))
    assert set(es.docs) == {"orders_2", "orders_3", "orders_4", "events_7"}
    streamed = dict(es.docs["orders_2"])
    assert streamed.pop("_timestamp") == "2023-11-14T22:13:20+00:00"
    synced.pop("_timestamp")
    synced.pop("_sync_snapshot")
    assert streamed.pop("_sync_snapshot") == NO_SNAPSHOT
    assert streamed == synced
    assert es.docs["orders_3"]["name"] == "changed"
    assert es.docs["orders_4"][STREAM_FIELD] == "table:orders"
    assert es.docs["events_7"]["name"] == "moved"
    assert job_index.source["status"] == JobStatus.IN_PROGRESS.value

    state = mysql.streams()["table:orders"]["state"]
    assert state["binlog"] == gtid(7)
    assert state["pk"] == ["3"]
    assert state["cursor"]["column"] == "updated_at"

    (reader,) = FakeReader.opened
    assert reader.settings["position"] == START
    assert sorted(reader.settings["tables"]) == ["events", "orders"]
    assert reader.settings["database"] == "xe"
    assert reader.settings["server_id"] is None
    assert reader.settings["uncommitted_transactions"] is None
    assert reader.settings["connection_settings"] == {
        "host": "127.0.0.1",
        "port": 3306,
        "user": "admin",
        "password": "changeme",
        "charset": "utf8mb4",
        "ssl": None,
    }

    await stop(task)
    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert reader.closed


async def test_streaming_continues_from_the_saved_position(es, mysql):
    await mysql.full()
    FakeReader.script = [Commit(gtid(9))]
    _, task = start(mysql)
    await until(lambda: positions(mysql)["table:orders"] == gtid(9))
    await stop(task)

    mysql.database.gtid_intersection = AsyncMock(return_value=gtid(9)["gtid"])
    _, task = start(mysql, binlog_server_id=4711)
    await until(lambda: len(FakeReader.opened) == 2)
    await stop(task)

    assert FakeReader.opened[1].settings["position"] == gtid(9)
    assert FakeReader.opened[1].settings["server_id"] == 4711
    mysql.database.gtid_subsets.assert_awaited_with(gtid(9)["gtid"])


async def test_streaming_starts_at_the_earliest_position_of_its_tables(es, mysql):
    await mysql.full()
    job = take_snapshots(mysql.connector_index, MySqlDataSource)
    job["streams"]["table:orders"]["start_position"]["state"]["binlog"] = gtid(8)
    mysql.database.gtid_intersection = AsyncMock(return_value=START["gtid"])
    _, task = start(mysql)
    await until(lambda: FakeReader.opened)
    await stop(task)

    assert FakeReader.opened[0].settings["position"] == START
    (call,) = mysql.database.gtid_intersection.await_args_list
    assert set(call.args) == {START["gtid"], gtid(8)["gtid"]}


async def test_streaming_only_follows_the_tables_selected_for_it(es, mysql):
    mysql.connector_index.source["selected_streams"] = [
        {"name": "table:orders", "sync_mode": "streaming"},
        {"name": "table:events", "sync_mode": "full"},
    ]
    await mysql.full()
    _, task = start(mysql)
    await until(lambda: FakeReader.opened)
    await stop(task)

    assert FakeReader.opened[0].settings["tables"] == ["orders"]


async def test_streaming_needs_a_table_that_is_selected_for_it(es, mysql):
    mysql.connector_index.source["selected_streams"] = [
        {"name": "table:orders", "sync_mode": "full"}
    ]
    await mysql.full()
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert job_index.source["streams"] == {}
    assert FakeReader.opened == []
    assert positions(mysql)["table:orders"] == START


async def test_streaming_with_an_empty_selection_starts_no_reader(es, mysql):
    await mysql.full()
    mysql.connector_index.source["selected_streams"] = []
    job_index, task = start(mysql)
    await until(lambda: task.done() or FakeReader.opened)
    await stop(task)

    assert FakeReader.opened == []
    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert positions(mysql)["table:orders"] == START


async def test_streaming_only_follows_the_configured_tables(es, mysql):
    await mysql.full(tables=["orders"])
    _, task = start(mysql, tables=["orders"])
    await until(lambda: FakeReader.opened)
    await stop(task)

    assert FakeReader.opened[0].settings["tables"] == ["orders"]


async def test_streaming_skips_a_table_without_a_position(es, mysql):
    await mysql.full()
    job = take_snapshots(mysql.connector_index, MySqlDataSource)
    events = job["streams"]["table:events"]
    events.update(snapshot="pending")
    events["start_position"]["state"] = None
    FakeReader.script = [
        changes("orders", RowChange(INSERT, None, row(4))),
        Commit(gtid(6)),
    ]
    _, task = start(mysql)
    await until(lambda: positions(mysql)["table:orders"] == gtid(6))
    await stop(task)

    assert FakeReader.opened[0].settings["tables"] == ["orders"]
    assert mysql.streams()["table:events"]["state"] is None


async def test_streaming_needs_a_position_of_a_full_sync(es, mysql):
    mysql.database.variables["log_bin"] = "OFF"
    await mysql.full()
    mysql.database.variables["log_bin"] = "ON"
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "no full sync stored a binary log position" in job_index.source["error"]
    assert "Run a full sync" in job_index.source["error"]
    assert all(state["state"] is None for state in mysql.streams().values())
    assert FakeReader.opened == []


async def test_streaming_before_any_full_sync_fails(es, mysql):
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.SUSPENDED.value
    assert "a full sync takes them" in job_index.source["events"][-1]["reason"]
    assert FakeReader.opened == []


async def test_streaming_needs_a_full_sync_when_the_binary_log_was_purged(es, mysql):
    await mysql.full()
    mysql.database.gtid_subsets = AsyncMock(return_value=(False, True))
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "purged binary logs" in job_index.source["error"]
    assert "Streams " in job_index.source["error"]
    assert all(state["state"] is None for state in mysql.streams().values())
    assert len(es.docs) == 4


async def test_streaming_needs_a_full_sync_when_the_binary_log_is_lost_while_it_runs(
    es, mysql
):
    await mysql.full()
    FakeReader.script = [
        changes("orders", RowChange(INSERT, None, row(4))),
        Commit(gtid(6)),
        BinlogResyncRequired("the server no longer has the binary log"),
    ]
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "no longer has the binary log" in job_index.source["error"]
    assert all(state["state"] is None for state in mysql.streams().values())
    assert "orders_4" in es.docs


async def test_streaming_needs_a_full_sync_of_one_table(es, mysql):
    await mysql.full()
    FakeReader.script = [
        Commit(gtid(6)),
        lambda: positions(mysql)["table:orders"] == gtid(6),
        BinlogResyncRequired("table 'events' was truncated", "events"),
    ]
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert job_index.source["error"].startswith(
        "StreamingResyncRequired: Stream 'table:events' can't continue from the stored position: table 'events' was truncated"
    )
    assert mysql.streams()["table:events"]["state"] is None
    assert positions(mysql)["table:orders"] == gtid(6)


async def test_streaming_fails_without_removing_positions_for_other_errors(es, mysql):
    await mysql.full()
    FakeReader.script = [BinlogError("Another replica connected with server id 7.")]
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "server id 7" in job_index.source["error"]
    assert positions(mysql) == {"table:orders": START, "table:events": START}


async def test_streaming_keeps_the_position_of_a_table_the_user_may_not_read(es, mysql):
    await mysql.full()
    translator = BinlogTranslator(
        "shop",
        ["orders", "events"],
        START,
        FakeSchema(tables=("orders",), sees_every_table=False),
        Mock(),
    )

    def revoked():
        try:
            translator.handle(query("REVOKE SELECT ON shop.events FROM 'admin'@'%'"))
        except (BinlogError, BinlogResyncRequired) as error:
            return error

    FakeReader.script = [revoked()]
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert "can't see table 'events' anymore" in job_index.source["error"]
    assert "full sync" not in job_index.source["error"]
    assert positions(mysql) == {"table:orders": START, "table:events": START}


@pytest.mark.parametrize(
    "variables, grants, message",
    [
        ({"binlog_row_image": "MINIMAL"}, GRANTS, "binlog_row_image is MINIMAL"),
        ({"version": "11.4.2-MariaDB"}, GRANTS, "MariaDB"),
        ({}, ["GRANT SELECT ON *.* TO `admin`@`%`"], "GRANT REPLICATION SLAVE ON"),
    ],
)
async def test_streaming_says_what_the_server_lacks(
    es, mysql, variables, grants, message
):
    await mysql.full()
    mysql.database.variables |= variables
    mysql.database.grants = AsyncMock(return_value=grants)
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert message in job_index.source["error"]
    assert positions(mysql)["table:orders"] == START
    assert FakeReader.opened == []


@pytest.mark.parametrize(
    "variables, message",
    [
        ({"version": "11.4.14-MariaDB"}, "the server runs MariaDB"),
        ({"log_bin": "OFF"}, "the binary log is off"),
    ],
)
async def test_streaming_says_why_a_server_whose_full_sync_stored_no_position_is_not_streamed(
    es, mysql, variables, message
):
    mysql.database.variables |= variables
    await mysql.full()
    job_index, task = start(mysql)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert message in job_index.source["error"]
    # Another full sync would store no position either.
    assert "Run a full sync" not in job_index.source["error"]
    assert FakeReader.opened == []


async def test_streaming_does_not_run_advanced_sync_rules(mysql):
    data_source = await source(mysql)
    filtering = Filter({"advanced_snippet": {"value": [{"tables": ["orders"]}]}})

    with pytest.raises(NotImplementedError, match="advanced sync rules"):
        async for _ in data_source.get_docs_streaming(filtering):
            pass


async def test_streaming_checkpoints_at_commits_and_when_idle(mysql):
    data_source = await source(mysql)
    data_source.set_checkpoints(
        {
            "table:orders": Checkpoint("table:orders", {"pk": ["3"], "binlog": START}),
            "table:other": Checkpoint("table:other", None),
            "query:abc": Checkpoint("query:abc", None, complete=True),
        }
    )
    FakeReader.script = [
        changes("orders", RowChange(INSERT, None, row(4))),
        changes("orders", RowChange(INSERT, None, row(5))),
        Commit(gtid(6)),
        Commit(gtid(7)),
        changes("orders", RowChange(INSERT, None, row(6))),
    ]
    items = []
    docs = data_source.get_docs_streaming()
    async for item in docs:
        items.append(item)
        if len(items) == 8:
            break
    await docs.aclose()

    kinds = [
        item.state if isinstance(item, StreamPosition) else item[0]["_id"]
        for item in items
    ]
    # A position waits while the reader has more, and is the one of the last commit.
    assert kinds == ["orders_4", "orders_5", "orders_6", *[gtid(7)] * 5]
    assert items[3] == StreamPosition(gtid(7))
    assert FakeReader.opened[0].closed


async def test_streaming_checkpoints_inside_a_run_of_transactions(mysql):
    data_source = await source(mysql)
    data_source.set_checkpoints(
        {"table:orders": Checkpoint("table:orders", {"binlog": START})}
    )
    FakeReader.script = [
        item
        for number in range(6, 10)
        for item in (
            changes("orders", RowChange(INSERT, None, row(number))),
            Commit(gtid(number)),
        )
    ]
    items = []
    with patch("connectors.sources.mysql.datasource.BINLOG_CHECKPOINT_CHANGES", 2):
        docs = data_source.get_docs_streaming()
        async for item in docs:
            items.append(item)
            if len(items) == 6:
                break
        await docs.aclose()

    # The second checkpoint follows the row of a transaction whose commit was not read yet.
    assert [
        item.state if isinstance(item, StreamPosition) else item[0]["_id"]
        for item in items
    ] == ["orders_6", "orders_7", gtid(6), "orders_8", "orders_9", gtid(8)]


async def test_streaming_checkpoints_inside_a_large_transaction(mysql):
    data_source = await source(mysql)
    data_source.set_checkpoints(
        {"table:orders": Checkpoint("table:orders", {"binlog": START})}
    )
    FakeReader.script = [
        changes("orders", RowChange(INSERT, None, row(number)))
        for number in range(1, 6)
    ]
    items = []
    with patch("connectors.sources.mysql.datasource.BINLOG_CHECKPOINT_CHANGES", 2):
        docs = data_source.get_docs_streaming()
        async for item in docs:
            items.append(item)
            if len(items) == 7:
                break
        await docs.aclose()

    # The job can stop and save at these, a restart reads the transaction from its start.
    assert [
        item.state if isinstance(item, StreamPosition) else item[0]["_id"]
        for item in items
    ] == ["orders_1", "orders_2", START, "orders_3", "orders_4", START, "orders_5"]


def test_time_values_are_written_as_mysql_writes_them():
    assert time_text(timedelta(0)) == "00:00:00"
    assert time_text(timedelta(hours=-12, minutes=-34, seconds=-56)) == "-12:34:56"
    assert (
        time_text(timedelta(hours=838, minutes=59, seconds=58, milliseconds=123))
        == "838:59:58.123000"
    )
    assert time_text(-timedelta(milliseconds=1)) == "-00:00:00.001000"


async def test_serialize_writes_time_values_as_text(mysql):
    data_source = await source(mysql)

    assert data_source.serialize({"t": timedelta(hours=1), "n": 1}) == {
        "t": "01:00:00",
        "n": 1,
    }


@pytest.mark.parametrize(
    "variables, problems",
    [
        (STREAMABLE, []),
        (STREAMABLE | {"version": "8.4.3"}, []),
        (STREAMABLE | {"version": "10.11.6-MariaDB-1"}, ["MariaDB"]),
        (STREAMABLE | {"version": "5.7.44-log"}, ["MySQL 8.0 or later"]),
        (STREAMABLE | {"log_bin": "OFF"}, ["binary log is off"]),
        (
            STREAMABLE | {"binlog_format": "MIXED", "binlog_row_image": "NOBLOB"},
            ["binlog_format is MIXED", "binlog_row_image is NOBLOB"],
        ),
        (
            STREAMABLE | {"binlog_row_value_options": "PARTIAL_JSON"},
            ["binlog_row_value_options"],
        ),
        (
            STREAMABLE | {"binlog_transaction_compression": "ON"},
            ["binlog_transaction_compression"],
        ),
        ({}, ["binary log is off", "binlog_format is not set", "binlog_row_image"]),
    ],
)
def test_streaming_problems(variables, problems):
    found = streaming_problems(variables)

    assert len(found) == len(problems)
    for problem, text in zip(found, problems, strict=True):
        assert text in problem
    if problems:
        with pytest.raises(BinlogConfigurationError, match=problems[0]):
            check_server(variables)
    else:
        check_server(variables)


@pytest.mark.parametrize(
    "grants, missing",
    [
        (GRANTS, []),
        (["GRANT ALL PRIVILEGES ON *.* TO `root`@`%` WITH GRANT OPTION"], []),
        (
            [
                "GRANT SELECT ON *.* TO `u`@`%`",
                "GRANT REPLICATION CLIENT,REPLICATION SLAVE ON *.* TO `u`@`%`",
            ],
            [],
        ),
        (["GRANT USAGE ON *.* TO `u`@`%`", "GRANT `replicator`@`%` TO `u`@`%`"], []),
        (
            ["GRANT REPLICATION CLIENT ON *.* TO `u`@`%`"],
            ["REPLICATION SLAVE"],
        ),
        (
            [
                "GRANT USAGE ON *.* TO `u`@`%`",
                "GRANT REPLICATION SLAVE ON `shop`.* TO `u`@`%`",
            ],
            ["REPLICATION SLAVE", "REPLICATION CLIENT"],
        ),
    ],
)
def test_missing_privileges(grants, missing):
    assert (
        missing_privileges(grants, ["REPLICATION SLAVE", "REPLICATION CLIENT"])
        == missing
    )


@pytest.mark.parametrize(
    "variables, expected",
    [
        ({"binlog_order_commits": "ON", "max_connections": "151"}, 366),
        (
            {
                "binlog_order_commits": "ON",
                "max_connections": "151",
                "replica_parallel_workers": "4",
            },
            374,
        ),
        ({"binlog_order_commits": "OFF", "max_connections": "151"}, None),
        ({"binlog_order_commits": "ON"}, None),
        ({}, None),
    ],
)
def test_uncommitted_transactions(variables, expected):
    assert uncommitted_transactions(variables) == expected


def test_file_positions_need_replication_client():
    grants = ["GRANT REPLICATION SLAVE ON *.* TO `u`@`%`"]

    check_privileges(grants, "u", START)
    with pytest.raises(
        BinlogConfigurationError,
        match="GRANT REPLICATION CLIENT ON \\*.\\* TO 'u'@'<host>'",
    ):
        check_privileges(grants, "u", file_position(SERVER, "binlog.000001", 4))


def fake_client(**methods):
    client = Mock(user="u")
    for name, value in methods.items():
        setattr(client, name, AsyncMock(return_value=value))
    return client


async def test_current_position():
    client = fake_client(global_variables=STREAMABLE)
    assert await current_position(client) == (START, None)

    client = fake_client(
        global_variables=STREAMABLE | {"gtid_mode": "OFF"},
        binary_log_status=("binlog.000007", 4),
    )
    assert await current_position(client) == (
        file_position(SERVER, "binlog.000007", 4, snapshot=True),
        None,
    )


async def test_start_position_of_gtid_sets():
    client = fake_client(gtid_subsets=(True, True), gtid_intersection="merged")
    assert await start_position(client, [START], STREAMABLE) == START
    client.gtid_intersection.assert_not_awaited()

    assert await start_position(client, [START, gtid(9)], STREAMABLE) == {
        "gtid": "merged"
    }
    client.gtid_subsets.assert_awaited_with("merged")

    client = fake_client(gtid_subsets=(False, True))
    with pytest.raises(BinlogResyncRequired, match="purged"):
        await start_position(client, [START], STREAMABLE)

    client = fake_client(gtid_subsets=(True, False))
    with pytest.raises(BinlogConfigurationError, match="did not execute"):
        await start_position(client, [START], STREAMABLE)


async def test_start_position_of_files():
    first = file_position(SERVER, "binlog.000002", 900)
    second = file_position(SERVER, "binlog.000003", 4)
    client = fake_client(binary_logs={"binlog.000002", "binlog.000003"})
    assert await start_position(client, [second, first], STREAMABLE) == first

    # The position of a full sync wins from the same position of a streaming sync, the transactions before it still have to be read.
    of_full_sync = file_position(SERVER, "binlog.000002", 900, snapshot=True)
    assert await start_position(client, [first, of_full_sync], STREAMABLE) == (
        of_full_sync
    )

    client = fake_client(binary_logs={"binlog.000003"})
    with pytest.raises(BinlogResyncRequired, match="purged the binary log file"):
        await start_position(client, [first], STREAMABLE)

    # A user that may not list the files finds out when it reads the binary log.
    client = fake_client(binary_logs=None)
    assert await start_position(client, [first], STREAMABLE) == first

    with pytest.raises(BinlogResyncRequired, match="another server"):
        await start_position(client, [first], STREAMABLE | {"server_uuid": "other"})

    with pytest.raises(BinlogResyncRequired, match="GTID and file positions"):
        await start_position(client, [first, START], STREAMABLE)


def client_with_results(*results):
    """A client whose statements return `results` in order, an exception is raised."""
    cursor = MagicMock()
    cursor.execute = AsyncMock(
        side_effect=[r if isinstance(r, Exception) else None for r in results]
    )
    cursor.fetchall = AsyncMock(
        side_effect=[r for r in results if not isinstance(r, Exception)]
    )
    context = MagicMock()
    context.__aenter__.return_value = cursor
    client = MySQLClient(
        host="h",
        port=1,
        user="u",
        password="p",
        ssl_enabled=False,
        ssl_certificate="",
        logger_=Mock(),
    )
    client.connection = MagicMock()
    client.connection.cursor.return_value = context
    return client, cursor


async def test_client_reads_global_variables():
    client, cursor = client_with_results([("LOG_BIN", "ON"), ("gtid_mode", "OFF")])

    assert await client.global_variables(("log_bin", "gtid_mode")) == {
        "log_bin": "ON",
        "gtid_mode": "OFF",
    }
    statement, parameters = cursor.execute.await_args.args
    assert statement.endswith("Variable_name IN (%s, %s)")
    assert parameters == ["log_bin", "gtid_mode"]


async def test_client_reads_the_binary_log_status_of_old_and_new_servers():
    client, _ = client_with_results([("binlog.000003", 154, "", "", "")])
    assert await client.binary_log_status() == ("binlog.000003", 154)

    client, cursor = client_with_results(
        aiomysql.ProgrammingError(ER.PARSE_ERROR, "syntax"),
        [("binlog.000003", 154, "", "", "")],
    )
    assert await client.binary_log_status() == ("binlog.000003", 154)
    assert cursor.execute.await_args.args[0] == "SHOW MASTER STATUS"

    client, _ = client_with_results(
        aiomysql.OperationalError(ER.SPECIFIC_ACCESS_DENIED_ERROR, "denied")
    )
    assert await client.binary_log_status() is None

    client, _ = client_with_results([])
    assert await client.binary_log_status() is None

    client, _ = client_with_results(aiomysql.OperationalError(2013, "lost"))
    with pytest.raises(aiomysql.OperationalError):
        await client.binary_log_status()


async def test_client_lists_binary_logs_and_grants():
    client, _ = client_with_results([("binlog.000001", 4, "No")], [("GRANT a",)])
    assert await client.binary_logs() == {"binlog.000001"}
    assert await client.grants() == ["GRANT a"]

    client, _ = client_with_results(
        aiomysql.OperationalError(ER.SPECIFIC_ACCESS_DENIED_ERROR, "denied")
    )
    assert await client.binary_logs() is None

    client, _ = client_with_results(aiomysql.OperationalError(2013, "lost"))
    with pytest.raises(aiomysql.OperationalError):
        await client.binary_logs()


async def test_client_compares_gtid_sets_on_the_server():
    client, cursor = client_with_results([(1, 0)], [("a:1-3,\nb:1",)])

    assert await client.gtid_subsets("a:1-5") == (True, False)
    assert cursor.execute.await_args.args[1] == ["a:1-5", "a:1-5"]
    assert await client.gtid_intersection("a:1-5", "a:1-3,b:1") == "a:1-3,b:1"


async def test_streaming_checkpoints_tell_how_far_the_binary_log_was_read(
    mysql, monkeypatch
):
    data_source = await source(mysql)
    data_source.set_checkpoints(
        {"table:orders": Checkpoint("table:orders", {"pk": ["3"], "binlog": START})}
    )
    FakeReader.script = [
        changes("orders", RowChange(INSERT, None, row(4))),
        Commit(gtid(6)),
    ]
    checkpoints = []
    docs = data_source.get_docs_streaming()
    async for item in docs:
        if isinstance(item, StreamPosition):
            checkpoints.append(item)
            # From here on the server only says that it has nothing to send.
            monkeypatch.setattr(FakeReader, "idle_at", 1_700_000_050.0)
            if len(checkpoints) == 3:
                break
    await docs.aclose()

    assert checkpoints[0].source_time == 1_700_000_000
    assert checkpoints[-1].source_time == 1_700_000_050.0


async def test_streaming_checkpoints_follow_the_commits_of_other_tables(mysql):
    data_source = await source(mysql)
    data_source.set_checkpoints(
        {"table:orders": Checkpoint("table:orders", {"pk": ["3"], "binlog": START})}
    )
    # A busy server sends no heartbeats, and none of its transactions changes a followed table.
    FakeReader.script = [
        Commit(gtid(6), timestamp=1_700_000_010),
        Commit(gtid(7), timestamp=1_700_000_020),
        Commit(gtid(8)),
    ]
    checkpoints = []
    docs = data_source.get_docs_streaming()
    async for item in docs:
        if isinstance(item, StreamPosition):
            checkpoints.append(item)
            if len(checkpoints) == 3:
                break
    await docs.aclose()

    # The first checkpoint follows the commits that were read by then, the later ones have no newer time.
    assert {checkpoint.source_time for checkpoint in checkpoints} == {1_700_000_020}
    assert checkpoints[0].state == gtid(8)
    assert not any(checkpoint.caught_up for checkpoint in checkpoints)


async def test_streaming_is_caught_up_while_the_server_has_nothing_to_send(
    mysql, monkeypatch
):
    data_source = await source(mysql)
    data_source.set_checkpoints(
        {"table:orders": Checkpoint("table:orders", {"pk": ["3"], "binlog": START})}
    )
    FakeReader.script = [
        changes("orders", RowChange(INSERT, None, row(4))),
        Commit(gtid(6)),
    ]
    checkpoints = []
    docs = data_source.get_docs_streaming()
    async for item in docs:
        if isinstance(item, StreamPosition):
            checkpoints.append(item)
            monkeypatch.setattr(FakeReader, "idle_at", 1_700_000_050.0)
            monkeypatch.setattr(FakeReader, "caught_up", True)
            if len(checkpoints) == 3:
                break
    await docs.aclose()

    assert [checkpoint.caught_up for checkpoint in checkpoints] == [False, True, True]
    assert checkpoints[-1].source_time == 1_700_000_050.0


async def test_streaming_gives_the_reader_the_configured_limit_of_held_rows(es, mysql):
    await mysql.full()
    _, task = start(mysql, binlog_max_transaction_rows=5000)
    await until(lambda: FakeReader.opened)
    await stop(task)

    assert FakeReader.opened[0].settings["max_transaction_rows"] == 5000


async def test_streaming_reads_from_the_saved_position_of_the_job(mysql):
    data_source = await source(mysql)
    data_source.set_checkpoints(
        {
            "table:orders": Checkpoint("table:orders", {"binlog": START}),
            "table:events": Checkpoint("table:events", {"binlog": gtid(3)}),
        }
    )
    data_source.set_streaming_position(gtid(9))
    mysql.database.gtid_intersection = AsyncMock(return_value=gtid(9)["gtid"])
    docs = data_source.get_docs_streaming()
    await anext(docs)
    await docs.aclose()

    assert FakeReader.opened[0].settings["position"] == gtid(9)
    assert sorted(FakeReader.opened[0].settings["tables"]) == ["events", "orders"]


async def test_streaming_writes_the_deconflicted_ids_of_a_full_sync(es, mysql):
    mysql.database.data = {"order_items": table(1, 2, 3)}
    await mysql.full(deconflicted_ids=True)
    assert set(es.docs) == {
        "order%5Fitems_1",
        "order%5Fitems_2",
        "order%5Fitems_3",
    }
    synced = dict(es.docs["order%5Fitems_2"])
    FakeReader.script = [
        changes(
            "order_items",
            RowChange(INSERT, None, row(4)),
            RowChange(UPDATE, row(2), row(2)),
            RowChange(DELETE, row(1), None),
            RowChange(UPDATE, row(3), row(7, name="moved")),
        ),
        Commit(gtid(6)),
    ]
    _, task = start(mysql, deconflicted_ids=True)

    await until(lambda: positions(mysql)["table:order_items"] == gtid(6))
    assert set(es.docs) == {
        "order%5Fitems_2",
        "order%5Fitems_4",
        "order%5Fitems_7",
    }
    streamed = dict(es.docs["order%5Fitems_2"])
    streamed.pop("_timestamp")
    synced.pop("_timestamp")
    synced.pop("_sync_snapshot")
    assert streamed.pop("_sync_snapshot") == NO_SNAPSHOT
    assert streamed == synced
    assert mysql.streams()["table:order_items"]["state"]["deconflicted_ids"] is True

    await stop(task)


@pytest.mark.parametrize("before, after", [(False, True), (True, False)])
async def test_streaming_needs_a_full_sync_after_the_id_setting_changed(
    es, mysql, before, after
):
    mysql.database.data = {"order_items": table(1, 2, 3)}
    await mysql.full(deconflicted_ids=before)
    docs = dict(es.docs)
    FakeReader.script = [changes("order_items", RowChange(INSERT, None, row(4)))]

    job_index, task = start(mysql, deconflicted_ids=after)
    await task

    assert job_index.source["status"] == JobStatus.ERROR.value
    assert (
        "StreamingResyncRequired: Stream 'table:order_items' can't continue from the stored position: "
        f"'Deconflicted document ids' was turned {'on' if after else 'off'} and the documents have the ids from before. Run a full sync."
    ) == job_index.source["error"]
    assert positions(mysql) == {"table:order_items": None}
    assert FakeReader.opened == []
    assert es.docs == docs

    await mysql.full(deconflicted_ids=after)
    FakeReader.script = [
        changes("order_items", RowChange(INSERT, None, row(4))),
        Commit(gtid(6)),
    ]
    _, task = start(mysql, deconflicted_ids=after)
    await until(lambda: positions(mysql)["table:order_items"] == gtid(6))
    await stop(task)

    table_name = "order%5Fitems" if after else "order_items"
    assert set(es.docs) == {f"{table_name}_{key}" for key in (1, 2, 3, 4)}


async def test_streaming_hashes_an_over_long_deconflicted_id_as_the_full_sync_does(
    es, mysql
):
    def item(area, name="row"):
        return {"area": area, "id": 7, "name": name, "updated_at": 1}

    long_area, other_area = "é" * 300, "€" * 200
    mysql.database.data = {
        "order_items": FakeTable(
            item(long_area),
            item(other_area),
            key=("area", "id"),
            columns={"area": str, "id": int, "name": str, "updated_at": int},
        )
    }
    await mysql.full(deconflicted_ids=True)
    updated, deleted = (
        deconflicted_id([], ["order_items"], [area, 7])
        for area in (long_area, other_area)
    )
    assert set(es.docs) == {updated, deleted}
    assert updated.startswith("hash:") and deleted.startswith("hash:")

    FakeReader.script = [
        changes(
            "order_items",
            RowChange(UPDATE, item(long_area), item(long_area, "changed")),
            RowChange(DELETE, item(other_area), None),
            primary_key=("area", "id"),
        ),
        Commit(gtid(6)),
    ]
    _, task = start(mysql, deconflicted_ids=True)
    await until(lambda: positions(mysql)["table:order_items"] == gtid(6))
    await stop(task)

    assert set(es.docs) == {updated}
    assert es.docs[updated]["name"] == "changed"
