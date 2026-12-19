#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs the connector service and kills it with SIGKILL at a named point.

MSH_KILL=<point>[:<n>] kills at the n-th time the point is reached. The points:

  position_read      a full sync read the position streaming starts from, no row is read yet
  table_read         a full sync is about to read a table (n-th table)
  tables_read        a full sync read its last page, the final checkpoint is not saved
  before_save_full, before_save_streaming
                     the bulk requests before a position are acknowledged, the position is not saved
  before_confirm     a streaming job saved a position, the source has not been told
  full_done          a full sync is about to write its final state
  window_read        MySQL: the reader read the transactions before a file position again and has not opened the stream
  commit             MySQL: the reader thread handed over the n-th commit
  page_read          SQL Server: a page of a change table was read (n-th page or round)
  full_page          SQL Server: a page of 1,000 changes was read, which is followed by a position inside a transaction
  round_read         SQL Server: every change table was read up to the LSN of a round, the positions moved
"""

import functools
import os
import signal
import sys

from connectors.protocol.connectors import StreamingJob
from connectors.service_cli import main
from connectors.sources.mssql.client import MSSQLClient
from connectors.sources.mssql.datasource import MSSQLDataSource
from connectors.sources.mysql.binlog import BinlogReader, BinlogTranslator
from connectors.sources.mysql.datasource import MySqlDataSource
from connectors.sync_job_runner import SyncJobRunner

POINT, _, NTH = os.environ["PGH_KILL"].partition(":")
hits = 0


def reached(point, when=True):
    global hits
    if point != POINT or not when:
        return
    hits += 1
    if hits >= int(NTH or 1):
        sys.stderr.write(
            f"KILLPOINT {point} reached {hits} times, killing the service\n"
        )
        sys.stderr.flush()
        os.kill(os.getpid(), signal.SIGKILL)


def patch(owner, name, before=None, after=None, when=lambda *args, **kwargs: True):
    original = getattr(owner, name)
    if getattr(original, "__code__", None) and original.__code__.co_flags & 0x200:

        @functools.wraps(original)
        async def wrapper(*args, **kwargs):  # async generator
            reached(before, when(*args, **kwargs))
            async for item in original(*args, **kwargs):
                yield item

    elif hasattr(original, "__code__") and original.__code__.co_flags & 0x80:

        @functools.wraps(original)
        async def wrapper(*args, **kwargs):
            reached(before, when(*args, **kwargs))
            result = await original(*args, **kwargs)
            reached(after, when(*args, **kwargs))
            return result

    else:

        @functools.wraps(original)
        def wrapper(*args, **kwargs):
            reached(before, when(*args, **kwargs))
            result = original(*args, **kwargs)
            reached(after, when(*args, **kwargs))
            return result

    setattr(owner, name, wrapper)


def streaming(runner, *_, **__):
    return runner.sync_job.job_type.value == "streaming"


def full(runner, *_, **__):
    return runner.sync_job.job_type.value == "full"


def saves_position(job, *_, **changes):
    return "position" in (changes.get("doc") or {})


patch(SyncJobRunner, "_save_cursor", before="before_save_full", when=full)
patch(StreamingJob, "owner_write", before="before_save_streaming", when=saves_position)
patch(SyncJobRunner, "_position_saved", before="before_confirm", when=streaming)
patch(SyncJobRunner, "_sync_done", before="full_done", when=full)
for source in (MySqlDataSource, MSSQLDataSource):
    patch(source, "_snapshot_table", before="table_read")
    patch(source, "_streams_not_read", before="tables_read")
patch(MySqlDataSource, "_snapshot_binlog_position", after="position_read")
patch(MSSQLDataSource, "_snapshot_table_with_position", before="position_read")
patch(BinlogReader, "_snapshot_window", after="window_read")
patch(BinlogTranslator, "_commit", after="commit")
patch(MSSQLDataSource, "_fail_if_cleaned", after="page_read")
patch(MSSQLDataSource, "_save_read_positions", after="round_read")
patch(MSSQLClient, "capture_instance_start_lsn", after="full_page")

if __name__ == "__main__":
    sys.argv[0] = "elastic-ingest"
    sys.exit(main())
