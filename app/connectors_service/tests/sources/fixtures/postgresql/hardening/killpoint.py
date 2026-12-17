#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Runs the connector service and kills it with SIGKILL at a named point.

PGH_KILL=<point>[:<n>] kills at the n-th time the point is reached. The points:

  slot_created       a full sync created its slot and exported the snapshot, nothing is read yet
  tables_read        a full sync read its last page, the final checkpoint is not saved
  before_save_full, before_save_streaming
                     the bulk requests before a position are acknowledged, the position is not saved
  before_confirm     a streaming job saved a position, the slot has not been told
  after_confirm      the status update with the saved position was written to the replication connection
  before_swap        a streaming job is about to drop the slot the last full sync replaced
  after_swap         it dropped that slot
  full_done          a full sync is about to write its final state
"""

import functools
import os
import signal
import sys

from connectors.protocol.connectors import StreamingJob
from connectors.service_cli import main
from connectors.sources.postgresql.cdc import ChangeStream, LogicalReplication
from connectors.sources.postgresql.datasource import PostgreSQLDataSource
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


patch(LogicalReplication, "create_slot", after="slot_created")
patch(PostgreSQLDataSource, "_streams_not_read", before="tables_read")
patch(SyncJobRunner, "_save_cursor", before="before_save_full", when=full)
patch(StreamingJob, "owner_write", before="before_save_streaming", when=saves_position)
patch(SyncJobRunner, "_position_saved", before="before_confirm", when=streaming)
patch(ChangeStream, "acknowledge", after="after_confirm")
patch(SyncJobRunner, "_sync_done", before="full_done", when=full)

original_streaming = PostgreSQLDataSource.get_docs_streaming


@functools.wraps(original_streaming)
async def get_docs_streaming(self, *args, **kwargs):
    drop = LogicalReplication.drop_slot

    async def drop_slot(replication, name):
        reached("before_swap")
        result = await drop(replication, name)
        reached("after_swap", result)
        return result

    LogicalReplication.drop_slot = drop_slot
    async for item in original_streaming(self, *args, **kwargs):
        LogicalReplication.drop_slot = drop
        yield item


PostgreSQLDataSource.get_docs_streaming = get_docs_streaming

if __name__ == "__main__":
    sys.argv[0] = "elastic-ingest"
    sys.exit(main())
