#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 14: incremental syncs after full syncs that ran while rows were written.

A full sync reads every table in the snapshot of its replication slot. The incremental sync after it
has to find the rows of the incremental tables that changed since that snapshot.

python s14.py [rounds] [items]
"""

import asyncio
import sys

from f import INCREMENTAL, Rig
from h import check, log, run, section

ROUNDS = int(sys.argv[1]) if len(sys.argv) > 1 else 3
ITEMS = int(sys.argv[2]) if len(sys.argv) > 2 else 400000


async def main():
    # Without the overlap a sync finds late rows only by its saved cursor.
    rig = Rig("hw", items=ITEMS, config={"cursor_overlap": 0})
    await rig.start()
    stop_writers = None
    try:
        await rig.first_sync()
        for n in range(1, ROUNDS + 1):
            section(
                f"Round {n}: a full sync while rows are written, then an incremental sync"
            )
            before = rig.ops
            stop_writers = rig.writers(3, pause=0.05)
            await asyncio.sleep(5)
            doc = await rig.connector.sync("full", timeout=3600)
            await asyncio.sleep(5)
            await stop_writers()
            stop_writers = None
            log(
                f"{rig.ops - before} write transactions around the full sync, indexed {doc.get('indexed_document_count')}"
            )
            doc = await rig.connector.sync("incremental")
            await rig.clean(
                f"round {n}: incremental tables after the full sync", list(INCREMENTAL)
            )
            await rig.connector.wait_streaming(180)
            await rig.clean(f"round {n}: streamed tables", timeout=300)
        rig.check_monitor("the rounds")
    finally:
        if stop_writers is not None:
            await stop_writers()
        await rig.stop()


assert check
asyncio.run(run(main))
