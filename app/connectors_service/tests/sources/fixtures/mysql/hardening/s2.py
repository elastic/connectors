#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 2: the kill ladder. SIGKILL and SIGINT of the service during a full sync, at the handover, mid-stream and at named points.

python s2.py [iterations] [step ...]     steps: snapshot sigint handoff stream points
"""

import asyncio
import sys

from h import be, sqlh, sqlscn

N = int(sys.argv[1]) if len(sys.argv) > 1 else 3


async def main():
    await sqlscn.kills(be, N, sys.argv[2:])


asyncio.run(sqlh.run(main, "mysql.s2"))
