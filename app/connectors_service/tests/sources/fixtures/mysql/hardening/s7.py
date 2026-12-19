#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 7: the streaming job. Turned off and on, full syncs next to the stream, two services with takeovers, the job document deleted.

python s7.py [step ...]     steps: pause full two deleted
"""

import asyncio
import sys

from h import be, sqlh, sqlscn


async def main():
    await sqlscn.lifecycle(be, sys.argv[1:])


asyncio.run(sqlh.run(main, "mysql.s7"))
