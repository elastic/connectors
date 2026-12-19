#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 6: Elasticsearch failures. 429 and 503, slow bulk requests, a restart, documents rejected with 400, operations that fail with 500.

The service writes through the fault proxy of the PostgreSQL harness. MSH_ES_CONTAINER names the Elasticsearch container to restart.

python s6.py [step ...]     steps: throttle restart rejected item_error
"""

import asyncio
import sys

from h import be, sqlh, sqlscn


async def main():
    await sqlscn.es_faults(be, sys.argv[1:])


asyncio.run(sqlh.run(main, "mysql.s6"))
