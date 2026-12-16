#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""How long a position waits for the dead letter queue with the default settings, in process against a server
that answers like Elasticsearch until an entry is written and then answers the way the scenario says.

Usage: s7_hold.py hang|503|refuse
"""

import asyncio
import logging
import sys
import time

from aiohttp import web
from harness import check, log

from connectors.dead_letter import (
    DeadLetterQueue,
    DeadLetterSettings,
    template_name,
)

logging.basicConfig(level=logging.ERROR)
PORT = 19905
MODE = sys.argv[1] if len(sys.argv) > 1 else "hang"
HEADERS = {"X-Elastic-Product": "Elasticsearch"}
bulks = []


async def handle(request):
    path = request.path
    if path.endswith("/_has_privileges"):
        body = await request.json()
        index = body["index"][0]
        return web.json_response(
            {
                "cluster": dict.fromkeys(body["cluster"], True),
                "index": {index["names"][0]: dict.fromkeys(index["privileges"], True)},
            },
            headers=HEADERS,
        )
    if path.startswith("/_data_stream/"):
        name = path.split("/")[2]
        return web.json_response(
            {
                "data_streams": [
                    {
                        "name": name,
                        "template": template_name(name),
                        "lifecycle": {"data_retention": "7d"},
                    }
                ]
            },
            headers=HEADERS,
        )
    if path.startswith("/_index_template/"):
        return web.json_response({"index_templates": []}, headers=HEADERS)
    if path.endswith("/_bulk"):
        bulks.append(time.monotonic())
        if MODE == "hang":
            await asyncio.sleep(3600)
        if MODE == "503":
            return web.json_response(
                {"error": {"type": "unavailable"}, "status": 503},
                status=503,
                headers=HEADERS,
            )
        return web.json_response(
            {"error": {"type": "security_exception"}, "status": 403},
            status=403,
            headers=HEADERS,
        )
    return web.json_response({}, headers=HEADERS)


def entry(number):
    return {
        "id": str(number),
        "operation": "index",
        "stream": "t",
        "status": 400,
        "type": "x",
        "reason": "no",
        "at": "2026-12-16T12:00:00+00:00",
    }


async def main():
    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", PORT).start()
    queue = DeadLetterQueue(
        {"host": f"http://127.0.0.1:{PORT}"},
        "c1",
        "job-1",
        "search-hold",
        DeadLetterSettings(True, "7d", 100000),
        logging.getLogger("hold"),
    )
    for number in range(2000):
        queue.offer(entry(number), {"n": number})
    started = time.monotonic()
    await queue.drain()
    first = time.monotonic() - started
    log(
        f"RESULT {MODE}: a position behind 2000 entries waited {first:.1f} seconds, {len(bulks)} bulk requests, failed {queue.failed_count}"
    )
    for number in range(2000, 4000):
        queue.offer(entry(number), {"n": number})
    started = time.monotonic()
    await queue.drain()
    log(
        f"RESULT {MODE}: the next position, within the minute after, waited {time.monotonic() - started:.3f} seconds, failed {queue.failed_count}"
    )
    check(
        queue.failed_count == 4000 and queue.written_count == 0,
        "every entry is counted as failed",
    )
    queue._closing = True
    await queue.close()
    await runner.cleanup()


asyncio.run(main())
