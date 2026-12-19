#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A proxy in front of Elasticsearch that injects faults into bulk requests.

    python esproxy.py <listen port> <elasticsearch url>

Several URLs separated by commas are the nodes of one cluster: every request goes to the next node, and to the
one after it when a node does not accept the connection.

Control: POST /_pgh/faults {"bulk_429": 0.3, "item_429": 0.2, "delay": 1.5, "status": 503, "status_rate": 1.0}
`item_status` and `item_error` change the status and the error type of the operations `item_429` rejects.
"""

import asyncio
import itertools
import json
import random
import sys

from aiohttp import ClientConnectorError, ClientSession, ClientTimeout, web

PORT = int(sys.argv[1])
UPSTREAMS = [url.rstrip("/") for url in sys.argv[2].split(",")]
turn = itertools.count()
faults = {}
stats = {"bulk": 0, "bulk_429": 0, "item_429": 0, "status": 0, "delayed": 0}
rng = random.Random(1)


# The client refuses a server whose answers lack this header, which Elasticsearch sends with every answer.
PRODUCT = {"X-Elastic-Product": "Elasticsearch"}


async def control(request):
    global faults
    if request.method == "POST":
        faults = await request.json()
        for key in stats:
            stats[key] = 0
    return web.json_response({"faults": faults, "stats": stats})


async def proxy(request):
    body = await request.read()
    is_bulk = request.path.endswith("/_bulk") or request.path == "/_bulk"
    if is_bulk:
        stats["bulk"] += 1
        if faults.get("delay"):
            stats["delayed"] += 1
            await asyncio.sleep(faults["delay"])
        if rng.random() < faults.get("bulk_429", 0):
            stats["bulk_429"] += 1
            return web.json_response(
                {
                    "error": {
                        "type": "es_rejected_execution_exception",
                        "reason": "injected",
                    },
                    "status": 429,
                },
                status=429,
                headers=PRODUCT,
            )
    if (
        faults.get("status")
        and rng.random() < faults.get("status_rate", 1.0)
        and (is_bulk or faults.get("all"))
    ):
        stats["status"] += 1
        return web.json_response(
            {
                "error": {"type": "injected", "reason": "injected"},
                "status": faults["status"],
            },
            status=faults["status"],
            headers=PRODUCT,
        )
    headers = {
        k: v
        for k, v in request.headers.items()
        if k.lower() not in ("host", "content-length", "accept-encoding")
    }
    rejected, operations = None, []
    if is_bulk and faults.get("item_429"):
        # These operations never reach Elasticsearch.
        lines = body.split(b"\n")
        index = 0
        while index < len(lines):
            if not lines[index].strip():
                index += 1
                continue
            action = json.loads(lines[index])
            op = next(iter(action))
            size = 1 if op == "delete" else 2
            operations.append((op, action[op], lines[index : index + size]))
            index += size
        rejected = [rng.random() < faults["item_429"] for _ in operations]
        body = b"".join(
            b"\n".join(chunk) + b"\n"
            for (_, _, chunk), skip in zip(operations, rejected)
            if not skip
        )
        if not body:
            items = [
                {
                    op: {
                        "_index": meta.get("_index"),
                        "_id": meta.get("_id"),
                        "status": faults.get("item_status", 429),
                        "error": {
                            "type": faults.get(
                                "item_error", "es_rejected_execution_exception"
                            ),
                            "reason": "injected",
                        },
                    }
                }
                for op, meta, _ in operations
            ]
            stats["item_429"] += len(items)
            return web.json_response(
                {"took": 0, "errors": True, "items": items}, headers=PRODUCT
            )
    for attempt in range(len(UPSTREAMS)):
        upstream = UPSTREAMS[next(turn) % len(UPSTREAMS)]
        stats[upstream] = stats.get(upstream, 0) + 1
        try:
            return await forward(request, upstream, body, headers, operations, rejected)
        except ClientConnectorError:
            if attempt == len(UPSTREAMS) - 1:
                raise


async def forward(request, upstream, body, headers, operations, rejected):
    async with request.app["session"].request(
        request.method, upstream + request.path_qs, data=body, headers=headers
    ) as response:
        data = await response.read()
        if rejected is not None and response.status == 200:
            payload = json.loads(data)
            accepted = iter(payload.get("items", []))
            items = []
            for (op, meta, _), skip in zip(operations, rejected):
                if skip:
                    stats["item_429"] += 1
                    items.append(
                        {
                            op: {
                                "_index": meta.get("_index"),
                                "_id": meta.get("_id"),
                                "status": faults.get("item_status", 429),
                                "error": {
                                    "type": faults.get(
                                        "item_error", "es_rejected_execution_exception"
                                    ),
                                    "reason": "injected",
                                },
                            }
                        }
                    )
                else:
                    items.append(next(accepted))
            payload["items"] = items
            payload["errors"] = payload.get("errors", False) or any(rejected)
            data = json.dumps(payload).encode()
        out = {
            k: v
            for k, v in response.headers.items()
            if k.lower()
            not in ("content-length", "transfer-encoding", "content-encoding")
        }
        return web.Response(body=data, status=response.status, headers=out)


async def main():
    app = web.Application(client_max_size=1024**3)
    app["session"] = ClientSession(
        timeout=ClientTimeout(total=300), auto_decompress=True
    )
    app.router.add_route("*", "/_pgh/faults", control)
    app.router.add_route("*", "/{tail:.*}", proxy)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", PORT).start()
    print(f"proxy on {PORT} -> {UPSTREAMS}", flush=True)
    await asyncio.Event().wait()


asyncio.run(main())
