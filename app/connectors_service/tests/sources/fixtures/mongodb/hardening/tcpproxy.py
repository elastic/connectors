#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""TCP proxy that can stop forwarding without closing connections.

    python tcpproxy.py <listen port> <upstream host:port> <control file>

The control file is JSON, read before every chunk: {"mode": "forward" | "blackhole" | "c2s" | "s2c", "delay": seconds}
blackhole holds both directions, c2s holds client->server only, s2c server->client only. Held data is delivered
when forwarding resumes, like packets that TCP retransmits. Connections opened meanwhile are accepted and held.
"""

import asyncio
import json
import sys
import time

PORT = int(sys.argv[1])
HOST, UPORT = sys.argv[2].rsplit(":", 1)
CONTROL = sys.argv[3]
_cache = {"at": 0, "value": {}}


def control():
    now = time.monotonic()
    if now - _cache["at"] > 0.05:
        try:
            with open(CONTROL) as f:
                _cache["value"] = json.load(f)
        except (OSError, ValueError):
            pass
        _cache["at"] = now
    return _cache["value"]


def held(direction):
    mode = control().get("mode", "forward")
    return mode == "blackhole" or mode == direction


async def pipe(reader, writer, direction):
    try:
        while True:
            while held(direction):
                await asyncio.sleep(0.05)
            data = await reader.read(65536)
            if not data:
                break
            while held(direction):
                await asyncio.sleep(0.05)
            delay = control().get("delay")
            if delay:
                await asyncio.sleep(delay)
            writer.write(data)
            await writer.drain()
    except (ConnectionError, OSError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def handle(reader, writer):
    while held("c2s") and held("s2c"):
        await asyncio.sleep(0.05)
    try:
        ur, uw = await asyncio.open_connection(HOST, int(UPORT))
    except OSError:
        writer.close()
        return
    await asyncio.gather(pipe(reader, uw, "c2s"), pipe(ur, writer, "s2c"))


async def main():
    server = await asyncio.start_server(handle, "127.0.0.1", PORT)
    async with server:
        await server.serve_forever()


asyncio.run(main())
