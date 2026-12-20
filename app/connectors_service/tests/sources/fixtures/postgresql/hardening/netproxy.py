#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A TCP proxy that can stop forwarding without closing anything: a connection that stays open and delivers nothing.

In a scenario: `proxy = await Proxy(listen_port, host, port).start()`, then `proxy.stall()`, `proxy.resume()`,
`proxy.reset()` (closes every connection). `proxy.stall(lambda c: c.replication)` stalls only some connections:
a connection is a replication connection when its startup packet asks for one.

The proxy forwards in a thread of its own, so it keeps forwarding while the scenario waits for a process or for docker.
"""

import asyncio
import contextlib
import threading


class Link:
    def __init__(self, proxy, number):
        self.proxy = proxy
        self.number = number
        self.flowing = asyncio.Event()
        self.flowing.set()
        self.replication = False
        self.first = b""
        self.writers = []
        self.closed = False

    def stall(self):
        self.flowing.clear()

    def resume(self):
        self.flowing.set()

    def close(self):
        self.closed = True
        self.flowing.set()
        for writer in self.writers:
            with contextlib.suppress(Exception):
                writer.transport.abort()


class Proxy:
    def __init__(self, listen_port, host, port):
        self.listen_port = listen_port
        self.host = host
        self.port = port
        self.links = []
        self.server = None
        # Applied to every new connection: `None`, or a function that says whether to stall it.
        self.stall_new = None
        self.loop = asyncio.new_event_loop()

    def _call(self, function, *args):
        async def _run():
            return function(*args)

        return asyncio.run_coroutine_threadsafe(_run(), self.loop).result(30)

    async def start(self):
        threading.Thread(target=self.loop.run_forever, daemon=True).start()

        async def _listen():
            self.server = await asyncio.start_server(
                self._accept, "127.0.0.1", self.listen_port
            )

        await asyncio.wrap_future(
            asyncio.run_coroutine_threadsafe(_listen(), self.loop)
        )
        return self

    async def stop(self):
        self.reset()
        self._call(self.server.close)
        self.loop.call_soon_threadsafe(self.loop.stop)

    def open_links(self):
        return [link for link in list(self.links) if not link.closed]

    def stall(self, which=None, new=True):
        """Stops forwarding on the open connections `which` selects (all by default), and on new ones with `new`."""
        self._call(self._stall, which, new)

    def _stall(self, which, new):
        for link in self.open_links():
            if which is None or which(link):
                link.stall()
        if new:
            self.stall_new = which or (lambda link: True)

    def resume(self):
        self._call(self._resume)

    def _resume(self):
        self.stall_new = None
        for link in self.open_links():
            link.resume()

    def reset(self):
        self._call(self._reset)

    def _reset(self):
        for link in self.open_links():
            link.close()

    async def _accept(self, reader, writer):
        link = Link(self, len(self.links))
        self.links.append(link)
        link.writers.append(writer)
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(
                self.host, self.port
            )
        except OSError:
            link.close()
            return
        link.writers.append(upstream_writer)
        await asyncio.gather(
            self._pump(link, reader, upstream_writer, client=True),
            self._pump(link, upstream_reader, writer, client=False),
            return_exceptions=True,
        )
        link.close()

    async def _pump(self, link, reader, writer, client):
        try:
            while not link.closed:
                data = await reader.read(65536)
                if not data:
                    break
                if client and len(link.first) < 4096:
                    link.first += data[:4096]
                    link.replication = b"replication\x00database" in link.first
                    if self.stall_new is not None and self.stall_new(link):
                        link.stall()
                await link.flowing.wait()
                if link.closed:
                    break
                writer.write(data)
                await writer.drain()
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            link.close()
