#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A TCP proxy that can stop forwarding without closing anything: a connection that stays open and delivers nothing.

In a scenario: `proxy = await Proxy(listen_port, host, port).start()`, then `proxy.stall()`, `proxy.resume()`,
`proxy.reset()` (closes every connection). `proxy.stall(lambda c: c.replication)` stalls only some connections:
a connection is a replication connection when its startup packet asks for one.
"""

import asyncio
import contextlib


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

    async def start(self):
        self.server = await asyncio.start_server(
            self._accept, "127.0.0.1", self.listen_port
        )
        return self

    async def stop(self):
        self.reset()
        self.server.close()

    def open_links(self):
        return [link for link in self.links if not link.closed]

    def stall(self, which=None, new=True):
        """Stops forwarding on the open connections `which` selects (all by default), and on new ones with `new`."""
        for link in self.open_links():
            if which is None or which(link):
                link.stall()
        if new:
            self.stall_new = which or (lambda link: True)

    def resume(self):
        self.stall_new = None
        for link in self.open_links():
            link.resume()

    def reset(self):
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
