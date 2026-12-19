#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Fault-injecting HTTP proxy in front of Elasticsearch.

    python esproxy.py <listen port> <upstream host:port> <control file>

Faults are read from the control file before every request, all optional:
  bulk_429        probability that a _bulk request is answered 429 without being forwarded
  bulk_delay      seconds to wait before forwarding a _bulk request
  bulk_lost_reply probability that a _bulk request is applied and the connection is closed without an answer
  bulk_502_after  probability that a _bulk request is applied and answered 502
  item_429        probability per bulk item that an applied item is reported as a 429 failure
  down            every request is answered 503
  hang            every request waits until the fault is cleared, like a frozen Elasticsearch
  delay           seconds to wait before forwarding any request
"""

import http.client
import json
import random
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(sys.argv[1])
UPSTREAM = sys.argv[2]
CONTROL = sys.argv[3]
STATS = {
    "bulk": 0,
    "bulk_429": 0,
    "bulk_lost_reply": 0,
    "bulk_502_after": 0,
    "item_429": 0,
    "down": 0,
}


def faults():
    try:
        with open(CONTROL) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _answer(self, status, body, headers=None):
        self.send_response(status)
        for key, value in (
            headers
            or {
                "content-type": "application/json",
                "X-elastic-product": "Elasticsearch",
            }
        ).items():
            self.send_header(key, value)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _handle(self):
        length = int(self.headers.get("content-length") or 0)
        body = self.rfile.read(length) if length else None
        f = faults()
        is_bulk = self.path.split("?")[0].endswith("/_bulk")
        if self.path == "/_proxy_stats":
            return self._answer(200, json.dumps(STATS).encode())
        while faults().get("hang"):
            time.sleep(0.5)
        if f.get("down"):
            STATS["down"] += 1
            return self._answer(
                503, b'{"error":{"type":"proxy_down","reason":"injected"},"status":503}'
            )
        if f.get("delay"):
            time.sleep(f["delay"])
        if is_bulk:
            STATS["bulk"] += 1
            if random.random() < f.get("bulk_429", 0):
                STATS["bulk_429"] += 1
                return self._answer(
                    429,
                    b'{"error":{"type":"es_rejected_execution_exception","reason":"injected"},"status":429}',
                )
            if f.get("bulk_delay"):
                time.sleep(f["bulk_delay"])
        headers = {
            k: v
            for k, v in self.headers.items()
            if k.lower() not in ("host", "accept-encoding", "connection")
        }
        upstream = http.client.HTTPConnection(UPSTREAM, timeout=600)
        try:
            upstream.request(self.command, self.path, body=body, headers=headers)
            response = upstream.getresponse()
            data = response.read()
            if is_bulk and response.status == 200:
                if random.random() < f.get("bulk_lost_reply", 0):
                    STATS["bulk_lost_reply"] += 1
                    self.close_connection = True
                    self.connection.close()
                    return None
                if random.random() < f.get("bulk_502_after", 0):
                    STATS["bulk_502_after"] += 1
                    return self._answer(
                        502,
                        b'{"error":{"type":"bad_gateway","reason":"injected"},"status":502}',
                    )
                rate = f.get("item_429", 0)
                if rate:
                    parsed = json.loads(data)
                    for item in parsed.get("items", []):
                        for action in item.values():
                            if random.random() < rate:
                                STATS["item_429"] += 1
                                action.pop("result", None)
                                action["status"] = 429
                                action["error"] = {
                                    "type": "es_rejected_execution_exception",
                                    "reason": "injected",
                                }
                                parsed["errors"] = True
                    data = json.dumps(parsed).encode()
            relay = {
                k: v
                for k, v in response.getheaders()
                if k.lower()
                not in ("content-length", "transfer-encoding", "connection")
            }
            return self._answer(response.status, data, relay)
        finally:
            upstream.close()

    do_GET = do_POST = do_PUT = do_DELETE = do_HEAD = _handle


if __name__ == "__main__":
    ThreadingHTTPServer.request_queue_size = 256
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
