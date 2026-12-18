#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A `mongodb+srv://` connection string, emulated: a DNS server in this process answers the SRV and TXT records of
`cluster.mdbr.test` for a three-member replica set, and the service process is started with a resolver that asks it.

    python r5_srv.py

Not a test of Atlas: no TLS, no real DNS. It shows that the connector passes an SRV string on, that the seed list and the
replica set name come from DNS, and that full sync, streaming and a step-down work over it.
"""

import socket
import sys
import threading
import time

import dns.message
import dns.rdatatype
import dns.rrset
import harness as h
import streamjob

DNS_PORT = h.port(3)
PORTS = (h.port(4), h.port(38), h.port(39))
RECORDS = {
    ("_mongodb._tcp.cluster.mdbr.test.", dns.rdatatype.SRV): [
        f"0 0 {port} node{i}.mdbr.test." for i, port in enumerate(PORTS)
    ],
    ("cluster.mdbr.test.", dns.rdatatype.TXT): ['"replicaSet=rs3"'],
}
QUERIES = []


def serve_dns():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", DNS_PORT))
    while True:
        data, address = sock.recvfrom(4096)
        query = dns.message.from_wire(data)
        question = query.question[0]
        QUERIES.append(
            (question.name.to_text(), dns.rdatatype.to_text(question.rdtype))
        )
        response = dns.message.make_response(query)
        records = RECORDS.get((question.name.to_text().lower(), question.rdtype))
        if records:
            response.answer.append(
                dns.rrset.from_text(question.name, 60, "IN", question.rdtype, *records)
            )
        sock.sendto(response.to_wire(), address)


PATCH = (
    "import socket, dns.resolver, dns.asyncresolver; "
    f"r = dns.resolver.Resolver(configure=False); r.nameservers = ['127.0.0.1']; r.port = {DNS_PORT}; dns.resolver.default_resolver = r; "
    # The asynchronous client of PyMongo resolves through dns.asyncresolver, which has a default resolver of its own.
    f"a = dns.asyncresolver.Resolver(configure=False); a.nameservers = ['127.0.0.1']; a.port = {DNS_PORT}; dns.asyncresolver.default_resolver = a; "
    "g = socket.getaddrinfo; "
    "socket.getaddrinfo = lambda host, *a, **k: g('127.0.0.1' if isinstance(host, str) and host.endswith('.mdbr.test') else host, *a, **k)"
)


def main():
    threading.Thread(target=serve_dns, daemon=True).start()
    topology = h.start_rs3(f"{h.PREFIX}-srv", PORTS)
    conn = h.Conn(f"{h.PREFIX}-r5-srv", topology, "r5", "docs")
    conn.reset()
    conn.coll.drop()
    h.seed(conn.coll, 20000, 200)
    connector_topology = h.Topology(
        "srv", "mongodb+srv://cluster.mdbr.test/", [], direct=False
    )
    connector_topology.client = topology.client
    conn.topology = connector_topology
    service = h.Service("r5", [conn.id], checkpoint_interval=2, patch=PATCH).start(
        truncate_log=True
    )
    try:
        conn.configure(ssl_enabled=False, streaming=True)
        watch = streamjob.Watch([conn])
        job = conn.full_sync()
        streamjob.running(conn, 240)
        writer = h.Writer(conn.coll, rate=150, seed=9, payload=200)
        writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(5000)]
        writer.start()
        time.sleep(8)
        primary = h.primary_of(topology)
        h.mongosh(
            primary[0],
            primary[1],
            "try { rs.stepDown(20, 1) } catch (e) { print(e) }",
            check=False,
        )
        time.sleep(15)
        applied = writer.stop()
        diff = h.wait_converged(conn, 180, label="after the step-down")
        errors = watch.since().get(conn.id, [])
        h.record("r5.srv", job["status"] == "completed" and diff is not None and diff.ok and not errors and len(QUERIES) >= 2, dns_queries=sorted(set(QUERIES)),
                 oracle=diff and diff.summary(), applied=applied, streaming_errors=errors, new_primary=h.primary_of(topology), old_primary=primary)  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    main()
