#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""x.509 client certificate authentication, certificate expiry and rotation while jobs run.

python m6_tls.py [x509] [expiry] [rotate] [otherca]
"""

import datetime as dt
import ipaddress
import json
import os
import subprocess
import sys
import time

import harness as h
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from pymongo import MongoClient

PORT = h.port(96)
PROXY = h.port(98)
NAME = f"{h.PREFIX}-m6-tls"
CERTS = os.path.join(h.WORK, "run", "certs6")
DB, COLL = "tls6", "docs"
PEM = serialization.Encoding.PEM


def _key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _name(cn, o=None, ou=None):
    attrs = []
    if o:
        attrs.append(x509.NameAttribute(NameOID.ORGANIZATION_NAME, o))
    if ou:
        attrs.append(x509.NameAttribute(NameOID.ORGANIZATIONAL_UNIT_NAME, ou))
    attrs.append(x509.NameAttribute(NameOID.COMMON_NAME, cn))
    return x509.Name(attrs)


def make_ca(label):
    key = _key()
    name = _name(f"mdb3 m6 {label}")
    now = dt.datetime.now(dt.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=5))
        .not_valid_after(now + dt.timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    with open(os.path.join(CERTS, f"{label}.pem"), "wb") as f:
        f.write(cert.public_bytes(PEM))
    return key, cert


def make_cert(ca, filename, subject, seconds, server=True):
    ca_key, ca_cert = ca
    key = _key()
    now = dt.datetime.now(dt.timezone.utc)
    b = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(ca_cert.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=5))
        .not_valid_after(now + dt.timedelta(seconds=seconds))
    )
    if server:
        b = b.add_extension(
            x509.SubjectAlternativeName(
                [
                    x509.DNSName("localhost"),
                    x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                ]
            ),
            critical=False,
        )
    cert = b.sign(ca_key, hashes.SHA256())
    with open(os.path.join(CERTS, filename), "wb") as f:
        f.write(cert.public_bytes(PEM))
        f.write(
            key.private_bytes(
                PEM,
                serialization.PrivateFormat.TraditionalOpenSSL,
                serialization.NoEncryption(),
            )
        )
    return now + dt.timedelta(seconds=seconds)


def read(name):
    with open(os.path.join(CERTS, name)) as f:
        return f.read()


def mongosh(script, check=False):
    return h.sh(
        "docker",
        "exec",
        NAME,
        "mongosh",
        "--quiet",
        "--host",
        "localhost",
        "--port",
        str(PORT),
        "--tls",
        "--tlsCAFile",
        "/certs/ca-all.pem",
        "--tlsAllowInvalidCertificates",
        "-u",
        "root",
        "-p",
        "rootpw",
        "--authenticationDatabase",
        "admin",
        "--eval",
        script,
        check=check,
    )


def install(server_pem):
    """Copies a server certificate into the container as the one mongod reads."""
    h.sh("docker", "cp", os.path.join(CERTS, server_pem), f"{NAME}:/certs/server.pem")


def start(server_pem):
    h.docker_rm(NAME)
    script = (
        f"openssl rand -base64 756 > /tmp/key && chmod 400 /tmp/key && exec mongod --replSet rs0 --port {PORT} --bind_ip_all --auth --keyFile /tmp/key "
        "--tlsMode requireTLS --tlsCertificateKeyFile /certs/server.pem --tlsCAFile /certs/ca-all.pem --tlsAllowConnectionsWithoutCertificates"
    )
    h.sh(
        "docker",
        "create",
        "--name",
        NAME,
        "-p",
        f"127.0.0.1:{PORT}:{PORT}",
        "--entrypoint",
        "bash",
        h.IMAGE,
        "-c",
        script,
    )
    h.sh("docker", "cp", CERTS, f"{NAME}:/certs")
    install(server_pem)
    h.sh("docker", "start", NAME)
    config = '{_id:"rs0",members:[{_id:0,host:"localhost:%d"}]}' % PORT
    base = [
        "docker",
        "exec",
        NAME,
        "mongosh",
        "--quiet",
        "--host",
        "localhost",
        "--port",
        str(PORT),
        "--tls",
        "--tlsCAFile",
        "/certs/ca-all.pem",
        "--eval",
    ]
    for _ in range(60):
        r = h.sh(*base, f"rs.initiate({config})", check=False)
        if (
            r.returncode == 0
            or "already initialized" in r.stdout + r.stderr
            or "requires authentication" in r.stdout + r.stderr
        ):
            break
        time.sleep(1)
    for _ in range(60):
        r = h.sh(
            *base,
            'db.getSiblingDB("admin").createUser({user:"root",pwd:"rootpw",roles:["root"]})',
            check=False,
        )
        if (
            r.returncode == 0
            or "already exists" in r.stdout + r.stderr
            or "requires authentication" in r.stdout + r.stderr
        ):
            break
        time.sleep(1)
    mongosh(
        'db.getSiblingDB("admin").createUser({user:"sync",pwd:"syncpw",roles:[{role:"read",db:"%s"},{role:"read",db:"local"}]})'
        % DB,
        check=True,
    )
    mongosh(
        'db.getSiblingDB("$external").createUser({user:"CN=connector,OU=clients,O=mdb3", roles:[{role:"read",db:"%s"}]})'
        % DB,
        check=True,
    )


def client():
    c = MongoClient(
        f"mongodb://root:rootpw@localhost:{PORT}/?directConnection=true&authSource=admin",
        tls=True,
        tlsCAFile=os.path.join(CERTS, "ca-all.pem"),
        tlsAllowInvalidCertificates=True,
        serverSelectionTimeoutMS=60000,
    )
    h.wait_for(
        "a primary", lambda: c.admin.command("hello").get("isWritablePrimary"), 120
    )
    return c


def streaming(conn, statuses=("in_progress",)):
    return [j for j in conn.jobs("streaming") if j["status"] in statuses]


def stop_streaming(conn):
    conn.set_keep_alive(False)
    for j in streaming(conn, ("in_progress", "pending", "suspended")):
        conn.cancel(j["id"])
    time.sleep(8)


def index_count(conn):
    h.es.indices.refresh(index=conn.index)
    return h.es.count(index=conn.index)["count"]


def log_since(service, offset):
    with open(service.log_path, errors="replace") as f:
        f.seek(offset)
        return f.read()


_proxy = []


def cut_connections():
    """Restarts the TCP proxy between the service and mongod, which closes every connection of the service."""
    control = os.path.join(h.WORK, "run", "tcp-tls.json")
    with open(control, "w") as f:
        json.dump({"mode": "forward"}, f)
    for p in _proxy:
        p.kill()
        p.wait()
    _proxy[:] = [
        subprocess.Popen(
            [
                sys.executable,
                os.path.join(h.HERE, "tcpproxy.py"),
                str(PROXY),
                f"localhost:{PORT}",
                control,
            ]
        )
    ]
    time.sleep(1)


def main():
    steps = [a for a in sys.argv[1:] if not a.startswith("--")] or [
        "x509",
        "expiry",
        "rotate",
        "otherca",
    ]
    os.makedirs(CERTS, exist_ok=True)
    ca1, ca2 = make_ca("ca1"), make_ca("ca2")
    with open(os.path.join(CERTS, "ca-all.pem"), "w") as f:
        f.write(read("ca1.pem") + read("ca2.pem"))
    make_cert(ca1, "server-long.pem", _name("localhost"), 30 * 86400)
    make_cert(ca1, "server-long2.pem", _name("localhost"), 30 * 86400)
    make_cert(ca2, "server-ca2.pem", _name("localhost"), 30 * 86400)
    make_cert(
        ca1,
        "client.pem",
        _name("connector", "mdb3", "clients"),
        30 * 86400,
        server=False,
    )
    make_cert(
        ca2,
        "client-untrusted-subject.pem",
        _name("nobody", "mdb3", "clients"),
        30 * 86400,
        server=False,
    )
    start("server-long.pem")
    c = client()
    cut_connections()
    topology = h.Topology(
        NAME, f"mongodb://localhost:{PROXY}/?directConnection=true", [NAME], direct=True
    )
    topology.client = c
    h.seed(c[DB][COLL], 20000, payload=200)
    conn = h.Conn(f"{h.PREFIX}-m6-tls", topology, DB, COLL)
    conn.reset()
    patch = "import connectors.sources.mongo.datasource as d; d.CHANGE_STREAM_RETRY_SECONDS=75; d.FULL_SYNC_RETRY_SECONDS=75"
    service = h.Service("tls6", [conn.id], checkpoint_interval=2, patch=patch).start(
        truncate_log=True
    )
    ca = read("ca1.pem")
    scram = {"ssl_enabled": True, "ssl_ca": ca, "user": "sync", "password": "syncpw"}

    def write_and_converge(label, seconds=8):
        writer = h.Writer(c[DB][COLL], rate=100, seed=len(label))
        writer.ids = [d["_id"] for d in c[DB][COLL].find({}, {"_id": 1}).limit(5000)]
        writer.start()
        time.sleep(seconds)
        writer.stop()
        diff = h.wait_converged(conn, 180, label=label)
        return bool(diff and diff.ok), diff and diff.summary()

    try:
        if "x509" in steps:
            key = os.path.join(CERTS, "client.pem")
            host = f"mongodb://localhost:{PROXY}/?authMechanism=MONGODB-X509&authSource=%24external&tlsCertificateKeyFile={key}"
            h.wait_for(
                "schema", lambda: conn.doc()["status"] == "needs_configuration", 300
            )
            h.api(
                "PUT",
                f"/_connector/{conn.id}/_configuration",
                {
                    "values": {
                        "host": host,
                        "database": DB,
                        "collection": COLL,
                        "direct_connection": True,
                        "ssl_enabled": True,
                        "ssl_ca": ca,
                        "user": "",
                        "password": "",
                    }
                },
            )
            try:
                conn.wait_connected()
                job = conn.full_sync(expect=("completed", "error"))
                conn.select("streaming")
                job2 = conn.full_sync(expect=("completed", "error"))
                conn.set_keep_alive(True)
                h.wait_for("streaming", lambda: streaming(conn), 120)
                ok, summary = write_and_converge("x509")
                h.record(
                    "m6.x509.uri_options",
                    job["status"] == "completed"
                    and job2["status"] == "completed"
                    and ok,
                    full=job["status"],
                    full_tail=job2["status"],
                    error=(job.get("error") or job2.get("error") or "")[:300],
                    oracle=summary,
                    position=conn.position(),
                )
            except (TimeoutError, AssertionError) as e:
                h.record(
                    "m6.x509.uri_options",
                    False,
                    error=str(e)[:300],
                    connector=(
                        conn.doc()["status"],
                        (conn.doc().get("error") or "")[:400],
                    ),
                )
            stop_streaming(conn)
            # a certificate whose subject is no user
            bad = host.replace("client.pem", "client-untrusted-subject.pem")
            before = index_count(conn)
            c[DB][COLL].delete_many({"nested.n": {"$lt": 50}})
            h.api(
                "PUT",
                f"/_connector/{conn.id}/_configuration",
                {"values": {"host": bad}},
            )
            time.sleep(10)
            job_id = conn.create_job("full")
            try:
                job = conn.wait_job(job_id, ("completed", "error", "canceled"), 240)
            except TimeoutError:
                job = conn.job(job_id)
            h.record(
                "m6.x509.unknown_subject",
                job["status"] != "completed" and index_count(conn) == before,
                job=job["status"],
                error=(job.get("error") or "")[:300],
                connector=(conn.doc()["status"], (conn.doc().get("error") or "")[:300]),
                index=(before, index_count(conn)),
            )
            for j in conn.jobs("full"):
                if j["status"] in ("pending", "in_progress"):
                    conn.cancel(j["id"])
            h.api(
                "PUT",
                f"/_connector/{conn.id}/_configuration",
                {"values": {"host": topology.url, **scram}},
            )
            time.sleep(8)
        else:
            conn.configure(**scram)

        conn.select("streaming")
        conn.full_sync()
        conn.set_keep_alive(True)
        h.wait_for("streaming", lambda: streaming(conn), 180)

        if "rotate" in steps:
            # same CA, new certificate, read by the running server; then connections are cut by a restart
            offset = os.path.getsize(service.log_path)
            install("server-long2.pem")
            r = mongosh("db.adminCommand({rotateCertificates: 1})")
            ok1, s1 = write_and_converge("rotate.online")
            h.sh("docker", "restart", "-t", "0", NAME)
            h.wait_for(
                "a primary",
                lambda: c.admin.command("hello").get("isWritablePrimary"),
                120,
            )
            ok2, s2 = write_and_converge("rotate.restart")
            text = log_since(service, offset)
            h.record(
                "m6.tls.rotate_same_ca",
                ok1
                and ok2
                and not [j for j in conn.jobs("streaming") if j["status"] == "error"],
                rotate=(r.stdout + r.stderr).strip()[:120],
                online=s1,
                after_restart=s2,
                reopened=text.count("opening it again"),
                streaming_jobs=[j["status"] for j in conn.jobs("streaming")],
            )

        if "expiry" in steps:
            offset = os.path.getsize(service.log_path)
            h.seed(c[DB][COLL], 150000, payload=200)
            ok0, s0 = write_and_converge("expiry.before", 5)
            expires = make_cert(ca1, "server-short.pem", _name("localhost"), 50)
            install("server-short.pem")
            r = mongosh("db.adminCommand({rotateCertificates: 1})")
            cut_connections()
            time.sleep(3)
            ok0b, s0b = write_and_converge("expiry.shortlived", 4)
            wait = (expires - dt.datetime.now(dt.timezone.utc)).total_seconds()
            time.sleep(max(wait - 22, 0))
            # a full sync that is running when the certificate expires
            job_id = conn.create_job("full")
            conn.wait_job(job_id, ("in_progress", "completed", "error"), 60)
            time.sleep(
                max((expires - dt.datetime.now(dt.timezone.utc)).total_seconds(), 0) + 2
            )
            during = conn.job(job_id)["status"]
            h.log(
                f"expiry: certificate expired {(dt.datetime.now(dt.timezone.utc) - expires).total_seconds():.0f}s ago, full sync is {during}"
            )
            # established connections are not checked again
            job = conn.wait_job(job_id, ("completed", "error", "canceled"), 600)
            h.log(
                f"expiry: full sync over the expiry {job['status']} {(job.get('error') or '')[:300]}"
            )
            if job["status"] != "completed":
                time.sleep(1)
            sjobs0 = [
                (j["status"], (j.get("error") or "")[:200])
                for j in conn.jobs("streaming")
            ]
            ok1, s1 = (
                write_and_converge("expiry.established", 5)
                if streaming(conn, ("in_progress", "suspended", "pending"))
                else (False, None)
            )
            before = index_count(conn)
            offset2 = os.path.getsize(service.log_path)
            cut_connections()
            c[DB][COLL].delete_many(
                {"nested.n": {"$gte": 150, "$lt": 200}}
            )  # the stream can't read these while it can't connect
            time.sleep(45)
            text = log_since(service, offset2)
            first = next(
                (
                    line[:500]
                    for line in text.splitlines()
                    if "certificate" in line.lower()
                ),
                None,
            )
            job_id = conn.create_job("full")
            try:
                fjob = conn.wait_job(job_id, ("completed", "error", "canceled"), 200)
            except TimeoutError:
                fjob = conn.job(job_id)
            sjobs = [
                (j["status"], (j.get("error") or "")[:200])
                for j in conn.jobs("streaming")
            ]
            after = index_count(conn)
            h.log(
                f"expiry: connections cut after the expiry: full {fjob['status']} {(fjob.get('error') or '')[:300]}, streaming {sjobs}, index {before} -> {after}"
            )
            install("server-long.pem")
            mongosh("db.adminCommand({rotateCertificates: 1})")
            for j in conn.jobs("full"):
                if j["status"] in ("pending", "in_progress"):
                    conn.wait_job(j["id"], ("completed", "error", "canceled"), 600)
            if not streaming(conn):
                conn.full_sync(expect=("completed", "error"))
            h.wait_for("streaming", lambda: streaming(conn), 400)
            ok2, s2 = write_and_converge("expiry.renewed")
            h.record(
                "m6.tls.expiry",
                ok0
                and ok0b
                and ok2
                and fjob["status"] != "completed"
                and after >= before,
                rotate=(r.stdout + r.stderr).strip()[:60],
                full_over_expiry=(
                    during,
                    job["status"],
                    (job.get("error") or "")[:200],
                ),
                streaming_over_expiry=sjobs0,
                established=s1,
                first_notice=first,
                full_after_cut=(fjob["status"], (fjob.get("error") or "")[:300]),
                streaming_after_cut=sjobs,
                index=(before, after),
                renewed=s2,
                reopened=log_since(service, offset2).count("opening it again"),
            )

        if "otherca" in steps:
            offset = os.path.getsize(service.log_path)
            before = index_count(conn)
            c[DB][COLL].delete_many({"nested.n": {"$gte": 200, "$lt": 260}})
            time.sleep(6)
            mid = index_count(conn)
            install("server-ca2.pem")
            mongosh("db.adminCommand({rotateCertificates: 1})")
            h.sh("docker", "restart", "-t", "0", NAME)
            h.wait_for(
                "a primary",
                lambda: c.admin.command("hello").get("isWritablePrimary"),
                120,
            )
            c[DB][COLL].delete_many({"nested.n": {"$gte": 260, "$lt": 300}})
            job_id = conn.create_job("full")
            try:
                fjob = conn.wait_job(job_id, ("completed", "error", "canceled"), 400)
            except TimeoutError:
                fjob = conn.job(job_id)
            try:
                h.wait_for(
                    "the streaming job to fail",
                    lambda: [
                        j for j in conn.jobs("streaming") if j["status"] == "error"
                    ],
                    200,
                )
            except TimeoutError:
                pass
            sjobs = [
                (j["status"], (j.get("error") or "")[:200])
                for j in conn.jobs("streaming")
            ]
            after = index_count(conn)
            text = log_since(service, offset)
            h.log(
                f"otherca: full {fjob['status']} {(fjob.get('error') or '')[:300]}, streaming {sjobs}, index {before} -> {mid} -> {after}, connector {conn.doc()['status']}"
            )
            h.api(
                "PUT",
                f"/_connector/{conn.id}/_configuration",
                {"values": {"ssl_ca": read("ca2.pem")}},
            )
            time.sleep(10)
            full = conn.full_sync(expect=("completed", "error"), timeout=600)
            restarted = True
            try:
                h.wait_for("streaming", lambda: streaming(conn), 900)
            except TimeoutError:
                restarted = False
            ok, s = (
                write_and_converge("otherca.updated") if restarted else (False, None)
            )
            h.record(
                "m6.tls.other_ca",
                fjob["status"] == "error"
                and after == mid
                and full["status"] == "completed"
                and restarted
                and ok,
                full_wrong_ca=(fjob["status"], (fjob.get("error") or "")[:300]),
                streaming_wrong_ca=sjobs,
                index=(before, mid, after),
                reopened=text.count("opening it again"),
                full_after_update=full["status"],
                streaming_restarted=restarted,
                oracle=s,
            )
    finally:
        service.stop()
        for p in _proxy:
            p.kill()
        if "--keep" not in sys.argv:
            h.docker_rm(NAME)


main()
