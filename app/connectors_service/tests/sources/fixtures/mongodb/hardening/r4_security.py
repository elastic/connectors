#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Authentication with least privilege, and TLS with a self-signed CA.

    python r4_security.py auth|tls [--port P]

auth: a replica set with --auth and a key file. Users with exactly the actions a full sync or a change stream needs,
      users that miss one, a revoke while streaming and before a full sync. No failure may delete a document.
tls:  a mongod that requires TLS, with a certificate of a private CA.
"""

import os
import subprocess
import sys
import time

import harness as h
from pymongo import MongoClient

DB, COLL = "r4", "docs"


def arg(name, default, cast=int):
    return cast(sys.argv[sys.argv.index(name) + 1]) if name in sys.argv else default


def index_count(conn):
    if not h.es.indices.exists(index=conn.index):
        return 0
    h.es.indices.refresh(index=conn.index)
    return h.es.count(index=conn.index)["count"]


def streaming(conn, statuses=("in_progress",)):
    return [j for j in conn.jobs("streaming") if j["status"] in statuses]


def last_error(conn, job_type):
    jobs = [j for j in conn.jobs(job_type) if j["status"] == "error"]
    return (jobs[0].get("error") or "")[:420] if jobs else None


def connector(topology, name, service_ids):
    conn = h.Conn(name, topology, DB, COLL)
    conn.reset()
    service_ids.append(conn.id)
    return conn


def converge_under_writes(conn, seconds=10):
    writer = h.Writer(conn.coll, rate=100, seed=3)
    writer.ids = [d["_id"] for d in conn.coll.find({}, {"_id": 1}).limit(3000)]
    writer.start()
    time.sleep(seconds)
    writer.stop()
    diff = h.wait_converged(conn, 90, label="under writes")
    return diff is not None and diff.ok, diff and diff.summary()


def start_auth(name, port):
    h.docker_rm(name)
    script = f"openssl rand -base64 756 > /tmp/key && chmod 400 /tmp/key && exec mongod --replSet rs0 --port {port} --bind_ip_all --auth --keyFile /tmp/key"
    h.sh(
        "docker",
        "run",
        "-d",
        "--name",
        name,
        "-p",
        f"127.0.0.1:{port}:{port}",
        "--entrypoint",
        "bash",
        h.IMAGE,
        "-c",
        script,
    )
    h._initiate(
        name, port, {"_id": "rs0", "members": [{"_id": 0, "host": f"localhost:{port}"}]}
    )
    for _ in range(60):
        r = h.mongosh(
            name,
            port,
            'db.getSiblingDB("admin").createUser({user:"root",pwd:"rootpw",roles:["root"]})',
            check=False,
        )
        if r.returncode == 0:
            break
        time.sleep(1)
    else:
        raise RuntimeError(r.stdout + r.stderr)
    topology = h.Topology(
        name, f"mongodb://localhost:{port}/?directConnection=true", [name], direct=True
    )
    topology.client = MongoClient(
        f"mongodb://root:rootpw@localhost:{port}/?directConnection=true"
    )
    return topology


def auth():
    port = arg("--port", h.port(34))
    topology = start_auth(f"{h.PREFIX}-r4-auth", port)
    admin = topology.client["admin"]
    collection = {"db": DB, "collection": COLL}
    admin.command(
        "createRole",
        "syncFull",
        privileges=[{"resource": collection, "actions": ["find"]}],
        roles=[],
    )
    admin.command(
        "createRole",
        "syncStream",
        privileges=[{"resource": collection, "actions": ["find", "changeStream"]}],
        roles=[],
    )
    admin.command(
        "createRole",
        "oplogRead",
        privileges=[
            {"resource": {"db": "local", "collection": "oplog.rs"}, "actions": ["find"]}
        ],
        roles=[],
    )
    users = {
        "full_only": ["syncFull"],
        "streamer": ["syncStream"],
        "streamer_oplog": ["syncStream", "oplogRead"],
        "builtin_read": [{"role": "read", "db": DB}],
        "elsewhere": [{"role": "read", "db": "otherdb"}],
        "revoked_full": ["syncFull"],
    }
    for user, roles in users.items():
        admin.command("createUser", user, pwd="pw", roles=roles)
    coll = topology.client[DB][COLL]
    h.seed(coll, 5000)
    ids = []
    conns = {
        user: connector(topology, f"{h.PREFIX}-r4-{user.replace('_', '-')}", ids)
        for user in users
    }
    conns["wrong_password"] = connector(topology, f"{h.PREFIX}-r4-wrong-password", ids)
    service = h.Service(
        "r4", ids, checkpoint_interval=2, service={"max_concurrent_content_syncs": 10}
    ).start(truncate_log=True)
    try:
        for user, conn in conns.items():
            conn.configure(
                wait=False,
                # The stream starts from the first full sync that completes while streaming is on.
                streaming=user
                in ("full_only", "streamer", "streamer_oplog", "builtin_read"),
                user="streamer" if user == "wrong_password" else user,
                password="nope" if user == "wrong_password" else "pw",
            )

        # users that can sync
        for user in (
            "full_only",
            "streamer",
            "streamer_oplog",
            "builtin_read",
            "revoked_full",
        ):
            conn = conns[user]
            conn.wait_connected()
            job = conn.full_sync()
            diff = h.check(conn)
            h.record(
                f"r4.auth.full.{user}",
                job["status"] == "completed" and diff.ok,
                oracle=diff.summary(),
                position=conn.position(),
            )

        # find without changeStream: the full sync works, streaming says what is missing, once, and deletes nothing
        conn = conns["full_only"]
        before = index_count(conn)
        started = time.monotonic()
        job_id = conn.create_job("streaming")
        job = conn.wait_job(job_id, ("error", "canceled"), 400)
        seconds = time.monotonic() - started
        h.record("r4.auth.stream_without_changeStream", job["status"] == "error" and "changeStream" in (job.get("error") or "") and index_count(conn) == before and seconds < 60,
                 seconds=round(seconds), error=(job.get("error") or "")[:420], index=(before, index_count(conn)),
                 probe_log=[line[-200:] for line in service.log_grep("Can't check whether a change stream", 1)])  # fmt: skip

        # the exact actions for streaming, with and without access to the oplog, and the built-in role
        for user in ("streamer", "streamer_oplog", "builtin_read"):
            conn = conns[user]
            conn.set_keep_alive(True)
            h.wait_for(f"{user} streaming", lambda c=conn: streaming(c), 240)
            ok, summary = converge_under_writes(conn)
            h.record(
                f"r4.auth.stream.{user}",
                ok and not last_error(conn, "streaming"),
                oracle=summary,
                error=last_error(conn, "streaming"),
            )
        h.log(
            f"oplog not readable: {service.log_count(chr(39) + 'find' + chr(39) + ' privilege on')} messages, oplog estimate lines: {service.log_count('The oplog holds') + service.log_count('The oplog covers')}"
        )

        # the role is revoked while the stream runs
        conn = conns["streamer"]
        before = index_count(conn)
        admin.command("revokeRolesFromUser", "streamer", roles=["syncStream"])
        coll.insert_many([{"_id": f"while-revoked-{i}"} for i in range(20)])
        failed = None
        try:
            failed = h.wait_for(
                "the stream to fail", lambda: last_error(conn, "streaming"), 420, 2
            )
        except TimeoutError:
            pass
        during = index_count(conn)
        admin.command("grantRolesToUser", "streamer", roles=["syncStream"])
        recovered = None
        try:
            h.wait_for("streaming again", lambda: streaming(conn), 600, 2)
            recovered = h.wait_converged(conn, 120, label="after the grant")
        except TimeoutError:
            pass
        h.record("r4.auth.revoke_while_streaming", bool(failed) and during >= before and recovered is not None and recovered.ok,
                 error=failed, index=(before, during), recovered=recovered and recovered.summary(), errors=len([j for j in conn.jobs("streaming") if j["status"] == "error"]))  # fmt: skip

        # find is revoked between two full syncs
        conn = conns["revoked_full"]
        before = index_count(conn)
        admin.command("revokeRolesFromUser", "revoked_full", roles=["syncFull"])
        coll.delete_many({"nested.n": {"$lt": 50}})
        job_id = conn.create_job("full")
        job = conn.wait_job(job_id, ("completed", "error", "canceled"), 400)
        h.record("r4.auth.full_after_revoke", job["status"] == "error" and index_count(conn) == before and not job.get("deleted_document_count"),
                 status=job["status"], error=(job.get("error") or "")[:420], index=(before, index_count(conn)), connector_status=conn.doc()["status"], connector_error=(conn.doc().get("error") or "")[:300])  # fmt: skip

        # no privilege on the collection, and a wrong password
        for user in ("elsewhere", "wrong_password"):
            conn = conns[user]
            time.sleep(20)
            doc = conn.doc()
            job_id = conn.create_job("full")
            try:
                job = conn.wait_job(job_id, ("completed", "error", "canceled"), 240)
            except TimeoutError:
                job = conn.job(job_id)
            h.record(f"r4.auth.{user}", job["status"] != "completed" and index_count(conn) == 0, connector_status=doc["status"], connector_error=(doc.get("error") or "")[:300],
                     job=job["status"], job_error=(job.get("error") or "")[:420])  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


def make_certificates(directory):
    os.makedirs(directory, exist_ok=True)

    def openssl(*args):
        subprocess.run(
            ["openssl", *args], check=True, capture_output=True, cwd=directory
        )

    with open(os.path.join(directory, "san.cnf"), "w") as f:
        f.write("subjectAltName=DNS:localhost,IP:127.0.0.1\n")
    openssl(
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "30",
        "-keyout",
        "ca.key",
        "-out",
        "ca.pem",
        "-subj",
        "/CN=mdbr test CA",
    )
    openssl(
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        "server.key",
        "-out",
        "server.csr",
        "-subj",
        "/CN=localhost",
    )
    openssl(
        "x509",
        "-req",
        "-in",
        "server.csr",
        "-CA",
        "ca.pem",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-out",
        "server.crt",
        "-days",
        "30",
        "-extfile",
        "san.cnf",
    )
    with open(os.path.join(directory, "server.pem"), "w") as out:
        for name in ("server.crt", "server.key"):
            with open(os.path.join(directory, name)) as f:
                out.write(f.read())
    with open(os.path.join(directory, "ca.pem")) as f:
        return f.read()


def tls():
    port = arg("--port", h.port(35))
    name = f"{h.PREFIX}-r4-tls"
    certs = os.path.join(h.WORK, "run", "certs")
    ca = make_certificates(certs)
    h.docker_rm(name)
    h.sh("docker", "create", "--name", name, "-p", f"127.0.0.1:{port}:{port}", h.IMAGE, "--replSet", "rs0", "--port", str(port), "--bind_ip_all",
         "--tlsMode", "requireTLS", "--tlsCertificateKeyFile", "/certs/server.pem", "--tlsCAFile", "/certs/ca.pem", "--tlsAllowConnectionsWithoutCertificates")  # fmt: skip
    h.sh("docker", "cp", certs, f"{name}:/certs")
    h.sh("docker", "start", name)
    config = '{_id:"rs0",members:[{_id:0,host:"localhost:%d"}]}' % port
    for _ in range(60):
        r = h.sh(
            "docker",
            "exec",
            name,
            "mongosh",
            "--quiet",
            "--host",
            "localhost",
            "--port",
            str(port),
            "--tls",
            "--tlsCAFile",
            "/certs/ca.pem",
            "--eval",
            f"rs.initiate({config})",
            check=False,
        )
        if r.returncode == 0 or "already initialized" in r.stdout + r.stderr:
            break
        time.sleep(1)
    else:
        raise RuntimeError(r.stdout + r.stderr)
    topology = h.Topology(
        name, f"mongodb://localhost:{port}/?directConnection=true", [name], direct=True
    )
    client = MongoClient(
        topology.url, tls=True, tlsCAFile=os.path.join(certs, "ca.pem")
    )
    h.wait_for(
        "a primary", lambda: client.admin.command("hello").get("isWritablePrimary"), 60
    )
    topology.client = client
    plain = None
    try:
        MongoClient(topology.url, serverSelectionTimeoutMS=3000).admin.command("ping")
    except Exception as e:
        plain = str(e)[:120]
    h.log(f"a client without TLS is refused: {plain}")
    h.seed(client[DB][COLL], 5000)
    ids = []
    conn = connector(topology, f"{h.PREFIX}-r4-tls", ids)
    service = h.Service("r4tls", ids, checkpoint_interval=2).start(truncate_log=True)
    try:
        conn.configure(streaming=True, ssl_enabled=True, ssl_ca=ca)
        job = conn.full_sync()
        h.wait_for("streaming", lambda: streaming(conn), 240)
        ok, summary = converge_under_writes(conn)
        h.record(
            "r4.tls.private_ca",
            job["status"] == "completed" and ok and plain is not None,
            oracle=summary,
            plain_client=plain,
        )
        conn.set_keep_alive(False)
        conn.wait_job(conn.streaming_job_id, ("canceled",), 120)
        time.sleep(8)

        cases = (
            (
                "no_ca",
                {"ssl_enabled": True, "ssl_ca": "", "tls_insecure": False},
                False,
            ),
            (
                "no_tls",
                {"ssl_enabled": False, "ssl_ca": "", "tls_insecure": False},
                False,
            ),
            (
                "skip_verification",
                {"ssl_enabled": True, "ssl_ca": "", "tls_insecure": True},
                True,
            ),
            (
                "single_line_ca",
                {
                    "ssl_enabled": True,
                    "ssl_ca": " ".join(ca.split("\n")).strip(),
                    "tls_insecure": False,
                },
                True,
            ),
        )
        for label, values, works in cases:
            client[DB][COLL].delete_many({"nested.n": {"$lt": 20 * (1 + len(label))}})
            before = index_count(conn)
            h.api("PUT", f"/_connector/{conn.id}/_configuration", {"values": values})
            time.sleep(8)
            job_id = conn.create_job("full")
            try:
                job = conn.wait_job(job_id, ("completed", "error", "canceled"), 240)
            except TimeoutError:
                job = conn.job(job_id)
            diff = h.check(conn)
            passed = (
                (job["status"] == "completed" and diff.ok)
                if works
                else (job["status"] != "completed" and index_count(conn) == before)
            )
            h.record(f"r4.tls.{label}", passed, job=job["status"], error=(job.get("error") or "")[:400], index=(before, index_count(conn)), oracle=diff.summary(),
                     connector_status=conn.doc()["status"], connector_error=(conn.doc().get("error") or "")[:300])  # fmt: skip
    finally:
        service.stop()
        if "--keep" not in sys.argv:
            topology.remove()


if __name__ == "__main__":
    {"auth": auth, "tls": tls}[sys.argv[1]]()
