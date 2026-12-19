#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Authentication and TLS of both connections of the connector: asyncpg (reads) and the replication client (slot, stream).

In process, against pgh-t-auth on port 19530:    python t5_auth.py
"""

import asyncio
import logging
import os
import subprocess
import sys

from connectors_sdk.source import Checkpoint, DataSourceConfiguration
from h import check, failures, object_name, q, section

from connectors.sources.postgresql import PostgreSQLDataSource
from connectors.sources.postgresql.cdc import SlotInUseError

PORT = int(os.environ.get("T5_PORT", "19530"))
C = os.environ.get("T5_CONTAINER", "pgh-t-auth")
CERTS = os.environ.get("PGH_CERTS", "certs")
HBA = "/var/lib/postgresql/data/pg_hba.conf"
GOOD_CA = open(os.path.join(CERTS, "good.crt")).read()
BAD_CA = open(os.path.join(CERTS, "bad.crt")).read()
logging.basicConfig(level=logging.CRITICAL)
if os.environ.get("PGH_PATCHED"):
    import apply_patched

    apply_patched.apply()
    print("running with the proposed fixes of patched/")


def docker(*args):
    out = subprocess.run(["docker", *args], capture_output=True, text=True)
    return (out.stdout + out.stderr).strip()


def set_hba(lines):
    """Replaces pg_hba.conf: local trust for the harness, then `lines`."""
    content = "local all all trust\n" + "\n".join(lines) + "\n"
    docker("exec", C, "bash", "-c", f"printf '{content}' > {HBA}")
    docker("exec", C, "psql", "-U", "postgres", "-Atc", "SELECT pg_reload_conf()")


def psql(sql, db="postgres"):
    out = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            C,
            "psql",
            "-U",
            "postgres",
            "-d",
            db,
            "-v",
            "ON_ERROR_STOP=1",
            "-At",
        ],
        input=sql,
        capture_output=True,
        text=True,
    )
    if out.returncode:
        raise RuntimeError(out.stderr)
    return out.stdout.strip()


def lit(value):
    return "'" + value.replace("'", "''") + "'"


# No Elasticsearch takes part, the source only needs a UUID to name its slot.
CLUSTER_UUID = "t5-auth-no-elasticsearch"


def source(user, password, cid, ssl_enabled=False, ssl_ca="", host="127.0.0.1"):
    config = PostgreSQLDataSource.get_default_configuration()
    values = {
        "host": host,
        "port": PORT,
        "username": user,
        "password": password,
        "database": "t_auth",
        "schema": "public",
        "tables": "*",
        "fetch_size": 100,
        "retry_count": 1,
        "ssl_enabled": ssl_enabled,
        "ssl_ca": ssl_ca,
    }
    for k, v in values.items():
        config[k]["value"] = v
    s = PostgreSQLDataSource(DataSourceConfiguration(config))
    s.set_logger(logging.getLogger("quiet"))
    s.set_connector_id(cid)
    s.set_cluster_uuid(CLUSTER_UUID)
    s.set_selected_streams([{"name": "table:public.a", "sync_mode": "streaming"}])
    s.set_checkpoints({})
    return s


def short(e):
    text = f"{type(e).__name__}: {e}".replace("\n", " ")
    return text[:230]


async def attempt(label, user, password, expect=(True, True), **kwargs):
    """Tries both connections. `expect`: (reads work, replication works)."""
    cid = f"pgh-t-auth-{abs(hash((user, password))) % 100000}"
    name = object_name(cid, CLUSTER_UUID)
    psql(
        f"DROP PUBLICATION IF EXISTS {q(name)}; CREATE PUBLICATION {q(name)} FOR TABLE a",
        "t_auth",
    )
    s = source(user, password, cid, **kwargs)
    reads = replication = None
    try:
        await asyncio.wait_for(s.ping(), 20)
        reads = True
    except Exception as e:
        reads = short(e.__cause__ or e)
    try:
        connection = await asyncio.wait_for(
            s.postgresql_client.replication_connection(), 20
        )
        rows = await connection.query("IDENTIFY_SYSTEM")
        connection.close()
        replication = bool(rows)
    except Exception as e:
        replication = short(e)
    both = None
    if reads is True and replication is True:
        # The whole path: full sync in the snapshot of a new slot, then the stream.
        try:
            docs, checkpoints = 0, {}
            async for item in s.get_docs():
                if isinstance(item, Checkpoint):
                    checkpoints[item.stream] = item
                else:
                    docs += 1
            await s.close()
            s = source(user, password, cid, **kwargs)
            s.set_checkpoints(checkpoints)
            psql("UPDATE a SET v = md5(random()::text) WHERE k = 1", "t_auth")
            seen = 0
            generator = s.get_docs_streaming()

            async def _stream():
                nonlocal seen
                async for item in generator:
                    if not isinstance(item, Checkpoint):
                        seen += 1
                        return

            await asyncio.wait_for(_stream(), 20)
            await generator.aclose()
            both = docs == 10 and seen == 1
            # The server ends the backend of the closed stream a moment later, and a slot that is read is not dropped.
            for _ in range(20):
                try:
                    await s.release_streaming_resources()
                    break
                except SlotInUseError:
                    await asyncio.sleep(0.5)
            else:
                await s.release_streaming_resources()
        except Exception as e:
            both = short(e)
    try:
        await s.close()
    except Exception:
        pass
    psql(f"DROP PUBLICATION IF EXISTS {q(name)}", "t_auth")
    for slot in psql("SELECT slot_name FROM pg_replication_slots").split():
        psql(f"SELECT pg_drop_replication_slot('{slot}')")
    ok_reads = (reads is True) == expect[0]
    ok_replication = (replication is True) == expect[1]
    ok_both = both in (None, True) if all(expect) else True
    print(
        f"     {label}: reads={reads!r} replication={replication!r} full+stream={both!r}",
        flush=True,
    )
    check(
        ok_reads and ok_replication and ok_both,
        f"{label}: reads {'work' if expect[0] else 'fail'}, replication {'works' if expect[1] else 'fails'}",
    )
    return reads, replication, both


async def main():
    psql("DROP DATABASE IF EXISTS t_auth WITH (FORCE)")
    psql("CREATE DATABASE t_auth")
    psql(
        "CREATE TABLE a (k integer PRIMARY KEY, v text); INSERT INTO a SELECT g, 'x' FROM generate_series(1, 10) g",
        "t_auth",
    )

    def role(name, password, encryption="scram-sha-256"):
        psql(
            f"SET password_encryption = {lit(encryption)}; DROP ROLE IF EXISTS {q(name)}; CREATE ROLE {q(name)} LOGIN REPLICATION PASSWORD {lit(password)}; GRANT SELECT ON a TO {q(name)}",
            "t_auth",
        )

    section("Authentication methods")
    role("u_md5", "md5-secret", "md5")
    role("u_clear", "clear-secret")
    role("u_scram", "scram-secret")
    set_hba(
        [
            "host all u_md5 all md5",
            "host all u_clear all password",
            "host all all all scram-sha-256",
        ]
    )
    await attempt("md5", "u_md5", "md5-secret")
    await attempt("md5, wrong password", "u_md5", "nope", expect=(False, False))
    await attempt("cleartext (pg_hba password)", "u_clear", "clear-secret")
    await attempt("scram-sha-256", "u_scram", "scram-secret")
    await attempt(
        "scram-sha-256, wrong password", "u_scram", "nope", expect=(False, False)
    )
    await attempt(
        "scram-sha-256, empty password given", "u_scram", "", expect=(False, False)
    )

    section("Passwords")
    passwords = {
        "non-ASCII": "pässwörd-日本",
        "SASLprep maps Ⅷ to VIII (NFKC)": "pw-Ⅷ-ｆｕｌｌ",
        "non-breaking space and soft hyphen": "a\u00a0b\u00adc",
        "space, quotes, colon": "sp ace'q\"uote:colon",
        "at sign": "p@ss",
        "slash": "p/ss",
        "percent, question mark, hash": "p%25ss?x=1#frag",
        "percent alone": "100%",
        "backslash and braces": "b\\s{l}a$h",
        "prohibited by SASLprep (private use), server uses it as it is": "priv\ue000é",
        "right-to-left mixed with left-to-right and a mapped character": "Ⅷאa",
        "ASCII control character": "bell\x07x",
        "long (300 characters)": "long" * 75,
    }
    for index, (label, password) in enumerate(passwords.items()):
        role(f"u_pw{index}", password)
        await attempt(f"scram password: {label}", f"u_pw{index}", password)
    role("u_md5pw", "pässwörd-日本 @/:%", "md5")
    set_hba(
        [
            "host all u_md5 all md5",
            "host all u_md5pw all md5",
            "host all u_clear all password",
            "host all all all scram-sha-256",
        ]
    )
    await attempt("md5 with a non-ASCII password", "u_md5pw", "pässwörd-日本 @/:%")

    section("User names")
    for _index, name in enumerate(
        [
            "MixedCase",
            "with space",
            "üser-日本",
            "at@sign",
            "co:lon",
            "sl/ash",
            "per%cent",
            "qu'ote\"d",
        ]
    ):
        role(name, "name-secret")
        await attempt(f"user name {name!r}", name, "name-secret")
    role("md5 üser", "name-secret", "md5")
    set_hba(['host all "md5 üser" all md5', "host all all all scram-sha-256"])
    await attempt("md5 with user name 'md5 üser'", "md5 üser", "name-secret")

    section("TLS")
    set_hba(["hostssl all all all scram-sha-256", "hostnossl all all all reject"])
    await attempt(
        "server requires TLS, connector has SSL verification off (asyncpg encrypts without verifying)",
        "u_scram",
        "scram-secret",
    )
    await attempt(
        "TLS, certificate for 127.0.0.1",
        "u_scram",
        "scram-secret",
        ssl_enabled=True,
        ssl_ca=GOOD_CA,
    )
    await attempt(
        "TLS, host name localhost",
        "u_scram",
        "scram-secret",
        ssl_enabled=True,
        ssl_ca=GOOD_CA,
        host="localhost",
    )
    await attempt(
        "TLS, certificate of another authority",
        "u_scram",
        "scram-secret",
        expect=(False, False),
        ssl_enabled=True,
        ssl_ca=BAD_CA,
    )
    docker(
        "exec",
        C,
        "bash",
        "-c",
        "cd /var/lib/postgresql && cp -p bad.crt server.crt && cp -p bad.key server.key",
    )
    docker("exec", C, "psql", "-U", "postgres", "-Atc", "SELECT pg_reload_conf()")
    await asyncio.sleep(1)
    await attempt(
        "TLS, certificate is for other.example",
        "u_scram",
        "scram-secret",
        expect=(False, False),
        ssl_enabled=True,
        ssl_ca=BAD_CA,
    )
    docker(
        "exec",
        C,
        "bash",
        "-c",
        "cd /var/lib/postgresql && cp -p good.crt server.crt && cp -p good.key server.key",
    )
    docker("exec", C, "psql", "-U", "postgres", "-Atc", "ALTER SYSTEM SET ssl = off")
    docker("exec", C, "psql", "-U", "postgres", "-Atc", "SELECT pg_reload_conf()")
    set_hba(["host all all all scram-sha-256"])
    await asyncio.sleep(1)
    await attempt(
        "server without TLS, connector has SSL on",
        "u_scram",
        "scram-secret",
        expect=(False, False),
        ssl_enabled=True,
        ssl_ca=GOOD_CA,
    )
    docker("exec", C, "psql", "-U", "postgres", "-Atc", "ALTER SYSTEM SET ssl = on")
    docker("exec", C, "psql", "-U", "postgres", "-Atc", "SELECT pg_reload_conf()")

    section("Other methods")
    set_hba(["host all u_scram all trust", "host all all all scram-sha-256"])
    await attempt("trust", "u_scram", "ignored")
    set_hba(["host all u_scram all reject", "host all all all scram-sha-256"])
    await attempt("pg_hba reject", "u_scram", "scram-secret", expect=(False, False))
    psql("ALTER ROLE u_clear NOREPLICATION")
    set_hba(["host all all all scram-sha-256"])
    await attempt(
        "role without REPLICATION", "u_clear", "clear-secret", expect=(True, False)
    )
    psql("ALTER ROLE u_clear REPLICATION CONNECTION LIMIT 0")
    await attempt(
        "role with CONNECTION LIMIT 0 (PostgreSQL does not count replication connections)",
        "u_clear",
        "clear-secret",
        expect=(False, True),
    )
    psql("ALTER ROLE u_clear CONNECTION LIMIT -1 VALID UNTIL '2000-01-01'")
    await attempt(
        "password expired (VALID UNTIL)",
        "u_clear",
        "clear-secret",
        expect=(False, False),
    )

    print()
    if failures:
        print(f"FAILED: {len(failures)} checks")
        for failure in failures:
            print(f"  - {failure}")
        sys.exit(1)
    print("ALL CHECKS PASSED")


asyncio.run(main())
