#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Which column values can the connector read and serialize? One table per value, in process."""

import asyncio
import json
import logging

from connectors_sdk.source import Checkpoint, DataSourceConfiguration
from elasticsearch.serializer import JsonSerializer
from h import PG_PORT, fresh_database

from connectors.sources.postgresql import PostgreSQLDataSource

VALUES = [
    ("interval", "'1 day 02:03:04'"),
    ("interval", "'-00:00:01'"),
    ("interval", "'1 year 2 mons'"),
    ("interval", "'178000000 years'"),
    ("int4range", "'[1,5)'"),
    ("int4range", "'empty'"),
    ("numrange", "'(,10.5]'"),
    ("tstzrange", "'[2024-01-01,2024-01-02)'"),
    ("daterange", "'[2024-01-01,)'"),
    ("int4multirange", "'{[1,5),[7,9)}'"),
    ("double precision", "'NaN'"),
    ("double precision", "'Infinity'"),
    ("real", "'-Infinity'"),
    ("numeric", "'NaN'"),
    ("numeric", "'Infinity'"),
    ("numeric", "12345678901234567890.123456789"),
    ("numeric", "1e-30"),
    ("time", "'24:00:00'"),
    ("timetz", "'24:00:00+00'"),
    ("timetz", "'12:00:00+02'"),
    ("date", "'0044-03-15 BC'"),
    ("date", "'infinity'"),
    ("date", "'10000-01-01'"),
    ("date", "'5874897-12-31'"),
    ("timestamp", "'0044-03-15 12:00:00 BC'"),
    ("timestamp", "'infinity'"),
    ("timestamp", "'294276-12-31 23:59:59'"),
    ("timestamptz", "'-infinity'"),
    ("timestamptz", "'0001-01-01 00:00:00+14'"),
    ("timestamptz", "'9999-12-31 23:59:59-12'"),
    ("jsonb", '\'{"a": [1, {"b": null}], "c": "x"}\''),
    ("json", "'[1,2]'"),
    ("jsonb", "'\"just a string\"'"),
    ("jsonb", "'12'"),
    ("hstore", "'a=>1, b=>NULL'"),
    ("xml", "'<a b=\"1\">x</a>'"),
    ("tsvector", "'fat:1 cat:2'"),
    ("tsquery", "'fat & cat'"),
    ("money", "'-12.50'"),
    ("bit(4)", "B'1010'"),
    ("varbit", "B'10'"),
    ("bytea", "'\\xfffe00'"),
    ("bytea", "'\\x68656c6c6f'"),
    ("uuid", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"),
    ("inet", "'10.0.0.1/8'"),
    ("cidr", "'10.0.0.0/8'"),
    ("macaddr", "'08:00:2b:01:02:03'"),
    ("macaddr8", "'08:00:2b:01:02:03:04:05'"),
    ("point", "'(1,2)'"),
    ("line", "'{1,2,3}'"),
    ("lseg", "'[(0,0),(1,1)]'"),
    ("box", "'((0,0),(1,1))'"),
    ("path", "'[(0,0),(1,1)]'"),
    ("polygon", "'((0,0),(1,1),(1,0))'"),
    ("circle", "'<(0,0),1>'"),
    ("integer[]", "'{1,NULL,3}'"),
    ("text[]", "'{{a,b},{c,d}}'"),
    ("interval[]", "'{1 day}'"),
    ("int4range[]", "'{\"[1,2)\"}'"),
    ("numeric[]", "'{NaN,1.5}'"),
    ("timestamptz[]", "'{2024-01-01 00:00:00+00}'"),
    ("mood", "'happy'"),
    ("mood[]", "'{happy,sad}'"),
    ("posint", "5"),
    ("pair", "ROW(1,'x')"),
    ("pair[]", "ARRAY[ROW(1,'x')::pair]"),
    ("nested", "ROW(ROW(1,'x'), '1 day')"),
    ("citext", "'MiXed'"),
    ("pg_lsn", "'1/2'"),
    ("oid", "5"),
    ("regclass", "'pg_class'"),
    ("xid", "'5'"),
    ("tid", "'(1,2)'"),
    ('"char"', "'a'"),
    ("name", "'n'"),
    ("char(5)", "'ab'"),
    ("boolean", "true"),
    ("bigint", "9223372036854775807"),
    ("smallint", "-1"),
    ("text", "E'nul-free \\u00e9 \\U0001F389'"),
    ("text", "repeat('x', 3000000)"),
    (
        "jsonb",
        "(SELECT jsonb_object_agg('k' || g, repeat('v', 100)) FROM generate_series(1, 20000) g)",
    ),
    ("pg_snapshot", "'10:20:10,14,15'"),
    ("txid_snapshot", "'10:20:10,14,15'"),
    ("jsonpath", "'$.a'"),
    ("refcursor", "'c'"),
    ("aclitem", "'pghc=r/postgres'"),
    ("int8range", "'[1,)'"),
    ("gtsvector", None),
    ("pg_node_tree", None),
]


async def main():
    admin = await fresh_database("probe_types")
    await admin.execute(
        "CREATE EXTENSION citext; CREATE EXTENSION hstore; CREATE TYPE mood AS ENUM ('sad','happy'); CREATE DOMAIN posint AS integer CHECK (VALUE > 0); CREATE TYPE pair AS (a integer, b text); CREATE TYPE nested AS (p pair, i interval)"
    )
    names = []
    for index, (type_, value) in enumerate(VALUES):
        if value is None:
            continue
        name = f"t{index:02d}"
        try:
            await admin.execute(
                f"CREATE TABLE {name} (id integer PRIMARY KEY, c {type_}); INSERT INTO {name} VALUES (1, {value}), (2, NULL)"
            )
            names.append((name, type_, value))
        except Exception as e:
            print(f"SKIP {type_} {value[:40]}: {e}")
    serializer = JsonSerializer()
    bad = 0
    for name, type_, value in names:
        config = PostgreSQLDataSource.get_default_configuration()
        for k, v in {
            "host": "127.0.0.1",
            "port": PG_PORT,
            "username": "postgres",
            "password": "changeme",
            "database": "probe_types",
            "schema": "public",
            "tables": name,
            "fetch_size": 50,
            "retry_count": 1,
            "ssl_enabled": False,
            "ssl_ca": "",
        }.items():
            config[k]["value"] = v
        s = PostgreSQLDataSource(DataSourceConfiguration(config))
        s.set_logger(logging.getLogger("quiet"))
        s.set_checkpoints({})
        try:
            out = None
            async for item in s.get_docs():
                if isinstance(item, Checkpoint):
                    continue
                doc = item[0]
                data = serializer.dumps(doc)
                json.loads(
                    data,
                    parse_constant=lambda c: (_ for _ in ()).throw(
                        ValueError(f"JSON contains {c}")
                    ),
                )
                if doc["public_%s_id" % name] == 1:
                    out = doc["public_%s_c" % name]
            shown = repr(out)
            print(f"ok   {type_:18} {value[:34]:36} -> {shown[:90]}")
        except Exception as e:
            bad += 1
            print(
                f"FAIL {type_:18} {value[:34]:36} -> {type(e).__name__}: {str(e)[:110]}"
            )
        finally:
            await s.close()
    print(f"{bad} of {len(names)} values fail")
    await admin.close()


logging.getLogger("quiet").setLevel(logging.CRITICAL)
asyncio.run(main())
