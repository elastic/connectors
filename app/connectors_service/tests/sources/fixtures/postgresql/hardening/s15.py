#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 15, document ids: which connectors get deconflicted ids, tables whose released ids collide,
and the setting changed on a connector with data.

python s15.py [default] [collide] [schemas] [switch] [upgrade] [released]

`upgrade` and `released` need PGH_OLD_SERVICE_DIR: `app/connectors_service` of a checkout from before the setting, with its own `.venv`.
For `released` that is a checkout of the release.
"""

import asyncio
import os
import sys
import time

import asyncpg
import h
import shapes
from h import (
    CONN_PASSWORD,
    CONN_USER,
    PG_HOST,
    PG_PORT,
    SUFFIX,
    Connector,
    Service,
    check,
    dsn,
    es,
    fresh_database,
    log,
    run,
    section,
    wait_for,
)
from shapes import Shape

PARTS = sys.argv[1:] or ["default", "collide", "schemas", "switch"]
FIELD = "deconflicted_ids"
INT = "id integer NOT NULL"

# Pairs whose released ids can be equal, and names and keys with every character the ids encode.
COLLIDING = [
    *shapes.COLLISION,
    Shape(
        "orders",
        "year integer NOT NULL, id integer NOT NULL",
        ["year", "id"],
        [("2024", "5"), ("2024", "6"), ("2023", "5"), ("2024", "7"), ("2025", "1")],
    ),
    Shape("orders_2024", INT, ["id"], [("5",), ("6",), ("7",), ("8",), ("9",)]),
    Shape("50%_off", INT, ["id"], [("1",), ("2",), ("3",), ("4",), ("5",)]),
    Shape(
        "pair",
        "a text NOT NULL, b text NOT NULL",
        ["a", "b"],
        [
            ("'1_2'", "'3'"),
            ("'1'", "'2_3'"),
            ("'1,2'", "'3'"),
            ("'x%'", "'y'"),
            ("'p'", "'q_'"),
        ],
    ),
]
PLAIN = [
    Shape("emp_table", INT, ["id"], [("1",), ("2",), ("3",), ("4",), ("5",)]),
    Shape("emp_table_west", INT, ["id"], [("1",), ("2",), ("3",), ("4",), ("5",)]),
    Shape(
        "site",
        "area text NOT NULL, id integer NOT NULL",
        ["area", "id"],
        [("'north'", "1"), ("'a_b'", "2"), ("'c%'", "3"), ("'d,e'", "4"), ("'f'", "5")],
    ),
    Shape("plain", INT, ["id"], [("1",), ("2",), ("3",), ("4",), ("5",)]),
]


async def database(name, tables):
    admin = await fresh_database(name)
    owner = await asyncpg.create_pool(
        dsn(name, CONN_USER, CONN_PASSWORD), min_size=1, max_size=4
    )
    await owner.execute("CREATE SEQUENCE IF NOT EXISTS public.rid_seq")
    created = await shapes.create(owner, tables)
    return admin, owner, created


async def ids(connector):
    return {doc_id for doc_id, _, _ in await connector.index_docs([])}


async def configuration(connector):
    return (await connector.raw())["configuration"]


async def store(connector, source):
    """Writes the connector document as an earlier service or another client left it."""
    await es.index(
        index=".elastic-connectors", id=connector.cid, document=source, refresh=True
    )


async def prepared(connector):
    async def _field():
        return FIELD in await configuration(connector)

    await wait_for(f"{connector.cid}: the service to add the field", _field, 120)
    return (await configuration(connector))[FIELD]["value"]


async def default():
    section("Which connectors get deconflicted ids")
    db = "ids_default"
    admin, owner, created = await database(db, PLAIN[:1])
    names = ("new", "synced", "unsynced", "partial", "partial-on")
    connectors = {
        name: Connector(f"pgh-s15-{name}", db, fetch_size=3) for name in names
    }
    for connector in connectors.values():
        await connector.create()
    service = Service("s15-default", [f"pgh-s15-{name}" for name in names]).start()
    try:
        new = connectors["new"]
        await wait_for(
            "the configuration of the new connector",
            lambda: new._status(("needs_configuration",)),
            120,
        )
        populated = await configuration(new)
        check(
            populated[FIELD]["value"] is True,
            f"a connector created with an empty configuration gets {FIELD} true",
        )

        before = {name: dict(field) for name, field in populated.items()}
        del before[FIELD]
        for name, value in new.values.items():
            if name != FIELD:
                before[name]["value"] = value
        document = await new.raw()
        synced = document | {
            "configuration": before,
            "status": "connected",
            "last_synced": "2026-01-02T03:04:05+00:00",
            "last_sync_status": "completed",
            "last_indexed_document_count": 3,
        }
        unsynced = document | {"configuration": before, "status": "configured"}
        partial = document | {
            "configuration": {
                name: {"value": before[name]["value"]}
                for name in ("host", "port", "username", "password", "database")
            },
            "status": "created",
        }
        partial_on = partial | {
            "configuration": partial["configuration"] | {FIELD: {"value": True}}
        }
        for name, source in (
            ("synced", synced),
            ("unsynced", unsynced),
            ("partial", partial),
            ("partial-on", partial_on),
        ):
            await store(
                connectors[name],
                source
                | {
                    "name": connectors[name].cid,
                    "index_name": connectors[name].index,
                },
            )
        check(
            await prepared(connectors["synced"]) is False,
            f"a connector that synced before the field existed gets {FIELD} false",
        )
        check(
            await prepared(connectors["unsynced"]) is False,
            f"a connector that was configured before the field existed and never synced gets {FIELD} false",
        )
        check(
            await prepared(connectors["partial"]) is False,
            f"a connector created with a partial configuration without the field gets {FIELD} false",
        )

        async def _complete():
            return "label" in (await configuration(connectors["partial-on"]))[FIELD]

        await wait_for("the service to complete the partial configuration", _complete)
        check(
            (await configuration(connectors["partial-on"]))[FIELD]["value"] is True,
            f"a connector created with a partial configuration that has {FIELD} true keeps it",
        )

        table = created[0].table()
        existing = connectors["synced"]
        await wait_for(
            "the synced connector to connect",
            lambda: existing._status(("connected",)),
            120,
        )
        await existing.sync("full")
        await existing.expect_clean(admin, [table], "existing connector, released ids")
        check(
            await ids(existing)
            == {f"{db}_public_emp_table_{key}" for key in (1, 2, 3)},
            "the existing connector wrote the released ids",
        )

        del new.values[FIELD]
        await new.configure()
        new.values[FIELD] = True
        await new.sync("full")
        await new.expect_clean(admin, [table], "new connector, deconflicted ids")
        check(
            await ids(new)
            == {f"ids%5Fdefault_public_emp%5Ftable_{key}" for key in (1, 2, 3)},
            "the new connector wrote deconflicted ids",
        )
    finally:
        service.stop()
        await owner.close()
        await admin.close()


async def collide():
    section("Tables whose released ids collide")
    db = "ids_on"
    admin, owner, created = await database(db, COLLIDING)
    tables = [shape.table() for shape in created]
    on = Connector("pgh-s15-on", db, fetch_size=3, deconflicted_ids=True)
    off = Connector("pgh-s15-off", db, fetch_size=3)
    await on.create()
    await off.create()
    service = Service("s15-collide", ["pgh-s15-on", "pgh-s15-off"]).start()
    try:
        await off.configure()
        for job_type in ("full", "incremental"):
            doc = await off.sync(job_type, expect="error")
            check(
                "DocumentIdCollisionError" in str(doc.get("error")),
                f"released ids: the {job_type} sync is refused: {str(doc.get('error'))[:200]}",
            )
        check(not await ids(off), "released ids: nothing was indexed")

        await on.configure()
        await on.sync("full")
        await on.expect_clean(admin, tables, "deconflicted ids, full sync")
        check(
            {
                "ids%5Fon_public_user_role_5",
                "ids%5Fon_public_user%5Frole_5",
                "ids%5Fon_public_orders_2024_5",
                "ids%5Fon_public_orders%5F2024_5",
                "ids%5Fon_public_50%25%5Foff_1",
                "ids%5Fon_public_pair_1%5F2_3",
                "ids%5Fon_public_pair_1_2%5F3",
                "ids%5Fon_public_pair_1%2C2_3",
            }
            <= await ids(on),
            "rows whose released ids are equal have their own documents",
        )
        await shapes.mutate(owner, created)
        await on.sync("full")
        await on.expect_clean(admin, tables, "full sync after changes")

        await on.reconfigure(cursor_column="u", cursor_overlap=0)
        await asyncio.sleep(3)
        await on.sync("full")
        for round_ in (1, 2):
            await shapes.mutate(owner, created, deletes=False, key_updates=False)
            await on.sync("incremental")
            await on.expect_clean(admin, tables, f"incremental sync {round_}")
        await on.reconfigure(cursor_column="")

        async def _catalog():
            return ((await on.raw()).get("catalog") or {}).get("streams")

        await wait_for("catalog", _catalog, 400)
        await on.select({shape.name: "streaming" for shape in created})
        await on.sync("full")
        await on.expect_clean(admin, tables, "full sync that prepares streaming")
        await on.start_streaming()
        for round_ in range(1, 5):
            await shapes.mutate(owner, created)
            await on.expect_clean(
                admin, tables, f"streaming, round {round_} of changes", timeout=60
            )
        jobs = await on.jobs("streaming")
        check(
            len(jobs) == 1 and jobs[0]["status"] == "in_progress",
            f"one streaming job ran throughout ({[(j['status'], str(j.get('error'))[:200]) for j in jobs]})",
        )
        await on.stop_streaming()
        await on.sync("full")
        await on.expect_clean(admin, tables, "full sync after streaming")

        await off.select({"user": "streaming", "user_role": "streaming"})
        doc = await off.sync("full", expect="error")
        check(
            "DocumentIdCollisionError" in str(doc.get("error")),
            "released ids: the full sync of streamed tables is refused",
        )
    finally:
        service.stop()
        await owner.close()
        await admin.close()


async def schemas():
    section("Schemas and tables whose names join to the same text")
    db = "ids_schemas"
    admin, owner, _ = await database(db, [])
    await owner.execute('CREATE SCHEMA "a"; CREATE SCHEMA "a_b"')
    keys = [("1",), ("2",), ("3",), ("4",), ("5",)]
    created = await shapes.create(
        owner,
        [
            Shape("b_c", INT, ["id"], keys, schema="a"),
            Shape("c", INT, ["id"], keys, schema="a_b"),
        ],
    )
    connectors = {
        (value, shape.schema): Connector(
            f"pgh-s15-{'on' if value else 'off'}-{shape.schema.replace('_', '')}",
            db,
            schema=shape.schema,
            fetch_size=3,
            deconflicted_ids=value,
        )
        for value in (False, True)
        for shape in created
    }
    for connector in connectors.values():
        await connector.create()
    service = Service(
        "s15-schemas", [c.cid.removesuffix(SUFFIX) for c in connectors.values()]
    ).start()
    try:
        written = {}
        for (value, schema), connector in connectors.items():
            await connector.configure()
            await connector.sync("full")
            shape = next(shape for shape in created if shape.schema == schema)
            await connector.expect_clean(
                admin, [shape.table()], f"schema {schema}, {FIELD} {value}"
            )
            written[value, schema] = await ids(connector)
        check(
            written[False, "a"]
            == written[False, "a_b"]
            == {f"ids_schemas_a_b_c_{key}" for key in (1, 2, 3)},
            "released ids: table b_c of schema a and table c of schema a_b get the same ids",
        )
        check(
            written[True, "a"] == {f"ids%5Fschemas_a_b%5Fc_{key}" for key in (1, 2, 3)}
            and written[True, "a_b"]
            == {f"ids%5Fschemas_a%5Fb_c_{key}" for key in (1, 2, 3)},
            "deconflicted ids: the two tables get different ids",
        )
    finally:
        service.stop()
        await owner.close()
        await admin.close()


async def switch_to(connector, admin, owner, created, value, incremental):
    """Changes the setting while a streaming job runs and rows change, then repairs the index with a full sync."""
    tables = [shape.table() for shape in created]
    streamed = [shape for shape in created if shape.name.startswith("emp")]
    label = f"{FIELD} {'on' if value else 'off'}"
    prefix = {True: "ids%5Fsw_public_", False: "ids_sw_public_"}
    before = await ids(connector)

    await shapes.mutate(owner, streamed)
    changed_at = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime())
    await connector.reconfigure(**{FIELD: value})
    await shapes.mutate(owner, streamed)

    async def _waits_for_full_sync():
        job = await connector.streaming_job() or {}
        events = [
            event
            for event in job.get("events") or []
            if event["at"] >= changed_at and f"{FIELD} changed" in event["reason"]
        ]
        pending = all(
            stream.get("snapshot") == "pending"
            for stream in (job.get("streams") or {}).values()
        )
        if events and job.get("position") is None and pending:
            return job["status"], events[-1]["reason"]
        return None

    status, reason = await wait_for(
        "the streaming job to give up its position", _waits_for_full_sync, 180
    )
    check(
        status == "suspended",
        f"{label}: the streaming job gave up its position and waits for a full sync as {status}: {reason[:200]}",
    )
    positions = await connector.positions()
    check(
        all(positions[shape.table().stream]["state"] is None for shape in streamed),
        f"{label}: the streamed tables have no position anymore",
    )
    doc = await connector.sync("incremental", expect="error")
    check(
        "Run a full sync." in str(doc.get("error")),
        f"{label}: the incremental sync fails: {str(doc.get('error'))[:260]}",
    )
    await shapes.mutate(owner, created, deletes=False, key_updates=False)
    await asyncio.sleep(20)
    now = await ids(connector)
    check(
        all(doc_id.startswith(prefix[not value]) for doc_id in now),
        f"{label}: no sync wrote an id of the new scheme before the full sync ({len(now)} documents, {len(before)} before the change)",
    )

    await connector.sync("full")
    await connector.expect_clean(admin, tables, f"{label}: full sync")
    now = await ids(connector)
    rows = sum(
        [await admin.fetchval(f"SELECT count(*) FROM {t.sql()}") for t in tables]
    )
    check(
        all(doc_id.startswith(prefix[value]) for doc_id in now) and len(now) == rows,
        f"{label}: {len(now)} documents for {rows} rows, none with an id of the old scheme",
    )

    await connector.wait_streaming()
    for round_ in (1, 2, 3):
        await shapes.mutate(owner, streamed)
        await connector.expect_clean(
            admin,
            tables,
            f"{label}: streaming, round {round_} of changes",
            timeout=90,
        )
    await shapes.mutate(owner, incremental, deletes=False, key_updates=False)
    await connector.sync("incremental")
    await connector.expect_clean(admin, tables, f"{label}: incremental sync")
    now = await ids(connector)
    check(
        all(doc_id.startswith(prefix[value]) for doc_id in now),
        f"{label}: streaming and incremental syncs wrote ids of one scheme ({len(now)} documents)",
    )


async def switch():
    section("The setting changed on a connector with data")
    db = "ids_sw"
    admin, owner, created = await database(db, PLAIN)
    tables = [shape.table() for shape in created]
    connector = Connector(
        "pgh-s15-sw", db, fetch_size=3, cursor_column="u", cursor_overlap=0
    )
    await connector.create()
    service = Service("s15-switch", ["pgh-s15-sw"]).start()
    try:
        await connector.configure()

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        await wait_for("catalog", _catalog, 400)
        await connector.select(
            {
                "emp_table": "streaming",
                "emp_table_west": "streaming",
                "site": ("incremental", "u"),
                "plain": "full",
            }
        )
        await connector.sync("full")
        await connector.expect_clean(admin, tables, "released ids, full sync")
        await connector.start_streaming()
        streamed = [shape for shape in created if shape.name.startswith("emp")]
        incremental = [shape for shape in created if shape.name == "site"]
        await shapes.mutate(owner, streamed)
        await connector.expect_clean(
            admin, tables, "released ids, streaming", timeout=60
        )

        await switch_to(connector, admin, owner, created, True, incremental)
        await switch_to(connector, admin, owner, created, False, incremental)

        await connector.stop_streaming()
        await connector.sync("full")
        await connector.expect_clean(admin, tables, "full sync at the end")
        log(f"connector at {PG_HOST}:{PG_PORT}, suffix '{SUFFIX}'")
    finally:
        service.stop()
        await owner.close()
        await admin.close()


async def upgrade():
    section("A connector with data when the service gets the setting")
    db = "ids_up"
    admin, owner, created = await database(db, PLAIN)
    tables = [shape.table() for shape in created]
    streamed = [shape for shape in created if shape.name.startswith("emp")]
    incremental = [shape for shape in created if shape.name == "site"]
    connector = Connector(
        "pgh-s15-up", db, fetch_size=3, cursor_column="u", cursor_overlap=0
    )
    del connector.values[FIELD]
    await connector.create()
    new_service_dir = h.SERVICE_DIR
    h.SERVICE_DIR = os.environ["PGH_OLD_SERVICE_DIR"]
    service = Service("s15-upgrade-old", ["pgh-s15-up"]).start()
    h.SERVICE_DIR = new_service_dir
    try:
        await connector.configure()
        connector.values[FIELD] = False
        check(
            FIELD not in await configuration(connector),
            "the service from before the setting stores no such field",
        )

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        await wait_for("catalog", _catalog, 400)
        await connector.select(
            {
                "emp_table": "streaming",
                "emp_table_west": "streaming",
                "site": ("incremental", "u"),
                "plain": "full",
            }
        )
        await connector.sync("full")
        await connector.start_streaming()
        await shapes.mutate(owner, streamed)
        await connector.expect_clean(admin, tables, "before the upgrade", timeout=60)
        positions = await connector.positions()
        service.stop()

        await shapes.mutate(owner, streamed)
        service = Service("s15-upgrade-new", ["pgh-s15-up"]).start()
        check(
            await prepared(connector) is False,
            f"the service with the setting adds {FIELD} false to the connector",
        )
        await connector.wait_streaming()
        await connector.expect_clean(
            admin,
            tables,
            "streaming continues after the upgrade with the changes made meanwhile",
            timeout=90,
        )
        failed = await connector.jobs("streaming", ("error",))
        now = await connector.positions()
        check(
            not failed
            and all(
                now[shape.table().stream]["state"]["slot"]
                == positions[shape.table().stream]["state"]["slot"]
                for shape in streamed
            ),
            f"no streaming job failed and the stream kept its replication slot ({[str(job.get('error'))[:200] for job in failed]})",
        )
        await shapes.mutate(owner, incremental, deletes=False, key_updates=False)
        await connector.sync("incremental")
        await connector.expect_clean(
            admin, tables, "incremental sync after the upgrade, without a full sync"
        )
        await shapes.mutate(owner, created, deletes=False, key_updates=False)
        doc = await connector.sync("full")
        await connector.expect_clean(admin, tables, "full sync after the upgrade")
        after = await ids(connector)
        check(
            all(doc_id.startswith("ids_up_public_") for doc_id in after)
            and doc["deleted_document_count"] == 0,
            f"every document kept its id: {len(after)} documents, {doc['deleted_document_count']} deleted by the full sync",
        )
        await connector.stop_streaming()
    finally:
        service.stop()
        await owner.close()
        await admin.close()


SCHEMA = "sales_eu"
LONG_KEY = "k" * 480


def released_key(name, type_, *keys):
    spare = [keys[-1], keys[-1]]
    return Shape(
        name,
        f"id {type_} NOT NULL",
        ["id"],
        [(key,) for key in (*keys, *spare)],
        schema=SCHEMA,
    )


# One table per key type, and names and values with what the released ids do not encode.
# No interval: the released service fails the sync of a table that has one.
RELEASED = [
    released_key("emp_table", "bigint", "0", "1", "-42", "9223372036854775807"),
    released_key(
        "text",
        "text",
        "''",
        "'1'",
        "'ABC-123'",
        "'a_b'",
        "'_'",
        "'a__b_'",
        "'100%'",
        "'%5F'",
        "'%null'",
        "'None'",
        "'a,b'",
        "'a b/c:d#e&f=g'",
        "'éß漢🙂'",
        # With `ids_rel_sales_eu_text_` in front these are 511, 512 and 513 bytes long.
        f"'{LONG_KEY}{'k' * 9}'",
        f"'{LONG_KEY}{'k' * 8}é'",
        f"'{LONG_KEY}{'k' * 9}é'",
    ),
    released_key("decimal", "numeric", "10.50", "-0.001", "1E+3", "7"),
    released_key("float", "double precision", "1.5", "-0.25", "1e20", "3"),
    released_key("bool", "boolean", "false", "true"),
    released_key("date", "date", "'2024-02-29'", "'0001-01-01'"),
    released_key(
        "timestamp",
        "timestamp",
        "'2024-02-29 12:30:15'",
        "'2024-02-29 12:30:15.25'",
    ),
    released_key(
        "timestamp_tz",
        "timestamptz",
        "'2024-02-29 12:30:15+00'",
        "'2024-02-29 12:30:15.25+02'",
    ),
    released_key("time", "time", "'12:30:15'", "'23:59:59.999999'"),
    released_key(
        "uuid",
        "uuid",
        "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
        "'00000000-0000-0000-0000-000000000000'",
    ),
    released_key("bytes", "bytea", "''", "'\\x00ff'", "'a_b'"),
    Shape(
        "order_items",
        "zone text NOT NULL, id integer NOT NULL",
        ["zone", "id"],
        [("'eu'", "7"), ("'eu_west'", "7"), ("''", "5"), ("'x'", "1"), ("'x'", "1")],
        schema=SCHEMA,
    ),
    Shape(
        "pair",
        "b text NOT NULL, a text NOT NULL",
        ["b", "a"],
        [
            ("'a_b'", "'c'"),
            ("'a'", "'b_c'"),
            ("'1,2'", "'3'"),
            ("'x%'", "'y'"),
            ("''", "''"),
            ("'z'", "'z'"),
            ("'z'", "'z'"),
        ],
        schema=SCHEMA,
    ),
    Shape(
        "wide",
        "region text NOT NULL, year integer NOT NULL, month integer NOT NULL",
        ["region", "year", "month"],
        [
            ("'eu'", "2024", "12"),
            ("'us_east'", "2024", "1"),
            ("'x'", "1", "1"),
            ("'x'", "1", "1"),
        ],
        schema=SCHEMA,
    ),
    Shape(
        "orders",
        "year integer NOT NULL, id integer NOT NULL",
        ["year", "id"],
        [("2024", "5"), ("2023", "5"), ("1", "1"), ("1", "1")],
        schema=SCHEMA,
    ),
]
RELEASED_RULES = [
    {"tables": ["emp_table"], "query": f'SELECT * FROM "{SCHEMA}"."emp_table"'},
    {
        "tables": ["orders", "order_items"],
        "query": "SELECT * FROM (VALUES (1, 42, 'a'), (NULL, 1, 'b'), (1, NULL, 'c'), (NULL::int, NULL::int, 'd')) AS t (order_id, item_id, name)",
        "id_columns": ["order_id", "item_id"],
    },
    {
        "tables": ["pair"],
        "query": "SELECT * FROM (VALUES ('eu_west', '7'), ('eu', 'west_7'), ('', NULL)) AS t (zone, id)",
        "id_columns": ["zone", "id"],
    },
]


async def released():
    section("A connector synced by the released service, then by this one")
    db = "ids_rel"
    admin = await fresh_database(db)
    owner = await asyncpg.create_pool(
        dsn(db, CONN_USER, CONN_PASSWORD), min_size=1, max_size=4
    )
    await owner.execute(
        f'CREATE SEQUENCE IF NOT EXISTS public.rid_seq; CREATE SCHEMA "{SCHEMA}"'
    )
    created = await shapes.create(owner, RELEASED)
    tables = [shape.table() for shape in created]
    rows = sum(
        [await admin.fetchval(f"SELECT count(*) FROM {t.sql()}") for t in tables]
    )
    connector = Connector("pgh-s15-rel", db, schema=SCHEMA, fetch_size=3)
    queries = Connector("pgh-s15-relq", db, schema=SCHEMA, fetch_size=3)
    cids = ["pgh-s15-rel", "pgh-s15-relq"]
    for each in (connector, queries):
        del each.values[FIELD]
        await each.create()
    new_service_dir = h.SERVICE_DIR
    h.SERVICE_DIR = os.environ["PGH_OLD_SERVICE_DIR"]
    service = Service("s15-released-old", cids).start()
    h.SERVICE_DIR = new_service_dir
    try:
        await connector.configure()
        await queries.configure()
        await queries.set_rules(advanced=RELEASED_RULES)
        await connector.sync("full")
        await queries.sync("full")
        before = await ids(connector)
        before_queries = await ids(queries)
        # Two rows of `pair` share an id in the release.
        check(
            len(before) == rows - 1,
            f"the released service wrote {len(before)} documents for {rows} rows of {len(tables)} tables",
        )
        check(
            len(before_queries) == 9,
            f"the released service wrote {len(before_queries)} documents for the 3 queries: {sorted(before_queries)}",
        )
        hashed = [doc_id for doc_id in before if "_" not in doc_id]
        check(
            len(hashed) == 1,
            f"one id of more than 512 bytes was hashed by the framework: {hashed}",
        )
        service.stop()

        service = Service("s15-released-new", cids).start()
        for each in (connector, queries):
            check(
                await prepared(each) is False,
                f"{each.cid}: the service with the setting adds {FIELD} false",
            )
            each.values[FIELD] = False
        doc = await connector.sync("full")
        after = await ids(connector)
        check(
            after == before and doc["deleted_document_count"] == 0,
            f"tables, setting off: {len(before - after)} ids gone, {len(after - before)} new, {doc['deleted_document_count']} documents deleted",
        )
        doc = await queries.sync("full")
        after_queries = await ids(queries)
        check(
            after_queries == before_queries and doc["deleted_document_count"] == 0,
            f"queries, setting off: {len(before_queries - after_queries)} ids gone, {len(after_queries - before_queries)} new, {doc['deleted_document_count']} documents deleted",
        )
        warned = service.grep("get the same document id for some key values")
        check(
            len(warned) == 1 and "table 'pair'" in warned[0],
            f"one warning names the table whose rows share an id: {[line[-330:] for line in warned]}",
        )

        async def _catalog():
            return ((await connector.raw()).get("catalog") or {}).get("streams")

        await wait_for("catalog", _catalog, 400)
        await connector.reconfigure(cursor_column="u", cursor_overlap=0)
        await connector.select({shape.name: ("incremental", "u") for shape in created})
        await asyncio.sleep(3)
        await connector.sync("full")
        for shape in created:
            await owner.execute(
                f"UPDATE {shape.sql()} SET v = 'incremental', u = clock_timestamp()"
            )
        doc = await connector.sync("incremental")
        check(
            await ids(connector) == before
            and doc["indexed_document_count"] >= rows - 1,
            f"incremental sync, setting off: the same {len(before)} ids after every row changed ({doc['indexed_document_count']} indexed)",
        )

        await connector.select({shape.name: "streaming" for shape in created})
        await connector.sync("full")
        await connector.start_streaming()
        for shape in created:
            await owner.execute(f"UPDATE {shape.sql()} SET v = 'streamed'")

        fields = ["table", *[t.field("v") for t in tables]]

        async def _all_streamed():
            docs = await connector.index_docs(fields)
            return all(
                source.get(f"{SCHEMA}_{source['table']}_v") == "streamed"
                for _, _, source in docs
            )

        await wait_for("every document to have the streamed change", _all_streamed, 120)
        check(
            await ids(connector) == before,
            f"streaming, setting off: updates of every row went to the same {len(before)} ids",
        )
        deletable = [shape for shape in created if shape.name != "pair"]
        for shape in deletable:
            await owner.execute(
                f"DELETE FROM {shape.sql()} WHERE rid = (SELECT max(rid) FROM {shape.sql()})"
            )

        async def _deleted():
            return len(await ids(connector)) == len(before) - len(deletable)

        await wait_for("the documents of the deleted rows to be gone", _deleted, 120)
        left = await ids(connector)
        check(
            left < before,
            f"streaming, setting off: deletes removed {len(before - left)} documents, one per deleted row, and added none",
        )
        await connector.stop_streaming()

        await connector.reconfigure(**{FIELD: True})
        await asyncio.sleep(3)
        doc = await connector.sync("full")
        await connector.expect_clean(admin, tables, "setting on: full sync")
        now = await ids(connector)
        rows = sum(
            [await admin.fetchval(f"SELECT count(*) FROM {t.sql()}") for t in tables]
        )
        check(
            len(now) == rows
            and doc["deleted_document_count"] == len(left)
            and not now & left,
            f"setting on: {len(now)} documents for {rows} rows, {doc['deleted_document_count']} documents with released ids deleted",
        )
    finally:
        service.stop()
        await owner.close()
        await admin.close()


async def main():
    for part in PARTS:
        await {
            "default": default,
            "collide": collide,
            "schemas": schemas,
            "switch": switch,
            "upgrade": upgrade,
            "released": released,
        }[part]()


asyncio.run(run(main))
