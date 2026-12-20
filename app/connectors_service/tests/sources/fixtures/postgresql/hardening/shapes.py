#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Table shapes for the data-shape scenarios: key types, composite keys, replica identities, names."""

from dataclasses import dataclass, field

from h import Table, q

LONG = "x" * 300


@dataclass
class Shape:
    name: str
    columns: str  # DDL of the key columns
    key: list
    keys: list  # tuples of SQL literals; the last two are spare (one inserted later, one used for a key update)
    after: str = ""  # DDL after CREATE TABLE, {t} is the table
    schema: str = "public"
    streamable: bool = True
    synced: bool = True
    spare: int = 2
    extra_columns: str = ""
    # (rid-preserving) statements run with the other mutations, {t} is the table
    mutations: list = field(default_factory=list)

    def table(self):
        return Table(
            self.name, self.key, self.schema, where=None if self.synced else "false"
        )

    def sql(self):
        return f"{q(self.schema)}.{q(self.name)}"

    def ddl(self):
        pk = f", PRIMARY KEY ({', '.join(q(k) for k in self.key)})" if self.key else ""
        extra = f", {self.extra_columns}" if self.extra_columns else ""
        return (
            f"CREATE TABLE {self.sql()} ({self.columns}, rid bigint NOT NULL DEFAULT nextval('public.rid_seq'), v text, "
            f"u timestamptz NOT NULL DEFAULT clock_timestamp(){extra}{pk})"
        )

    def insert(self, key):
        return f"INSERT INTO {self.sql()} ({', '.join(q(k) for k in self.columns_names())}, v) VALUES ({', '.join(key)}, md5(random()::text))"

    def columns_names(self):
        return self._names

    def __post_init__(self):
        self._names = self.key if self.key else ["a"]

    def where(self, key):
        return " AND ".join(
            f"{q(k)} = {value}" for k, value in zip(self.key, key, strict=True)
        )


def one(name, type_, values, **kwargs):
    return Shape(name, f"k {type_} NOT NULL", ["k"], [(v,) for v in values], **kwargs)


KEY_TYPES = [
    one("k_int", "integer", ["1", "2", "-2147483648", "2147483647", "0", "77", "78"]),
    one("k_smallint", "smallint", ["1", "-32768", "32767", "5", "6"]),
    one(
        "k_bigint",
        "bigint",
        [
            "9223372036854775807",
            "-9223372036854775808",
            "0",
            "-1",
            "42",
            "4611686018427387904",
            "43",
        ],
    ),
    one(
        "k_uuid",
        "uuid",
        [
            "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
            "'00000000-0000-0000-0000-000000000000'",
            "'ffffffff-ffff-ffff-ffff-ffffffffffff'",
            "gen_random_uuid()",
            "gen_random_uuid()",
            "'11111111-1111-1111-1111-111111111111'",
            "'22222222-2222-2222-2222-222222222222'",
        ],
    ),
    one(
        "k_numeric",
        "numeric",
        [
            "5",
            "6",
            "1.0",
            "1.50",
            "-0.001",
            "1e3",
            "12345678901234567890.123456789",
            "'NaN'",
            "0",
            "0.000000000000000000001",
            "100",
            "50000",
            "2.00",
            "7",
        ],
        mutations=[
            (
                "UPDATE {t} SET k = 1.00, v = 'rescaled', u = clock_timestamp() WHERE k = 1",
                "UPDATE {t} SET k = 1.0, v = 'scaled back', u = clock_timestamp() WHERE k = 1",
            ),
            (
                "UPDATE {t} SET k = 1e2, v = 'exp', u = clock_timestamp() WHERE k = 100",
                "UPDATE {t} SET k = 100.000, v = 'exp back', u = clock_timestamp() WHERE k = 100",
            ),
        ],
    ),
    one(
        "k_numeric_scale",
        "numeric(20,2)",
        ["1", "1.5", "-0.01", "12345678901234567.89", "50000", "3", "4"],
    ),
    one(
        "k_text",
        "text",
        [
            "'_'",
            "'%'",
            "'a_b'",
            "'a%b'",
            "''",
            "'é漢字🎉'",
            "'quo''te\"d'",
            "E'line\\nbreak'",
            "' lead'",
            "'trail '",
            "'NULL'",
            "'%null'",
            "'%5F'",
            "'a,b'",
            "'{a,b}'",
            "E'back\\\\slash'",
            "E'tab\\there'",
            f"'{LONG}'",
            "'spare1'",
            "'spare_2%'",
        ],
    ),
    one(
        "k_text_c",
        'text COLLATE "C"',
        ["'a'", "'B'", "'_'", "'Z'", "'é'", "'aa'", "'b'"],
    ),
    one("k_varchar", "varchar(10)", ["'abc'", "'  pad '", "''", "'x'", "'y'"]),
    one("k_char", "char(5)", ["'ab'", "'abcde'", "''", "'a b'", "'zz'", "'yy'"]),
    one(
        "k_timestamptz",
        "timestamptz",
        [
            "'2024-01-01 00:00:00+00'",
            "'2024-06-30 23:59:59.123456+02'",
            "'0099-01-01 00:00:00+00'",
            "'2024-03-31 02:30:00 Europe/Amsterdam'",
            "'infinity'",
            "'-infinity'",
            "'1970-01-01 00:00:00+00'",
            "'2030-01-01 00:00:00+00'",
            "'2031-01-01 00:00:00.5+00'",
        ],
    ),
    one(
        "k_timestamp",
        "timestamp",
        [
            "'2024-01-01 00:00:00'",
            "'2024-06-30 23:59:59.5'",
            "'0001-01-01 00:00:00'",
            "'9999-12-31 23:59:59.999999'",
            "'2030-01-01 00:00:00'",
            "'2031-01-01 00:00:00'",
        ],
    ),
    one(
        "k_date",
        "date",
        [
            "'2024-02-29'",
            "'1999-12-31'",
            "'0001-01-01'",
            "'9999-12-31'",
            "'2030-01-01'",
            "'2031-01-01'",
        ],
    ),
    one(
        "k_time",
        "time",
        ["'12:34:56'", "'00:00:00.000001'", "'01:00:00'", "'02:00:00'"],
    ),
    one(
        "k_timetz",
        "timetz",
        ["'12:34:56+02'", "'12:34:56-08'", "'01:00:00+00'", "'02:00:00+00'"],
    ),
    one(
        "k_interval",
        "interval",
        [
            "'1 day 02:03:04'",
            "'1 year 2 mons'",
            "'-00:00:01'",
            "'1 mon'",
            "'30 days 00:00:01'",
            "'3 years'",
            "'4 years'",
        ],
    ),
    one("k_bool", "boolean", ["true", "false"], spare=1),
    one(
        "k_bytea",
        "bytea",
        ["'\\x00ff10'", "'\\x'", "'\\x5f25'", "'\\xdeadbeef'", "'\\x01'", "'\\x02'"],
    ),
    one(
        "k_citext",
        "citext",
        [
            "'first'",
            "'second'",
            "'Abc'",
            "'xyz'",
            "'_Und'",
            "'Straße'",
            "'sp1'",
            "'sp2'",
        ],
        mutations=[
            (
                "UPDATE {t} SET k = 'ABC', v = 'recased', u = clock_timestamp() WHERE k = 'abc'",
                "UPDATE {t} SET k = 'Abc', v = 'cased back', u = clock_timestamp() WHERE k = 'abc'",
            )
        ],
    ),
    one("k_enum", "mood", ["'happy'", "'sad'", "'so-so'", "'with_under'"]),
    one("k_domain_int", "posint", ["1", "2", "3", "10", "11"]),
    one("k_domain_text", "code", ["'AB_1'", "'CD%2'", "'EF'", "'GH'", "'IJ'"]),
    one(
        "k_float8",
        "double precision",
        [
            "1.5",
            "0.1",
            "-2",
            "'NaN'",
            "'Infinity'",
            "'-Infinity'",
            "'-0'",
            "1e-300",
            "0.30000000000000004",
            "123456789012345680",
            "3",
            "4",
        ],
        mutations=[
            (
                "UPDATE {t} SET k = 0, v = 'poszero', u = clock_timestamp() WHERE k = 0",
                "UPDATE {t} SET k = '-0', v = 'negzero', u = clock_timestamp() WHERE k = 0",
            )
        ],
    ),
    one(
        "k_float4",
        "real",
        ["1.5", "'0.1'", "'NaN'", "'Infinity'", "16777216", "'1e-10'", "3", "4"],
    ),
    one(
        "k_inet",
        "inet",
        [
            "'10.0.0.1'",
            "'10.0.0.0/8'",
            "'::1'",
            "'192.168.1.5/24'",
            "'2001:db8::/32'",
            "'10.9.9.9'",
            "'10.9.9.10'",
        ],
    ),
    one(
        "k_cidr",
        "cidr",
        [
            "'10.0.0.0/8'",
            "'192.168.0.0/16'",
            "'2001:db8::/32'",
            "'172.16.0.0/12'",
            "'172.17.0.0/16'",
        ],
    ),
    one(
        "k_macaddr",
        "macaddr",
        [
            "'08:00:2b:01:02:03'",
            "'ff:ff:ff:ff:ff:ff'",
            "'00:00:00:00:00:01'",
            "'00:00:00:00:00:02'",
        ],
    ),
    one("k_money", "money", ["'1.50'", "'-3.20'", "'1000000.01'", "'7'", "'8'"]),
    one(
        "k_bit",
        "bit(8)",
        ["B'00000001'", "B'11111111'", "B'10101010'", "B'00000010'", "B'00000011'"],
    ),
    one("k_varbit", "varbit", ["B'1'", "B'01'", "B''", "B'001'", "B'0001'"]),
    one(
        "k_int_array",
        "integer[]",
        ["'{1,2}'", "'{}'", "'{{1,2},{3,4}}'", "'{NULL,1}'", "'{9}'", "'{10}'"],
    ),
    one(
        "k_text_array",
        "text[]",
        ["'{a_b,\"c,d\"}'", "'{}'", "'{\"\",NULL}'", "'{x}'", "'{y}'"],
    ),
    one(
        "k_range", "int4range", ["'[1,5)'", "'empty'", "'(,10]'", "'[7,8)'", "'[8,9)'"]
    ),
    one(
        "k_tstzrange",
        "tstzrange",
        [
            "'[2024-01-01 00:00+00,2024-01-02 00:00+00)'",
            "'[2025-01-01 00:00+00,)'",
            "'[2026-01-01 00:00+00,2026-01-02 00:00+00)'",
            "'[2027-01-01 00:00+00,2027-01-02 00:00+00)'",
        ],
    ),
    one("k_oid", "oid", ["1", "4294967295", "5", "6"]),
    one("k_pg_lsn", "pg_lsn", ["'0/0'", "'FFFFFFFF/FFFFFFFF'", "'1/2'", "'1/3'"]),
    one("k_name", "name", ["'abc'", "'A_b'", "'x'", "'y'"]),
    one("k_xml_free_bpchar", '"char"', ["'a'", "'_'", "'b'", "'c'"]),
]

COMPOSITE = [
    Shape(
        "c_int_text_date",
        "a integer NOT NULL, b text NOT NULL, c date NOT NULL",
        ["a", "b", "c"],
        [
            ("1", "'x_y'", "'2024-01-01'"),
            ("1", "'x'", "'2024-01-02'"),
            ("2", "'%'", "'2024-01-01'"),
            ("1", "'x_y'", "'2024-01-02'"),
            ("3", "''", "'2024-01-01'"),
            ("9", "'s'", "'2024-01-01'"),
            ("9", "'t'", "'2024-01-01'"),
        ],
    ),
    Shape(
        "c_ambiguous",
        "a text NOT NULL, b text NOT NULL",
        ["a", "b"],
        [
            ("'a_b'", "'c'"),
            ("'a'", "'b_c'"),
            ("'a'", "'b'"),
            ("''", "'a_b'"),
            ("'a_'", "'b'"),
            ("'a'", "'_b'"),
            ("'_'", "'_'"),
            ("''", "''"),
            ("'%5F'", "'x'"),
            ("'s'", "'1'"),
            ("'s'", "'2'"),
        ],
    ),
    Shape(
        "c_uuid_ts",
        "a uuid NOT NULL, b timestamptz NOT NULL",
        ["a", "b"],
        [
            ("'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "'2024-01-01 00:00:00+00'"),
            (
                "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
                "'2024-01-01 00:00:00.000001+00'",
            ),
            ("'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12'", "'2024-01-01 00:00:00+00'"),
            ("'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13'", "'2024-01-01 00:00:00+00'"),
            ("'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a14'", "'2024-01-01 00:00:00+00'"),
        ],
    ),
    Shape(
        "c_num_bool",
        "a numeric NOT NULL, b boolean NOT NULL, c bigint NOT NULL",
        ["a", "b", "c"],
        [
            ("1.0", "true", "1"),
            ("1.0", "false", "1"),
            ("2.50", "true", "-1"),
            ("'NaN'", "true", "0"),
            ("3", "true", "1"),
            ("4", "true", "1"),
        ],
    ),
    Shape(
        "c_five",
        "a integer NOT NULL, b integer NOT NULL, c text NOT NULL, d date NOT NULL, e uuid NOT NULL",
        ["c", "a", "e", "b", "d"],
        [
            ("'x'", "1", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "2", "'2024-01-01'"),
            ("'x'", "2", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "1", "'2024-01-01'"),
            ("'y'", "1", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "2", "'2024-01-01'"),
            ("'s'", "5", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "5", "'2024-01-01'"),
            ("'s'", "6", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "6", "'2024-01-01'"),
        ],
    ),
    # The key columns are declared in another order than the table's columns.
    Shape(
        "c_reordered",
        "z integer NOT NULL, a integer NOT NULL",
        ["z", "a"],
        [
            ("1", "2"),
            ("2", "1"),
            ("1", "1"),
            ("3", "0"),
            ("0", "3"),
            ("7", "7"),
            ("8", "8"),
        ],
    ),
]


def with_columns(shape, columns):
    shape._names = columns
    return shape


IDENTITY = [
    Shape(
        "ri_full",
        "k integer NOT NULL",
        ["k"],
        [(str(i),) for i in range(1, 8)],
        after="ALTER TABLE {t} REPLICA IDENTITY FULL",
    ),
    Shape(
        "ri_index_with_key",
        "k integer NOT NULL, o integer NOT NULL DEFAULT 1",
        ["k"],
        [(str(i),) for i in range(1, 8)],
        after="CREATE UNIQUE INDEX ri_index_with_key_ix ON {t} (o, k); ALTER TABLE {t} REPLICA IDENTITY USING INDEX ri_index_with_key_ix",
    ),
    Shape(
        "ri_index_other",
        "k integer NOT NULL, o integer NOT NULL DEFAULT nextval('public.rid_seq')",
        ["k"],
        [(str(i),) for i in range(1, 8)],
        after="CREATE UNIQUE INDEX ri_index_other_ix ON {t} (o); ALTER TABLE {t} REPLICA IDENTITY USING INDEX ri_index_other_ix",
        streamable=False,
    ),
    Shape(
        "ri_nothing",
        "k integer NOT NULL",
        ["k"],
        [(str(i),) for i in range(1, 8)],
        after="ALTER TABLE {t} REPLICA IDENTITY NOTHING",
        streamable=False,
    ),
    # Rows too wide for one page: the key is stored out of line.
    Shape(
        "ri_toast_key",
        "k text NOT NULL",
        ["k"],
        [
            (
                f"(SELECT string_agg(md5('{i}' || g::text), '') FROM generate_series(1, 80) g)",
            )
            for i in range(1, 6)
        ],
        after="ALTER TABLE {t} ALTER COLUMN k SET STORAGE EXTERNAL",
        extra_columns="pad text DEFAULT repeat('p', 3000)",
    ),
]

NO_KEY = [
    with_columns(
        Shape(
            "nk_none",
            "a integer",
            [],
            [("1",), ("2",), ("3",), ("4",), ("5",)],
            streamable=False,
            synced=False,
        ),
        ["a"],
    ),
    with_columns(
        Shape(
            "nk_unique_nulls",
            "a integer, b text, UNIQUE (a, b)",
            [],
            [
                ("1", "'x'"),
                ("1", "NULL"),
                ("NULL", "NULL"),
                ("NULL", "NULL"),
                ("2", "'y'"),
                ("3", "'z'"),
                ("4", "'z'"),
            ],
            streamable=False,
            synced=False,
        ),
        ["a", "b"],
    ),
]

NAMES = [
    one("Mixed Case", "integer", ["1", "2", "3", "4", "5"]),
    one("select", "integer", ["1", "2", "3", "4", "5"]),
    one("with.dot", "integer", ["1", "2", "3", "4", "5"]),
    one("ünï_çødé_表", "integer", ["1", "2", "3", "4", "5"]),
    one('dq"uote', "integer", ["1", "2", "3", "4", "5"]),
    one("sq'uote", "integer", ["1", "2", "3", "4", "5"]),
    one("semi;colon", "integer", ["1", "2", "3", "4", "5"]),
    one("percent%name", "integer", ["1", "2", "3", "4", "5"]),
    one("colon:name", "integer", ["1", "2", "3", "4", "5"]),
    one("back\\slash", "integer", ["1", "2", "3", "4", "5"]),
    one("sp ace", "integer", ["1", "2", "3", "4", "5"]),
    one("UPPER", "integer", ["1", "2", "3", "4", "5"]),
    one("n" * 63, "integer", ["1", "2", "3", "4", "5"]),
    Shape(
        "odd_columns",
        '"Key Col" integer NOT NULL, "order" text NOT NULL, "a.b" integer NOT NULL, "c:d" integer NOT NULL, "p%q" integer NOT NULL, "ÜnI" integer NOT NULL, "d""q" integer NOT NULL, "s\'q" integer NOT NULL',
        ["Key Col", "order", "a.b", "c:d", "p%q", "ÜnI", 'd"q', "s'q"],
        [
            ("1", "'a'", "1", "1", "1", "1", "1", "1"),
            ("2", "'a'", "1", "1", "1", "1", "1", "1"),
            ("1", "'b'", "2", "1", "1", "1", "1", "1"),
            ("1", "'a'", "1", "2", "2", "2", "2", "2"),
            ("5", "'s'", "1", "1", "1", "1", "1", "1"),
            ("6", "'s'", "1", "1", "1", "1", "1", "1"),
        ],
    ),
]

# `user` with key (role, id) and `user_role` with key (id) build the same document id for some rows.
COLLISION = [
    Shape(
        "user",
        "role text NOT NULL, id integer NOT NULL",
        ["role", "id"],
        [
            ("'role'", "5"),
            ("'admin'", "1"),
            ("'role'", "6"),
            ("'role'", "7"),
            ("'role'", "8"),
        ],
    ),
    Shape(
        "user_role",
        "id integer NOT NULL",
        ["id"],
        [("5",), ("6",), ("1",), ("7",), ("8",)],
    ),
]

SETUP_TYPES = """
CREATE SEQUENCE IF NOT EXISTS public.rid_seq;
CREATE TYPE mood AS ENUM ('sad', 'so-so', 'happy', 'with_under');
CREATE DOMAIN posint AS integer CHECK (VALUE > 0);
CREATE DOMAIN code AS text CHECK (length(VALUE) <= 10);
"""


async def create(pg, shapes):
    """Creates and seeds the shapes. Returns the shapes that could be created."""
    created = []
    for shape in shapes:
        await pg.execute(shape.ddl())
        for statement in shape.after.format(t=shape.sql()).split(";"):
            if statement.strip():
                await pg.execute(statement)
        seed = shape.keys[: len(shape.keys) - shape.spare] if shape.key else shape.keys
        for key in seed:
            await pg.execute(shape.insert(key))
        created.append(shape)
    return created


async def mutate(pg, shapes, deletes=True, key_updates=True, special=True):
    """Updates every other row, inserts or deletes a spare key, moves a row to the other spare key or back,
    and deletes or restores a seeded row."""
    for shape in shapes:
        t = shape.sql()
        await pg.execute(
            f"UPDATE {t} SET v = md5(random()::text), u = clock_timestamp() WHERE rid % 2 = 0"
        )
        if not shape.key:
            continue
        spare = shape.keys[len(shape.keys) - shape.spare :]
        state = shape.__dict__.setdefault(
            "_state", {"spare": False, "moved": False, "victim": True, "special": False}
        )
        if len(spare) >= 2:
            if not state["spare"]:
                await pg.execute(shape.insert(spare[0]))
                state["spare"] = True
            elif deletes:
                await pg.execute(f"DELETE FROM {t} WHERE {shape.where(spare[0])}")
                state["spare"] = False
        if key_updates and spare:
            first = shape.keys[0]
            source, target = (
                (spare[-1], first) if state["moved"] else (first, spare[-1])
            )
            sets = ", ".join(
                f"{q(k)} = {value}" for k, value in zip(shape.key, target, strict=True)
            )
            await pg.execute(
                f"UPDATE {t} SET {sets}, v = 'moved', u = clock_timestamp() WHERE {shape.where(source)}"
            )
            state["moved"] = not state["moved"]
        if deletes and len(shape.keys) - shape.spare >= 3:
            if state["victim"]:
                await pg.execute(f"DELETE FROM {t} WHERE {shape.where(shape.keys[1])}")
            else:
                await pg.execute(shape.insert(shape.keys[1]))
            state["victim"] = not state["victim"]
        if special:
            for statements in shape.mutations:
                await pg.execute(statements[state["special"]].format(t=t))
            state["special"] = not state["special"]
