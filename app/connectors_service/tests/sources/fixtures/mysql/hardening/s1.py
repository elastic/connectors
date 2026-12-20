#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Scenario 1: every column type and four key types through a full sync and the stream.

python s1.py
"""

import asyncio

from h import be, sqlh, sqlscn

COLUMNS = {
    "c_tinyint": "tinyint",
    "c_utinyint": "tinyint unsigned",
    "c_smallint": "smallint",
    "c_usmallint": "smallint unsigned",
    "c_mediumint": "mediumint",
    "c_int": "int",
    "c_uint": "int unsigned",
    "c_bigint": "bigint",
    "c_ubigint": "bigint unsigned",
    "c_decimal": "decimal(20, 6)",
    "c_bigdecimal": "decimal(50, 20)",
    "c_float": "float",
    "c_double": "double",
    "c_bool": "boolean",
    "c_bit1": "bit(1)",
    "c_bit12": "bit(12)",
    "c_date": "date",
    "c_datetime": "datetime",
    "c_datetime6": "datetime(6)",
    "c_timestamp": "timestamp NULL",
    "c_timestamp6": "timestamp(6) NULL",
    "c_time": "time",
    "c_time3": "time(3)",
    "c_year": "year",
    "c_char": "char(10)",
    "c_varchar": "varchar(100)",
    "c_text": "text",
    "c_longtext": "longtext",
    "c_binary": "binary(8)",
    "c_varbinary": "varbinary(20)",
    "c_blob": "blob",
    "c_enum": "enum('small', 'medium', 'large')",
    "c_set": "set('a', 'b', 'c', 'd')",
    "c_json": "json",
    "c_point": "point",
}
ROWS = [
    # rid, then one value per column
    (
        1, "-128", "255", "-32768", "65535", "-8388608", "-2147483648", "4294967295", "-9223372036854775808",
        "9223372036854775807", "12345678901234.567891", "123456789012345678901234567890.12345678901234567890",
        "3.14159", "2.718281828459045", "TRUE", "b'1'", "b'101010101010'", "'2026-12-19'", "'2026-12-19 13:14:15'",
        "'2026-12-19 13:14:15.123456'", "'2026-01-15 08:09:10'", "'2026-07-15 08:09:10.654321'", "'13:14:15'",
        "'-12:34:56.789'", "2026", "'char'", "'varchar é ü 漢字 😀'", "'text'", "REPEAT('long ', 2000)",
        "x'0102030400000000'", "x'00ff10'", "x'deadbeef00'", "'medium'", "'a,c'",
        """'{"b": 1, "a": [1, 2.5, "x", null, true], "c": {"d": "é"}}'""", "ST_GeomFromText('POINT(1 2)')",
    ),
    (
        2, "127", "0", "32767", "0", "8388607", "2147483647", "0", "9223372036854775807", "0", "-0.000001",
        "-0.00000000000000000001", "-1.5e10", "1e-300", "FALSE", "b'0'", "b'0'", "'1000-01-01'",
        "'1000-01-01 00:00:00'", "'9999-12-31 23:59:59.999999'", "'1970-01-02 00:00:01'",
        "'2038-01-19 03:14:07.999999'", "'838:59:59'", "'00:00:00.001'", "1901", "''", "''", "''", "''",
        "x'0000000000000000'", "x''", "x''", "'small'", "''", "'[]'", "ST_GeomFromText('POINT(-1.5 0)')",
    ),
    (3, *["NULL"] * len(COLUMNS)),
    (
        4, "1", "1", "1", "1", "1", "1", "1", "1", "1", "1.5", "1.5", "0.1", "0.1", "TRUE", "b'1'", "b'1'",
        "'2024-02-29'", "'2024-02-29 23:59:59'", "'2024-02-29 23:59:59.000001'", "'2026-03-29 01:30:00'",
        "'2026-10-25 03:30:00.5'", "'00:00:00'", "'-838:59:59.000'", "2155", "'x y'", "'_%,'", "'line\\nbreak'",
        "'tab\\there'", "x'ffffffffffffffff'", "x'ff'", "x'00'", "'large'", "'a,b,c,d'", "'{\"n\": 1.0, \"big\": 12345678901234567890}'",
        "ST_GeomFromText('POINT(0 0)')",
    ),
]  # fmt: skip


def insert(key, row, v):
    names = ", ".join(COLUMNS)
    return f"INSERT INTO zoo (k, rid, v, {names}) VALUES ({key}, {row[0] + key - (key % 100)}, '{v}', {', '.join(row[1:])})"


class Spec:
    columns = list(COLUMNS)
    ddl = [
        "CREATE TABLE zoo (k int NOT NULL PRIMARY KEY, rid bigint NOT NULL, v varchar(200), "
        + ", ".join(f"{name} {kind}" for name, kind in COLUMNS.items())
        + ")"
    ]
    rows = [insert(row[0], row, "full") for row in ROWS]
    more_rows = [insert(100 + row[0], row, "streamed") for row in ROWS]
    changes = [
        # Every value of row 1 becomes that of row 4 and the other way around, row 2 goes.
        "UPDATE zoo a JOIN zoo b ON b.k = 104 SET "
        + ", ".join(f"a.{name} = b.{name}" for name in COLUMNS)
        + ", a.v = 'swapped' WHERE a.k = 1",
        "UPDATE zoo a JOIN zoo b ON b.k = 101 SET "
        + ", ".join(f"a.{name} = b.{name}" for name in COLUMNS)
        + ", a.v = 'swapped' WHERE a.k = 4",
        "DELETE FROM zoo WHERE k = 2",
        "UPDATE zoo SET k = 203, v = 'key changed' WHERE k = 103",
    ]
    volatile = []
    null_in_stream = []
    # Binary values, bits and points are text of their bytes, dates and times have a T, a TIME has six decimals or none,
    # and a DECIMAL is a JSON number, which keeps about 16 digits of it.
    other_form = [
        "c_bit1", "c_bit12", "c_binary", "c_varbinary", "c_blob", "c_point", "c_bool", "c_float", "c_double",
        "c_datetime", "c_datetime6", "c_timestamp", "c_timestamp6", "c_json", "c_time3", "c_decimal", "c_bigdecimal",
    ]  # fmt: skip
    text = {}

    @staticmethod
    def concat(column, text):
        return f"CONCAT({column}, ' {text}')"


async def main():
    admin = sqlh.Db(be)
    zone = await admin.fetchval("SELECT @@global.time_zone")
    # A zone with daylight saving, so TIMESTAMP columns have two offsets.
    await admin.execute("SET GLOBAL time_zone = 'Europe/Amsterdam'")
    try:
        await sqlscn.types(be, Spec)
    finally:
        await admin.execute(f"SET GLOBAL time_zone = '{zone}'")
        admin.close()


asyncio.run(sqlh.run(main, "mysql.s1"))
