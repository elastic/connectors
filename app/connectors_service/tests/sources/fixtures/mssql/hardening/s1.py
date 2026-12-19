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
    "c_smallint": "smallint",
    "c_int": "int",
    "c_bigint": "bigint",
    "c_bit": "bit",
    "c_decimal": "decimal(20, 6)",
    "c_numeric": "numeric(38, 10)",
    "c_money": "money",
    "c_smallmoney": "smallmoney",
    "c_float": "float",
    "c_real": "real",
    "c_date": "date",
    "c_time": "time(7)",
    "c_time3": "time(3)",
    "c_datetime": "datetime",
    "c_datetime2": "datetime2(7)",
    "c_smalldatetime": "smalldatetime",
    "c_datetimeoffset": "datetimeoffset(7)",
    "c_char": "char(10)",
    "c_varchar": "varchar(100)",
    "c_varcharmax": "varchar(max)",
    "c_nchar": "nchar(10)",
    "c_nvarchar": "nvarchar(100)",
    "c_nvarcharmax": "nvarchar(max)",
    "c_text": "text",
    "c_ntext": "ntext",
    "c_binary": "binary(8)",
    "c_varbinary": "varbinary(20)",
    "c_varbinarymax": "varbinary(max)",
    "c_image": "image",
    "c_uuid": "uniqueidentifier",
    "c_xml": "xml",
    "c_hierarchyid": "hierarchyid",
    "c_variant": "sql_variant",
}
ROWS = [
    (
        1, "255", "-32768", "-2147483648", "-9223372036854775808", "1", "12345678901234.567891",
        "1234567890123456789012345678.0123456789", "922337203685477.5807", "-214748.3648", "2.718281828459045",
        "3.14159", "'2026-12-19'", "'13:14:15.1234567'", "'23:59:59.999'", "'2026-12-19 13:14:15.123'",
        "'2026-12-19 13:14:15.1234567'", "'2026-12-19 13:14:00'", "'2026-12-19 13:14:15.1234567 +05:30'", "'char'",
        "'varchar'", "REPLICATE(CAST('long ' AS varchar(max)), 4000)", "N'nchar é'", "N'nvarchar é ü 漢字 😀'",
        "REPLICATE(CAST(N'長い ' AS nvarchar(max)), 4000)", "'text'", "N'ntext 漢字'", "0x0102030400000000",
        "0x00FF10", "0xDEADBEEF00", "0x0102", "'6F9619FF-8B86-D011-B42D-00C04FC964FF'",
        "'<a b=\"1\"><c>é</c></a>'", "'/1/2/'", "CAST('forty-two' AS varchar(20))",
    ),
    (
        2, "0", "32767", "2147483647", "9223372036854775807", "0", "-0.000001", "-0.0000000001",
        "-922337203685477.5808", "214748.3647", "-1.5e10", "1e-30", "'0001-01-01'", "'00:00:00'", "'00:00:00.001'",
        "'1753-01-01 00:00:00'", "'9999-12-31 23:59:59.9999999'", "'1900-01-01 00:00:00'",
        "'0001-01-01 00:00:00 -14:00'", "''", "''", "''", "N''", "N''", "N''", "''", "N''", "0x0000000000000000",
        "0x", "0x", "0x", "'00000000-0000-0000-0000-000000000000'", "''", "'/'", "CAST('text' AS varchar(10))",
    ),
    (3, *["NULL"] * len(COLUMNS)),
    (
        4, "1", "1", "1", "1", "1", "1.5", "1.5", "1.5", "1.5", "0.1", "0.1", "'2024-02-29'", "'23:59:59.9999999'",
        "'12:00:00'", "'2024-02-29 23:59:59.997'", "'2024-02-29 23:59:59.0000001'", "'2079-06-06 23:59:00'",
        "'2026-07-15 08:09:10.5 -08:00'", "'x y'", "'_%,'", "'line' + CHAR(10) + 'break'", "N'x'", "N'tab' + NCHAR(9)",
        "N'x'", "'t'", "N'n'", "0xFFFFFFFFFFFFFFFF", "0xFF", "0x00", "0xFF", "'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'",
        "'<x/>'", "'/3/1.5/'", "CAST(N'ユニコード' AS nvarchar(20))",
    ),
]  # fmt: skip


def insert(key, row, v):
    names = ", ".join(COLUMNS)
    return f"INSERT INTO zoo (k, rid, v, {names}) VALUES ({key}, {key}, N'{v}', {', '.join(row[1:])})"


def copy(target, source):
    return (
        "UPDATE a SET "
        + ", ".join(f"a.{name} = b.{name}" for name in COLUMNS)
        + f", a.v = N'swapped' FROM zoo a JOIN zoo b ON b.k = {source} WHERE a.k = {target}"
    )


class Spec:
    columns = [*COLUMNS, "c_rowversion", "c_computed"]
    ddl = [
        "CREATE TABLE zoo (k int NOT NULL PRIMARY KEY, rid bigint NOT NULL, v nvarchar(200), "
        + ", ".join(f"{name} {kind}" for name, kind in COLUMNS.items())
        + ", c_rowversion rowversion, c_computed AS (CAST(c_int AS bigint) * 2))"
    ]
    rows = [insert(row[0], row, "full") for row in ROWS]
    more_rows = [insert(100 + row[0], row, "streamed") for row in ROWS]
    changes = [
        copy(1, 104),
        copy(4, 101),
        "DELETE FROM zoo WHERE k = 2",
        "UPDATE zoo SET k = 203, v = N'key changed' WHERE k = 103",
    ]
    # A row version changes with every write of the row.
    volatile = ["c_rowversion"]
    # mssql.md: computed columns are null in documents written by the stream.
    null_in_stream = ["c_computed"]
    other_form = [
        "c_bit", "c_float", "c_real", "c_time", "c_time3", "c_datetime", "c_datetime2", "c_smalldatetime", "c_datetimeoffset",
        "c_binary", "c_varbinary", "c_varbinarymax", "c_image", "c_uuid", "c_hierarchyid", "c_rowversion", "c_money", "c_smallmoney",
        "c_char", "c_nchar", "c_decimal", "c_numeric", "c_varcharmax", "c_nvarcharmax",
    ]  # fmt: skip
    text = {
        "c_text": "CAST(CAST(c_text AS varchar(max)) AS nvarchar(4000))",
        "c_ntext": "CAST(c_ntext AS nvarchar(4000))",
        "c_xml": "CAST(c_xml AS nvarchar(4000))",
        "c_image": "CONVERT(nvarchar(4000), CAST(c_image AS varbinary(max)), 1)",
        "c_varcharmax": "CAST(LEFT(c_varcharmax, 4000) AS nvarchar(4000))",
        "c_nvarcharmax": "LEFT(c_nvarcharmax, 4000)",
        "c_hierarchyid": "c_hierarchyid.ToString()",
        "c_rowversion": "CONVERT(nvarchar(4000), CAST(c_rowversion AS varbinary(8)), 1)",
        "c_binary": "CONVERT(nvarchar(4000), c_binary, 1)",
        "c_varbinary": "CONVERT(nvarchar(4000), c_varbinary, 1)",
        "c_varbinarymax": "CONVERT(nvarchar(4000), c_varbinarymax, 1)",
    }

    @staticmethod
    def concat(column, text):
        return f"CONCAT({column}, N' {text}')"


async def main():
    await sqlscn.types(be, Spec)


asyncio.run(sqlh.run(main, "mssql.s1"))
