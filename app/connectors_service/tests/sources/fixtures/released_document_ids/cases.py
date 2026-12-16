#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tables and advanced rule queries whose document ids are pinned to what the released connectors build.

`generate.py` runs them through the released sources and writes `ids.json`. The tests run them through
the sources of this checkout with "Deconflicted document ids" off and expect the same ids.
"""

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from uuid import UUID

LONG = "k" * 480


@dataclass(frozen=True)
class Table:
    name: str
    # Key columns in the order of the primary key, every other column follows them.
    key: tuple
    rows: tuple
    columns: tuple = ()

    @property
    def column_names(self):
        return (*self.key, *self.columns)


@dataclass(frozen=True)
class Query:
    tables: tuple
    # `None` leaves the id columns to the primary keys of the tables.
    id_columns: tuple | None
    column_names: tuple
    rows: tuple


def keyed(name, *values):
    return Table(name, ("id",), tuple((value,) for value in values))


TABLES = (
    keyed("emp_table", 0, 1, -42, 2**63 - 1),
    keyed(
        "text",
        "",
        "1",
        "ABC-123",
        "a_b",
        "_",
        "a__b_",
        "100%",
        "%5F",
        "%null",
        "None",
        "a,b",
        "a b/c:d#e&f=g",
        "jane.doe+test@example.com",
        "éß漢🙂",
        # With `xe_sales_eu_text_` in front these are 511, 512 and 513 bytes long.
        LONG + "k" * 14,
        LONG + "k" * 13 + "é",
        LONG + "k" * 14 + "é",
    ),
    keyed("decimal", Decimal("10.50"), Decimal("-0.001"), Decimal("1E+3"), Decimal(7)),
    keyed("float", 1.5, -0.25, 1e20, 3.0),
    keyed("bool", False, True),
    keyed("date", date(2024, 2, 29), date(1, 1, 1)),
    keyed(
        "timestamp",
        datetime(2024, 2, 29, 12, 30, 15),
        datetime(2024, 2, 29, 12, 30, 15, 250000),
    ),
    keyed(
        "timestamp_tz",
        datetime(2024, 2, 29, 12, 30, 15, tzinfo=timezone.utc),
        datetime(2024, 2, 29, 12, 30, 15, 250000, tzinfo=timezone(timedelta(hours=2))),
    ),
    keyed("time", time(12, 30, 15), time(23, 59, 59, 999999)),
    keyed("interval", timedelta(days=1, seconds=2), timedelta(microseconds=-1)),
    keyed(
        "uuid",
        UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        UUID("00000000-0000-0000-0000-000000000000"),
    ),
    keyed("bytes", b"", b"\x00\xff", b"a_b"),
    Table("order_items", ("zone", "id"), (("eu", 7), ("eu_west", 7), ("", 5))),
    Table(
        "pair",
        ("b", "a"),
        (("a_b", "c"), ("a", "b_c"), ("1,2", "3"), ("x%", "y"), ("", "")),
        ("note", "id"),
    ),
    Table(
        "wide",
        ("region", "year", "month"),
        (("eu", 2024, 12), ("us_east", 2024, 1)),
        ("id",),
    ),
    Table("orders", ("year", "id"), ((2024, 5), (2023, 5))),
)

QUERIES = (
    Query(("emp_table",), None, ("id", "name"), ((1, "one"), (2, "two"))),
    Query(
        ("orders", "customers"),
        ("order_id", "customer_id"),
        ("order_id", "customer_id", "name"),
        ((1, 42, "a"), (None, 1, "b"), (1, None, "c"), (None, None, "d")),
    ),
    Query(
        ("order_items",),
        ("zone", "id"),
        ("zone", "id"),
        (("eu_west", 7), ("eu", "west_7"), ("", None)),
    ),
)
