#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
# ruff: noqa: T201
"""Checks against a live MySQL that the binlog reader hands over what transactions committed.

It runs transactions that are rolled back, rolled back to a savepoint, prepared with XA
and then rolled back or committed, and applies the changes the reader hands over to a
copy of the tables in memory. The copy has to equal the tables. It also starts a second
reader from the position a stream saves while an XA transaction is prepared.

    docker run -d --name sf-mysql -e MYSQL_ROOT_PASSWORD=changeme -p 127.0.0.1:33306:3306 \
        mysql:8.4 --gtid-mode=ON --enforce-gtid-consistency=ON --binlog-row-metadata=FULL
    MYSQL_PORT=33306 .venv/bin/python -m tests.sources.fixtures.mysql.transactions

Without the GTID options the positions are file positions, and the scenario also mixes a
MyISAM table into transactions that are rolled back.
"""

import asyncio
import logging
import os

import pymysql

from connectors.sources.mysql.binlog import (
    DELETE,
    BinlogReader,
    Commit,
    RowChanges,
    file_position,
    gtid_position,
)

DATABASE = "sf_transactions"
SETTINGS = {
    "host": os.environ.get("MYSQL_HOST", "127.0.0.1"),
    "port": int(os.environ.get("MYSQL_PORT", "3306")),
    "user": os.environ.get("MYSQL_USER", "root"),
    "password": os.environ.get("MYSQL_PASSWORD", "changeme"),
    "charset": "utf8mb4",
}
END = 99
READ_TIMEOUT_SECONDS = 30


def connect(database=None):
    return pymysql.connect(**SETTINGS, database=database, autocommit=True)


def run(connection, *statements):
    with connection.cursor() as cursor:
        for statement in statements:
            cursor.execute(statement)
        return cursor.fetchall()


def current_position(connection, gtids):
    if gtids:
        return gtid_position(run(connection, "SELECT @@GLOBAL.gtid_executed")[0][0])
    file, position = run(connection, "SHOW BINARY LOG STATUS")[0][:2]
    server_uuid = run(connection, "SELECT @@server_uuid")[0][0]
    return file_position(server_uuid, file, position)


def write(connection, other, mixed):
    """Returns the note of the last row that committed while the transaction 'committed' was prepared."""
    run(
        connection,
        "BEGIN",
        "INSERT INTO orders VALUES (1, 'rolled back')",
        "ROLLBACK",
        "BEGIN",
        "INSERT INTO orders VALUES (2, 'before the savepoint')",
        "SAVEPOINT s",
        "INSERT INTO orders VALUES (3, 'after the savepoint')",
        "UPDATE orders SET note = 'changed after the savepoint' WHERE id = 2",
        "ROLLBACK TO s",
        "INSERT INTO orders VALUES (4, 'after the rollback to the savepoint')",
        "COMMIT",
        "XA START 'rolled-back'",
        "INSERT INTO orders VALUES (5, 'xa rolled back')",
        "DELETE FROM orders WHERE id = 4",
        "XA END 'rolled-back'",
        "XA PREPARE 'rolled-back'",
    )
    run(other, "INSERT INTO orders VALUES (6, 'while one is prepared')")
    run(
        connection,
        "XA ROLLBACK 'rolled-back'",
        "XA START 'committed'",
        "INSERT INTO orders VALUES (7, 'xa committed')",
        "XA END 'committed'",
        "XA PREPARE 'committed'",
    )
    run(other, "INSERT INTO orders VALUES (8, 'while another is prepared')")
    # The commit is in a later file than the prepare.
    run(other, "FLUSH BINARY LOGS")
    run(connection, "XA COMMIT 'committed'")
    if mixed:
        run(
            connection,
            "BEGIN",
            "INSERT INTO orders VALUES (9, 'rolled back next to myisam')",
            "INSERT INTO audit VALUES (1, 'myisam in a rolled back transaction')",
            "ROLLBACK",
            "BEGIN",
            "SAVEPOINT s",
            "INSERT INTO orders VALUES (10, 'rolled back to a savepoint next to myisam')",
            "INSERT INTO audit VALUES (2, 'myisam after a savepoint')",
            "ROLLBACK TO s",
            "COMMIT",
        )
    run(connection, f"INSERT INTO orders VALUES ({END}, 'end')")
    return "while another is prepared"


async def read(position, tables, held_after=None):
    """Applies what the reader hands over. Returns the copies of the tables and the position after the row with the note `held_after`."""
    copies = {table: {} for table in tables}
    held = None
    notes = []
    reader = BinlogReader(
        connection_settings=SETTINGS,
        database=DATABASE,
        tables=tables,
        position=position,
        logger_=logging.getLogger("transactions"),
    )
    async with reader:
        while END not in copies["orders"] or reader.pending():
            item = await reader.get(READ_TIMEOUT_SECONDS)
            if item is None:
                msg = f"The reader handed over nothing for {READ_TIMEOUT_SECONDS} seconds, read so far: {copies}"
                raise TimeoutError(msg)
            if isinstance(item, RowChanges):
                for change in item.rows:
                    if change.operation == DELETE:
                        del copies[item.table][change.before["id"]]
                    else:
                        if change.before is not None:
                            del copies[item.table][change.before["id"]]
                        copies[item.table][change.after["id"]] = change.after["note"]
                        notes.append(change.after["note"])
            elif isinstance(item, Commit) and notes and notes[-1] == held_after:
                held = held or item.position
    return copies, held


async def main():
    connection = connect()
    gtids = run(connection, "SELECT @@GLOBAL.gtid_mode")[0][0] == "ON"
    mixed = not gtids
    tables = ["orders", "audit"] if mixed else ["orders"]
    run(
        connection,
        f"DROP DATABASE IF EXISTS {DATABASE}",
        f"CREATE DATABASE {DATABASE}",
        f"USE {DATABASE}",
        "CREATE TABLE orders (id INT PRIMARY KEY, note VARCHAR(100)) ENGINE=InnoDB",
    )
    if mixed:
        run(
            connection,
            "CREATE TABLE audit (id INT PRIMARY KEY, note VARCHAR(100)) ENGINE=MyISAM",
        )
    position = current_position(connection, gtids)
    print(f"GTID positions: {gtids}, reading from {position}")

    held_after = write(connection, connect(DATABASE), mixed)
    expected = {
        table: dict(run(connection, f"SELECT id, note FROM {table}"))  # noqa: S608
        for table in tables
    }

    copies, held = await read(position, tables, held_after)
    print(f"Tables:  {expected}")
    print(f"Applied: {copies}")
    assert copies == expected, (
        "the reader handed over other changes than were committed"
    )
    assert 1 not in expected["orders"] and 3 not in expected["orders"]
    assert 5 not in expected["orders"] and 4 in expected["orders"]

    print(f"Position while the XA transaction was prepared: {held}")
    assert held is not None
    again, _ = await read(held, tables)
    assert again["orders"].get(7) == "xa committed", (
        "a reader that starts at the position saved while the XA transaction was prepared did not get it"
    )
    print(f"Read again from that position: {again}")
    print("OK")


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    asyncio.run(main())
