#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Harness for live MySQL and SQL Server streaming scenarios: a real server, a real Elasticsearch, the real connector service.

It loads the harness of the PostgreSQL hardening scenarios for the service, the connector and the oracle,
and adds what differs per database. `mysql/hardening` and `mssql/hardening` have the scenarios.
"""

import asyncio
import importlib.util
import itertools
import json
import os
import random
import subprocess
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
os.environ.setdefault("ALLOW_ES_VERSION_MISMATCH", "true")
os.environ.setdefault("MSH_LOGS", os.path.join(tempfile.gettempdir(), "sql-hardening"))
for ours, theirs, default in (
    ("MSH_ES", "PGH_ES", "http://localhost:19700"),
    ("MSH_LOGS", "PGH_LOGS", None),
    ("MSH_SUFFIX", "PGH_SUFFIX", ""),
    ("MSH_SERVICE_DIR", "PGH_SERVICE_DIR", None),
    ("MSH_KILL", "PGH_KILL", None),
):
    value = os.environ.get(ours, default)
    if value is not None:
        os.environ[theirs] = value

PG_HARNESS = os.path.join(HERE, "..", "..", "postgresql", "hardening")
_spec = importlib.util.spec_from_file_location(
    "postgresql_hardening_harness", os.path.join(PG_HARNESS, "h.py")
)
pg = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pg)

LOGS, ES_URL, SERVICE_DIR, SUFFIX = pg.LOGS, pg.ES_URL, pg.SERVICE_DIR, pg.SUFFIX
log, section, wait_for, es, api, failures = (
    pg.log,
    pg.section,
    pg.wait_for,
    pg.es,
    pg.api,
    pg.failures,
)
PASSWORD = "Passw0rd!x"
USER = "msh"
USER_PASSWORD = "c0nnector!X1"
counts = {"checks": 0, "kills": 0}
_pg_check = pg.check


def check(condition, message):
    counts["checks"] += 1
    return _pg_check(condition, message)


# The oracle and the syncs of the loaded harness count through this one too.
pg.check = check


def docker(*args, check_=True, timeout=600):
    return subprocess.run(
        ["docker", *args],
        capture_output=True,
        text=True,
        check=check_,
        timeout=timeout,
    ).stdout.strip()


class Db:
    """Statements on connections of a blocking driver, run in threads."""

    def __init__(self, backend, database=None, **credentials):
        self.backend = backend
        self.database = database
        self.credentials = credentials
        self._idle = []
        self._lock = threading.Lock()

    def connect(self):
        return self.backend.connect(self.database, **self.credentials)

    def _run(self, statement, parameters, fetch):
        with self._lock:
            connection = self._idle.pop() if self._idle else None
        try:
            if connection is None:
                connection = self.connect()
            cursor = connection.cursor()
            cursor.execute(statement, parameters or None)
            rows = list(cursor.fetchall()) if fetch else None
            count = cursor.rowcount
            cursor.close()
        except BaseException:
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
            raise
        with self._lock:
            self._idle.append(connection)
        return rows if fetch else count

    async def execute(self, statement, parameters=None):
        return await asyncio.to_thread(self._run, statement, parameters, False)

    async def fetch(self, statement, parameters=None):
        return await asyncio.to_thread(self._run, statement, parameters, True)

    async def fetchval(self, statement, parameters=None):
        rows = await self.fetch(statement, parameters)
        return next(iter(rows[0].values())) if rows else None

    async def script(self, statements):
        """Statements on one connection, one after another, as one session."""

        def _script():
            connection = self.connect()
            try:
                cursor = connection.cursor()
                for statement in statements:
                    cursor.execute(statement)
                    if cursor.description:
                        cursor.fetchall()
                cursor.close()
            finally:
                connection.close()

        await asyncio.to_thread(_script)

    def close(self):
        with self._lock:
            idle, self._idle = self._idle, []
        for connection in idle:
            try:
                connection.close()
            except Exception:
                pass

    async def wait(self, timeout=300):
        """Until the server answers, after it was started or restarted."""
        self.close()

        async def _answers():
            try:
                return await asyncio.wait_for(self.fetchval("SELECT 1"), 15) == 1
            except Exception:
                self.close()
                return False

        await wait_for(f"{self.backend.name} to answer", _answers, timeout, 2)


class MySQL:
    kind = "mysql"
    name = "MySQL"
    schema = None
    begin = "START TRANSACTION"
    random_v = "md5(rand())"
    new_uuid = "UNHEX(REPLACE(UUID(), '-', ''))"
    new_key = "-(UUID_SHORT() % 1000000000000)"
    now = "NOW(6)"
    columns = (
        "rid bigint NOT NULL DEFAULT (UUID_SHORT()), v varchar(200) DEFAULT (md5(rand())), "
        "u datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)"
    )

    def __init__(self):
        self.port = int(os.environ.get("MSH_MYSQL_PORT", "19706"))
        self.container = os.environ.get("MSH_MYSQL_CONTAINER", "ms-mysql84")

    def connect(self, database=None, user="root", password=PASSWORD, port=None):
        import pymysql

        return pymysql.connect(
            host="127.0.0.1",
            port=port or self.port,
            user=user,
            password=password,
            database=database,
            autocommit=True,
            cursorclass=pymysql.cursors.DictCursor,
            connect_timeout=10,
            read_timeout=600,
            charset="utf8mb4",
            # A writer that meets the locks of a prepared or open transaction gives up and tries again.
            init_command="SET SESSION innodb_lock_wait_timeout = 3",
        )

    def q(self, name):
        return "`" + name.replace("`", "``") + "`"

    def page(self, columns, rest, limit):
        return f"SELECT {columns} {rest} LIMIT {limit}"

    def stream(self, table):
        return f"table:{table}"

    def field(self, table, column):
        return column

    def doc_id(self, database, table, key):
        return f"{table.name}_" + "_".join(str(value) for value in key)

    def text(self, column):
        return f"CAST({self.q(column)} AS CHAR)"

    async def create_database(self, name):
        admin = Db(self)
        try:
            # A prepared XA transaction of a run that stopped early keeps its locks, and the DROP would wait for them.
            for row in await admin.fetch("XA RECOVER"):
                data = row["data"]
                xid = data if isinstance(data, str) else data.decode()
                # The scenarios name their XA transactions after their database.
                if xid.startswith(f"{name}-"):
                    await admin.execute(f"XA ROLLBACK '{xid}'")
            await admin.execute(f"DROP DATABASE IF EXISTS {self.q(name)}")
            await admin.execute(f"CREATE DATABASE {self.q(name)}")
            await admin.execute(
                f"CREATE USER IF NOT EXISTS '{USER}'@'%' IDENTIFIED BY '{USER_PASSWORD}'"
            )
            await admin.execute(f"GRANT SELECT ON {self.q(name)}.* TO '{USER}'@'%'")
            await admin.execute(
                f"GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{USER}'@'%'"
            )
        finally:
            admin.close()
        return Db(self, name)

    def ddl(self, items, orders=3000):
        c = self.columns
        return [
            f"CREATE TABLE items (k bigint AUTO_INCREMENT PRIMARY KEY, {c}, pad varchar(300) DEFAULT (repeat('p', 200)), KEY (rid))",
            f"CREATE TABLE orders (tenant varchar(40) NOT NULL, seq int NOT NULL, {c}, PRIMARY KEY (tenant, seq), KEY (rid), KEY (seq))",
            f"CREATE TABLE tags (code varchar(60) NOT NULL PRIMARY KEY, {c}, KEY (rid))",
            f"CREATE TABLE blobs (id binary(16) NOT NULL PRIMARY KEY, {c}, KEY (rid))",
            f"CREATE TABLE fixed (k int NOT NULL PRIMARY KEY, {c})",
            "SET SESSION cte_max_recursion_depth = 10000000",
            f"INSERT INTO items (v) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < {items}) SELECT CONCAT('item ', n) FROM s",
            f"INSERT INTO orders (tenant, seq) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < {orders}) SELECT ELT(1 + n % 3, 'a_b', 'x%y', 'plain'), n FROM s",
            "INSERT INTO tags (code) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 1000) SELECT CONCAT(ELT(1 + n % 3, 'tag-', 't_g%', 'Tag '), n) FROM s",
            "INSERT INTO blobs (id) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 1000) SELECT UNHEX(REPLACE(UUID(), '-', '')) FROM s",
            "INSERT INTO fixed (k) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 500) SELECT n FROM s",
        ]

    async def prepare_tables(self, db, tables):
        pass

    def values(self, database, tables, port=None, **config):
        return {
            "host": "127.0.0.1",
            "port": port or self.port,
            "user": USER,
            "password": USER_PASSWORD,
            "database": database,
            "tables": tables,
            "ssl_enabled": False,
            "fetch_size": 1000,
            "retry_count": 3,
            "deconflicted_ids": pg.DECONFLICTED,
        } | config

    async def restart(self, db, hard=False):
        docker("kill" if hard else "stop", self.container, check_=False)
        docker("start", self.container)
        await db.wait()


class MSSQL:
    kind = "mssql"
    name = "SQL Server"
    schema = "dbo"
    begin = "BEGIN TRANSACTION"
    random_v = "CONVERT(varchar(32), HASHBYTES('MD5', CAST(NEWID() AS varchar(36))), 2)"
    new_uuid = "NEWID()"
    new_key = "NEXT VALUE FOR k_seq"
    now = "SYSUTCDATETIME()"
    columns = (
        "rid bigint NOT NULL DEFAULT (NEXT VALUE FOR rid_seq), "
        "v nvarchar(200) DEFAULT (CONVERT(varchar(32), HASHBYTES('MD5', CAST(NEWID() AS varchar(36))), 2)), "
        "u datetime2 NOT NULL DEFAULT (SYSUTCDATETIME())"
    )

    def __init__(self):
        self.port = int(os.environ.get("MSH_MSSQL_PORT", "19707"))
        self.container = os.environ.get("MSH_MSSQL_CONTAINER", "ms-mssql22")

    def connect(self, database=None, user="sa", password=PASSWORD, port=None):
        import pytds

        return pytds.connect(
            dsn="127.0.0.1",
            port=port or self.port,
            database=database or "master",
            user=user,
            password=password,
            autocommit=True,
            as_dict=True,
            login_timeout=30,
            timeout=600,
        )

    def q(self, name):
        return "[" + name.replace("]", "]]") + "]"

    def page(self, columns, rest, limit):
        return f"SELECT TOP ({limit}) {columns} {rest}"

    def stream(self, table):
        return f"table:{self.schema}.{table}"

    def field(self, table, column):
        return f"{self.schema}_{table}_{column}".lower()

    def doc_id(self, database, table, key):
        # The released ids have the key columns in the order of their names.
        ordered = [value for _, value in sorted(zip(table.key, key, strict=True))]
        return f"{database}_{self.schema}_{table.name}_" + "_".join(
            str(value) for value in ordered
        )

    def text(self, column):
        return f"CAST({self.q(column)} AS nvarchar(4000))"

    async def create_database(self, name):
        admin = Db(self)
        try:
            await admin.execute(
                f"IF DB_ID('{name}') IS NOT NULL BEGIN ALTER DATABASE {self.q(name)} SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE {self.q(name)}; END"
            )
            # DROP DATABASE leaves the capture and cleanup jobs of the database with SQL Server Agent. A capture job that is left
            # goes on scanning a new database of the same name, next to the job of that database, and can't be stopped through it.
            for row in await admin.fetch(
                f"SELECT name FROM msdb.dbo.sysjobs WHERE name LIKE N'cdc.{name}[_]c%'"
            ):
                job = row["name"].replace("'", "''")
                try:
                    await admin.execute(
                        f"EXEC msdb.dbo.sp_stop_job @job_name = N'{job}'"
                    )
                except Exception:
                    pass
                await admin.execute(f"EXEC msdb.dbo.sp_delete_job @job_name = N'{job}'")
            await admin.execute(f"CREATE DATABASE {self.q(name)}")
            await admin.execute(
                f"IF SUSER_ID('{USER}') IS NULL CREATE LOGIN {USER} WITH PASSWORD = '{USER_PASSWORD}', CHECK_POLICY = OFF"
            )
        finally:
            admin.close()
        db = Db(self, name)
        await db.execute("EXEC sys.sp_cdc_enable_db")
        await db.execute(f"CREATE USER {USER} FOR LOGIN {USER}")
        await db.execute(f"ALTER ROLE db_datareader ADD MEMBER {USER}")
        await db.execute(f"GRANT VIEW DATABASE STATE TO {USER}")
        return db

    def ddl(self, items, orders=3000):
        c = self.columns
        numbers = "FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects a CROSS JOIN sys.all_objects b) s"
        return [
            "CREATE SEQUENCE rid_seq AS bigint START WITH 1",
            "CREATE SEQUENCE k_seq AS bigint START WITH 1",
            f"CREATE TABLE items (k bigint NOT NULL PRIMARY KEY DEFAULT (NEXT VALUE FOR k_seq), {c}, pad varchar(300) DEFAULT (REPLICATE('p', 200)))",
            f"CREATE TABLE orders (tenant nvarchar(40) NOT NULL, seq int NOT NULL, {c}, PRIMARY KEY (tenant, seq))",
            f"CREATE TABLE tags (code nvarchar(60) NOT NULL PRIMARY KEY, {c})",
            f"CREATE TABLE blobs (id uniqueidentifier NOT NULL PRIMARY KEY DEFAULT (NEWID()), {c})",
            f"CREATE TABLE fixed (k int NOT NULL PRIMARY KEY, {c})",
            *(
                f"CREATE INDEX {table}_rid ON {table} (rid)"
                for table in ("items", "orders", "tags", "blobs")
            ),
            # The writers find orders by `seq`. Without an index every one of them scans and locks the table.
            "CREATE INDEX orders_seq ON orders (seq)",
            f"INSERT INTO items (v) SELECT TOP ({items}) CONCAT('item ', n) {numbers}",
            f"INSERT INTO orders (tenant, seq) SELECT TOP ({orders}) CHOOSE(1 + n % 3, 'a_b', 'x%y', 'plain'), n {numbers}",
            f"INSERT INTO tags (code) SELECT TOP (1000) CONCAT(CHOOSE(1 + n % 3, 'tag-', 't_g%', 'Tag '), n) {numbers}",
            f"INSERT INTO blobs (id) SELECT TOP (1000) NEWID() {numbers}",
            f"INSERT INTO fixed (k) SELECT TOP (500) n {numbers}",
        ]

    async def enable_table(self, db, table, instance=None):
        name = f", @capture_instance = N'{instance}'" if instance else ""
        await db.execute(
            f"EXEC sys.sp_cdc_enable_table @source_schema = N'{self.schema}', @source_name = N'{table}', @role_name = NULL{name}"
        )

    async def prepare_tables(self, db, tables):
        for table in tables:
            await self.enable_table(db, table)

    async def capture_job_runs(self, db):
        return bool(
            await db.fetchval(
                "SELECT COUNT(*) FROM msdb.dbo.sysjobactivity a JOIN msdb.dbo.sysjobs j ON j.job_id = a.job_id "
                f"WHERE j.name LIKE N'cdc.{db.database}[_]capture%' AND a.start_execution_date IS NOT NULL AND a.stop_execution_date IS NULL "
                "AND a.session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)"
            )
        )

    async def stop_capture(self, db):
        """Stops the capture job of the database and waits until it has ended, which takes a moment while it scans."""
        await db.execute("EXEC sys.sp_cdc_stop_job @job_type = N'capture'")

        async def _stopped():
            return not await self.capture_job_runs(db)

        await wait_for("the capture job to stop", _stopped, 180, 1)

    async def start_capture(self, db):
        if not await self.capture_job_runs(db):
            await db.execute("EXEC sys.sp_cdc_start_job @job_type = N'capture'")

    def values(self, database, tables, port=None, **config):
        return {
            "host": "127.0.0.1",
            "port": port or self.port,
            "username": USER,
            "password": USER_PASSWORD,
            "database": database,
            "schema": self.schema,
            "tables": tables,
            "ssl_enabled": False,
            "validate_host": False,
            "fetch_size": 1000,
            "retry_count": 3,
            "deconflicted_ids": pg.DECONFLICTED,
        } | config

    async def restart(self, db, hard=False):
        docker("kill" if hard else "stop", self.container, check_=False)
        docker("start", self.container)
        await db.wait(600)

        async def _online():
            try:
                return (
                    await db.fetchval(
                        f"SELECT state_desc FROM sys.databases WHERE name = '{db.database}'"
                    )
                    == "ONLINE"
                )
            except Exception:
                db.close()
                return False

        await wait_for("the database to be online", _online, 300, 2)


BACKENDS = {"mysql": MySQL, "mssql": MSSQL}
STREAMED = {
    "items": ["k"],
    "orders": ["tenant", "seq"],
    "tags": ["code"],
    "blobs": ["id"],
}
FIXED = {"fixed": ["k"]}
EVERY = STREAMED | FIXED


class Table(pg.Table):
    backend = None

    @property
    def stream(self):
        return self.backend.stream(self.name)

    def field(self, column):
        return self.backend.field(self.name, column)

    def sql(self):
        return self.backend.q(self.name)


def tables(backend, names=None):
    found = []
    for name in names or list(EVERY):
        table = Table(name, EVERY.get(name, ["k"]), schema=backend.schema or "")
        table.backend = backend
        # The text of binary and uuid keys in an id is left to the product.
        table.check_id = name != "blobs"
        found.append(table)
    return found


class Service(pg.Service):
    killpoint_script = os.path.join(HERE, "sqlkill.py")

    def __init__(self, backend, name, connector_ids, **options):
        options.setdefault("checkpoint_interval", 2)
        super().__init__(
            f"{backend.kind}-{name}",
            connector_ids,
            service_type=backend.kind,
            **options,
        )

    def kill(self):
        if self.alive():
            counts["kills"] += 1
        super().kill()


class Connector(pg.Connector):
    def __init__(self, backend, cid, database, tables="*", port=None, **config):
        self.backend = backend
        self.service_type = backend.kind
        self.source_name = backend.name
        self.cid = cid + SUFFIX
        self.index = f"search-{self.cid}"
        self.database = database
        self.schema = backend.schema
        self.es = es
        self.values = backend.values(database, tables, port=port, **config)
        self.error_seen_at = ""

    def doc_id(self, table, key):
        return self.backend.doc_id(self.database, table, key)

    async def select(self, streams):
        """`streams`: table -> mode. `None` clears the selection."""
        selected = [
            {"name": self.backend.stream(table), "sync_mode": mode}
            for table, mode in (streams or {}).items()
        ]
        await self.update({"selected_streams": selected})

    async def table_count(self, db, t):
        return await db.fetchval(f"SELECT count(*) AS n FROM {t.sql()}")

    async def table_rows(self, db, t):
        be = self.backend
        keys = "".join(f", {be.q(k)}" for k in t.key)
        return await db.fetch(
            f"SELECT {be.q(t.rid)} AS rid, {be.text(t.v)} AS v{keys} FROM {t.sql()}"
        )

    async def position(self):
        return ((await self.streaming_job()) or {}).get("position")

    async def pending_streams(self):
        """The streams of the streaming job that wait for a full sync that has not completed yet."""
        job = await self.streaming_job() or {}
        checkpoint = ((await self.raw()).get("sync_cursor") or {}).get(
            "checkpoint"
        ) or {}
        completed = checkpoint.get("completed_snapshot")
        return sorted(
            name
            for name, entry in (job.get("streams") or {}).items()
            if entry.get("snapshot") != "done"
            # A stream that waits names the full sync it does not start from. The next claim takes the snapshot of a later one.
            and (entry.get("start_position") or {}).get("snapshot") in (None, completed)
        )

    async def streaming_error(self):
        job = await self.streaming_job() or {}
        return job.get("error") or (job.get("restart") or {}).get("last_error")

    async def wait_streaming_error(self, text, timeout=180):
        """Waits for the streaming job to fail with an error that has `text`, and returns the error."""

        async def _failed():
            job = await self.streaming_job() or {}
            restart = job.get("restart") or {}
            error = restart.get("last_error") or job.get("error")
            at = restart.get("last_error_at") or ""
            # An error an earlier call returned is not the one this call waits for.
            if error and text.lower() in error.lower() and at > self.error_seen_at:
                self.error_seen_at = at
                return error
            return None

        try:
            return await wait_for(
                f"{self.cid}: a streaming error with '{text}'", _failed, timeout
            )
        except TimeoutError:
            return None

    async def full_syncs(self):
        return len(await self.jobs("full"))


class Rig:
    """One database, one connector, one service, writers and the delete monitor."""

    def __init__(
        self,
        backend,
        name,
        items=None,
        es_url=None,
        connector_port=None,
        config=None,
        streamed=None,
        extra_ddl=(),
        extra_tables=(),
        **service_options,
    ):
        self.backend = backend
        self.name = name
        self.database = f"h_{name}".replace("-", "_")
        self.cid = f"msh-{backend.kind}-{name}"
        self.items = items or (20000 if backend.kind == "mysql" else 4000)
        self.es_url = es_url
        self.connector_port = connector_port
        self.config = config or {}
        self.streamed = list(streamed or EVERY)
        self.extra_ddl = list(extra_ddl)
        self.extra_tables = list(extra_tables)
        self.service_options = service_options
        # Mappings the index gets before the first sync.
        self.mappings = None
        self.violations = []
        self.monitoring = False
        self.monitor_task = None
        self.ops = 0
        self.sequence = itertools.count(1_000_000)
        self._ops_lock = threading.Lock()

    async def start(self, select=True):
        be = self.backend
        self.db = await be.create_database(self.database)
        await self.db.script([*be.ddl(self.items), *self.extra_ddl])
        await be.prepare_tables(self.db, [*EVERY, *self.extra_tables])
        self.connector = Connector(
            be, self.cid, self.database, port=self.connector_port, **self.config
        )
        await self.connector.create()
        if self.mappings:
            await es.indices.create(index=self.connector.index, mappings=self.mappings)
        self.service = self.new_service(self.name)
        self.service.start()
        await self.connector.configure(timeout=300)
        if select:
            await self.connector.select(
                dict.fromkeys([*self.streamed, *self.extra_tables], "streaming")
            )

    def new_service(self, name, **options):
        return Service(
            self.backend,
            name,
            [self.cid.removesuffix(SUFFIX) if SUFFIX else self.cid],
            es_url=self.es_url,
            **(self.service_options | options),
        )

    async def first_sync(self, timeout=1800):
        await self.connector.sync("full", timeout=timeout)
        await self.clean("first full sync", list(EVERY))
        self.monitor_task = asyncio.create_task(self.monitor())
        await self.connector.start_streaming()

    async def monitor(self):
        """A document of a table that never changes must never disappear, whatever fails."""
        self.monitoring = True
        stream = self.backend.stream("fixed")
        while self.monitoring:
            try:
                count = (
                    await es.count(
                        index=self.connector.index,
                        query={"term": {"_sync_stream": stream}},
                    )
                )["count"]
                if count != 500:
                    self.violations.append((time.strftime("%H:%M:%S"), count))
            except Exception:
                pass
            await asyncio.sleep(0.4)

    def check_monitor(self, label):
        check(
            not self.violations,
            f"{label}: no document of an unchanged table was ever deleted"
            + (f" (violations: {self.violations[:5]})" if self.violations else ""),
        )

    def churn_round(self, connection, r, moves=True):
        """One transaction over the four streamed tables: inserts, updates, deletes and key changes."""
        be = self.backend
        cursor = connection.cursor()

        def run(statement, parameters=None):
            cursor.execute(statement, parameters or None)
            return list(cursor.fetchall()) if cursor.description else []

        n = next(self.sequence)
        run(be.begin)
        try:
            values = ", ".join(f"('new {n} {i}')" for i in range(10))
            run(f"INSERT INTO items (v) VALUES {values}")
            bounds = run("SELECT MIN(k) AS low, MAX(k) AS high FROM items")[0]
            start = r.randint(bounds["low"] or 0, bounds["high"] or 0)
            ids = [
                row["k"]
                for row in run(
                    be.page("k", f"FROM items WHERE k >= {start} ORDER BY k", 24)
                )
            ]
            if ids:
                some = ", ".join(str(k) for k in ids[:16])
                run(
                    f"UPDATE items SET v = {be.random_v}, u = {be.now} WHERE k IN ({some})"
                )
                gone = ", ".join(str(k) for k in ids[16:19])
                if gone:
                    run(f"DELETE FROM items WHERE k IN ({gone})")
                if moves and len(ids) > 20:
                    moved = ", ".join(str(k) for k in ids[19:21])
                    run(
                        f"UPDATE items SET k = {be.new_key}, v = 'moved' WHERE k IN ({moved})"
                    )
            seq = r.randint(1, 3000)
            run(
                f"UPDATE orders SET v = {be.random_v} WHERE seq BETWEEN {seq} AND {seq + 9}"
            )
            run(
                f"INSERT INTO orders (tenant, seq) VALUES ('new_%', {n}), ('a_b', {n}), ('plain', {n})"
            )
            run(f"DELETE FROM orders WHERE seq IN ({seq + 20}, {seq + 21})")
            if moves:
                run(
                    f"UPDATE orders SET tenant = 'moved' WHERE tenant = 'plain' AND seq = {seq + 30}"
                )
            run(f"INSERT INTO tags (code) VALUES ('new-{n}'), ('n_w%{n}')")
            codes = [
                row["code"]
                for row in run(
                    be.page(
                        "code",
                        f"FROM tags WHERE rid >= (SELECT MIN(rid) FROM tags) + {r.randint(0, 900)} ORDER BY rid",
                        6,
                    )
                )
            ]
            for index, code in enumerate(codes):
                if index < 4:
                    run(f"UPDATE tags SET v = {be.random_v} WHERE code = %s", (code,))
                elif index == 4:
                    run("DELETE FROM tags WHERE code = %s", (code,))
                elif moves:
                    run(
                        "UPDATE tags SET code = %s WHERE code = %s",
                        (f"renamed {n}", code),
                    )
            run(f"INSERT INTO blobs (id) VALUES ({be.new_uuid}), ({be.new_uuid})")
            rids = [
                row["rid"]
                for row in run(
                    be.page(
                        "rid",
                        f"FROM blobs WHERE rid >= (SELECT MIN(rid) FROM blobs) + {r.randint(0, 900)} ORDER BY rid",
                        5,
                    )
                )
            ]
            if rids:
                some = ", ".join(str(rid) for rid in rids[:3])
                run(f"UPDATE blobs SET v = {be.random_v} WHERE rid IN ({some})")
                if len(rids) > 3:
                    run(f"DELETE FROM blobs WHERE rid = {rids[3]}")
                if moves and len(rids) > 4:
                    run(f"UPDATE blobs SET id = {be.new_uuid} WHERE rid = {rids[4]}")
            run("COMMIT")
        except BaseException:
            try:
                run("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            cursor.close()

    def _writer(self, stop, pause, moves, seed):
        r = random.Random(seed)
        connection = None
        while not stop.is_set():
            try:
                if connection is None:
                    connection = self.db.connect()
                self.churn_round(connection, r, moves)
                with self._ops_lock:
                    self.ops += 1
            except Exception:
                try:
                    if connection is not None:
                        connection.close()
                except Exception:
                    pass
                connection = None
                stop.wait(0.5)
            stop.wait(pause)
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass

    def writers(self, count=2, pause=None, moves=True):
        if pause is None:
            pause = 0.1 if self.backend.kind == "mysql" else 0.3
        stop = threading.Event()
        threads = [
            threading.Thread(
                target=self._writer,
                args=(stop, pause, moves, self.ops * 31 + index),
                daemon=True,
            )
            for index in range(count)
        ]
        for thread in threads:
            thread.start()

        async def _stop():
            stop.set()
            for thread in threads:
                await asyncio.to_thread(thread.join, 120)

        return _stop

    async def write(self, rounds=3, moves=True):
        """A few rounds of the writers' changes, done when it returns."""
        r = random.Random(self.ops + 17)

        def _rounds():
            connection = self.db.connect()
            done = failed = 0
            try:
                while done < rounds:
                    try:
                        self.churn_round(connection, r, moves)
                    except Exception:
                        # Rows locked by a transaction the scenario holds open.
                        failed += 1
                        if failed > 50:
                            raise
                        continue
                    done += 1
                    self.ops += 1
            finally:
                connection.close()

        await asyncio.to_thread(_rounds)

    async def clean(self, label, names=None, timeout=0, allow=("orphans",)):
        return await self.connector.expect_clean(
            self.db,
            tables(self.backend, names or list(STREAMED)),
            label,
            allow=allow,
            timeout=timeout,
        )

    async def abandon_content_jobs(self):
        """What the job cleanup does after five minutes without a report from a killed full or incremental sync."""
        for job in await self.connector.jobs(
            statuses=("in_progress", "pending", "canceling")
        ):
            if job["job_type"] in ("full", "incremental"):
                await es.update(
                    index=".elastic-connectors-sync-jobs",
                    id=job["id"],
                    doc={"status": "error", "error": "killed by the test"},
                    refresh=True,
                )
        await self.connector.update({"last_sync_status": "error"})

    async def streaming_recovers(self, label, timeout=300, full_sync_allowed=False):
        """Waits for a streaming job in progress. A stream that lost its snapshot fails the check unless a full sync is the documented outcome."""
        start = time.monotonic()
        while time.monotonic() - start < timeout:
            job = await self.connector.streaming_job() or {}
            pending = await self.connector.pending_streams()
            if job.get("status") == "in_progress" and not pending:
                return True
            if pending and not await self.connector.jobs(
                "full", ("pending", "in_progress")
            ):
                if full_sync_allowed:
                    log(
                        f"{label}: {pending} wait for a snapshot, running the full sync the error asks for"
                    )
                else:
                    check(
                        False,
                        f"{label}: streaming continues without a full sync (streams that wait for one: {pending}, error: {str(await self.connector.streaming_error())[:300]})",
                    )
                await self.connector.sync("full", timeout=1800)
            await asyncio.sleep(1)
        job = await self.connector.streaming_job() or {}
        check(
            False,
            f"{label}: a streaming job runs again within {timeout}s (status {job.get('status')}, restart {job.get('restart')})",
        )
        return False

    async def stop(self):
        self.monitoring = False
        if self.monitor_task is not None:
            try:
                await asyncio.wait_for(self.monitor_task, 5)
            except Exception:
                pass
        self.service.stop()
        self.db.close()


async def run(main, name):
    """Runs a scenario and prints its result line."""
    error = None
    try:
        await main()
    except Exception as e:
        error = f"{type(e).__name__}: {e}"
        check(False, f"the scenario ran to its end ({error[:400]})")
        import traceback

        traceback.print_exc()
    finally:
        await es.close()
    result = {
        "checks": counts["checks"],
        "failed": len(failures),
        "kills": counts["kills"],
        "minutes": round((time.monotonic() - pg.started) / 60, 1),
    }
    print()
    for failure in failures:
        print(f"  - {failure}")
    print(
        f"RESULT {name}: {'FAIL' if failures else 'PASS'} {json.dumps(result)}",
        flush=True,
    )
    with open(os.path.join(LOGS, "results.jsonl"), "a") as f:
        f.write(
            json.dumps(
                {
                    "scenario": name,
                    "passed": not failures,
                    **result,
                    "failures": failures,
                }
            )
            + "\n"
        )
    print("FAILED" if failures else "ALL CHECKS PASSED")
    raise SystemExit(1 if failures else 0)
