#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import re
from ipaddress import (
    IPv4Address,
    IPv4Interface,
    IPv4Network,
    IPv6Address,
    IPv6Interface,
    IPv6Network,
)
from uuid import UUID

from asyncpg.exceptions._base import InternalClientError
from asyncpg.types import (
    BitString,
    Box,
    Circle,
    Line,
    LineSegment,
    Path,
    Point,
    Polygon,
)
from connectors_sdk.utils import iso_utc
from sqlalchemy.exc import ProgrammingError

from connectors.sources.postgresql.client import PostgreSQLClient
from connectors.sources.postgresql.validator import PostgreSQLAdvancedRulesValidator
from connectors.sources.shared.database.generic_database import (
    DEFAULT_FETCH_SIZE,
    DEFAULT_RETRY_COUNT,
    ID_ANY,
    ID_BOOLEAN,
    ID_INTEGER,
    ID_NUMBER,
    ID_TEMPORAL,
    ID_UUID,
    QueryIdColumnsError,
    Row,
    SqlDocumentIds,
    check_fetch_size,
    document_id_configuration,
    hash_id,
    id_text,
    map_column_names,
)

INTEGER_TYPES = ("smallint", "integer", "bigint")
FLOAT_TYPES = ("real", "double precision", "numeric")
CHARACTER_TYPE = re.compile(r"character(?: varying)?\((\d+)\)")
DATETIME_CATEGORY = "D"


def id_values(type_, category):
    """The text a key column of this type can put into a document id."""
    if type_ in INTEGER_TYPES:
        return ID_INTEGER
    if type_ == "boolean":
        return ID_BOOLEAN
    if type_ == "uuid":
        return ID_UUID
    if type_.endswith("[]"):
        return ID_ANY
    if type_.startswith(FLOAT_TYPES):
        return ID_NUMBER
    if category == DATETIME_CATEGORY:
        return ID_TEMPORAL
    limited = CHARACTER_TYPE.fullmatch(type_)
    if limited:
        return id_text(int(limited.group(1)))
    return ID_ANY


class PostgreSQLDataSource(SqlDocumentIds):
    """PostgreSQL"""

    name = "PostgreSQL"
    service_type = "postgresql"
    advanced_rules_enabled = True

    def __init__(self, configuration):
        """Setup connection to the PostgreSQL database-server configured by user

        Args:
            configuration (DataSourceConfiguration): Instance of DataSourceConfiguration class.
        """
        super().__init__(configuration=configuration)
        self.database = self.configuration["database"]
        self.schema = self.configuration["schema"]
        self.postgresql_client = PostgreSQLClient(
            host=self.configuration["host"],
            port=self.configuration["port"],
            user=self.configuration["username"],
            password=self.configuration["password"],
            database=self.configuration["database"],
            schema=self.configuration["schema"],
            tables=self.configuration["tables"],
            ssl_enabled=self.configuration["ssl_enabled"],
            ssl_ca=self.configuration["ssl_ca"],
            retry_count=self.configuration["retry_count"],
            fetch_size=self.configuration["fetch_size"],
            advanced_rules_statement_timeout=self.configuration[
                "advanced_rules_statement_timeout"
            ],
            logger_=self._logger,
        )

    def _set_internal_logger(self):
        self.postgresql_client.set_logger(self._logger)

    @classmethod
    def get_default_configuration(cls):
        return {
            "host": {
                "label": "Host",
                "order": 1,
                "type": "str",
            },
            "port": {
                "display": "numeric",
                "label": "Port",
                "order": 2,
                "type": "int",
            },
            "username": {
                "label": "Username",
                "order": 3,
                "type": "str",
            },
            "password": {
                "label": "Password",
                "order": 4,
                "sensitive": True,
                "type": "str",
            },
            "database": {
                "label": "Database",
                "order": 5,
                "type": "str",
            },
            "schema": {
                "label": "Schema",
                "order": 6,
                "type": "str",
            },
            "tables": {
                "display": "textarea",
                "label": "Comma-separated list of tables",
                "options": [],
                "order": 7,
                "tooltip": "This configurable field is ignored when Advanced Sync Rules are used.",
                "type": "list",
                "value": "*",
            },
            "fetch_size": {
                "default_value": DEFAULT_FETCH_SIZE,
                "display": "numeric",
                "label": "Rows fetched per request",
                "order": 8,
                "required": False,
                "type": "int",
                "ui_restrictions": ["advanced"],
                "validations": [{"type": "greater_than", "constraint": 0}],
            },
            "retry_count": {
                "default_value": DEFAULT_RETRY_COUNT,
                "display": "numeric",
                "label": "Retries per request",
                "order": 9,
                "required": False,
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            "ssl_enabled": {
                "display": "toggle",
                "label": "Enable SSL verification",
                "order": 10,
                "type": "bool",
                "value": False,
            },
            "ssl_ca": {
                "depends_on": [{"field": "ssl_enabled", "value": True}],
                "label": "SSL certificate",
                "order": 11,
                "type": "str",
            },
            "advanced_rules_statement_timeout": {
                "default_value": 0,
                "display": "numeric",
                "label": "Advanced sync rule statement timeout (seconds)",
                "order": 12,
                "required": False,
                "tooltip": "The database cancels an advanced sync rule query when it needs longer than this to return the next batch of rows. 0 means no limit.",
                "type": "int",
                "ui_restrictions": ["advanced"],
            },
            **document_id_configuration(order=13),
        }

    def advanced_rules_validators(self):
        return [PostgreSQLAdvancedRulesValidator(self)]

    async def validate_config(self):
        await super().validate_config()
        check_fetch_size(self.configuration["fetch_size"])

    async def close(self):
        await self.postgresql_client.close()

    async def ping(self):
        """Verify the connection with the database-server configured by user"""
        self._logger.debug("Pinging the PostgreSQL instance")
        try:
            await self.postgresql_client.ping()
        except Exception as e:
            msg = f"Can't connect to Postgresql on {self.postgresql_client.host}."
            raise Exception(msg) from e

    def serialize(self, doc):
        """Override base serialize to handle PostgreSQL-specific types.

        PostgreSQL connector uses asyncpg which returns special Python objects for certain
        PostgreSQL data types that need to be serialized to strings:
        - Network types (INET, CIDR) -> ipaddress module objects
        - UUID type -> uuid.UUID objects
        - Geometric types (POINT, LINE, POLYGON, etc.) -> asyncpg.types objects
        - BitString type (BIT, VARBIT) -> asyncpg.types.BitString objects

        Args:
            doc (Dict): Dictionary to be serialized

        Returns:
            doc (Dict): Serialized version of dictionary
        """

        def _serialize(value):
            """Serialize input value with respect to its datatype.

            Args:
                value (Any): Value to be serialized

            Returns:
                value (Any): Serialized version of input value.
            """
            match value:
                case (
                    IPv4Address()
                    | IPv6Address()
                    | IPv4Interface()
                    | IPv6Interface()
                    | IPv4Network()
                    | IPv6Network()
                ):
                    return str(value)
                case UUID():
                    return str(value)
                case Point():
                    return f"({value.x}, {value.y})"
                case LineSegment():
                    return (
                        f"[({value.p1.x}, {value.p1.y}), ({value.p2.x}, {value.p2.y})]"
                    )
                case Box():
                    return f"[({value.high.x}, {value.high.y}), ({value.low.x}, {value.low.y})]"
                case Polygon():
                    # Polygon inherits from Path, so check it first
                    coords = [(p.x, p.y) for p in value.points]
                    return str(coords)
                case Path():
                    coords = [(p.x, p.y) for p in value.points]
                    status = "closed" if value.is_closed else "open"
                    return f"{status} {str(coords)}"
                case Line() | Circle():
                    return str(value)
                case BitString():
                    return value.as_string()
                case list() | tuple():
                    return [_serialize(item) for item in value]
                case dict():
                    return {k: _serialize(v) for k, v in value.items()}
                case _:
                    return value

        for key, value in doc.items():
            doc[key] = _serialize(value)

        return super().serialize(doc)

    def row2doc(self, row, doc_id, table):
        row.update(
            {
                "_id": doc_id,
                "_timestamp": iso_utc(),
                "database": self.database,
                "table": table,
                "schema": self.schema,
            }
        )
        return row

    async def get_primary_key(self, tables):
        self._logger.debug(f"Extracting primary keys for tables: {tables}")
        primary_key_columns = []
        for table in tables:
            primary_key_columns.extend(
                await self.postgresql_client.get_table_primary_key(table)
            )

        return (
            map_column_names(
                column_names=primary_key_columns, schema=self.schema, tables=tables
            ),
            primary_key_columns,
        )

    def _id_prefix(self, tables):
        return f"{self.database}_{self.schema}_{'_'.join(sorted(tables))}"

    def _id_names(self):
        return [self.database, self.schema]

    def _doc_id(self, tables, row, key_names, key_columns=None):
        if self._deconflicted_ids:
            return self._deconflicted_id(tables, row, key_names, key_columns)
        return f"{self.database}_{self.schema}_{hash_id(list(tables), row, key_names)}"

    async def _key_id_values(self, table):
        types = await self.postgresql_client.get_table_primary_key_types(table)
        return [
            id_values(*types[column]) if column in types else ID_ANY
            for column in await self.postgresql_client.get_table_primary_key(table)
        ]

    async def _check_rule_ids(self, rules):
        queries = []
        for rule in rules:
            tables = rule.get("tables")
            id_columns = (
                rule.get("id_columns") or (await self.get_primary_key(tables=tables))[0]
            )
            queries.append((tables, self._id_prefix(tables), len(id_columns)))
        self._check_query_ids(queries)

    async def fetch_documents_from_table(self, table):
        """Fetches all the table entries and format them in Elasticsearch documents

        Args:
            table (str): Name of table

        Yields:
            Dict: Document to be indexed
        """
        self._logger.info(f"Fetching records for table '{table}'")
        try:
            docs_generator = self._yield_all_docs_from_tables(table=table)
            async for doc in docs_generator:
                yield doc
        except (InternalClientError, ProgrammingError) as exception:
            self._logger.warning(
                f"Something went wrong while fetching document for table '{table}'. Error: {exception}"
            )
            raise

    async def fetch_documents_from_query(
        self, tables, query, id_columns, id_column_names=None
    ):
        """Fetches all the data from the given query and format them in Elasticsearch documents

        Args:
            tables (str): List of tables
            query (str): Database Query

        Yields:
            Dict: Document to be indexed
        """
        self._logger.info(
            f"Fetching records for {tables} tables using custom query: {query}"
        )
        try:
            docs_generator = self._yield_docs_custom_query(
                tables=tables,
                query=query,
                id_columns=id_columns,
                id_column_names=id_column_names,
            )
            async for doc in docs_generator:
                yield doc
        except (InternalClientError, ProgrammingError) as exception:
            self._logger.warning(
                f"Something went wrong while fetching document for query '{query}' and tables {', '.join(tables)}. Error: {exception}"
            )
            raise

    async def _yield_docs_custom_query(
        self, tables, query, id_columns, id_column_names=None
    ):
        """`id_column_names` are the id columns of the rule as it has them, `id_columns` their field names."""
        primary_key_columns, key_columns = await self.get_primary_key(tables=tables)

        if id_columns:
            primary_key_columns, key_columns = id_columns, id_column_names

        if not primary_key_columns:
            raise QueryIdColumnsError.no_key(tables, query)

        async for row in self.yield_rows_for_query(
            primary_key_columns=primary_key_columns, tables=tables, query=query
        ):
            doc_id = self._doc_id(tables, row, primary_key_columns, key_columns)

            yield self.serialize(doc=self.row2doc(row=row, doc_id=doc_id, table=tables))

    async def _yield_all_docs_from_tables(self, table):
        keys, order_by_columns = await self.get_primary_key(tables=[table])
        if not keys:
            self._logger.warning(
                f"Skipping table '{table}' from database '{self.database}' since no primary key is associated with it. Assign primary key to the table to index it in the next sync interval."
            )
            return

        if len(keys) > 1:
            await self._warn_ambiguous_key(table, self._key_id_values, order_by_columns)
        # Read page by page without one, a row whose key moves behind the reader is missed and its document deleted.
        snapshot = await self.postgresql_client.table_snapshot()
        try:
            async for row in self.yield_rows_for_query(
                primary_key_columns=keys,
                tables=[table],
                order_by_columns=order_by_columns,
                snapshot=snapshot,
            ):
                doc_id = self._doc_id([table], row, keys, order_by_columns)
                yield self.serialize(
                    doc=self.row2doc(row=row, doc_id=doc_id, table=table)
                )
        finally:
            if snapshot is not None:
                await snapshot.close()

    async def yield_rows_for_query(
        self,
        primary_key_columns,
        tables,
        query=None,
        order_by_columns=None,
        snapshot=None,
    ):
        if query is None:
            streamer = self.postgresql_client.data_streamer(
                table=tables[0], order_by_columns=order_by_columns, snapshot=snapshot
            )
        else:
            streamer = self.postgresql_client.data_streamer(query=query)

        try:
            columns = await anext(streamer)
            column_names = map_column_names(
                column_names=columns, schema=self.schema, tables=tables
            )

            missing = set(primary_key_columns) - set(column_names)
            if missing:
                raise QueryIdColumnsError.not_returned(tables, query, missing)

            async for row in streamer:
                yield Row(column_names, columns, row)
        finally:
            await streamer.aclose()

    async def get_docs(self, filtering=None):  # pyright: ignore[reportIncompatibleMethodOverride]
        """Executes the logic to fetch databases, tables and rows in async manner.

        Yields:
            dictionary: Row dictionary containing meta-data of the row.
        """
        self._logger.info("Successfully connected to Postgresql.")
        if filtering and filtering.has_advanced_rules():
            advanced_rules = filtering.get_advanced_rules()
            self._logger.info(
                f"Fetching records from the database using advanced sync rules: {advanced_rules}"
            )
            await self._check_rule_ids(advanced_rules)
            for rule in advanced_rules:
                query = rule.get("query")
                tables = rule.get("tables")
                id_columns = rule.get("id_columns")
                if id_columns:
                    id_columns = map_column_names(
                        column_names=id_columns, schema=self.schema, tables=tables
                    )
                async for row in self.fetch_documents_from_query(
                    tables=tables,
                    query=query,
                    id_columns=id_columns,
                    id_column_names=rule.get("id_columns"),
                ):
                    yield row, None

        else:
            tables = [
                table async for table in self.postgresql_client.get_tables_to_fetch()
            ]
            await self._check_table_ids(
                {table: self._id_prefix([table]) for table in tables},
                self._key_id_values,
            )
            for table in tables:
                async for row in self.fetch_documents_from_table(
                    table=table,
                ):
                    yield row, None

            if not tables:
                self._logger.warning(
                    f"Fetched 0 tables for schema: {self.schema} and database: {self.database}"
                )
