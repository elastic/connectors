#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the PostgreSQL database source class methods"""

import asyncio
import ssl
from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
from ipaddress import (
    IPv4Address,
    IPv4Interface,
    IPv4Network,
    IPv6Address,
    IPv6Interface,
    IPv6Network,
)
from unittest.mock import ANY, AsyncMock, Mock, patch
from uuid import UUID

import pytest
from asyncpg.exceptions import (
    AdminShutdownError,
    ConnectionDoesNotExistError,
    QueryCanceledError,
    ReadOnlySQLTransactionError,
    UndefinedTableError,
)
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
from connectors_sdk.filtering.validation import Filter, SyncRuleValidationResult
from connectors_sdk.source import (
    STREAM_FIELD,
    Checkpoint,
    ConfigurableFieldValueError,
    DataSourceConfiguration,
)
from connectors_sdk.utils import iso_utc
from freezegun import freeze_time
from sqlalchemy.exc import DBAPIError, ProgrammingError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.ext.asyncio.engine import AsyncEngine

from connectors.sources.postgresql import (
    PostgreSQLAdvancedRulesValidator,
    PostgreSQLClient,
    PostgreSQLDataSource,
    PostgreSQLQueries,
)
from connectors.sources.postgresql.client import Column, TableSnapshot
from connectors.sources.postgresql.datasource import id_values, primary_key
from connectors.sources.postgresql.queries import POSITION_COLUMN
from connectors.sources.shared.database.generic_database import QueryIdColumnsError
from tests.sources.support import create_source as create_source_with_defaults


def create_source(klass, **extras):
    return create_source_with_defaults(klass, **({"deconflicted_ids": False} | extras))


ADVANCED_SNIPPET = "advanced_snippet"
POSTGRESQL_CONNECTION_STRING = (
    "postgresql+asyncpg://admin:changme@127.0.0.1:5432/testdb"
)
SCHEMA = "public"
TABLE = "emp_table"
CUSTOMER_TABLE = "customer"

TIME = iso_utc()

ID_ONE = "id1"
ID_TWO = "id2"
ID_THREE = "id3"


@asynccontextmanager
async def create_postgresql_source():
    async with create_source(
        PostgreSQLDataSource,
        host="127.0.0.1",
        port="9090",
        database="xe",
        tables="*",
        schema=SCHEMA,
    ) as source:
        yield source


def documents(items):
    return [item[0] for item in items if not isinstance(item, Checkpoint)]


class MockSsl:
    """This class contains methods which returns dummy ssl context"""

    def load_verify_locations(self, cadata):
        """This method verify locations"""
        pass


class ConnectionAsync:
    """This class creates dummy connection with database and return dummy cursor"""

    def __init__(self):
        self.queries = []

    def __await__(self):
        return self.__aenter__().__await__()

    async def __aenter__(self):
        """Make a dummy database connection and return it"""
        return self

    async def __aexit__(self, exception_type, exception_value, exception_traceback):
        """Make sure the dummy database connection gets closed"""
        pass

    async def close(self):
        pass

    async def execution_options(self, **kwargs):
        return self

    async def execute(self, query, parameters=None):
        """This method returns dummy cursor"""
        self.queries.append(str(query))
        return CursorAsync(query=query)

    async def stream(self, query):
        self.queries.append(str(query))
        return CursorAsync(query=query)


class CursorAsync:
    """This class contains methods which returns dummy response"""

    async def __aenter__(self):
        """Make a dummy database connection and return it"""
        return self

    def __init__(self, *args, **kw):
        """Setup dummy cursor"""
        self.query = kw["query"]
        self.first_call = True

    def keys(self):
        """Return Columns of table

        Returns:
            list: List of columns
        """
        if str(self.query).startswith("SELECT *, ARRAY"):
            return ["ids", "names", POSITION_COLUMN]
        return ["ids", "names"]

    def fetchmany(self, size):
        """This method returns response of fetchmany

        Args:
            size (int): Number of rows

        Returns:
            list: List of rows
        """
        if self.first_call:
            self.first_call = False

            self.query = str(self.query)
            query_object = PostgreSQLQueries()
            if self.query == query_object.all_tables(database="xe", schema=SCHEMA):
                return [(TABLE,)]
            elif self.query == query_object.table_primary_key(
                schema=SCHEMA, table=TABLE
            ):
                return [("ids",)]
            elif self.query == query_object.table_primary_key(
                schema=SCHEMA, table=CUSTOMER_TABLE
            ):
                return [("ids",)]
            elif self.query == query_object.existing_tables(schema=SCHEMA):
                return [(TABLE,), (CUSTOMER_TABLE,)]
            elif self.query == query_object.table_columns(schema=SCHEMA, table=TABLE):
                return [("ids", "integer", "N", 0), ("names", "text", "S", None)]
            elif self.query == query_object.schema_columns(schema=SCHEMA):
                return [
                    (TABLE, "ids", "integer", "N", 0),
                    (TABLE, "names", "text", "S", None),
                    (CUSTOMER_TABLE, "ids", "integer", "N", 0),
                ]
            elif self.query.startswith("SELECT *, ARRAY"):
                return [(1, "abcd", ["1"]), (2, "xyz", ["2"])]
            elif self.query.lower() == "select * from customer":
                return [(1, "customer_1"), (2, "customer_2")]
            elif self.query == query_object.ping():
                return [(2,)]
            else:
                return [
                    (
                        1,
                        "abcd",
                    ),
                    (
                        2,
                        "xyz",
                    ),
                ]
        return []

    def fetchall(self):
        return self.fetchmany(size=None)

    async def partitions(self, size):
        yield self.fetchmany(size=size)

    async def __aexit__(self, exception_type, exception_value, exception_traceback):
        """Make sure the dummy database connection gets closed"""
        pass


def test_get_connect_args():
    """This function test _get_connect_args with dummy certificate"""
    # Setup
    client = PostgreSQLClient(
        host="",
        port="",
        user="",
        password="",
        database="",
        schema="",
        tables="*",
        ssl_enabled=True,
        ssl_ca="-----BEGIN CERTIFICATE----- Certificate -----END CERTIFICATE-----",
        logger_=None,
    )

    # Execute
    with patch.object(ssl, "create_default_context", return_value=MockSsl()):
        client._get_connect_args()


@pytest.mark.asyncio
async def test_postgresql_ping():
    # Setup
    async with create_postgresql_source() as source:
        with patch.object(AsyncEngine, "connect", return_value=ConnectionAsync()):
            await source.ping()

        await source.close()


@pytest.mark.asyncio
async def test_ping():
    async with create_postgresql_source() as source:
        with patch.object(AsyncEngine, "connect", return_value=ConnectionAsync()):
            await source.ping()


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_ping_negative():
    with pytest.raises(Exception):
        async with create_source(PostgreSQLDataSource, port=5432) as source:
            with patch.object(AsyncEngine, "connect", side_effect=Exception()):
                await source.ping()


@pytest.mark.parametrize(
    "advanced_rules, expected_validation_result",
    [
        (
            # valid: empty array should be valid
            [],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: empty object should also be valid -> default value in Kibana
            {},
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: valid queries
            [
                {
                    "tables": ["emp_table"],
                    "query": "select * from emp_table",
                }
            ],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # invalid: tables not present in database
            [
                {
                    "tables": ["table_name"],
                    "query": "select * from table_name",
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables key missing
            [{"query": "select * from table_name"}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: invalid key
            [
                {
                    "tables": "table_name",
                    "query": "select * from table_name",
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables can be empty
            [
                {
                    "tables": [],
                    "query": "select * from table_name",
                }
            ],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validation(advanced_rules, expected_validation_result):
    async with create_source(
        PostgreSQLDataSource, database="xe", tables="*", schema="public", port=5432
    ) as source:
        with patch.object(AsyncEngine, "connect", return_value=ConnectionAsync()):
            validation_result = await PostgreSQLAdvancedRulesValidator(source).validate(
                advanced_rules
            )

            assert validation_result == expected_validation_result


@pytest.mark.parametrize(
    "advanced_rules, id_in_source, expected_validation_result",
    [
        (
            # valid: empty array should be valid
            [],
            [ID_ONE],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: empty object should also be valid -> default value in Kibana
            {},
            [ID_ONE],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: valid queries
            [
                {
                    "tables": ["emp_table"],
                    "query": "select * from emp_table",
                    "id_columns": [ID_ONE],
                }
            ],
            [ID_ONE],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # valid: id_columns field missing
            [
                {
                    "tables": ["emp_table"],
                    "query": "select * from emp_table",
                    "id_columns": [ID_ONE],
                }
            ],
            [ID_ONE],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
        ),
        (
            # invalid: tables not present in database
            [
                {
                    "tables": ["table_name"],
                    "query": "select * from table_name",
                    "id_columns": [ID_ONE],
                }
            ],
            [ID_ONE],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables key missing
            [{"query": "select * from table_name", "id_columns": [ID_ONE]}],
            [ID_ONE],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: invalid key
            [
                {
                    "tables": "table_name",
                    "query": "select * from table_name",
                    "id_columns": [ID_ONE],
                }
            ],
            [],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
        (
            # invalid: tables can be empty
            [
                {
                    "tables": [],
                    "query": "select * from table_name",
                    "id_columns": [ID_ONE],
                }
            ],
            [ID_ONE],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
        ),
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validation_when_id_in_source_available(
    advanced_rules, id_in_source, expected_validation_result
):
    async with create_source(
        PostgreSQLDataSource, database="xe", tables="*", schema="public", port=5432
    ) as source:
        with patch.object(AsyncEngine, "connect", return_value=ConnectionAsync()):
            validation_result = await PostgreSQLAdvancedRulesValidator(source).validate(
                advanced_rules
            )

            assert validation_result == expected_validation_result


@freeze_time(TIME)
@pytest.mark.asyncio
async def test_get_docs():
    # Setup
    async with create_postgresql_source() as source:
        with patch.object(AsyncEngine, "connect", return_value=ConnectionAsync()):
            source.engine = create_async_engine(POSTGRESQL_CONNECTION_STRING)
            actual_response = []
            expected_response = [
                {
                    "public_emp_table_ids": 1,
                    "public_emp_table_names": "abcd",
                    "_id": "xe_public_emp_table_1",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": "emp_table",
                    "schema": "public",
                },
                {
                    "public_emp_table_ids": 2,
                    "public_emp_table_names": "xyz",
                    "_id": "xe_public_emp_table_2",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": "emp_table",
                    "schema": "public",
                },
            ]

            # Execute
            async for item in source.get_docs():
                actual_response.append(item)

            # Assert
            assert documents(actual_response) == [
                doc | {STREAM_FIELD: "table:public.emp_table"}
                for doc in expected_response
            ]
            assert actual_response[-1] == Checkpoint(
                "table:public.emp_table", {"pk": ["2"], "cursor": None}, complete=True
            )


@freeze_time(TIME)
@pytest.mark.parametrize(
    "filtering, expected_response",
    [
        # Configured valid query
        (
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [
                            {
                                "tables": ["emp_table"],
                                "query": "select * from emp_table",
                            },
                        ]
                    }
                }
            ),
            [
                {
                    "public_emp_table_ids": 1,
                    "public_emp_table_names": "abcd",
                    "_id": "xe_public_emp_table_1",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "public",
                },
                {
                    "public_emp_table_ids": 2,
                    "public_emp_table_names": "xyz",
                    "_id": "xe_public_emp_table_2",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "public",
                },
            ],
        ),
        (
            # Configured multiple rules
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [
                            {
                                "tables": ["emp_table"],
                                "query": "select * from emp_table",
                            },
                            {"tables": ["customer"], "query": "select * from customer"},
                        ]
                    }
                }
            ),
            [
                {
                    "public_emp_table_ids": 1,
                    "public_emp_table_names": "abcd",
                    "_id": "xe_public_emp_table_1",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "public",
                },
                {
                    "public_emp_table_ids": 2,
                    "public_emp_table_names": "xyz",
                    "_id": "xe_public_emp_table_2",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "public",
                },
                {
                    "public_customer_ids": 1,
                    "public_customer_names": "customer_1",
                    "_id": "xe_public_customer_1",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": ["customer"],
                    "schema": "public",
                },
                {
                    "public_customer_ids": 2,
                    "public_customer_names": "customer_2",
                    "_id": "xe_public_customer_2",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": ["customer"],
                    "schema": "public",
                },
            ],
        ),
        (
            # Configured with id_columns using mixed case - tests case sensitivity
            Filter(
                {
                    ADVANCED_SNIPPET: {
                        "value": [
                            {
                                "tables": ["emp_table"],
                                "query": "select * from emp_table",
                                "id_columns": [
                                    "IDS"
                                ],  # uppercase to test case insensitivity
                            },
                        ]
                    }
                }
            ),
            [
                {
                    "public_emp_table_ids": 1,
                    "public_emp_table_names": "abcd",
                    "_id": "xe_public_emp_table_1",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "public",
                },
                {
                    "public_emp_table_ids": 2,
                    "public_emp_table_names": "xyz",
                    "_id": "xe_public_emp_table_2",
                    "_timestamp": TIME,
                    "database": "xe",
                    "table": ["emp_table"],
                    "schema": "public",
                },
            ],
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules(filtering, expected_response):
    async with create_source(
        PostgreSQLDataSource,
        database="xe",
        tables="*",
        schema="public",
        port=5432,
    ) as source:
        with patch.object(AsyncEngine, "connect", return_value=ConnectionAsync()):
            actual_response = [
                item async for item in source.get_docs(filtering=filtering)
            ]

            streams = [
                item.stream for item in actual_response if isinstance(item, Checkpoint)
            ]
            assert len(streams) == len(filtering.get_advanced_rules())
            assert all(item.complete for item in actual_response[-1:])
            assert [
                {key: value for key, value in doc.items() if key != STREAM_FIELD}
                for doc in documents(actual_response)
            ] == expected_response
            assert {doc[STREAM_FIELD] for doc in documents(actual_response)} == set(
                streams
            )


@pytest.mark.asyncio
async def test_get_docs_with_advanced_rules_reports_unprefixed_missing_id_columns():
    async def data_streamer(*args, **kwargs):
        yield ["names"]
        yield ["abcd"]

    filtering = Filter(
        {
            ADVANCED_SNIPPET: {
                "value": [
                    {
                        "tables": [TABLE],
                        "query": "select names from emp_table",
                        "id_columns": ["ids"],
                    }
                ]
            }
        }
    )

    async with create_source(
        PostgreSQLDataSource,
        database="xe",
        tables="*",
        schema="public",
        port=5432,
    ) as source:
        with (
            patch.object(
                source.postgresql_client,
                "get_table_primary_key",
                AsyncMock(return_value=["ids"]),
            ),
            patch.object(source.postgresql_client, "data_streamer", data_streamer),
        ):
            with pytest.raises(
                QueryIdColumnsError, match=r"does not return its id columns ids\."
            ):
                async for _ in source.get_docs(filtering=filtering):
                    pass


def test_table_primary_key_query():
    """Test that the table_primary_key method generates the correct SQL query"""
    # Setup
    queries = PostgreSQLQueries()
    schema = "test_schema"
    table = "test_table"

    # Execute
    query = queries.table_primary_key(schema=schema, table=table)

    # Assert
    expected_query = (
        "SELECT a.attname AS c "
        "FROM pg_index i "
        "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
        "JOIN pg_class t ON t.oid = i.indrelid "
        "JOIN pg_constraint c ON c.conindid = i.indexrelid "
        'WHERE i.indrelid = \'"test_schema"."test_table"\'::regclass '
        "AND t.relkind = 'r' "
        "AND c.contype = 'p' "
        "ORDER BY array_position(i.indkey, a.attnum)"
    )
    assert query == expected_query


def test_table_primary_key_query_with_special_characters():
    """Test that the table_primary_key method handles special characters in schema and table names"""
    # Setup
    queries = PostgreSQLQueries()
    schema = "test-schema"
    table = 'test_table-with.special"chars'

    # Execute
    query = queries.table_primary_key(schema=schema, table=table)

    # Assert
    expected_query = (
        "SELECT a.attname AS c "
        "FROM pg_index i "
        "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
        "JOIN pg_class t ON t.oid = i.indrelid "
        "JOIN pg_constraint c ON c.conindid = i.indexrelid "
        'WHERE i.indrelid = \'"test-schema"."test_table-with.special"chars"\'::regclass '
        "AND t.relkind = 'r' "
        "AND c.contype = 'p' "
        "ORDER BY array_position(i.indkey, a.attnum)"
    )
    assert query == expected_query


@pytest.mark.asyncio
async def test_get_table_primary_key():
    """Test that the get_table_primary_key method correctly processes query results"""
    # Setup
    async with create_postgresql_source() as source:
        with patch.object(AsyncEngine, "connect", return_value=ConnectionAsync()):
            # Execute
            primary_keys = await source.postgresql_client.get_table_primary_key(TABLE)

            # Assert
            assert primary_keys == ["ids"]


@pytest.mark.asyncio
async def test_serialize_ipv4_address():
    """Test that IPv4Address objects are correctly serialized to strings"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "name": "test",
            "ip_address": IPv4Address("192.168.1.1"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["ip_address"] == "192.168.1.1"


@pytest.mark.asyncio
async def test_serialize_ipv6_address():
    """Test that IPv6Address objects are correctly serialized to strings"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "name": "test",
            "ip_address": IPv6Address("2001:db8::1"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["ip_address"] == "2001:db8::1"


@pytest.mark.asyncio
async def test_serialize_ip_address_in_list():
    """Test that IP addresses nested in lists are correctly serialized"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "ip_addresses": [
                IPv4Address("10.0.0.1"),
                IPv4Address("10.0.0.2"),
                IPv6Address("fe80::1"),
            ],
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["ip_addresses"] == ["10.0.0.1", "10.0.0.2", "fe80::1"]
        assert all(isinstance(ip, str) for ip in serialized["ip_addresses"])


@pytest.mark.asyncio
async def test_serialize_ip_address_in_nested_dict():
    """Test that IP addresses nested in dictionaries are correctly serialized"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "connection": {
                "source_ip": IPv4Address("192.168.1.100"),
                "dest_ip": IPv4Address("8.8.8.8"),
            },
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["connection"]["source_ip"] == "192.168.1.100"
        assert serialized["connection"]["dest_ip"] == "8.8.8.8"


@pytest.mark.asyncio
async def test_serialize_mixed_types_with_ip():
    """Test that serialization handles mixed data types including IP addresses"""
    # Setup
    async with create_postgresql_source() as source:
        timestamp = datetime(2023, 1, 15, 10, 30, 45)
        doc = {
            "id": 1,
            "ip_address": IPv4Address("10.30.0.9"),
            "timestamp": timestamp,
            "price": Decimal("99.99"),
            "data": bytes("test", "utf-8"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["ip_address"] == "10.30.0.9"
        assert serialized["timestamp"] == timestamp.isoformat()
        assert serialized["price"] == 99.99
        assert serialized["data"] == "test"


@pytest.mark.asyncio
async def test_serialize_ipv4_network():
    """Test that IPv4Network objects (CIDR type) are correctly serialized to strings"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "network": IPv4Network("192.168.0.0/24"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["network"] == "192.168.0.0/24"


@pytest.mark.asyncio
async def test_serialize_ipv6_network():
    """Test that IPv6Network objects (CIDR type) are correctly serialized to strings"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "network": IPv6Network("2001:db8::/32"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["network"] == "2001:db8::/32"


@pytest.mark.asyncio
async def test_serialize_ipv4_interface():
    """Test that IPv4Interface objects (INET type) are correctly serialized to strings"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "interface": IPv4Interface("192.168.1.1/24"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["interface"] == "192.168.1.1/24"


@pytest.mark.asyncio
async def test_serialize_ipv6_interface():
    """Test that IPv6Interface objects (INET type) are correctly serialized to strings"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "interface": IPv6Interface("2001:db8::1/64"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["interface"] == "2001:db8::1/64"


@pytest.mark.asyncio
async def test_serialize_all_network_types():
    """Test that all PostgreSQL network types are correctly serialized"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "ipv4_addr": IPv4Address("192.168.1.1"),
            "ipv6_addr": IPv6Address("2001:db8::1"),
            "ipv4_iface": IPv4Interface("10.0.0.1/8"),
            "ipv6_iface": IPv6Interface("fe80::1/64"),
            "ipv4_net": IPv4Network("172.16.0.0/12"),
            "ipv6_net": IPv6Network("2001:db8::/32"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["ipv4_addr"] == "192.168.1.1"
        assert serialized["ipv6_addr"] == "2001:db8::1"
        assert serialized["ipv4_iface"] == "10.0.0.1/8"
        assert serialized["ipv6_iface"] == "fe80::1/64"
        assert serialized["ipv4_net"] == "172.16.0.0/12"
        assert serialized["ipv6_net"] == "2001:db8::/32"
        assert all(isinstance(v, str) for k, v in serialized.items() if k != "id")


@pytest.mark.asyncio
async def test_serialize_uuid():
    """Test that UUID objects are correctly serialized to strings"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "uuid_col": UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["uuid_col"] == "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"


@pytest.mark.asyncio
async def test_serialize_uuid_in_list():
    """Test that UUIDs nested in lists are correctly serialized"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "uuid_array": [
                UUID("550e8400-e29b-41d4-a716-446655440000"),
                UUID("f47ac10b-58cc-4372-a567-0e02b2c3d479"),
            ],
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["uuid_array"] == [
            "550e8400-e29b-41d4-a716-446655440000",
            "f47ac10b-58cc-4372-a567-0e02b2c3d479",
        ]
        assert all(isinstance(uuid, str) for uuid in serialized["uuid_array"])


@pytest.mark.asyncio
async def test_serialize_mixed_special_types():
    """Test serialization of multiple special types together"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "ip_addr": IPv4Address("192.168.1.1"),
            "ip_network": IPv4Network("10.0.0.0/8"),
            "uuid_col": UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
            "mixed_array": [
                IPv4Address("10.0.0.1"),
                UUID("550e8400-e29b-41d4-a716-446655440000"),
            ],
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["ip_addr"] == "192.168.1.1"
        assert serialized["ip_network"] == "10.0.0.0/8"
        assert serialized["uuid_col"] == "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
        assert serialized["mixed_array"] == [
            "10.0.0.1",
            "550e8400-e29b-41d4-a716-446655440000",
        ]


@pytest.mark.asyncio
async def test_serialize_geometric_point():
    """Test serialization of PostgreSQL POINT type"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "location": Point(1.5, 2.5),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["location"] == "(1.5, 2.5)"


@pytest.mark.asyncio
async def test_serialize_geometric_line():
    """Test serialization of PostgreSQL LINE type"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "boundary": Line(1, -1, 0),  # x - y = 0
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["boundary"] == "(1, -1, 0)"


@pytest.mark.asyncio
async def test_serialize_geometric_lseg():
    """Test serialization of PostgreSQL LSEG (line segment) type"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "segment": LineSegment((0, 0), (1, 1)),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["segment"] == "[(0.0, 0.0), (1.0, 1.0)]"


@pytest.mark.asyncio
async def test_serialize_geometric_box():
    """Test serialization of PostgreSQL BOX type"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "area": Box((2, 2), (0, 0)),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["area"] == "[(2.0, 2.0), (0.0, 0.0)]"


@pytest.mark.asyncio
async def test_serialize_geometric_path():
    """Test serialization of PostgreSQL PATH type"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "route": Path((0, 0), (1, 1), (2, 0)),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["route"] == "open [(0.0, 0.0), (1.0, 1.0), (2.0, 0.0)]"


@pytest.mark.asyncio
async def test_serialize_geometric_polygon():
    """Test serialization of PostgreSQL POLYGON type"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "shape": Polygon((0, 0), (1, 0), (1, 1), (0, 1)),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["shape"] == "[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)]"


@pytest.mark.asyncio
async def test_serialize_geometric_circle():
    """Test serialization of PostgreSQL CIRCLE type"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "zone": Circle((0, 0), 5),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["zone"] == "((0, 0), 5)"


@pytest.mark.asyncio
async def test_serialize_bitstring():
    """Test serialization of PostgreSQL BIT/VARBIT types"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            "flags": BitString("10101010"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert
        assert serialized["flags"] == "1010 1010"


@pytest.mark.asyncio
async def test_serialize_all_special_types():
    """Test serialization of all PostgreSQL special types together"""
    # Setup
    async with create_postgresql_source() as source:
        doc = {
            "id": 1,
            # Network types
            "ip_inet": IPv4Address("192.168.1.1"),
            "ip_cidr": IPv4Network("10.0.0.0/8"),
            # UUID
            "uuid_col": UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
            # Geometric types
            "point_col": Point(1.5, 2.5),
            "line_col": Line(1, -1, 0),
            "lseg_col": LineSegment((0, 0), (1, 1)),
            "box_col": Box((2, 2), (0, 0)),
            "path_col": Path((0, 0), (1, 1), (2, 0)),
            "polygon_col": Polygon((0, 0), (1, 0), (1, 1), (0, 1)),
            "circle_col": Circle((0, 0), 5),
            # BitString
            "bit_col": BitString("10101010"),
        }

        # Execute
        serialized = source.serialize(doc)

        # Assert - check exact serialized values
        assert serialized["ip_inet"] == "192.168.1.1"
        assert serialized["ip_cidr"] == "10.0.0.0/8"
        assert serialized["uuid_col"] == "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
        assert serialized["point_col"] == "(1.5, 2.5)"
        assert serialized["line_col"] == "(1, -1, 0)"
        assert serialized["lseg_col"] == "[(0.0, 0.0), (1.0, 1.0)]"
        assert serialized["box_col"] == "[(2.0, 2.0), (0.0, 0.0)]"
        assert serialized["path_col"] == "open [(0.0, 0.0), (1.0, 1.0), (2.0, 0.0)]"
        assert (
            serialized["polygon_col"]
            == "[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)]"
        )
        assert serialized["circle_col"] == "((0, 0), 5)"
        assert serialized["bit_col"] == "1010 1010"


PERMISSION_DENIED = ProgrammingError(
    statement="SELECT", params=None, orig=Exception("permission denied for table")
)


class FakeResult:
    def __init__(self, columns, rows):
        self.columns = columns
        self.rows = rows
        self.partition_sizes = []

    def keys(self):
        return self.columns

    def fetchall(self):
        return self.rows

    async def partitions(self, size):
        for start in range(0, len(self.rows), size):
            partition = self.rows[start : start + size]
            for row in partition:
                if isinstance(row, Exception):
                    raise row
            self.partition_sizes.append(len(partition))
            yield partition


class FakeConnection:
    def __init__(self, engine):
        self.engine = engine

    def __await__(self):
        return self.__aenter__().__await__()

    async def __aenter__(self):
        self.engine.open_connections += 1
        return self

    async def __aexit__(self, exception_type, exception_value, exception_traceback):
        await self.close()

    async def close(self):
        self.engine.open_connections -= 1

    async def execution_options(self, **kwargs):
        self.engine.execution_options.append(kwargs)
        return self

    async def execute(self, query, parameters=None):
        self.engine.executed.append((str(query), parameters))
        return self._next_result()

    async def stream(self, query):
        self.engine.executed.append((str(query), None))
        return self._next_result()

    def _next_result(self):
        if str(self.engine.executed[-1][0]).startswith("SET LOCAL"):
            return None
        outcome = self.engine.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        result = FakeResult(self.engine.columns, outcome)
        self.engine.results.append(result)
        return result


class FakeEngine:
    """Answers each statement with the next of `outcomes`: rows, or an exception to raise."""

    def __init__(self, columns, outcomes):
        self.columns = columns
        self.outcomes = list(outcomes)
        self.executed = []
        self.execution_options = []
        self.results = []
        self.open_connections = 0
        self.dispose = AsyncMock()

    def connect(self):
        return FakeConnection(self)


def create_client(engine=None, fetch_size=2, retry_count=1, statement_timeout=0):
    client = PostgreSQLClient(
        host="127.0.0.1",
        port=5432,
        user="admin",
        password="changeme",
        database="xe",
        schema=SCHEMA,
        tables="*",
        ssl_enabled=False,
        ssl_ca="",
        logger_=Mock(),
        retry_count=retry_count,
        fetch_size=fetch_size,
        advanced_rules_statement_timeout=statement_timeout,
    )
    if engine is not None:
        client.engine = engine
    return client


ID = Column("id", "integer", "N", 0)
TENANT = Column("tenant", "character varying(20)", "S", 0)
SEQ = Column("Seq No", "bigint", "N", 1)
UPDATED_AT = Column("updated_at", "timestamp with time zone", "D", None)
LABEL = Column("label", "text", "S", None)


@pytest.mark.parametrize(
    "order_by, where, expected_query",
    [
        (
            [ID],
            None,
            'SELECT *, ARRAY[CAST("id" AS text)] AS "_sync_position" FROM "public"."emp_table" ORDER BY "id" LIMIT 50',
        ),
        (
            [TENANT, SEQ],
            PostgreSQLQueries().after([TENANT, SEQ]),
            (
                'SELECT *, ARRAY[CAST("tenant" AS text), CAST("Seq No" AS text)] AS "_sync_position" FROM "public"."emp_table" '
                'WHERE ("tenant", "Seq No") > (CAST(CAST(:key_0 AS text) AS character varying(20)), CAST(CAST(:key_1 AS text) AS bigint)) '
                'ORDER BY "tenant", "Seq No" LIMIT 50'
            ),
        ),
    ],
)
def test_table_data_query(order_by, where, expected_query):
    query = PostgreSQLQueries().table_data(
        schema=SCHEMA, table=TABLE, order_by=order_by, limit=50, where=where
    )

    assert query == expected_query


@pytest.mark.parametrize(
    "column, overlap, expected_condition",
    [
        (ID, 0, '"id" >= CAST(CAST(:key_0 AS text) AS integer)'),
        (ID, 300, '"id" >= CAST(CAST(:key_0 AS text) AS integer) - 300'),
        (
            UPDATED_AT,
            300,
            '"updated_at" >= CAST(CAST(:key_0 AS text) AS timestamp with time zone) - make_interval(secs => 300)',
        ),
        (LABEL, 300, '"label" >= CAST(CAST(:key_0 AS text) AS text)'),
    ],
)
def test_from_cursor_condition(column, overlap, expected_condition):
    assert PostgreSQLQueries().from_cursor(column, overlap) == expected_condition


def test_cursor_high_water_query():
    query = PostgreSQLQueries().cursor_high_water(
        schema=SCHEMA, table=TABLE, column=UPDATED_AT
    )

    assert query == (
        'SELECT CAST("updated_at" AS text) AS "_sync_position" FROM "public"."emp_table" '
        'WHERE "updated_at" IS NOT NULL AND "updated_at" <= now() ORDER BY "updated_at" DESC LIMIT 1'
    )


NOT_ABOVE_EVERY_NUMBER = (
    "\"c\" IS NOT NULL AND CAST(\"c\" AS text) NOT IN ('NaN', 'Infinity')"
)


@pytest.mark.parametrize(
    "type_, where",
    [
        ("bigint", '"c" IS NOT NULL'),
        ("real", NOT_ABOVE_EVERY_NUMBER),
        ("double precision", NOT_ABOVE_EVERY_NUMBER),
        ("numeric(10,2)", NOT_ABOVE_EVERY_NUMBER),
        (
            "timestamp(3) without time zone",
            "\"c\" IS NOT NULL AND \"c\" <= (now() AT TIME ZONE 'UTC') + interval '14 hours'",
        ),
        (
            "date",
            "\"c\" IS NOT NULL AND \"c\" <= CAST((now() AT TIME ZONE 'UTC') + interval '14 hours' AS date)",
        ),
    ],
)
def test_cursor_high_water_is_a_value_later_rows_can_pass(type_, where):
    query = PostgreSQLQueries().cursor_high_water(
        schema=SCHEMA, table=TABLE, column=Column("c", type_, "X", None)
    )

    assert query == (
        'SELECT CAST("c" AS text) AS "_sync_position" FROM "public"."emp_table" '
        f'WHERE {where} ORDER BY "c" DESC LIMIT 1'
    )


def test_cursor_ceiling_query():
    queries = PostgreSQLQueries()

    assert queries.cursor_ceiling(UPDATED_AT) == (
        "SELECT CAST(LEAST(CAST(CAST(:key_0 AS text) AS timestamp with time zone), now()) AS text) "
        'AS "_sync_position"'
    )
    assert queries.cursor_ceiling(Column("version", "bigint", "N", None)) is None


KEY = [Column("tenant", "text", "S", 0), Column("seq", "integer", "N", 1)]
FIRST_PAGE_QUERY = PostgreSQLQueries().table_data(
    schema=SCHEMA, table=TABLE, order_by=KEY, limit=2
)
NEXT_PAGE_QUERY = PostgreSQLQueries().table_data(
    schema=SCHEMA,
    table=TABLE,
    order_by=KEY,
    limit=2,
    where=PostgreSQLQueries().after(KEY),
)
COLUMNS = ["seq", "names", "tenant"]
PAGE_COLUMNS = COLUMNS + [POSITION_COLUMN]


def page(*rows):
    return [(seq, name, tenant, [tenant, str(seq)]) for seq, name, tenant in rows]


@pytest.mark.parametrize(
    "pages",
    [
        pytest.param(
            [page((1, "a", "x"), (2, "b", "x")), page((1, "c", "y"))],
            id="short-last-page",
        ),
        pytest.param(
            [
                page((1, "a", "x"), (2, "b", "x")),
                page((1, "c", "y"), (2, "d", "y")),
                [],
            ],
            id="empty-page-after-a-full-one",
        ),
        pytest.param([[]], id="empty-table"),
    ],
)
@pytest.mark.asyncio
async def test_table_pages_continues_after_the_position_of_the_last_row(pages):
    engine = FakeEngine(PAGE_COLUMNS, pages)
    client = create_client(engine)

    read = [item async for item in client.table_pages(TABLE, KEY)]

    assert read == [(COLUMNS, rows) for rows in pages]
    assert engine.executed == [(FIRST_PAGE_QUERY, {})] + [
        (NEXT_PAGE_QUERY, {"key_0": rows[-1][2], "key_1": str(rows[-1][0])})
        for rows in pages[:-1]
    ]
    assert engine.execution_options == [{"isolation_level": "AUTOCOMMIT"}] * len(pages)
    assert engine.open_connections == 0


@pytest.mark.asyncio
async def test_table_pages_starts_at_a_given_position():
    engine = FakeEngine(PAGE_COLUMNS, [page((1, "c", "y"))])
    client = create_client(engine)
    queries = client.queries

    read = [
        item
        async for item in client.table_pages(
            TABLE, KEY, queries.after(KEY), queries.position_parameters(["x", "2"])
        )
    ]

    assert read == [(COLUMNS, page((1, "c", "y")))]
    assert engine.executed == [(NEXT_PAGE_QUERY, {"key_0": "x", "key_1": "2"})]


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_table_pages_retries_a_failed_page_without_repeating_rows():
    engine = FakeEngine(
        PAGE_COLUMNS,
        [
            page((1, "a", "x"), (2, "b", "x")),
            Exception("connection reset"),
            page((1, "c", "y")),
        ],
    )
    client = create_client(engine, retry_count=2)

    read = [rows async for _, rows in client.table_pages(TABLE, KEY)]

    assert read == [page((1, "a", "x"), (2, "b", "x")), page((1, "c", "y"))]
    assert engine.executed == [
        (FIRST_PAGE_QUERY, {}),
        (NEXT_PAGE_QUERY, {"key_0": "x", "key_1": "2"}),
        (NEXT_PAGE_QUERY, {"key_0": "x", "key_1": "2"}),
    ]


@pytest.mark.asyncio
async def test_table_pages_raises_when_a_page_keeps_failing():
    engine = FakeEngine(
        PAGE_COLUMNS, [page((1, "a", "x"), (2, "b", "x")), PERMISSION_DENIED]
    )
    client = create_client(engine, retry_count=3)

    read = []
    with pytest.raises(ProgrammingError):
        async for _, rows in client.table_pages(TABLE, KEY):
            read.append(rows)

    assert read == [page((1, "a", "x"), (2, "b", "x"))]
    assert engine.open_connections == 0


@pytest.mark.parametrize(
    "rows, expected", [([("2024-05-01",)], "2024-05-01"), ([], None)]
)
@pytest.mark.asyncio
async def test_cursor_high_water(rows, expected):
    engine = FakeEngine([POSITION_COLUMN], [rows])
    client = create_client(engine)

    assert await client.cursor_high_water(TABLE, UPDATED_AT) == expected


@pytest.mark.asyncio
async def test_cursor_ceiling_asks_the_database_what_is_in_the_future():
    engine = FakeEngine([POSITION_COLUMN], [[("2024-05-01 00:00:00+00",)]])
    client = create_client(engine)

    ceiling = await client.cursor_ceiling(UPDATED_AT, "infinity")

    assert ceiling == "2024-05-01 00:00:00+00"
    assert engine.executed == [
        (PostgreSQLQueries().cursor_ceiling(UPDATED_AT), {"key_0": "infinity"})
    ]


@pytest.mark.asyncio
async def test_cursor_ceiling_of_a_type_without_one_is_the_value():
    engine = FakeEngine([POSITION_COLUMN], [])
    client = create_client(engine)

    assert await client.cursor_ceiling(ID, "7") == "7"
    assert engine.executed == []


@pytest.mark.asyncio
async def test_table_columns():
    connection = ConnectionAsync()
    async with create_postgresql_source() as source:
        with patch.object(AsyncEngine, "connect", return_value=connection):
            columns = await source.postgresql_client.table_columns(TABLE)

    assert columns == [
        Column("ids", "integer", "N", 0),
        Column("names", "text", "S", None),
    ]
    assert primary_key(columns) == [Column("ids", "integer", "N", 0)]


def test_table_columns_query():
    query = PostgreSQLQueries().table_columns(schema=SCHEMA, table=TABLE)

    assert query == (
        "SELECT a.attname, format_type(a.atttypid, a.atttypmod), CAST(t.typcategory AS text), array_position(i.indkey, a.attnum) "
        "FROM pg_attribute a "
        "JOIN pg_type t ON t.oid = a.atttypid "
        "JOIN pg_class c ON c.oid = a.attrelid "
        "LEFT JOIN pg_index i ON i.indrelid = a.attrelid AND i.indisprimary AND a.attnum = ANY(i.indkey) AND c.relkind = 'r' "
        """WHERE a.attrelid = '"public"."emp_table"'::regclass """
        "AND a.attnum > 0 AND NOT a.attisdropped "
        "ORDER BY a.attnum"
    )


@pytest.mark.asyncio
async def test_schema_columns():
    connection = ConnectionAsync()
    async with create_postgresql_source() as source:
        with patch.object(AsyncEngine, "connect", return_value=connection):
            tables = await source.postgresql_client.schema_columns()

    assert tables == {
        TABLE: [Column("ids", "integer", "N", 0), Column("names", "text", "S", None)],
        CUSTOMER_TABLE: [Column("ids", "integer", "N", 0)],
    }


def test_schema_columns_query_lists_the_ordinary_tables_the_user_may_read():
    query = PostgreSQLQueries().schema_columns(schema=SCHEMA)

    assert "WHERE n.nspname = 'public' AND c.relkind = 'r'" in query
    assert "has_table_privilege(c.oid, 'SELECT')" in query
    assert query.endswith("ORDER BY c.relname, a.attnum")


@pytest.mark.asyncio
async def test_existing_tables():
    connection = ConnectionAsync()
    async with create_postgresql_source() as source:
        with patch.object(AsyncEngine, "connect", return_value=connection):
            tables = await source.postgresql_client.existing_tables()

    assert tables == {TABLE, CUSTOMER_TABLE}
    assert connection.queries == [
        (
            "SELECT c.relname FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'public'"
        )
    ]


def test_primary_key_is_in_key_order():
    columns = [Column("b", "integer", "N", 1), LABEL, Column("a", "integer", "N", 0)]

    assert [column.name for column in primary_key(columns)] == ["a", "b"]


QUERY = "select * from emp_table"
QUERY_ROWS = [(1, "a", "x"), (2, "b", "x"), (3, "c", "x"), (4, "d", "x"), (5, "e", "x")]


@pytest.mark.asyncio
async def test_data_streamer_reads_a_query_in_batches_of_fetch_size():
    engine = FakeEngine(COLUMNS, [QUERY_ROWS])
    client = create_client(engine, fetch_size=2)

    rows = [row async for row in client.data_streamer(query=QUERY)]

    assert rows == [COLUMNS] + QUERY_ROWS
    assert engine.executed == [(QUERY, None)]
    assert engine.results[0].partition_sizes == [2, 2, 1]
    assert engine.open_connections == 0


@pytest.mark.asyncio
async def test_data_streamer_keeps_the_connection_open_only_while_reading_a_query():
    engine = FakeEngine(COLUMNS, [QUERY_ROWS])
    client = create_client(engine, fetch_size=2)

    streamer = client.data_streamer(query=QUERY)
    assert await anext(streamer) == COLUMNS
    assert await anext(streamer) == (1, "a", "x")
    assert engine.open_connections == 1

    await streamer.aclose()

    assert engine.open_connections == 0
    assert engine.results[0].partition_sizes == [2]


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_data_streamer_retries_opening_a_query():
    engine = FakeEngine(COLUMNS, [Exception("connection refused"), QUERY_ROWS])
    client = create_client(engine, retry_count=2)

    rows = [row async for row in client.data_streamer(query=QUERY)]

    assert rows == [COLUMNS] + QUERY_ROWS
    assert engine.executed == [(QUERY, None), (QUERY, None)]
    assert engine.open_connections == 0


@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_data_streamer_does_not_restart_a_query_that_fails_partway():
    engine = FakeEngine(
        COLUMNS,
        [[(1, "a", "x"), (2, "b", "x"), Exception("connection reset")], QUERY_ROWS],
    )
    client = create_client(engine, fetch_size=2, retry_count=3)

    rows = []
    with pytest.raises(Exception, match="connection reset"):
        async for row in client.data_streamer(query=QUERY):
            rows.append(row)

    assert rows == [COLUMNS, (1, "a", "x"), (2, "b", "x")]
    assert engine.executed == [(QUERY, None)]
    assert engine.open_connections == 0


@pytest.mark.asyncio
async def test_close_disposes_the_engine():
    engine = FakeEngine(COLUMNS, [])
    async with create_postgresql_source() as source:
        source.postgresql_client.engine = engine

        await source.close()

    engine.dispose.assert_awaited()


@pytest.mark.asyncio
async def test_close_creates_no_engine():
    client = create_client()

    await client.close()

    assert "engine" not in client.__dict__


@freeze_time(TIME)
@pytest.mark.asyncio
async def test_get_docs_reads_tables_without_counting_or_scanning_them():
    connection = ConnectionAsync()
    async with create_postgresql_source() as source:
        with patch.object(AsyncEngine, "connect", return_value=connection):
            docs = documents([item async for item in source.get_docs()])

    queries = PostgreSQLQueries()
    assert connection.queries == [
        queries.all_tables(database="xe", schema=SCHEMA),
        queries.table_columns(schema=SCHEMA, table=TABLE),
        "SET LOCAL idle_in_transaction_session_timeout = 0",
        queries.ping(),
        'SELECT *, ARRAY[CAST("ids" AS text)] AS "_sync_position" FROM "public"."emp_table" ORDER BY "ids" LIMIT 50',
    ]
    assert [doc["_timestamp"] for doc in docs] == [TIME, TIME]


@pytest.mark.asyncio
async def test_get_docs_closes_the_query_when_the_id_column_is_missing():
    engine = FakeEngine(COLUMNS, [QUERY_ROWS])
    rule = {"tables": [TABLE], "query": QUERY, "id_columns": ["ids"]}
    async with create_postgresql_source() as source:
        source.postgresql_client.engine = engine
        source.postgresql_client.get_table_primary_key = AsyncMock(return_value=[])

        with pytest.raises(QueryIdColumnsError, match="does not return"):
            async for _ in source.get_docs(
                filtering=Filter({ADVANCED_SNIPPET: {"value": [rule]}})
            ):
                pass

    assert engine.open_connections == 0


@pytest.mark.asyncio
async def test_data_streamer_runs_a_query_in_a_read_only_transaction():
    engine = FakeEngine(COLUMNS, [QUERY_ROWS])
    client = create_client(engine)

    rows = [row async for row in client.data_streamer(query=QUERY)]

    assert rows == [COLUMNS] + QUERY_ROWS
    assert engine.execution_options == [{"postgresql_readonly": True}]
    assert engine.executed == [(QUERY, None)]


@pytest.mark.asyncio
async def test_data_streamer_sets_the_statement_timeout_for_a_query():
    engine = FakeEngine(COLUMNS, [QUERY_ROWS])
    client = create_client(engine, statement_timeout=30)

    rows = [row async for row in client.data_streamer(query=QUERY)]

    assert rows == [COLUMNS] + QUERY_ROWS
    assert engine.executed == [
        ("SET LOCAL statement_timeout = 30000", None),
        (QUERY, None),
    ]


@pytest.mark.asyncio
async def test_table_pages_sets_no_statement_timeout():
    engine = FakeEngine(PAGE_COLUMNS, [page((1, "a", "x"))])
    client = create_client(engine, statement_timeout=30)

    read = [rows async for _, rows in client.table_pages(TABLE, KEY)]

    assert read == [page((1, "a", "x"))]
    assert engine.executed == [(FIRST_PAGE_QUERY, {})]


@pytest.mark.parametrize(
    "error",
    [
        ReadOnlySQLTransactionError("cannot execute DELETE in a read-only transaction"),
        QueryCanceledError("canceling statement due to statement timeout"),
    ],
)
@pytest.mark.asyncio
@patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0))
async def test_data_streamer_does_not_retry_a_rejected_or_cancelled_query(error):
    engine = FakeEngine(COLUMNS, [error, QUERY_ROWS])
    client = create_client(engine, retry_count=3)

    with pytest.raises(type(error)):
        async for _ in client.data_streamer(query=QUERY):
            pass

    assert engine.executed == [(QUERY, None)]
    assert engine.open_connections == 0


@pytest.mark.parametrize("configured, expected", [(None, 0), (0, 0), (120, 120)])
@pytest.mark.asyncio
async def test_advanced_rules_statement_timeout_configuration(configured, expected):
    async with create_source(
        PostgreSQLDataSource,
        host="127.0.0.1",
        port="9090",
        database="xe",
        tables="*",
        schema=SCHEMA,
        advanced_rules_statement_timeout=configured,
    ) as source:
        assert source.postgresql_client.advanced_rules_statement_timeout == expected


@pytest.mark.asyncio
async def test_advanced_rule_query_runs_for_a_job_configured_before_the_timeout_field():
    configuration = PostgreSQLDataSource.get_default_configuration()
    del configuration["advanced_rules_statement_timeout"]
    for name, value in {
        "host": "127.0.0.1",
        "port": 9090,
        "username": "admin",
        "password": "changeme",
        "database": "xe",
        "tables": "*",
        "schema": SCHEMA,
    }.items():
        configuration[name]["value"] = value
    source = PostgreSQLDataSource(configuration=DataSourceConfiguration(configuration))
    engine = FakeEngine(COLUMNS, [QUERY_ROWS])
    source.postgresql_client.engine = engine

    try:
        await source.validate_config()
        rows = [
            row async for row in source.postgresql_client.data_streamer(query=QUERY)
        ]
    finally:
        await source.close()

    assert source.postgresql_client.advanced_rules_statement_timeout == 0
    assert rows == [COLUMNS] + QUERY_ROWS
    assert engine.executed == [(QUERY, None)]


def test_client_reads_a_missing_statement_timeout_as_no_timeout():
    assert create_client(statement_timeout=None).advanced_rules_statement_timeout == 0


@pytest.mark.parametrize("configured, expected", [(None, 300), (0, 0), (60, 60)])
@pytest.mark.asyncio
async def test_cursor_overlap_configuration(configured, expected):
    async with create_source(
        PostgreSQLDataSource,
        host="127.0.0.1",
        port="9090",
        database="xe",
        tables="*",
        schema=SCHEMA,
        cursor_overlap=configured,
    ) as source:
        assert source.configuration["cursor_overlap"] == expected


@pytest.mark.parametrize(
    "table_cursor_columns", ["orders", "orders:", ":modified", "orders:modified, x"]
)
@pytest.mark.asyncio
async def test_validate_config_rejects_malformed_table_cursor_columns(
    table_cursor_columns,
):
    async with create_source(
        PostgreSQLDataSource,
        host="127.0.0.1",
        port=9090,
        username="admin",
        password="changeme",
        database="xe",
        tables="*",
        schema=SCHEMA,
        table_cursor_columns=table_cursor_columns,
    ) as source:
        with pytest.raises(ConfigurableFieldValueError, match="table:column"):
            await source.validate_config()


@pytest.mark.parametrize(
    "type_, category, text, expected",
    [
        ("integer", "N", "2024", True),
        ("integer", "N", "archive", False),
        ("numeric(10,2)", "N", "1.50", True),
        ("numeric(10,2)", "N", "archive", False),
        ("boolean", "B", "True", True),
        ("timestamp with time zone", "D", "2024-01-01 00:00:00+00:00", True),
        ("timestamp with time zone", "D", "archive", False),
        ("character(2)", "S", "abc", False),
        ("text", "S", "archive", True),
        ("integer[]", "A", "archive", True),
        ("some_domain", "N", "archive", True),
    ],
)
def test_id_values_of_a_key_column_type(type_, category, text, expected):
    assert id_values(Column("key", type_, category, 0)).can_be(text) is expected


@pytest.mark.asyncio
async def test_client_reads_a_table_without_a_snapshot_it_cannot_open():
    client = create_client()
    client.engine = Mock(connect=AsyncMock(side_effect=OSError("down")))

    assert await client.table_snapshot() is None
    assert "reading it without one" in str(client._logger.warning.call_args)

    connection = AsyncMock()
    connection.execute.side_effect = OSError("reset")
    client.engine = Mock(connect=AsyncMock(return_value=connection))

    assert await client.table_snapshot() is None
    connection.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_client_opens_a_snapshot_that_may_stay_idle():
    client = create_client()
    connection = AsyncMock()
    client.engine = Mock(connect=AsyncMock(return_value=connection))

    snapshot = await client.table_snapshot()

    assert snapshot.connection is connection
    connection.execution_options.assert_awaited_once_with(
        isolation_level="REPEATABLE READ", postgresql_readonly=True
    )
    assert [str(call.args[0]) for call in connection.execute.await_args_list] == [
        "SET LOCAL idle_in_transaction_session_timeout = 0",
        "SELECT 1+1",
    ]
    await snapshot.close()
    await snapshot.close()
    connection.close.assert_awaited_once()


def snapshot_connection(*outcomes):
    connection = AsyncMock()
    connection.execute = AsyncMock(side_effect=outcomes)
    return connection


def page_result(*rows):
    return Mock(
        keys=Mock(return_value=["id", POSITION_COLUMN]),
        fetchall=Mock(return_value=list(rows)),
    )


@pytest.mark.asyncio
async def test_client_reads_every_page_of_a_table_in_its_snapshot():
    client = create_client(fetch_size=2)
    client._page = AsyncMock()
    connection = snapshot_connection(
        page_result((1, ["1"]), (2, ["2"])), page_result((3, ["3"]))
    )

    pages = [
        rows
        async for _, rows in client.table_pages(
            TABLE, [ID], snapshot=TableSnapshot(connection)
        )
    ]

    assert pages == [[(1, ["1"]), (2, ["2"])], [(3, ["3"])]]
    assert connection.execute.await_count == 2
    assert connection.execute.await_args_list[1].args[1] == {"key_0": "2"}
    client._page.assert_not_awaited()


@pytest.mark.asyncio
async def test_client_reads_the_cursor_value_in_the_snapshot():
    client = create_client()
    client._page = AsyncMock()
    result = Mock(keys=Mock(return_value=["max"]), fetchall=Mock(return_value=[("7",)]))
    snapshot = TableSnapshot(snapshot_connection(result))

    assert await client.cursor_high_water(TABLE, UPDATED_AT, snapshot) == "7"
    client._page.assert_not_awaited()


@pytest.mark.asyncio
async def test_client_reads_on_without_a_table_snapshot_that_is_gone():
    client = create_client()
    client._page = AsyncMock(return_value=(["id"], [(2,)]))
    connection = snapshot_connection(OSError("connection reset"))
    snapshot = TableSnapshot(connection)

    assert await client._snapshot_page("SELECT 1", None, snapshot) == (["id"], [(2,)])
    assert await client._snapshot_page("SELECT 1", None, snapshot) == (["id"], [(2,)])

    assert snapshot.connection is None
    connection.close.assert_awaited_once()
    assert connection.execute.await_count == 1
    client._logger.warning.assert_called_once()
    assert "reading the rest of the table as it is now" in str(
        client._logger.warning.call_args
    )


@pytest.mark.asyncio
async def test_client_ends_a_table_snapshot_whose_statement_failed():
    client = create_client()
    client._page = AsyncMock()
    connection = snapshot_connection(
        ProgrammingError("SELECT", None, Exception("permission denied"))
    )
    snapshot = TableSnapshot(connection)

    with pytest.raises(ProgrammingError):
        await client._snapshot_page("SELECT 1", None, snapshot)

    assert snapshot.connection is None
    connection.close.assert_awaited_once()
    client._page.assert_not_awaited()


@pytest.mark.asyncio
async def test_client_keeps_a_table_snapshot_after_a_value_it_cannot_decode():
    client = create_client()
    connection = snapshot_connection(ValueError("year 10000 is out of range"))
    snapshot = TableSnapshot(connection)

    with pytest.raises(ValueError):
        await client._snapshot_page("SELECT 1", None, snapshot)

    assert snapshot.connection is connection


@pytest.mark.asyncio
async def test_client_ends_the_table_snapshots_that_are_open_when_it_closes():
    client = create_client()
    connections = [AsyncMock(), AsyncMock()]
    client.engine = Mock(
        connect=AsyncMock(side_effect=connections), dispose=AsyncMock()
    )

    read = await client.table_snapshot()
    await read.close()
    await client.table_snapshot()
    await client.close()

    assert [connection.close.await_count for connection in connections] == [1, 1]
    assert client._table_snapshots == []
    client.engine.dispose.assert_awaited_once()


class FakeDriverStatement:
    def __init__(self, rows):
        self.rows = rows

    def get_attributes(self):
        return [Mock(type=Mock(oid=25)) for _ in self.rows[0]]

    async def fetch(self, *_parameters):
        return list(self.rows)

    def get_statusmsg(self):
        return f"SELECT {len(self.rows)}"


class FakeDriverConnection:
    def __init__(self, server):
        self.server = server
        self.error = None
        self.closed = False
        self.statements = []

    async def set_type_codec(self, *_args, **_kwargs):
        if self.server.setup_errors:
            raise self.server.setup_errors.pop()

    def is_closed(self):
        return self.closed

    def transaction(self, **_kwargs):
        return Mock(
            start=AsyncMock(side_effect=self.error),
            rollback=AsyncMock(),
            commit=AsyncMock(),
        )

    async def prepare(self, query, **_kwargs):
        # Statements that overlap get a connection each.
        await asyncio.sleep(0)
        if self.error is not None:
            raise self.error
        self.statements.append(query)
        return FakeDriverStatement(self.server.answer(query))

    async def close(self, **_kwargs):
        self.closed = True

    def terminate(self):
        self.closed = True


class FakeServer:
    """Stands in for asyncpg below a real engine, so the pool decides which connection a statement gets."""

    def __init__(self):
        self.connections = []
        self.setup_errors = []

    async def connect(self, *_args, **_kwargs):
        connection = FakeDriverConnection(self)
        self.connections.append(connection)
        return connection

    def answer(self, query):
        if "version()" in query:
            return [("PostgreSQL 16.4 on x86_64-pc-linux-gnu",)]
        if "current_schema()" in query:
            return [("public",)]
        if "standard_conforming_strings" in query:
            return [("on",)]
        if "isolation level" in query.lower():
            return [("read committed",)]
        return [("1",)]

    @property
    def open_connections(self):
        return [connection for connection in self.connections if not connection.closed]


@pytest.fixture
def server():
    server = FakeServer()
    with (
        patch("asyncpg.connect", server.connect),
        patch("connectors.utils.time_to_sleep_between_retries", Mock(return_value=0)),
    ):
        yield server


async def rows(client, query):
    _, rows = await client._page(query)
    return rows


def backend_gone():
    return InternalClientError(
        "cannot switch to state 12; another operation (2) is in progress"
    )


def terminated():
    error = AdminShutdownError("terminating connection due to administrator command")
    error.severity = "FATAL"
    return error


DEAD_CONNECTION_ERRORS = [
    backend_gone,
    lambda: InternalClientError("not connected"),
    lambda: ConnectionDoesNotExistError(
        "connection was closed in the middle of operation"
    ),
    terminated,
]


@pytest.mark.parametrize("error", DEAD_CONNECTION_ERRORS)
@pytest.mark.asyncio
async def test_page_is_retried_on_a_new_connection_when_its_connection_is_dead(
    server, error
):
    client = create_client(retry_count=2)
    await rows(client, "SELECT 1")
    [dead] = server.connections
    dead.error = error()

    assert await rows(client, "SELECT 2") == [("1",)]

    assert dead.closed
    assert server.connections[1].statements[-1] == "SELECT 2"
    await client.close()


@pytest.mark.parametrize("error", DEAD_CONNECTION_ERRORS)
@pytest.mark.asyncio
async def test_dead_connection_is_not_used_again_after_the_retries_ran_out(
    server, error
):
    client = create_client(retry_count=1)
    await rows(client, "SELECT 1")
    [dead] = server.connections
    dead.error = error()

    with pytest.raises(DBAPIError) as failure:
        await rows(client, "SELECT 2")

    assert failure.value.connection_invalidated
    assert await rows(client, "SELECT 3") == [("1",)]
    assert dead.closed
    assert len(server.connections) == 2
    await client.close()


@pytest.mark.asyncio
async def test_dead_connection_takes_the_idle_connections_of_the_pool_with_it(server):
    client = create_client(retry_count=2)
    await asyncio.gather(rows(client, "SELECT 1"), rows(client, "SELECT 1"))
    assert len(server.connections) == 2
    for connection in server.connections:
        connection.error = backend_gone()

    assert await rows(client, "SELECT 2") == [("1",)]

    assert len(server.connections) == 3
    assert server.open_connections == [server.connections[2]]
    await client.close()


@pytest.mark.asyncio
async def test_page_is_retried_when_the_backend_ends_while_its_connection_is_set_up(
    server,
):
    client = create_client(retry_count=2)
    server.setup_errors = [backend_gone()]

    assert await rows(client, "SELECT 1") == [("1",)]

    assert len(server.connections) == 2
    await client.close()


@pytest.mark.asyncio
async def test_connection_that_cannot_be_set_up_fails_as_before(server):
    client = create_client(retry_count=2)
    error = InternalClientError("no decoder for OID 600")
    server.setup_errors = [error]

    with pytest.raises(InternalClientError) as failure:
        await rows(client, "SELECT 1")

    assert failure.value is error
    assert len(server.connections) == 1
    await client.close()


@pytest.mark.asyncio
async def test_get_cursor_does_not_reuse_a_dead_connection(server):
    client = create_client(retry_count=2)
    await client.ping()
    [dead] = server.connections
    dead.error = backend_gone()

    assert await client.ping() == ("1",)

    assert dead.closed
    assert len(server.connections) == 2
    await client.close()


@pytest.mark.parametrize(
    "error",
    [
        InternalClientError("no decoder for OID 600"),
        UndefinedTableError('relation "missing" does not exist'),
        QueryCanceledError("canceling statement due to statement timeout"),
    ],
)
@pytest.mark.asyncio
async def test_connection_is_kept_after_an_error_that_leaves_it_usable(server, error):
    client = create_client(retry_count=1)
    await rows(client, "SELECT 1")
    [connection] = server.connections
    connection.error = error

    with pytest.raises(Exception) as failure:
        await rows(client, "SELECT 2")
    connection.error = None
    await rows(client, "SELECT 3")

    assert getattr(failure.value, "orig", failure.value) is error or (
        failure.value.orig.__cause__ is error
    )
    assert server.connections == [connection]
    assert not connection.closed
    await client.close()


@pytest.mark.asyncio
async def test_table_snapshot_whose_connection_is_dead_is_given_up(server):
    client = create_client(retry_count=2)
    snapshot = await client.table_snapshot()
    [dead] = server.connections
    dead.error = backend_gone()

    _, rows = await client._snapshot_page("SELECT 2", None, snapshot)

    assert rows == [("1",)]
    assert snapshot.connection is None
    assert dead.closed
    assert "SELECT 2" not in dead.statements
    assert "The snapshot a table is read in is gone" in str(
        client._logger.warning.call_args
    )
    await client.close()


@pytest.mark.asyncio
async def test_table_snapshot_outlives_a_dead_connection_of_the_pool(server):
    client = create_client(retry_count=2)
    snapshot = await client.table_snapshot()
    await rows(client, "SELECT 1")
    held, pooled = server.connections
    pooled.error = backend_gone()

    await rows(client, "SELECT 2")
    await client._snapshot_page("SELECT 3", None, snapshot)

    assert pooled.closed
    assert snapshot.connection is not None
    assert held.statements[-1] == "SELECT 3"
    await client.close()
