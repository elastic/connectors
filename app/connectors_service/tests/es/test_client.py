#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import base64
from functools import cached_property
from unittest import mock
from unittest.mock import AsyncMock, Mock

import elasticsearch
import pytest
from elastic_transport import SerializationError

from connectors import __version__
from connectors.es.client import (
    ESClient,
    License,
    RetryInterruptedError,
    TransientElasticsearchRetrier,
    _is_compression_rejected,
    with_concurrency_control,
)

BASIC_CONFIG = {"username": "elastic", "password": "changeme"}
API_CONFIG = {"api_key": "foo"}
BASIC_API_CONFIG = {"username": "elastic", "password": "changeme", "api_key": "foo"}


@pytest.mark.asyncio
async def test_with_concurrency_control():
    mock_func = Mock()
    num_retries = 10

    @with_concurrency_control(retries=num_retries)
    async def conflict():
        mock_func()
        raise elasticsearch.ConflictError(
            message="This is an error message from test_with_concurrency_control",
            meta=None,
            body={},
        )

    with pytest.raises(elasticsearch.ConflictError):
        await conflict()

        assert mock_func.call_count == num_retries

    mock_func = Mock()

    @with_concurrency_control(retries=num_retries)
    async def does_not_raise():
        mock_func()
        pass

    await does_not_raise()

    assert mock_func.call_count == 1


class TestESClient:
    @pytest.mark.parametrize(
        "enabled_license, licenses_enabled",
        [
            (License.BASIC, [License.BASIC]),
            (License.GOLD, [License.BASIC, License.GOLD]),
            (License.PLATINUM, [License.BASIC, License.GOLD, License.PLATINUM]),
            (
                License.ENTERPRISE,
                [License.BASIC, License.GOLD, License.PLATINUM, License.ENTERPRISE],
            ),
            (
                License.TRIAL,
                [
                    License.BASIC,
                    License.GOLD,
                    License.PLATINUM,
                    License.ENTERPRISE,
                    License.TRIAL,
                ],
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_has_license_enabled(self, enabled_license, licenses_enabled):
        es_client = ESClient(BASIC_CONFIG)
        es_client.client = AsyncMock()
        es_client.client.license.get = AsyncMock(
            return_value={"license": {"type": enabled_license.value}}
        )

        for license_ in licenses_enabled:
            is_enabled, _ = await es_client.has_active_license_enabled(license_)
            assert is_enabled

    @pytest.mark.parametrize(
        "enabled_license, licenses_disabled",
        [
            (
                License.BASIC,
                [License.GOLD, License.PLATINUM, License.ENTERPRISE, License.TRIAL],
            ),
            (License.GOLD, [License.PLATINUM, License.ENTERPRISE, License.TRIAL]),
            (License.PLATINUM, [License.ENTERPRISE, License.TRIAL]),
            (License.ENTERPRISE, [License.TRIAL]),
            (License.TRIAL, []),
        ],
    )
    @pytest.mark.asyncio
    async def test_has_licenses_disabled(self, enabled_license, licenses_disabled):
        es_client = ESClient(BASIC_CONFIG)
        es_client.client = AsyncMock()
        es_client.client.license.get = AsyncMock(
            return_value={"license": {"type": enabled_license.value}}
        )

        for license_ in licenses_disabled:
            is_enabled, _ = await es_client.has_active_license_enabled(license_)
            assert not is_enabled

    @pytest.mark.asyncio
    async def test_has_license_disabled_with_expired_license(self):
        es_client = ESClient(BASIC_CONFIG)
        es_client.client = AsyncMock()
        es_client.client.license.get = AsyncMock(
            return_value={"license": {"type": License.PLATINUM, "status": "expired"}}
        )

        is_enabled, license_ = await es_client.has_active_license_enabled(
            License.PLATINUM
        )

        assert not is_enabled
        assert license_ == License.EXPIRED

    @pytest.mark.asyncio
    async def test_auth_conflict_logs_message(self, patch_logger):
        ESClient(BASIC_API_CONFIG)
        patch_logger.assert_present(
            "configured API key will be used over configured basic auth"
        )

    @pytest.mark.parametrize(
        "config, expected_auth_header",
        [
            (BASIC_CONFIG, f"Basic {base64.b64encode(b'elastic:changeme').decode()}"),
            (API_CONFIG, "ApiKey foo"),
            (BASIC_API_CONFIG, "ApiKey foo"),
        ],
    )
    def test_es_client_with_auth(self, config, expected_auth_header):
        es_client = ESClient(config)
        assert es_client.client._headers["Authorization"] == expected_auth_header

    def test_esclient(self):
        # creating a client with a minimal config should create one with sane
        # defaults

        es_client = ESClient(BASIC_CONFIG)
        assert es_client.host.host == "localhost"
        assert es_client.host.port == 9200
        assert es_client.host.scheme == "http"

        # TODO: find a more elegant way
        assert es_client.client._retry_on_timeout
        basic = f"Basic {base64.b64encode(b'elastic:changeme').decode()}"
        assert es_client.client._headers["Authorization"] == basic

    @pytest.mark.asyncio
    async def test_es_client_auth_error(self, mock_responses, patch_logger):
        headers = {"X-Elastic-Product": "Elasticsearch"}

        # if we get auth issues, we want to know about them
        config = {
            "username": "elastic",
            "password": "changeme",
            "host": "http://nowhere.com:9200",
        }
        es_client = ESClient(config)

        mock_responses.get("http://nowhere.com:9200", headers=headers, status=401)
        assert not await es_client.ping()

        es_error = {
            "error": {
                "root_cause": [
                    {
                        "type": "security_exception",
                        "reason": "missing authentication credentials for REST request [/]",
                        "header": {
                            "WWW-Authenticate": [
                                'Basic realm="security" charset="UTF-8"',
                                'Bearer realm="security"',
                                "ApiKey",
                            ]
                        },
                    }
                ],
                "type": "security_exception",
                "reason": "missing authentication credentials for REST request [/]",
                "header": {
                    "WWW-Authenticate": [
                        'Basic realm="security" charset="UTF-8"',
                        'Bearer realm="security"',
                        "ApiKey",
                    ]
                },
            },
            "status": 401,
        }

        mock_responses.get(
            "http://nowhere.com:9200", headers=headers, status=401, payload=es_error
        )
        assert not await es_client.ping()

        await es_client.close()
        patch_logger.assert_present("The Elasticsearch server returned a 401 code")
        patch_logger.assert_present("missing authentication credentials")

    @pytest.mark.asyncio
    async def test_es_client_no_server(self):
        # if we can't reach the server, we need to catch it cleanly
        config = {
            "username": "elastic",
            "password": "changeme",
            "host": "http://nowhere.com:9200",
            "max_wait_duration": 0.1,
            "initial_backoff_duration": 0.1,
        }
        es_client = ESClient(config)

        with mock.patch.object(
            es_client.client,
            "info",
            side_effect=elasticsearch.ConnectionError(
                "Cannot connect - no route to host."
            ),
        ):
            # Execute
            assert not await es_client.ping()
            await es_client.close()

    def test_sets_product_origin_header(self):
        config = {"headers": {"some-header": "some-value"}}

        es_client = ESClient(config)

        assert es_client.client._headers["X-elastic-product-origin"] == "connectors"

    def test_sets_user_agent(self):
        config = {"headers": {"some-header": "some-value"}}

        es_client = ESClient(config)

        assert (
            es_client.client._headers["user-agent"]
            == f"elastic-connectors-{__version__}/service"
        )

    def test_http_compress_enabled_by_default(self):
        es_client = ESClient(BASIC_CONFIG)

        node = list(es_client.client.transport.node_pool.all())[0]
        assert es_client._http_compress is True
        assert node.config.http_compress is True
        assert node.config.http_compress_level == 1

    def test_http_compress_level_can_be_configured(self):
        es_client = ESClient({**BASIC_CONFIG, "http_compress_level": 6})

        node = list(es_client.client.transport.node_pool.all())[0]
        assert node.config.http_compress is True
        assert node.config.http_compress_level == 6

    @pytest.mark.parametrize("level", [0, 9, "6"])
    def test_http_compress_level_accepts_zero_to_nine(self, level):
        es_client = ESClient({**BASIC_CONFIG, "http_compress_level": level})

        node = list(es_client.client.transport.node_pool.all())[0]
        assert node.config.http_compress_level == int(level)

    @pytest.mark.parametrize("level", [-1, 10, "abc", "", 1.5, True, False, []])
    def test_http_compress_level_rejects_invalid_values(self, level):
        with pytest.raises(ValueError, match="http_compress_level"):
            ESClient({**BASIC_CONFIG, "http_compress_level": level})

    def test_http_compress_level_none_uses_default(self):
        es_client = ESClient({**BASIC_CONFIG, "http_compress_level": None})

        node = list(es_client.client.transport.node_pool.all())[0]
        assert node.config.http_compress_level == 1

    def test_http_compress_can_be_disabled(self):
        es_client = ESClient({**BASIC_CONFIG, "http_compress": False})

        node = list(es_client.client.transport.node_pool.all())[0]
        assert es_client._http_compress is False
        assert node.config.http_compress is False
        assert node.config.http_compress_level is None

    @pytest.mark.parametrize(
        "status, message, body",
        [
            (415, "Unsupported Media Type", {"error": "unsupported media type"}),
            (501, "Not Implemented", "Not Implemented"),
            (
                400,
                "json_parse_exception",
                {
                    "error": {
                        "root_cause": [
                            {
                                "type": "json_parse_exception",
                                "reason": "Illegal character ((CTRL-CHAR, code 31)): only regular white space (\\r, \\n, \\t) is allowed between tokens",
                            }
                        ],
                        "type": "json_parse_exception",
                        "reason": "Illegal character ((CTRL-CHAR, code 31)): only regular white space (\\r, \\n, \\t) is allowed between tokens",
                    },
                    "status": 400,
                },
            ),
            (
                400,
                "parse_exception",
                {
                    "error": {
                        "type": "parse_exception",
                        "reason": "Unexpected character 0x1f",
                    },
                    "status": 400,
                },
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_http_compress_fallback_on_rejection(
        self, status, message, body, patch_logger
    ):
        es_client = ESClient({**BASIC_CONFIG, "headers": {"X-Custom": "val"}})
        compressed_client = AsyncMock()
        uncompressed_client = AsyncMock()
        uncompressed_client.index = AsyncMock(return_value={"result": "created"})

        meta = Mock(status=status)
        error_cls = (
            elasticsearch.BadRequestError if status == 400 else elasticsearch.ApiError
        )
        compressed_client.index = AsyncMock(side_effect=error_cls(message, meta, body))
        es_client.client = compressed_client

        with mock.patch(
            "connectors.es.client.AsyncElasticsearch",
            return_value=uncompressed_client,
        ) as es_ctor:
            result = await es_client._execute_with_retry(
                lambda client: client.index(index="test", document={"a": 1}),
                name="index",
            )
            result2 = await es_client._execute_with_retry(
                lambda client: client.index(index="test", document={"a": 2}),
                name="index",
            )

        assert result == {"result": "created"}
        assert result2 == {"result": "created"}
        assert es_client._http_compress is False
        assert es_client.client is uncompressed_client
        assert compressed_client in es_client._retired_clients
        es_ctor.assert_called_once()
        assert es_ctor.call_args.kwargs["http_compress"] is False
        assert "http_compress_level" not in es_ctor.call_args.kwargs
        assert es_ctor.call_args.kwargs["headers"]["X-Custom"] == "val"
        assert compressed_client.index.await_count == 1
        assert uncompressed_client.index.await_count == 2
        patch_logger.assert_present("falling back to uncompressed HTTP requests")
        warning_logs = [
            msg
            for msg in patch_logger.logs
            if "falling back to uncompressed HTTP requests" in msg
        ]
        assert len(warning_logs) == 1

        await es_client.close()
        compressed_client.close.assert_awaited_once()
        uncompressed_client.close.assert_awaited_once()

    @pytest.mark.parametrize(
        "body",
        [
            {
                "error": {
                    "type": "mapper_parsing_exception",
                    "reason": "failed to parse field [count] of type [long]",
                },
                "status": 400,
            },
            {
                "error": {
                    "type": "mapper_parsing_exception",
                    "reason": "failed to parse field [count] of type [long], preview: 'gzip'",
                },
                "status": 400,
            },
            {
                "error": {
                    "type": "invalid_index_name_exception",
                    "reason": "Invalid index name [BadName]",
                },
                "status": 400,
            },
            {
                "error": {
                    "type": "parsing_exception",
                    "reason": "unknown query [foo]",
                },
                "status": 400,
            },
            {
                "error": {
                    "type": "invalid_index_name_exception",
                    "reason": "Invalid index name [BadGzip], must be lowercase",
                },
                "status": 400,
            },
            {
                "error": {
                    "type": "parsing_exception",
                    "reason": "unknown query [gzip]",
                },
                "status": 400,
            },
            {
                "error": {
                    "type": "illegal_argument_exception",
                    "reason": "unknown setting [compression], content-encoding 0x1f",
                },
                "status": 400,
            },
            "gzip compression is disabled on proxy",
        ],
    )
    @pytest.mark.asyncio
    async def test_http_compress_does_not_fallback_on_ordinary_400(self, body):
        es_client = ESClient(BASIC_CONFIG)
        compressed_client = AsyncMock()
        meta = Mock(status=400)
        compressed_client.index = AsyncMock(
            side_effect=elasticsearch.BadRequestError("BadRequestError", meta, body)
        )
        es_client.client = compressed_client

        with mock.patch("connectors.es.client.AsyncElasticsearch") as es_ctor:
            with pytest.raises(elasticsearch.BadRequestError):
                await es_client._execute_with_retry(
                    lambda client: client.index(index="test", document={"a": 1}),
                    name="index",
                )

        assert es_client._http_compress is True
        assert es_client.client is compressed_client
        assert es_client._retired_clients == []
        es_ctor.assert_not_called()
        assert compressed_client.index.await_count == 1

    @pytest.mark.asyncio
    async def test_http_compress_disabled_does_not_retry_on_415(self):
        es_client = ESClient({**BASIC_CONFIG, "http_compress": False})
        client_mock = AsyncMock()
        meta = Mock(status=415)
        client_mock.index = AsyncMock(
            side_effect=elasticsearch.ApiError("Unsupported Media Type", meta, "")
        )
        es_client.client = client_mock

        with mock.patch("connectors.es.client.AsyncElasticsearch") as es_ctor:
            with pytest.raises(elasticsearch.ApiError):
                await es_client._execute_with_retry(
                    lambda client: client.index(index="test", document={"a": 1}),
                    name="index",
                )

        es_ctor.assert_not_called()
        assert client_mock.index.await_count == 1

    @pytest.mark.asyncio
    async def test_http_compress_fallback_retries_only_once(self):
        es_client = ESClient(BASIC_CONFIG)
        compressed_client = AsyncMock()
        uncompressed_client = AsyncMock()
        meta = Mock(status=415)
        error = elasticsearch.ApiError("Unsupported Media Type", meta, "")
        compressed_client.index = AsyncMock(side_effect=error)
        uncompressed_client.index = AsyncMock(side_effect=error)
        es_client.client = compressed_client

        with mock.patch(
            "connectors.es.client.AsyncElasticsearch",
            return_value=uncompressed_client,
        ) as es_ctor:
            with pytest.raises(elasticsearch.ApiError):
                await es_client._execute_with_retry(
                    lambda client: client.index(index="test", document={"a": 1}),
                    name="index",
                )

        es_ctor.assert_called_once()
        assert compressed_client.index.await_count == 1
        assert uncompressed_client.index.await_count == 1

    @pytest.mark.asyncio
    async def test_http_compress_concurrent_fallback_recreates_client_once(
        self, patch_logger
    ):
        es_client = ESClient(BASIC_CONFIG)
        compressed_client = AsyncMock()
        uncompressed_client = AsyncMock()
        barrier = asyncio.Event()
        in_flight = 0
        num_requests = 4

        async def compressed_call(*, doc_num):
            nonlocal in_flight
            in_flight += 1
            if in_flight == num_requests:
                barrier.set()
            await barrier.wait()
            meta = Mock(status=415)
            msg = "Unsupported Media Type"
            raise elasticsearch.ApiError(msg, meta, "")

        async def uncompressed_call(*, doc_num):
            return {"doc_num": doc_num}

        compressed_client.index = AsyncMock(side_effect=compressed_call)
        uncompressed_client.index = AsyncMock(side_effect=uncompressed_call)
        es_client.client = compressed_client

        with mock.patch(
            "connectors.es.client.AsyncElasticsearch",
            return_value=uncompressed_client,
        ) as es_ctor:
            results = await asyncio.gather(
                *(
                    es_client._execute_with_retry(
                        lambda client, n=i: client.index(doc_num=n),
                        name="index",
                    )
                    for i in range(num_requests)
                )
            )

        assert results == [{"doc_num": i} for i in range(num_requests)]
        assert es_client._http_compress is False
        assert es_client.client is uncompressed_client
        es_ctor.assert_called_once()
        assert es_client._retired_clients == [compressed_client]
        assert compressed_client.index.await_count == num_requests
        assert uncompressed_client.index.await_count == num_requests
        warning_logs = [
            msg
            for msg in patch_logger.logs
            if "falling back to uncompressed HTTP requests" in msg
        ]
        assert len(warning_logs) == 1

        await es_client.close()
        compressed_client.close.assert_awaited_once()
        uncompressed_client.close.assert_awaited_once()

    def test_is_compression_rejected_ignores_non_400_415_501_statuses(self):
        for status in (401, 403, 404, 409, 429, 500, 502, 503, 504):
            err = elasticsearch.ApiError("error", Mock(status=status), "gzip")
            assert _is_compression_rejected(err) is False


class TestTransientElasticsearchRetrier:
    @cached_property
    def logger_mock(self):
        return Mock()

    @cached_property
    def max_retries(self):
        return 5

    @cached_property
    def retry_interval(self):
        return 50

    @pytest.mark.asyncio
    async def test_execute_with_retry(self, patch_sleep):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        async def _func():
            pass

        await retrier.execute_with_retry(_func)

        assert patch_sleep.not_called()

    @pytest.mark.asyncio
    async def test_execute_with_retry_429_with_recovery(self, patch_sleep):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        # Emulate {nr_failed_requests} failures from Elasticsearch
        nr_failed_requests = 2

        global attempt
        attempt = 0

        async def _func():
            global attempt

            meta_mock = Mock()
            meta_mock.status = 429

            if attempt < nr_failed_requests:
                attempt += 1
                raise elasticsearch.ApiError(429, meta_mock, "data")
            pass

        await retrier.execute_with_retry(_func)

        assert patch_sleep.awaited_exactly(2)

    @pytest.mark.asyncio
    async def test_execute_with_retry_429_no_recovery(self, patch_sleep):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        # Emulate failures from Elasticsearch that we cannot recover from

        async def _func():
            meta_mock = Mock()
            meta_mock.status = 429
            raise elasticsearch.ApiError(429, meta_mock, "data")

        with pytest.raises(elasticsearch.ApiError) as e:
            await retrier.execute_with_retry(_func)

        assert e is not None
        assert patch_sleep.awaited_exactly(self.max_retries)

    @pytest.mark.asyncio
    async def test_execute_with_retry_connection_timeout(self, patch_sleep):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        # Emulate failures from Elasticsearch that we cannot recover from

        async def _func():
            msg = ":stop:"
            raise elasticsearch.ConnectionTimeout(msg)

        with pytest.raises(elasticsearch.ConnectionTimeout) as e:
            await retrier.execute_with_retry(_func)

        assert e is not None
        assert patch_sleep.awaited_exactly(self.max_retries)

    @pytest.mark.asyncio
    async def test_execute_with_retry_connection_error_with_recovery(self, patch_sleep):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        nr_failed_requests = 2
        attempt = 0

        async def _func():
            nonlocal attempt
            if attempt < nr_failed_requests:
                attempt += 1
                msg = "connection reset"
                raise elasticsearch.ConnectionError(msg)

        await retrier.execute_with_retry(_func)

        assert patch_sleep.await_count == 2

    @pytest.mark.asyncio
    async def test_execute_with_retry_connection_error_no_recovery(self, patch_sleep):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        async def _func():
            msg = "connection reset"
            raise elasticsearch.ConnectionError(msg)

        with pytest.raises(elasticsearch.ConnectionError):
            await retrier.execute_with_retry(_func)

        assert patch_sleep.await_count == self.max_retries - 1

    @pytest.mark.asyncio
    async def test_execute_with_retry_serialization_error_with_recovery(
        self, patch_sleep
    ):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        nr_failed_requests = 2
        attempt = 0

        async def _func():
            nonlocal attempt
            if attempt < nr_failed_requests:
                attempt += 1
                msg = "Unable to deserialize as JSON: b'Client Closed Request'"
                raise SerializationError(msg)

        await retrier.execute_with_retry(_func)

        assert patch_sleep.await_count == 2

    @pytest.mark.asyncio
    async def test_execute_with_retry_serialization_error_no_recovery(
        self, patch_sleep
    ):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        async def _func():
            msg = "Unable to deserialize as JSON: b'Client Closed Request'"
            raise SerializationError(msg)

        with pytest.raises(SerializationError):
            await retrier.execute_with_retry(_func)

        assert patch_sleep.await_count == self.max_retries - 1

    @pytest.mark.asyncio
    async def test_execute_with_retry_serialization_error_not_retriable(
        self, patch_sleep
    ):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        async def _func():
            msg = "Unable to serialize to JSON: <object>"
            raise SerializationError(msg)

        with pytest.raises(SerializationError, match="Unable to serialize"):
            await retrier.execute_with_retry(_func)

        assert patch_sleep.await_count == 0

    @pytest.mark.asyncio
    async def test_execute_with_retry_cancelled_midway(self, patch_sleep):
        retrier = TransientElasticsearchRetrier(
            self.logger_mock, self.max_retries, self.retry_interval
        )

        # Emulate failures from Elasticsearch that we cannot recover from

        async def _func():
            await retrier.close()
            msg = ":stop:"
            raise elasticsearch.ConnectionTimeout(msg)

        with pytest.raises(RetryInterruptedError) as e:
            await retrier.execute_with_retry(_func)

        assert e is not None
        assert patch_sleep.not_awaited()

    @pytest.mark.asyncio
    async def test_stop_ends_the_wait_between_retries(self):
        retrier = TransientElasticsearchRetrier(self.logger_mock, 5, 60)

        async def _func():
            msg = "refused"
            raise elasticsearch.ConnectionError(msg)

        retrying = asyncio.create_task(retrier.execute_with_retry(_func))
        await asyncio.sleep(0.05)
        retrier.stop()

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(retrying, timeout=1)

    @pytest.mark.asyncio
    async def test_stop_during_request_does_not_start_a_new_wait(self):
        retrier = TransientElasticsearchRetrier(self.logger_mock, 5, 60)

        async def _func():
            retrier.stop()
            msg = "refused"
            raise elasticsearch.ConnectionError(msg)

        with pytest.raises(RetryInterruptedError):
            await asyncio.wait_for(retrier.execute_with_retry(_func), timeout=1)


@pytest.mark.asyncio
async def test_stop_waiting_stops_the_retries():
    client = ESClient({"host": "http://nowhere.com:9200", "retry_interval": 60})
    client.client.search = AsyncMock(
        side_effect=elasticsearch.ConnectionError("refused")
    )

    searching = asyncio.create_task(
        client._retrier.execute_with_retry(client.client.search)
    )
    await asyncio.sleep(0.05)
    client.stop_waiting()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(searching, timeout=1)
    await client.close()
