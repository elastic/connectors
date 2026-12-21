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
