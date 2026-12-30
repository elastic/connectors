#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import functools
import logging
import time
from enum import Enum

from connectors_sdk.logger import logger, set_extra_logger
from elastic_transport import (
    ConnectionError as TransportConnectionError,
)
from elastic_transport import (
    ConnectionTimeout,
    SerializationError,
)
from elastic_transport.client_utils import url_to_node_config
from elasticsearch import ApiError, AsyncElasticsearch, ConflictError
from elasticsearch import (
    ConnectionError as ElasticConnectionError,
)

from connectors import __version__
from connectors.config import (
    DEFAULT_ELASTICSEARCH_BACKOFF_MULTIPLIER,
    DEFAULT_ELASTICSEARCH_HOST,
    DEFAULT_ELASTICSEARCH_HTTP_COMPRESS,
    DEFAULT_ELASTICSEARCH_HTTP_COMPRESS_LEVEL,
    DEFAULT_ELASTICSEARCH_INITIAL_BACKOFF_DURATION,
    DEFAULT_ELASTICSEARCH_MAX_RETRIES,
    DEFAULT_ELASTICSEARCH_MAX_WAIT_DURATION,
    DEFAULT_ELASTICSEARCH_REQUEST_TIMEOUT,
    DEFAULT_ELASTICSEARCH_RETRY_INTERVAL,
    DEFAULT_ELASTICSEARCH_RETRY_ON_TIMEOUT,
)
from connectors.utils import (
    CancellableSleeps,
    RetryStrategy,
    func_human_readable_name,
    time_to_sleep_between_retries,
)


class License(Enum):
    ENTERPRISE = "enterprise"
    PLATINUM = "platinum"
    GOLD = "gold"
    BASIC = "basic"
    TRIAL = "trial"
    EXPIRED = "expired"
    UNSET = None


USER_AGENT_BASE = f"elastic-connectors-{__version__}"

_COMPRESSION_REJECTED_STATUS_CODES = frozenset({415, 501})
# Elasticsearch answers a gzip body it does not decompress with a JSON parse error
# on the raw bytes. Only that shape is a rejection: other 400 errors can echo user
# input (an index named "gzip", a query "unknown query [gzip]") and must not match.
_COMPRESSION_REJECTED_ERROR_TYPES = frozenset(
    {"json_parse_exception", "parse_exception", "x_content_parse_exception"}
)
_COMPRESSION_ERROR_MARKERS = ("code 31", "0x1f", "content-encoding")
_MIN_HTTP_COMPRESS_LEVEL = 0
_MAX_HTTP_COMPRESS_LEVEL = 9


def _extract_es_error_types(body):
    types = set()
    if not isinstance(body, dict):
        return types
    err = body.get("error")
    if not isinstance(err, dict):
        return types
    if isinstance(err.get("type"), str):
        types.add(err["type"])
    for root in err.get("root_cause") or ():
        if isinstance(root, dict) and isinstance(root.get("type"), str):
            types.add(root["type"])
    caused_by = err.get("caused_by")
    while isinstance(caused_by, dict):
        if isinstance(caused_by.get("type"), str):
            types.add(caused_by["type"])
        caused_by = caused_by.get("caused_by")
    return types


def _extract_es_error_reasons(body):
    reasons = []
    err = body.get("error") if isinstance(body, dict) else None
    if not isinstance(err, dict):
        return reasons
    nodes = [err, *(err.get("root_cause") or ())]
    caused_by = err.get("caused_by")
    while isinstance(caused_by, dict):
        nodes.append(caused_by)
        caused_by = caused_by.get("caused_by")
    for node in nodes:
        if isinstance(node, dict) and isinstance(node.get("reason"), str):
            reasons.append(node["reason"])
    return reasons


def _is_compression_rejected(error):
    status = error.status_code
    if status in _COMPRESSION_REJECTED_STATUS_CODES:
        return True
    if status != 400:
        return False

    if not _extract_es_error_types(error.body) & _COMPRESSION_REJECTED_ERROR_TYPES:
        return False
    reasons = " ".join(_extract_es_error_reasons(error.body)).lower()
    return any(marker in reasons for marker in _COMPRESSION_ERROR_MARKERS)


def _http_compress_level(value):
    if value is None:
        return DEFAULT_ELASTICSEARCH_HTTP_COMPRESS_LEVEL
    level = value
    if isinstance(level, str) and level.strip().isdigit():
        level = int(level)
    if (
        isinstance(level, bool)
        or not isinstance(level, int)
        or not _MIN_HTTP_COMPRESS_LEVEL <= level <= _MAX_HTTP_COMPRESS_LEVEL
    ):
        msg = (
            "elasticsearch.http_compress_level must be an integer from "
            f"{_MIN_HTTP_COMPRESS_LEVEL} to {_MAX_HTTP_COMPRESS_LEVEL}, got {value!r}"
        )
        raise ValueError(msg)
    return level


class ESClient:
    user_agent = f"{USER_AGENT_BASE}/service"

    def __init__(self, config):
        self.serverless = config.get("serverless", False)
        self.config = config
        self.configured_host = config.get("host", DEFAULT_ELASTICSEARCH_HOST)
        self.host = url_to_node_config(
            self.configured_host,
            use_default_ports_for_scheme=True,
        )
        self._sleeps = CancellableSleeps()
        self._retrier = TransientElasticsearchRetrier(
            logger,
            config.get("max_retries", DEFAULT_ELASTICSEARCH_MAX_RETRIES),
            config.get("retry_interval", DEFAULT_ELASTICSEARCH_RETRY_INTERVAL),
        )

        http_compress = config.get("http_compress", DEFAULT_ELASTICSEARCH_HTTP_COMPRESS)
        if http_compress is None:
            http_compress = DEFAULT_ELASTICSEARCH_HTTP_COMPRESS

        http_compress_level = _http_compress_level(
            config.get("http_compress_level", DEFAULT_ELASTICSEARCH_HTTP_COMPRESS_LEVEL)
        )

        options = {
            "hosts": [self.host],
            "request_timeout": config.get(
                "request_timeout", DEFAULT_ELASTICSEARCH_REQUEST_TIMEOUT
            ),
            "retry_on_timeout": config.get(
                "retry_on_timeout", DEFAULT_ELASTICSEARCH_RETRY_ON_TIMEOUT
            ),
            "http_compress": bool(http_compress),
        }
        if options["http_compress"]:
            options["http_compress_level"] = http_compress_level
        logger.debug(f"Initial Elasticsearch node configuration is {self.host}")

        if "api_key" in config:
            logger.debug(f"Connecting with an API Key ({config['api_key'][:5]}...)")
            options["api_key"] = config["api_key"]
            if "username" in config or "password" in config:
                msg = "configured API key will be used over configured basic auth"
                if (
                    config.get("username") == "elastic"
                    and config.get("password") == "changeme"
                ):
                    logger.debug(
                        msg
                    )  # don't cause a panic if it's just the default creds
                else:
                    logger.warning(msg)
        elif "username" in config:
            auth = config["username"], config["password"]
            options["basic_auth"] = auth
            logger.debug(f"Connecting using Basic Auth (user: {config['username']})")

        if config.get("ssl", False):
            options["verify_certs"] = config.get("verify_certs", True)
            if options["verify_certs"]:
                if "ca_certs" in config:
                    ca_certs = config["ca_certs"]
                    logger.debug(f"Verifying cert with {ca_certs}")
                    options["ca_certs"] = ca_certs
                else:
                    logger.debug("Verifying cert with system certificates")

        level = config.get("log_level", "INFO").upper()
        es_logger = logging.getLogger("elastic_transport.node")
        set_extra_logger(
            es_logger,
            log_level=logging.getLevelName(level),  # pyright: ignore[reportArgumentType]
            filebeat=logger.filebeat,  # pyright: ignore
        )
        self.max_wait_duration = config.get(
            "max_wait_duration", DEFAULT_ELASTICSEARCH_MAX_WAIT_DURATION
        )
        self.initial_backoff_duration = config.get(
            "initial_backoff_duration", DEFAULT_ELASTICSEARCH_INITIAL_BACKOFF_DURATION
        )
        self.backoff_multiplier = config.get(
            "backoff_multiplier", DEFAULT_ELASTICSEARCH_BACKOFF_MULTIPLIER
        )

        options["headers"] = dict(config.get("headers", {}))
        options["headers"]["user-agent"] = self.__class__.user_agent
        options["headers"]["X-elastic-product-origin"] = "connectors"

        self._client_options = dict(options)
        self._http_compress = bool(options["http_compress"])
        self._compress_lock = asyncio.Lock()
        self._retired_clients = []
        self.client = AsyncElasticsearch(**options)
        self._keep_waiting = True

    async def _disable_http_compress(self, error):
        async with self._compress_lock:
            if not self._http_compress:
                return
            logger.warning(
                "Elasticsearch rejected gzip-compressed HTTP request "
                f"(status {error.status_code}); falling back to uncompressed HTTP requests"
            )
            fallback_options = {
                **self._client_options,
                "headers": dict(self._client_options["headers"]),
                "http_compress": False,
            }
            fallback_options.pop("http_compress_level", None)
            new_client = AsyncElasticsearch(**fallback_options)
            self._http_compress = False
            self._retired_clients.append(self.client)
            self.client = new_client

    async def _execute_with_retry(self, func, name=None):
        async def _run():
            client = self.client
            used_compression = self._http_compress
            try:
                return await func(client)
            except ApiError as e:
                if used_compression and _is_compression_rejected(e):
                    await self._disable_http_compress(e)
                    return await func(self.client)
                raise

        _run.__name__ = name or func_human_readable_name(func)
        return await self._retrier.execute_with_retry(_run)

    def stop_waiting(self):
        self._keep_waiting = False
        self._sleeps.cancel()
        self._retrier.stop()

    async def has_active_license_enabled(self, license_):
        """This method checks, whether an active license or a more powerful active license is enabled.

        Returns:
            Tuple: (boolean if `license_` is enabled and not expired, actual license Elasticsearch is using)
        """

        license_response = await self._execute_with_retry(
            lambda client: client.license.get(), name="get"
        )
        license_info = license_response.get("license", {})
        is_expired = license_info.get("status", "").lower() == "expired"

        if is_expired:
            return False, License.EXPIRED

        actual_license = License(license_info.get("type").lower())

        license_order = [
            License.BASIC,
            License.GOLD,
            License.PLATINUM,
            License.ENTERPRISE,
            License.TRIAL,
        ]

        license_index = license_order.index(actual_license)

        return (
            license_order.index(license_) <= license_index,
            actual_license,
        )

    async def close(self):
        await self._retrier.close()
        clients = [*self._retired_clients, self.client]
        self._retired_clients.clear()
        errors = []
        for client in clients:
            try:
                await client.close()
            except Exception as e:
                errors.append(e)
        if errors:
            raise errors[0]

    async def wait(self):
        backoff = self.initial_backoff_duration
        start = time.time()
        logger.debug(f"Wait for Elasticsearch (max: {self.max_wait_duration})")
        while time.time() - start < self.max_wait_duration:
            if not self._keep_waiting:
                await self.close()
                return None

            logger.info(
                f"Waiting for Elasticsearch at {self.configured_host} (so far: {int(time.time() - start)} secs)"
            )
            logger.debug(
                f"Seed node configuration: {self.client.transport.node_pool._seed_nodes}"
            )
            response = await self.ping()
            if response is not None:
                return response
            await self._sleeps.sleep(backoff)
            backoff *= self.backoff_multiplier

        await self.close()
        return None

    async def ping(self):
        try:
            response = await self.client.info()
            logger.debug(
                f"Connected to Elasticsearch server with version '{response['version']['number']}' and build flavor '{response['version']['build_flavor']}'"
            )
            return response
        except ApiError as e:
            logger.error(f"The Elasticsearch server returned a {e.status_code} code")
            if e.info is not None and "error" in e.info and "reason" in e.info["error"]:
                logger.error(e.info["error"]["reason"])
            return None
        except ElasticConnectionError as e:
            logger.error("Could not connect to the Elasticsearch server")
            if e.message is not None:
                logger.error(e.message)
            return None


class RetryInterruptedError(Exception):
    pass


class TransientElasticsearchRetrier:
    def __init__(
        self,
        logger_,
        max_retries,
        retry_interval,
        retry_strategy=RetryStrategy.LINEAR_BACKOFF,
    ):
        self._logger = logger_
        self._sleeps = CancellableSleeps()
        self._keep_retrying = True
        self._error_codes_to_retry = [429, 500, 502, 503, 504]
        self._max_retries = max_retries
        self._retry_interval = retry_interval
        self._retry_strategy = retry_strategy

    def stop(self):
        self._keep_retrying = False
        self._sleeps.cancel()

    async def close(self):
        self.stop()

    async def _sleep(self, retry):
        time_to_sleep = time_to_sleep_between_retries(
            self._retry_strategy, self._retry_interval, retry
        )
        self._logger.debug(f"Attempt {retry}: sleeping for {time_to_sleep}")
        await self._sleeps.sleep(time_to_sleep)

    async def execute_with_retry(self, func):
        func_name = func_human_readable_name(func)
        retry = 0
        while self._keep_retrying and retry < self._max_retries:
            retry += 1
            try:
                result = await func()
                return result
            except (ConnectionTimeout, TransportConnectionError) as e:
                self._logger.warning(
                    f"Client method '{func_name}' retry {retry}: "
                    f"{type(e).__name__}: {e}"
                )

                if retry >= self._max_retries:
                    raise
            except SerializationError as e:
                # Retry response deserialize failures only (not request serialize).
                if not str(e).startswith("Unable to deserialize"):
                    raise

                self._logger.warning(
                    f"Client method '{func_name}' retry {retry}: "
                    f"{type(e).__name__}: {e}"
                )

                if retry >= self._max_retries:
                    raise
            except ApiError as e:
                self._logger.warning(
                    f"Client method '{func_name}' retry {retry}: api error with status {e.status_code}"
                )

                if e.status_code not in self._error_codes_to_retry:
                    raise
                if retry >= self._max_retries:
                    raise

            if not self._keep_retrying:
                break
            await self._sleep(retry)

        msg = "Retry operation was interrupted"
        raise RetryInterruptedError(msg)


def with_concurrency_control(retries=3):
    def wrapper(func):
        @functools.wraps(func)
        async def wrapped(*args, **kwargs):
            retry = 1
            while retry <= retries:
                try:
                    return await func(*args, **kwargs)
                except ConflictError as e:
                    logger.debug(
                        f"A conflict error was returned from Elasticsearch: {e.message}"
                    )
                    if retry >= retries:
                        raise e
                    retry += 1

        return wrapped

    return wrapper
