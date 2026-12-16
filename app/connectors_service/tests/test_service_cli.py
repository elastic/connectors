#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import asyncio
import io
import json
import logging
import os
import signal
import threading
from unittest.mock import ANY, AsyncMock, Mock, call, patch

import pytest
from click import ClickException, UsageError
from click.testing import CliRunner
from connectors_sdk.logger import logger

from connectors import __version__
from connectors.service_cli import _start_service, get_event_loop, main

SUCCESS_EXIT_CODE = 0
CLICK_EXCEPTION_EXIT_CODE = ClickException.exit_code
USAGE_ERROR_EXIT_CODE = UsageError.exit_code

HERE = os.path.dirname(__file__)
FIXTURES_DIR = os.path.abspath(os.path.join(HERE, "fixtures"))
CONFIG = os.path.join(FIXTURES_DIR, "config.yml")


def test_main_exits_on_sigterm(mock_responses):
    headers = {"X-Elastic-Product": "Elasticsearch"}
    host = "http://localhost:9200"

    mock_responses.get(host, headers=headers)
    mock_responses.head(f"{host}/.elastic-connectors", headers=headers)
    mock_responses.head(f"{host}/.elastic-connectors-sync-jobs", headers=headers)
    mock_responses.get(
        f"{host}/_ingest/pipeline/search-default-ingestion", headers=headers
    )

    # main() creates its own event loop, so the signal is sent from a timer thread.
    timer = threading.Timer(0.2, os.kill, args=(os.getpid(), signal.SIGTERM))
    timer.start()
    try:
        CliRunner().invoke(main, [])
    finally:
        timer.cancel()


@pytest.mark.parametrize("option", ["-v", "--version"])
def test_version_action(option):
    runner = CliRunner()
    result = runner.invoke(main, [option])

    assert result.exit_code == SUCCESS_EXIT_CODE
    assert __version__ in result.output


@pytest.mark.asyncio
@patch("connectors.service_cli.PreflightCheck")
@patch("connectors.service_cli.get_services")
async def test_shutdown_signal_registered(
    patch_get_services, patch_preflight_check, set_env
):
    patch_multi_service = Mock()
    patch_get_services.return_value = patch_multi_service
    patch_multi_service.run = AsyncMock()
    patch_preflight_check.return_value.run = AsyncMock(return_value=(True, False))
    loop = Mock()
    await _start_service([], {"elasticsearch": {}}, loop)
    loop.add_signal_handler.assert_has_calls(
        [call(signal.SIGINT, ANY), call(signal.SIGTERM, ANY)]
    )


def test_list_action(set_env):
    runner = CliRunner()

    config_file = CONFIG
    action = "list"

    result = runner.invoke(
        main,
        ["--config-file", config_file, "--action", action],
    )

    assert result.exit_code == SUCCESS_EXIT_CODE

    output = result.output

    assert "Registered connectors:" in output
    assert "- Fakey" in output
    assert "- Large Fake" in output
    assert "Bye" in output


@patch("connectors.service_cli.set_logger")
def test_log_level_option_is_case_insensitive(set_logger, set_env):
    runner = CliRunner()

    result = runner.invoke(
        main,
        ["--config-file", CONFIG, "--action", "list", "--log-level", "debug"],
    )

    assert result.exit_code == SUCCESS_EXIT_CODE
    set_logger.assert_called_with("DEBUG", filebeat=False)


@patch("connectors.service_cli.set_logger")
@patch("connectors.service_cli.load_config")
def test_service_log_level_from_config_accepts_lowercase(
    load_config, set_logger, set_env
):
    load_config.return_value = {
        "service": {"log_level": "debug"},
        "sources": {"fake": "tests.fake_sources:FakeSource"},
    }
    runner = CliRunner()
    result = runner.invoke(
        main,
        ["--config-file", CONFIG, "--action", "list"],
    )
    assert result.exit_code == SUCCESS_EXIT_CODE
    set_logger.assert_called_with("debug", filebeat=False)


def test_config_with_service_type_actions(set_env):
    runner = CliRunner()

    config_file = CONFIG
    action = "config"
    service_type = "fake"

    result = runner.invoke(
        main,
        [
            "--config-file",
            config_file,
            "--action",
            action,
            "--service-type",
            service_type,
        ],
    )

    assert result.exit_code == SUCCESS_EXIT_CODE

    output = result.output

    assert "Could not find a connector for service type" not in output
    assert "Getting default configuration for service type fake" in output


def test_list_cannot_be_used_with_other_actions(set_env):
    runner = CliRunner()

    config_file = CONFIG
    first_action = "cleanup"
    second_action = "list"

    result = runner.invoke(
        main,
        [
            "--config-file",
            config_file,
            "--action",
            first_action,
            "--action",
            second_action,
        ],
    )

    assert result.exit_code == USAGE_ERROR_EXIT_CODE
    assert "Cannot use the `list` action with other actions" in result.output


def test_config_cannot_be_used_with_other_actions(set_env):
    runner = CliRunner()

    config_file = CONFIG
    first_action = "cleanup"
    second_action = "config"

    result = runner.invoke(
        main,
        [
            "--config-file",
            config_file,
            "--action",
            first_action,
            "--action",
            second_action,
        ],
    )

    assert result.exit_code == USAGE_ERROR_EXIT_CODE
    assert "Cannot use the `config` action with other actions" in result.output


@patch("connectors.service_cli.set_logger")
@patch(
    "connectors.service_cli.load_config", side_effect=Exception("something went wrong")
)
def test_main_with_invalid_configuration(load_config, set_logger):
    runner = CliRunner()

    log_level = "DEBUG"  # should be ignored!

    result = runner.invoke(main, ["--log-level", log_level, "--filebeat"])

    assert result.exit_code == CLICK_EXCEPTION_EXIT_CODE
    set_logger.assert_called_once_with(logging.INFO, filebeat=True)


def test_main_with_filebeat_formats_first_log_lines(set_env):
    handler = logger.handlers[0]
    old_stream = handler.setStream(io.StringIO())
    old_formatter = handler.formatter
    old_filebeat = logger.filebeat
    old_level = logger.level
    try:
        result = CliRunner().invoke(
            main, ["--filebeat", "--config-file", CONFIG, "--action", "list"]
        )
        lines = handler.stream.getvalue().splitlines()
    finally:
        handler.setStream(old_stream)
        handler.setFormatter(old_formatter)
        handler.setLevel(old_level)
        logger.setLevel(old_level)
        logger.filebeat = old_filebeat

    assert result.exit_code == SUCCESS_EXIT_CODE
    messages = [json.loads(line)["message"] for line in lines if line]
    assert messages[0] == f"Running connector service version {__version__}"
    assert messages[1] == f"Loading config from {CONFIG}"


def test_unknown_service_type(set_env):
    runner = CliRunner()

    config_file = CONFIG
    action = "config"
    unknown_service_type = "unknown"

    result = runner.invoke(
        main,
        [
            "--config-file",
            config_file,
            "--action",
            action,
            "--service-type",
            unknown_service_type,
        ],
    )

    assert result.exit_code == USAGE_ERROR_EXIT_CODE
    assert (
        f"Could not find a connector for service type {unknown_service_type}"
        in result.output
    )


@patch("connectors.service_cli._get_uvloop")
def test_uvloop_success(patched_uvloop):
    expected_loop = asyncio.new_event_loop()
    patched_uvloop.return_value.new_event_loop.return_value = expected_loop
    try:
        assert get_event_loop(True) is expected_loop
        patched_uvloop.return_value.new_event_loop.assert_called_once_with()
    finally:
        asyncio.set_event_loop(None)
        expected_loop.close()


@patch("connectors.service_cli._get_uvloop", side_effect=Exception("import fails"))
@patch("connectors.service_cli.logger")
def test_uvloop_error(patched_logger, patched_uvloop):
    loop = get_event_loop(True)
    try:
        assert isinstance(loop, asyncio.AbstractEventLoop)
        patched_logger.warning.assert_any_call(
            "Unable to enable uvloop: import fails. Running with default event loop"
        )
    finally:
        asyncio.set_event_loop(None)
        loop.close()
