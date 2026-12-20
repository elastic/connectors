#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the Network Drive source class methods."""

import asyncio
import csv
import datetime
import threading
from contextlib import aclosing
from unittest import mock
from unittest.mock import ANY, MagicMock

import pytest
import smbclient
from connectors_sdk.filtering.validation import Filter, SyncRuleValidationResult
from connectors_sdk.source import ConfigurableFieldValueError
from smbprotocol.exceptions import (
    SMBConnectionClosed,
    SMBException,
    SMBOSError,
    SMBResponseException,
    Unsuccessful,
)

from connectors.access_control import ACCESS_CONTROL
from connectors.sources.network_drive import (
    ClientPermissionException,
    InvalidLogonHoursException,
    NASDataSource,
    NetworkDriveAdvancedRulesValidator,
    NoLogonServerException,
    PasswordChangeRequiredException,
    SecurityInfo,
    SMBSession,
    UserAccountDisabledException,
)
from connectors.sources.network_drive.datasource import (
    ACCESS_MASK_ALLOWED_WRITE_PERMISSION,
    ACCESS_MASK_DENIED_WRITE_PERMISSION,
)
from connectors.sources.network_drive.netdrive import DEFAULT_SMB_TIMEOUT
from tests.commons import AsyncIterator
from tests.sources.support import create_source

READ_COUNT = 0
MAX_CHUNK_SIZE = 65536
ADVANCED_SNIPPET = "advanced_snippet"

WINDOWS = "windows"
LINUX = "linux"


class InvalidLogonHours(SMBResponseException):
    _STATUS_CODE = 3221225583


class UserAccountDisabled(SMBResponseException):
    _STATUS_CODE = 3221225586


class InvalidWorkstation(SMBResponseException):
    _STATUS_CODE = 3221225584


class NoLogonServer(SMBResponseException):
    _STATUS_CODE = 3221225566


class PasswordMustChange(SMBResponseException):
    _STATUS_CODE = 3221226020


def mock_file(name):
    """Generates the smbprotocol object for a file

    Args:
        name (str): The name of the mocked file
    """
    mock_response = mock.Mock()
    mock_response.name = name
    mock_response.path = f"\\1.2.3.4/dummy_path/{name}"
    mock_stats = {}
    mock_stats["file_id"] = mock.Mock()
    mock_stats["file_id"].get_value.return_value = "1"
    mock_stats["end_of_file"] = mock.Mock()
    mock_stats["end_of_file"].get_value.return_value = "30"
    mock_stats["creation_time"] = mock.Mock()
    mock_stats["creation_time"].get_value.return_value = datetime.datetime(
        2022, 1, 11, 12, 12, 30
    )
    mock_stats["change_time"] = mock.Mock()
    mock_stats["change_time"].get_value.return_value = datetime.datetime(
        2022, 4, 21, 12, 12, 30
    )

    mock_response._dir_info.fields = mock_stats
    mock_response.is_dir.return_value = False

    return mock_response


def mock_folder(name):
    """Generates the smbprotocol object for a folder

    Args:
        name (str): The name of the mocked folder
    """
    mock_response = mock.Mock()
    mock_response.name = name
    mock_response.path = f"\\1.2.3.4/dummy_path/{name}"
    mock_response.is_dir.return_value = True
    mock_stats = {}
    mock_stats["file_id"] = mock.Mock()
    mock_stats["file_id"].get_value.return_value = "122"
    mock_stats["end_of_file"] = mock.Mock()
    mock_stats["end_of_file"].get_value.return_value = "200"
    mock_stats["creation_time"] = mock.Mock()
    mock_stats["creation_time"].get_value.return_value = datetime.datetime(
        2022, 2, 11, 12, 12, 30
    )
    mock_stats["change_time"] = mock.Mock()
    mock_stats["change_time"].get_value.return_value = datetime.datetime(
        2022, 5, 21, 12, 12, 30
    )
    mock_response._dir_info.fields = mock_stats
    return mock_response


def side_effect_function(MAX_CHUNK_SIZE):
    """Dynamically changing return values during reading a file in chunks
    Args:
        MAX_CHUNK_SIZE: Maximum bytes allowed to be read at a given time
    """
    global READ_COUNT
    if READ_COUNT:
        return None
    READ_COUNT += 1
    return b"Mock...."


def mock_permission(sid, ace, mask=234):
    mock_response = {}

    class MockSID:
        def __str__(self):
            return sid

    mock_response["ace_type"] = mock.Mock()
    mock_response["ace_type"].value = ace

    mock_response["mask"] = mock.Mock()
    mock_response["mask"].value = mask

    mock_response["sid"] = MockSID()

    return mock_response


@pytest.mark.asyncio
async def test_ping_for_successful_connection():
    """Tests the ping functionality for ensuring connection to the Network Drive."""
    # Setup
    expected_response = True
    response = asyncio.Future()
    response.set_result(expected_response)

    # Execute
    with mock.patch.object(smbclient, "register_session", return_value=response):
        async with create_source(NASDataSource) as source:
            await source.ping()


@pytest.mark.asyncio
@mock.patch("smbclient.register_session")
async def test_ping_for_failed_connection(session_mock):
    """Tests the ping functionality when connection can not be established to Network Drive.

    Args:
        session_mock (patch): The patch of register_session method
    """
    # Setup
    response = asyncio.Future()
    response.set_result(None)
    session_mock.side_effect = ValueError
    async with create_source(NASDataSource) as source:
        # Execute
        source.smb_connection.session = None
        with pytest.raises(Exception):
            await source.ping()


@pytest.mark.asyncio
@mock.patch("smbclient.register_session")
@pytest.mark.parametrize(
    "side_effect",
    [
        {
            "side_effect_name": InvalidWorkstation,
            "raises": ClientPermissionException,
        },
        {
            "side_effect_name": PasswordMustChange,
            "raises": PasswordChangeRequiredException,
        },
        {
            "side_effect_name": NoLogonServer,
            "raises": NoLogonServerException,
        },
        {
            "side_effect_name": UserAccountDisabled,
            "raises": UserAccountDisabledException,
        },
        {
            "side_effect_name": InvalidLogonHours,
            "raises": InvalidLogonHoursException,
        },
        {
            "side_effect_name": Unsuccessful,
            "raises": SMBResponseException,
        },
    ],
)
async def test_create_connection_when_error_occurs(session_mock, side_effect):
    """Tests the create_connection function when an error occurs

    Args:
        session_mock (patch): The patch of register_session method
    """
    # Setup
    async with create_source(NASDataSource) as source:
        session_mock.side_effect = side_effect.get("side_effect_name")

        # Execute
        with pytest.raises(
            side_effect.get("raises"),
        ):
            source.smb_connection.create_connection()


@mock.patch("smbclient.scandir")
@pytest.mark.asyncio
async def test_traverse_diretory_with_invalid_path(dir_mock):
    """Tests the scandir method of smbclient throws error on invalid path

    Args:
        dir_mock (patch): The patch of scandir method
    """
    # Setup
    async with create_source(NASDataSource) as source:
        path = "unknown_path"
        dir_mock.side_effect = SMBOSError(ntstatus=3221225487, filename="unknown_path")

        # Execute
        async for file in source.traverse_diretory(path=path):
            assert file == []


@mock.patch("smbclient.scandir")
@mock.patch("connectors.utils.time_to_sleep_between_retries", mock.Mock(return_value=0))
@pytest.mark.asyncio
async def test_traverse_diretory_retried_on_smb_timeout(dir_mock):
    """Tests the scandir method of smbclient is retried on SMBConnectionClosed error

    Args:
        dir_mock (patch): The patch of scandir method
    """
    with mock.patch.object(SMBSession, "create_connection"):
        async with create_source(NASDataSource) as source:
            path = "some_path"
            dir_mock.side_effect = [
                SMBConnectionClosed,
                SMBConnectionClosed,
                [mock_file(name="a1.md")],
            ]

            expected_output = {
                "_id": "1",
                "_timestamp": "2022-04-21T12:12:30",
                "path": "\\1.2.3.4/dummy_path/a1.md",
                "title": "a1.md",
                "created_at": "2022-01-11T12:12:30",
                "size": "30",
                "type": "file",
            }
            async for file in source.traverse_diretory(path=path):
                assert file == expected_output


def scandir_closing_once_in_subfolder():
    """scandir for a top folder holding a1.md and folder1. Like smbclient.scandir it
    returns the entries lazily, and the first scan of folder1 fails with
    SMBConnectionClosed after it has returned b1.md."""
    failures = [SMBConnectionClosed]

    def scandir(path, **kwargs):
        if path == "some_path":
            yield mock_file(name="a1.md")
            yield mock_folder(name="folder1")
            return
        yield mock_file(name="b1.md")
        if failures:
            raise failures.pop()

    return scandir


@mock.patch("smbclient.scandir")
@mock.patch("connectors.utils.time_to_sleep_between_retries", mock.Mock(return_value=0))
@pytest.mark.asyncio
async def test_traverse_diretory_retries_only_the_failed_folder(dir_mock):
    with mock.patch.object(SMBSession, "create_connection") as create_connection:
        async with create_source(NASDataSource) as source:
            dir_mock.side_effect = scandir_closing_once_in_subfolder()

            paths = [
                file["path"]
                async for file in source.traverse_diretory(path="some_path")
            ]

            assert paths == [
                "\\1.2.3.4/dummy_path/a1.md",
                "\\1.2.3.4/dummy_path/folder1",
                "\\1.2.3.4/dummy_path/b1.md",
            ]
            assert [call.kwargs["path"] for call in dir_mock.call_args_list] == [
                "some_path",
                "\\1.2.3.4/dummy_path/folder1",
                "\\1.2.3.4/dummy_path/folder1",
            ]
            create_connection.assert_called_once()


@mock.patch("smbclient.scandir")
@mock.patch("connectors.utils.time_to_sleep_between_retries", mock.Mock(return_value=0))
@pytest.mark.asyncio
async def test_traverse_diretory_raises_when_connection_stays_closed(dir_mock):
    with mock.patch.object(SMBSession, "create_connection"):
        async with create_source(NASDataSource) as source:
            dir_mock.side_effect = SMBConnectionClosed

            with pytest.raises(SMBConnectionClosed):
                async for _ in source.traverse_diretory(path="some_path"):
                    pass

            assert dir_mock.call_count == 3


@mock.patch("smbclient.scandir")
@mock.patch("connectors.utils.time_to_sleep_between_retries", mock.Mock(return_value=0))
@pytest.mark.asyncio
async def test_traverse_diretory_raises_when_reconnect_fails(dir_mock):
    with mock.patch.object(
        SMBSession, "create_connection", side_effect=SMBException("no session")
    ) as create_connection:
        async with create_source(NASDataSource) as source:
            dir_mock.side_effect = SMBConnectionClosed

            with pytest.raises(SMBConnectionClosed):
                async for _ in source.traverse_diretory(path="some_path"):
                    pass

            assert create_connection.call_count == 3


@mock.patch("smbclient.scandir")
@pytest.mark.asyncio
async def test_scan_directory_reads_the_listing_in_a_worker_thread(dir_mock):
    read_in = []

    def scandir(path, **kwargs):
        read_in.append(threading.get_ident())
        yield mock_file(name="a1.md")

    async with create_source(NASDataSource) as source:
        dir_mock.side_effect = scandir

        entries = await source._scan_directory("some_path")

        assert [entry.name for entry in entries] == ["a1.md"]
        assert read_in and threading.get_ident() not in read_in


@pytest.mark.asyncio
@mock.patch("smbclient.open_file")
async def test_fetch_file_when_file_is_inaccessible(file_mock, caplog):
    """Tests the open_file method of smbclient throws error when file cannot be accessed

    Args:
        file_mock (patch): The patch of open_file method
    """
    # Setup
    async with create_source(NASDataSource) as source:
        caplog.set_level("ERROR")
        path = "\\1.2.3.4/Users/file1.txt"
        file_mock.side_effect = SMBOSError(ntstatus=0xC0000043, filename="file1.txt")

        # Execute
        async for _response in source.fetch_file_content(path=path):
            # Assert
            assert (
                "Cannot read the contents of file on path:\1.2.3.4/Users/file1.txt. Error [Error 1] [NtStatus 0xc0000043] The process cannot access the file because it is being used by another process: 'file1.txt'"
                in caplog.text
            )


async def create_fake_coroutine(data):
    """create a method for returning fake coroutine value"""
    return data


@pytest.mark.asyncio
async def test_get_content():
    """Test get_content method of Network Drive"""
    # Setup
    async with create_source(NASDataSource) as source:
        mock_response = {
            "id": "1",
            "_timestamp": "2022-04-21T12:12:30",
            "title": "file1.txt",
            "path": "\\1.2.3.4/Users/folder1/file1.txt",
            "size": 50,
        }

        expected_output = {
            "_id": "1",
            "_timestamp": "2022-04-21T12:12:30",
            "_attachment": "TW9jay4uLi4=",
        }

        # Execute
        source.download_and_extract_file = mock.MagicMock(
            return_value=create_fake_coroutine(expected_output)
        )
        actual_response = await source.get_content(mock_response, doit=True)

        # Assert
        assert actual_response == expected_output


@pytest.mark.asyncio
async def test_get_content_with_upper_extension():
    """Test get_content method of Network Drive"""
    # Setup
    async with create_source(NASDataSource) as source:
        mock_response = {
            "id": "1",
            "_timestamp": "2022-04-21T12:12:30",
            "title": "file1.TXT",
            "path": "\\1.2.3.4/Users/folder1/file1.txt",
            "size": 50,
        }

        expected_output = {
            "_id": "1",
            "_timestamp": "2022-04-21T12:12:30",
            "_attachment": "TW9jay4uLi4=",
        }

        # Execute
        source.download_and_extract_file = mock.MagicMock(
            return_value=create_fake_coroutine(expected_output)
        )
        actual_response = await source.get_content(mock_response, doit=True)

        # Assert
        assert actual_response == expected_output


@pytest.mark.asyncio
@pytest.mark.parametrize("title", ["README", "file1.unknownext"])
async def test_get_content_with_skip_extension_filter(title):
    async with create_source(NASDataSource, skip_extension_filter=True) as source:
        mock_response = {
            "id": "1",
            "_timestamp": "2022-04-21T12:12:30",
            "title": title,
            "path": f"\\1.2.3.4/Users/folder1/{title}",
            "size": 50,
        }
        expected_output = {"_id": "1", "_timestamp": "2022-04-21T12:12:30"}
        source.download_and_extract_file = mock.MagicMock(
            return_value=create_fake_coroutine(expected_output)
        )

        assert await source.get_content(mock_response, doit=True) == expected_output

        mock_response["size"] = 20000000000
        assert await source.get_content(mock_response, doit=True) is None


@pytest.mark.asyncio
async def test_get_content_when_doit_false():
    """Test get_content method when doit is false."""
    # Setup
    async with create_source(NASDataSource) as source:
        mock_response = {
            "id": "1",
            "_timestamp": "2022-04-21T12:12:30",
            "title": "file1.txt",
        }

        # Execute
        actual_response = await source.get_content(mock_response)

        # Assert
        assert actual_response is None


@pytest.mark.asyncio
async def test_get_content_when_file_size_is_large():
    """Test the module responsible for fetching the content of the file if it is not extractable"""
    # Setup
    async with create_source(NASDataSource) as source:
        mock_response = {
            "id": "1",
            "_timestamp": "2022-04-21T12:12:30",
            "title": "file1.txt",
            "size": 20000000000,
        }

        # Execute
        actual_response = await source.get_content(mock_response, doit=True)

        # Assert
        assert actual_response is None


@pytest.mark.asyncio
async def test_get_content_when_file_type_not_supported():
    """Test get_content method when the file content type is not supported"""
    # Setup
    async with create_source(NASDataSource) as source:
        mock_response = {
            "id": "1",
            "_timestamp": "2022-04-21T12:12:30",
            "title": "file2.dmg",
            "size": 123,
        }

        # Execute
        actual_response = await source.get_content(mock_response, doit=True)

        # Assert
        assert actual_response is None


@pytest.mark.asyncio
@mock.patch.object(NASDataSource, "traverse_diretory", return_value=mock.MagicMock())
@mock.patch.object(NASDataSource, "fetch_groups_info", return_value=mock.AsyncMock())
@mock.patch("smbclient.register_session")
async def test_get_doc(mock_traverse_diretory, mock_fetch_groups, session):
    # Setup
    async with create_source(NASDataSource) as source:
        # Execute
        async for _, _ in source.get_docs():
            # Assert
            mock_traverse_diretory.assert_awaited()


@pytest.mark.asyncio
@mock.patch("smbclient.open_file")
async def test_fetch_file_when_file_is_accessible(file_mock):
    """Tests the open_file method of smbclient when file can be accessed

    Args:
        file_mock (patch): The patch of open_file method
    """
    # Setup
    async with create_source(NASDataSource) as source:
        path = "\\1.2.3.4/Users/file1.txt"

        file_mock.return_value.__enter__.return_value.read = mock.MagicMock(
            side_effect=side_effect_function
        )

        # Execute
        async for response in source.fetch_file_content(path=path):
            # Assert
            assert response in [b"Mock....", b""]


@pytest.mark.asyncio
async def test_close_without_session():
    async with create_source(NASDataSource) as source:
        await source.close()

    assert not hasattr(source.smb_connection.__dict__, "session")


@pytest.mark.parametrize(
    "advanced_rules, expected_validation_result, mocked_document",
    [
        (
            # valid: empty array should be valid
            [],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
            [],
        ),
        (
            # valid: empty object should also be valid -> default value in Kibana
            {},
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
            [],
        ),
        (
            # valid: one custom pattern
            [{"pattern": "a/b"}],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
            [
                AsyncIterator(
                    [
                        {
                            "path": "\\\1.2.3.4/a/b",
                            "size": "0",
                            "_id": "0",
                            "created_at": "1111-11-11T11:11:11",
                            "type": "folder",
                            "title": "b",
                            "_timestamp": "1212-12-12T12:12:12",
                        },
                    ]
                )
            ],
        ),
        (
            # valid: two custom patterns
            [{"pattern": "a/b/*"}, {"pattern": "a/**"}],
            SyncRuleValidationResult.valid_result(
                SyncRuleValidationResult.ADVANCED_RULES
            ),
            [
                AsyncIterator(
                    [
                        {
                            "path": "\\1.2.3.4/a/b/c",
                            "size": "0",
                            "_id": "1",
                            "created_at": "1111-11-11T11:11:11",
                            "type": "folder",
                            "title": "c",
                            "_timestamp": "1212-12-12T12:12:12",
                        },
                    ]
                ),
                AsyncIterator(
                    [
                        {
                            "path": "\\1.2.3.4/a/b/e",
                            "size": "0",
                            "_id": "3",
                            "created_at": "1111-11-11T11:11:11",
                            "type": "folder",
                            "title": "e",
                            "_timestamp": "1212-12-12T12:12:12",
                        },
                    ]
                ),
            ],
        ),
        (
            # invalid: pattern empty
            [{"pattern": "a/**/c"}, {"pattern": ""}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
            [],
        ),
        (
            # invalid: unallowed key
            [{"pattern": "a/b/*"}, {"queries": "a/d"}],
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
            [],
        ),
        (
            # invalid: list of strings -> wrong type
            {"pattern": ["a/b/*"]},
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
            [],
        ),
        (
            # invalid: array of arrays -> wrong type
            {"path": ["a/b/c", ""]},
            SyncRuleValidationResult(
                SyncRuleValidationResult.ADVANCED_RULES,
                is_valid=False,
                validation_message=ANY,
            ),
            [],
        ),
    ],
)
@pytest.mark.asyncio
async def test_advanced_rules_validation(
    advanced_rules, expected_validation_result, mocked_document
):
    async with create_source(NASDataSource) as source:
        validation_result = await NetworkDriveAdvancedRulesValidator(source).validate(
            advanced_rules
        )

        assert validation_result == expected_validation_result


@pytest.mark.asyncio
async def test_pattern_start_with_slash():
    async with create_source(NASDataSource) as source:
        expected_result = await NetworkDriveAdvancedRulesValidator(source).validate(
            advanced_rules=[{"pattern": "/[abc"}]
        )
        assert expected_result == SyncRuleValidationResult(
            SyncRuleValidationResult.ADVANCED_RULES,
            is_valid=False,
            validation_message=ANY,
        )


class MockFile:
    def __init__(self, path):
        self.path = path

    def is_dir(self):
        return False

    def path(self):
        return self.path


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filtering",
    [
        Filter(
            {
                ADVANCED_SNIPPET: {
                    "value": [
                        {"pattern": "training/python/**"},
                        {"pattern": "training/**"},
                    ]
                }
            }
        ),
    ],
)
@mock.patch("smbclient.register_session")
async def test_get_docs_for_syncrule(session, filtering):
    async with create_source(NASDataSource) as source:
        with mock.patch(
            "smbclient.scandir",
            return_value=[MockFile("\\1.2.3.4/training/python/training.py")],
        ):
            source.format_document = MagicMock(
                return_value={
                    "_id": "1",
                    "_timestamp": "2022-04-21T12:12:30",
                    "path": "\\1.2.3.4/training/python/training.py",
                    "title": "training.py",
                    "created_at": "2022-01-11T12:12:30",
                    "size": "30",
                    "type": "file",
                }
            )
            async for document, _ in source.get_docs(filtering):
                assert document is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filtering",
    [
        Filter({ADVANCED_SNIPPET: {"value": [{"pattern": "training/python/async*"}]}}),
    ],
)
@mock.patch("smbclient.register_session")
async def test_get_docs_for_syncrule_negative(session, filtering):
    async with create_source(NASDataSource) as source:
        with mock.patch(
            "smbclient.scandir",
            return_value=[MockFile("\\1.2.3.4/training/python/training.py")],
        ):
            async for document in source.get_docs(filtering):
                assert document is not None


def test_parse_output():
    security_object = SecurityInfo("user", "password", "0.0.0.0")

    raw_output = mock.Mock()
    raw_output.std_out.decode.return_value = """
            Header1  Value1
            Header2  Value2
            Key 1    Value1
            Key 2    Value2
            Key 3    Value3
        """

    formatted_result = security_object.parse_output(raw_output)

    expected_result = {"Key 1": "Value1", "Key 2": "Value2", "Key 3": "Value3"}

    assert formatted_result == expected_result


def test_fetch_users():
    security_object = SecurityInfo("user", "password", "0.0.0.0")

    sample_data = mock.Mock()
    sample_data.std_out.decode.return_value = """
            Header  Value
            ======  =====
            User A  S-1-11-111
            User B  S-2-22-222
            User C  S-3-33-333
        """
    security_object.session.run_ps = mock.Mock(return_value=sample_data)

    users = security_object.fetch_users()
    expected_result = {
        "User A": "S-1-11-111",
        "User B": "S-2-22-222",
        "User C": "S-3-33-333",
    }

    assert users == expected_result


def test_fetch_groups():
    security_object = SecurityInfo("user", "password", "0.0.0.0")

    sample_data = mock.Mock()
    sample_data.std_out.decode.return_value = """
            Header  Value
            ======  =====
            Group 1  S-1-11-111-2222
            Group 2  S-2-22-222-3333
            Group 3  S-3-33-333-4444
        """
    security_object.session.run_ps = mock.Mock(return_value=sample_data)

    users = security_object.fetch_groups()
    expected_result = {
        "Group 1": "S-1-11-111-2222",
        "Group 2": "S-2-22-222-3333",
        "Group 3": "S-3-33-333-4444",
    }

    assert users == expected_result


def test_fetch_members():
    security_object = SecurityInfo("user", "password", "0.0.0.0")

    sample_data = mock.Mock()
    sample_data.std_out.decode.return_value = """
            Header  Value
            ======  =====
            User 1  S-1-11-111
            User 2  S-2-22-222
            User 3  S-3-33-333
        """
    security_object.session.run_ps = mock.Mock(return_value=sample_data)

    users = security_object.fetch_members(group_name="abc")
    expected_result = {
        "User 1": "S-1-11-111",
        "User 2": "S-2-22-222",
        "User 3": "S-3-33-333",
    }

    assert users == expected_result


@pytest.mark.asyncio
async def test_get_access_control_dls_disabled():
    async with create_source(NASDataSource) as source:
        source._features = mock.Mock()
        source._features.document_level_security_enabled = MagicMock(return_value=False)

        acl = []
        async for access_control in source.get_access_control():
            acl.append(access_control)

        assert len(acl) == 0


@pytest.mark.asyncio
async def test_get_access_control_linux_empty_csv_file_path():
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.drive_type = LINUX
        source.identity_mappings = ""
        with pytest.raises(ConfigurableFieldValueError):
            await anext(source.get_access_control())


@pytest.mark.asyncio
async def test_get_access_control_linux():
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.drive_type = LINUX
        source.identity_mappings = "/a/b"
        with mock.patch(
            "builtins.open",
            mock.mock_open(read_data="user1;S-1;S-11,S-22\nuser2;S-2;S-22"),
        ):
            acl = []
            async for access_control in source.get_access_control():
                acl.append(access_control)
            assert len(acl) == 2


@pytest.mark.asyncio
async def test_fetch_groups_info():
    mock_groups = {"Admins": "S-1-5-32-546"}
    mock_group_members = {
        "Administrator": "S-1-5-21-227823342-1368486282-703244805-500"
    }
    excepted_result = {
        "S-1-5-32-546": {"Administrator": "S-1-5-21-227823342-1368486282-703244805-500"}
    }
    async with create_source(NASDataSource) as source:
        with mock.patch.object(SecurityInfo, "fetch_groups", return_value=mock_groups):
            with mock.patch.object(
                SecurityInfo, "fetch_members", return_value=mock_group_members
            ):
                groups_info = await source.fetch_groups_info()
        assert groups_info == excepted_result


@pytest.mark.asyncio
async def test_get_access_control_dls_enabled():
    expected_user_access_control = [
        [
            "sid:S-1-5-21-227823342-1368486282-703244805-500",
            "user:Administrator",
        ],
        [
            "sid:S-1-5-21-227823342-1368486282-703244805-501",
            "user:Guest",
        ],
    ]

    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.drive_type = WINDOWS

        mock_users = {
            "Administrator": "S-1-5-21-227823342-1368486282-703244805-500",
            "Guest": "S-1-5-21-227823342-1368486282-703244805-501",
        }

        with mock.patch.object(SecurityInfo, "fetch_users", return_value=mock_users):
            user_access_control = []
            async for user_doc in source.get_access_control():
                user_doc["query"]["template"]["params"]["access_control"].sort()
                user_access_control.append(
                    user_doc["query"]["template"]["params"]["access_control"]
                )

        assert expected_user_access_control == user_access_control


@pytest.mark.asyncio
async def test_get_access_control_without_duplicate_ids():
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.drive_type = LINUX
        source.identity_mappings = "/a/b"

        source.read_user_info_csv = MagicMock(
            return_value=[
                {"name": "user1", "user_sid": "S-1", "groups": ["S-11", "S-22"]},
                {"name": "user2", "user_sid": "S-2", "groups": ["S-22"]},
                {"name": "user3", "user_sid": "S-3", "groups": ["S-11"]},
            ]
        )

        seen_users = set()
        async for access_control in source.get_access_control():
            seen_users.add(access_control["_id"])

        assert len(seen_users) == 3


@mock.patch.object(
    NASDataSource,
    "traverse_diretory",
    side_effect=[
        AsyncIterator(
            [
                {
                    "_id": "1",
                    "_timestamp": "2022-04-21T12:12:30",
                    "path": "\\1.2.3.4/a/a1.txt",
                    "title": "a1.txt",
                    "created_at": "2022-01-11T12:12:30",
                    "size": "30",
                    "type": "file",
                },
                {
                    "_id": "122",
                    "_timestamp": "2022-05-21T12:12:30",
                    "path": "\\1.2.3.4/a/A",
                    "title": "A",
                    "created_at": "2022-02-11T12:12:30",
                    "size": "200",
                    "type": "folder",
                },
            ]
        ),
    ],
)
@mock.patch.object(NASDataSource, "fetch_groups_info", return_value=mock.AsyncMock())
@mock.patch("smbclient.register_session")
@pytest.mark.asyncio
async def test_get_docs_without_dls_enabled(mock_get_files, mock_fetch_groups, session):
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=False)

        # Execute
        documents, downloads = [], []
        async for item, content in source.get_docs():
            documents.append(item)

            if content:
                downloads.append(content)

        assert len(documents) == 2

        assert len(downloads) == 1


@pytest.mark.asyncio
@mock.patch("smbclient.register_session")
@mock.patch.object(
    NASDataSource,
    "traverse_diretory",
    side_effect=[
        AsyncIterator(
            [
                {
                    "_id": "1",
                    "_timestamp": "2022-04-21T12:12:30",
                    "path": "\\1.2.3.4/a/a1.txt",
                    "title": "a1.txt",
                    "created_at": "2022-01-11T12:12:30",
                    "size": "30",
                    "type": "file",
                },
                {
                    "_id": "122",
                    "_timestamp": "2022-05-21T12:12:30",
                    "path": "\\1.2.3.4/a/A",
                    "title": "A",
                    "created_at": "2022-02-11T12:12:30",
                    "size": "200",
                    "type": "folder",
                },
            ]
        ),
    ],
)
@mock.patch.object(
    NASDataSource,
    "list_file_permission",
    side_effect=[
        [mock_permission("S-2-21-211-2112", 0), mock_permission("S-1-11-111-1111", 0)],
        [mock_permission("S-3-31-131-1131", 0), mock_permission("S-1-11-111-1111", 0)],
    ],
)
@mock.patch.object(
    SecurityInfo,
    "fetch_groups",
    return_value={"Admins": "S-1-5-32-546", "IT": "S-1-12-222-4456"},
)
@mock.patch.object(
    SecurityInfo,
    "fetch_members",
    side_effect=[{"User1": "S-1-11-111-1111"}, {"User2": "S-2-21-211-2111"}],
)
@mock.patch.object(
    SecurityInfo,
    "fetch_users",
    return_value={
        "User1": "S-1-11-111-1111",
        "User2": "S-2-21-211-2111",
        "User3": "S-3-31-311-3111",
    },
)
async def test_get_docs_with_dls_enabled(
    session,
    mock_traverse_diretory,
    mock_permissions,
    mock_groups,
    mock_members,
    mock_users,
):
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)

        # Execute
        documents, downloads = [], []
        async for item, content in source.get_docs():
            documents.append(item)

            if content:
                downloads.append(content)

        assert len(documents) == 2

        assert len(downloads) == 1


@pytest.mark.asyncio
async def test_read_csv_with_valid_data():
    async with create_source(NASDataSource) as source:
        with mock.patch(
            "builtins.open",
            mock.mock_open(read_data="user1;S-1;S-11,S-22\nuser2;S-2;S-22"),
        ):
            user_info = source.read_user_info_csv()
            expected_user_info = [
                {"name": "user1", "user_sid": "S-1", "groups": ["S-11", "S-22"]},
                {"name": "user2", "user_sid": "S-2", "groups": ["S-22"]},
            ]
            assert user_info == expected_user_info


@pytest.mark.asyncio
async def test_read_csv_file_erroneous():
    async with create_source(NASDataSource) as source:
        with mock.patch("builtins.open", mock.mock_open(read_data="0I`00�^")):
            with mock.patch("csv.reader", side_effect=csv.Error):
                user_info = source.read_user_info_csv()
                assert user_info == []


@pytest.mark.asyncio
async def test_read_csv_with_empty_groups():
    async with create_source(NASDataSource) as source:
        with mock.patch(
            "builtins.open", mock.mock_open(read_data="user1;1;\nuser2;2;")
        ):
            user_info = source.read_user_info_csv()
            expected_user_info = [
                {"name": "user1", "user_sid": "1", "groups": []},
                {"name": "user2", "user_sid": "2", "groups": []},
            ]
            assert user_info == expected_user_info


@pytest.mark.asyncio
@mock.patch.object(SecurityInfo, "get_descriptor")
async def test_list_file_permissions(mock_get_descriptor):
    with mock.patch("smbclient.open_file", return_value=MagicMock()) as mock_file:
        mock_file.fd.return_value = 2
        mock_descriptor = mock.Mock()
        mock_get_descriptor.return_value = mock_descriptor
        mock_dacl = {"aces": ["ace1", "ace2"]}
        mock_descriptor.get_dacl.return_value = mock_dacl

        async with create_source(NASDataSource) as source:
            result = source.list_file_permission(
                file_path="/path/to/file.txt",
                file_type="file",
                mode="rb",
                access="read",
            )

            assert result == mock_dacl["aces"]


@pytest.mark.asyncio
async def test_list_file_permissions_with_inaccessible_file():
    with mock.patch("smbclient.open_file", return_value=MagicMock()) as mock_file:
        mock_file.side_effect = SMBOSError(ntstatus=0xC0000043, filename="file1.txt")

        async with create_source(NASDataSource) as source:
            result = source.list_file_permission(
                file_path="/path/to/file.txt",
                file_type="file",
                mode="rb",
                access="read",
            )

            assert result is None


@pytest.mark.asyncio
@mock.patch.object(
    NASDataSource,
    "list_file_permission",
    return_value=[
        mock_permission(sid="S-2-21-211-411", ace=0),  # User with allow permission
        mock_permission(sid="S-1-11-10", ace=1),  # Group with Deny permission
    ],
)
async def test_deny_permission_has_precedence_over_allow(mock_list_file_permission):
    mock_groups_info = {"S-1-11-10": {"admin": "S-2-21-211-411"}}
    expected_result = []
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        document_permissions = await source._decorate_with_access_control(
            document={"id": "123", "title": "sample.py"},
            file_path="dummy_url/file1",
            file_type="file",
            groups_info=mock_groups_info,
        )
        assert document_permissions[ACCESS_CONTROL] == expected_result


@pytest.mark.asyncio
@mock.patch.object(
    NASDataSource,
    "list_file_permission",
    return_value=[
        mock_permission(sid="S-2-21-211-411", ace=0),  # User 1 with allow permission
        mock_permission(sid="S-3-23-222-221", ace=1),  # User 2 with deny permission
        mock_permission(sid="S-1-11-11", ace=0),  # Group with allow permission
    ],
)
async def test_group_allow_ace_member1_allow_member2_deny_ace_then_member1_has_access(
    mock_list_file_permission,
):
    mock_groups_info = {
        "S-1-11-11": {"user-1": "S-2-21-211-411", "user-2": "S-3-23-222-221"}
    }
    expected_result = ["sid:S-2-21-211-411"]  # Only User-1 should have access
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        document_permissions = await source._decorate_with_access_control(
            document={"id": "123", "title": "sample.py"},
            file_path="dummy_url/file1",
            file_type="file",
            groups_info=mock_groups_info,
        )
        assert document_permissions[ACCESS_CONTROL] == expected_result


@pytest.mark.asyncio
@mock.patch.object(
    NASDataSource,
    "list_file_permission",
    return_value=[
        mock_permission(
            sid="S-2-21-211-411", ace=0, mask=ACCESS_MASK_ALLOWED_WRITE_PERMISSION
        ),  # Write-only allow ACE
    ],
)
async def test_write_only_allow_ace_does_not_grant_read_access(
    mock_list_file_permission,
):
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        document_permissions = await source._decorate_with_access_control(
            document={"id": "123", "title": "sample.py"},
            file_path="dummy_url/file1",
            file_type="file",
            groups_info={},
        )
        assert document_permissions[ACCESS_CONTROL] == []


@pytest.mark.asyncio
@mock.patch.object(
    NASDataSource,
    "list_file_permission",
    return_value=[
        mock_permission(sid="S-1-11-11", ace=0),  # Group allow
        mock_permission(
            sid="S-2-21-211-411", ace=0, mask=ACCESS_MASK_ALLOWED_WRITE_PERMISSION
        ),  # User write-only allow ACE
    ],
)
async def test_group_read_access_is_kept_when_member_has_extra_write_only_ace(
    mock_list_file_permission,
):
    mock_groups_info = {
        "S-1-11-11": {"user-1": "S-2-21-211-411", "user-2": "S-3-23-222-221"}
    }
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        document_permissions = await source._decorate_with_access_control(
            document={"id": "123", "title": "sample.py"},
            file_path="dummy_url/file1",
            file_type="file",
            groups_info=mock_groups_info,
        )
        assert sorted(document_permissions[ACCESS_CONTROL]) == [
            "sid:S-2-21-211-411",
            "sid:S-3-23-222-221",
        ]


@pytest.mark.asyncio
@mock.patch.object(
    NASDataSource,
    "list_file_permission",
    return_value=[
        mock_permission(sid="S-2-21-211-411", ace=0),  # User with allow permission
        mock_permission(
            sid="S-3-23-222-221", ace=0, mask=ACCESS_MASK_ALLOWED_WRITE_PERMISSION
        ),  # User with write-only allow permission
    ],
)
async def test_write_only_allow_ace_excluded_while_read_allow_ace_kept(
    mock_list_file_permission,
):
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        document_permissions = await source._decorate_with_access_control(
            document={"id": "123", "title": "sample.py"},
            file_path="dummy_url/file1",
            file_type="file",
            groups_info={},
        )
        assert document_permissions[ACCESS_CONTROL] == ["sid:S-2-21-211-411"]


@pytest.mark.asyncio
@mock.patch.object(
    NASDataSource,
    "list_file_permission",
    return_value=[
        mock_permission(
            sid="S-2-21-211-411", ace=1, mask=ACCESS_MASK_DENIED_WRITE_PERMISSION
        ),  # Deny-write ACE
    ],
)
async def test_deny_write_only_ace_still_grants_read_access(
    mock_list_file_permission,
):
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        document_permissions = await source._decorate_with_access_control(
            document={"id": "123", "title": "sample.py"},
            file_path="dummy_url/file1",
            file_type="file",
            groups_info={},
        )
        assert document_permissions[ACCESS_CONTROL] == ["sid:S-2-21-211-411"]


async def test_validate_drive_path():
    async with create_source(NASDataSource) as source:
        source.configuration.get_field("drive_path").value = "/abc/bcd"
        source.configuration.get_field("username").value = "user"
        source.configuration.get_field("password").value = "pass"
        source.configuration.get_field("server_ip").value = "10.50.1.7"
        source.configuration.get_field("server_port").value = 447
        with pytest.raises(ConfigurableFieldValueError):
            await source.validate_config()


@mock.patch("smbclient.scandir")
@mock.patch("connectors.utils.time_to_sleep_between_retries", mock.Mock(return_value=0))
@pytest.mark.asyncio
async def test_traverse_diretory_smb_timeout_for_sync_rule(dir_mock):
    with mock.patch.object(SMBSession, "create_connection"):
        async with create_source(NASDataSource) as source:
            path = "some_path"
            dir_mock.side_effect = [
                SMBConnectionClosed,
                SMBConnectionClosed,
                [mock_file(name="a1.md")],
            ]

            expected_output = {
                "_id": "1",
                "_timestamp": "2022-04-21T12:12:30",
                "path": "\\1.2.3.4/dummy_path/a1.md",
                "title": "a1.md",
                "created_at": "2022-01-11T12:12:30",
                "size": "30",
                "type": "file",
            }
            async for file in source.traverse_directory_for_syncrule(
                path=path, glob_pattern="/a*", indexed_rules=[]
            ):
                assert file == expected_output


@mock.patch("smbclient.scandir")
@mock.patch("connectors.utils.time_to_sleep_between_retries", mock.Mock(return_value=0))
@pytest.mark.asyncio
async def test_traverse_directory_for_syncrule_retries_only_the_failed_folder(
    dir_mock,
):
    with mock.patch.object(SMBSession, "create_connection"):
        async with create_source(NASDataSource) as source:
            dir_mock.side_effect = scandir_closing_once_in_subfolder()

            paths = [
                file["path"]
                async for file in source.traverse_directory_for_syncrule(
                    path="some_path", glob_pattern="dummy_path/**", indexed_rules=[]
                )
            ]

            assert paths == [
                "\\1.2.3.4/dummy_path/a1.md",
                "\\1.2.3.4/dummy_path/folder1",
                "\\1.2.3.4/dummy_path/b1.md",
            ]


@mock.patch("smbclient.scandir")
@mock.patch("connectors.utils.time_to_sleep_between_retries", mock.Mock(return_value=0))
@pytest.mark.asyncio
async def test_traverse_directory_for_syncrule_raises_when_reconnect_fails(dir_mock):
    with mock.patch.object(
        SMBSession, "create_connection", side_effect=SMBException("no session")
    ):
        async with create_source(NASDataSource) as source:
            dir_mock.side_effect = SMBConnectionClosed

            with pytest.raises(SMBConnectionClosed):
                async for _ in source.traverse_directory_for_syncrule(
                    path="some_path", glob_pattern="dummy_path/**", indexed_rules=[]
                ):
                    pass

            assert dir_mock.call_count == 3


@mock.patch("smbclient.scandir")
@pytest.mark.asyncio
async def test_traverse_diretory_with_invalid_path_for_syncrule(dir_mock):
    # Setup
    async with create_source(NASDataSource) as source:
        path = "unknown_path"
        dir_mock.side_effect = SMBOSError(ntstatus=3221225487, filename="unknown_path")

        # Execute
        async for file in source.traverse_directory_for_syncrule(
            path=path, glob_pattern="/a*", indexed_rules=[]
        ):
            assert file == []


SHARE_FOLDERS = {
    "share": ["folder", "folder2"],
    "share/folder": ["file.txt", "other.txt", "sub"],
    "share/folder/sub": ["nested.txt"],
    "share/folder2": ["x.txt"],
}


def fake_scandir(path, **kwargs):
    """Mimics smbclient.scandir over SHARE_FOLDERS: entry paths are "<path>\\<name>",
    and scanning anything but a folder fails like it does on a real share."""
    folder = path.split("/", 1)[1].replace("\\", "/").replace("//", "/").strip("/")
    if folder not in SHARE_FOLDERS:
        raise SMBOSError(ntstatus=0xC0000103, filename=path)  # STATUS_NOT_A_DIRECTORY
    entries = []
    for name in SHARE_FOLDERS[folder]:
        entry = mock.Mock()
        entry.path = f"{path}\\{name}"
        entry.is_dir.return_value = f"{folder}/{name}" in SHARE_FOLDERS
        entries.append(entry)
    return entries


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pattern, expected_paths",
    [
        ("share/folder/file.txt", ["share/folder/file.txt"]),
        ("share/folder/sub/nested.txt", ["share/folder/sub/nested.txt"]),
        ("share/folder", ["share/folder"]),
        ("share/folder/*.txt", ["share/folder/file.txt", "share/folder/other.txt"]),
    ],
)
async def test_fetch_filtered_directory_matches_pattern_without_wildcards(
    pattern, expected_paths
):
    async with create_source(NASDataSource) as source:
        source.format_document = lambda file: (
            file.path.split("/", 1)[1].replace("\\", "/").replace("//", "/")
        )
        with mock.patch("smbclient.scandir", side_effect=fake_scandir):
            paths = [
                path
                async for path in source.fetch_filtered_directory(
                    advanced_rules=[{"pattern": pattern}]
                )
            ]

    assert sorted(paths) == expected_paths


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pattern, expected_scans",
    [
        # no wildcard: only the parent folder is scanned, not its subfolders
        ("share/folder/file.txt", 1),
        # wildcard: subfolders are still scanned
        ("share/folder/*.txt", 2),
    ],
)
async def test_fetch_filtered_directory_descends_only_for_wildcards(
    pattern, expected_scans
):
    async with create_source(NASDataSource) as source:
        source.format_document = lambda file: file.path
        with mock.patch("smbclient.scandir", side_effect=fake_scandir) as scandir:
            _ = [
                path
                async for path in source.fetch_filtered_directory(
                    advanced_rules=[{"pattern": pattern}]
                )
            ]

    assert scandir.call_count == expected_scans


# Cross-domain SID collision tests
# Two users from different domains can share the same RID (last SID segment).
# Using full SIDs as identities prevents one user from inheriting another's permissions.

DOMAIN_A_USER_SID = "S-1-5-21-111111111-222222222-333333333-1001"
DOMAIN_B_USER_SID = (
    "S-1-5-21-444444444-555555555-666666666-1001"  # same RID, different domain
)


@pytest.mark.asyncio
async def test_cross_domain_users_with_same_rid_have_distinct_identity_docs():
    """Users from different domains with the same RID must produce separate identity
    documents, each keyed by their full SID."""
    async with create_source(NASDataSource) as source:
        doc_a = await source._user_access_control_doc(
            user="alice", sid=DOMAIN_A_USER_SID
        )
        doc_b = await source._user_access_control_doc(user="bob", sid=DOMAIN_B_USER_SID)

    assert doc_a["_id"] == DOMAIN_A_USER_SID
    assert doc_b["_id"] == DOMAIN_B_USER_SID
    assert doc_a["_id"] != doc_b["_id"]
    assert doc_a["identity"]["user_id"] == f"sid:{DOMAIN_A_USER_SID}"
    assert doc_b["identity"]["user_id"] == f"sid:{DOMAIN_B_USER_SID}"


@pytest.mark.asyncio
@mock.patch.object(
    NASDataSource,
    "list_file_permission",
    return_value=[
        mock_permission(sid=DOMAIN_A_USER_SID, ace=0),  # allow for domain-A user only
    ],
)
async def test_cross_domain_file_acl_does_not_grant_wrong_domain_user_access(
    mock_list_file_permission,
):
    """A file ACE targeting a user in domain A must not grant access to a different
    user in domain B who happens to share the same RID."""
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        document_permissions = await source._decorate_with_access_control(
            document={"id": "file1", "title": "secret.txt"},
            file_path="dummy_url/secret.txt",
            file_type="file",
            groups_info={},
        )

    assert f"sid:{DOMAIN_A_USER_SID}" in document_permissions[ACCESS_CONTROL]
    assert f"sid:{DOMAIN_B_USER_SID}" not in document_permissions[ACCESS_CONTROL]


@pytest.mark.asyncio
@mock.patch.object(
    NASDataSource,
    "list_file_permission",
    return_value=[
        mock_permission(sid=DOMAIN_A_USER_SID, ace=0),  # allow for domain-A user
        mock_permission(sid=DOMAIN_B_USER_SID, ace=1),  # deny for domain-B user
    ],
)
async def test_cross_domain_deny_does_not_spill_to_same_rid_user(
    mock_list_file_permission,
):
    """A deny ACE for a user in domain B must not deny access to a user in domain A
    who shares the same RID."""
    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        document_permissions = await source._decorate_with_access_control(
            document={"id": "file2", "title": "report.txt"},
            file_path="dummy_url/report.txt",
            file_type="file",
            groups_info={},
        )

    assert f"sid:{DOMAIN_A_USER_SID}" in document_permissions[ACCESS_CONTROL]
    assert f"sid:{DOMAIN_B_USER_SID}" not in document_permissions[ACCESS_CONTROL]


@pytest.mark.asyncio
async def test_fetch_file_content_keeps_event_loop_responsive_and_respects_thread_affinity():
    loop_thread_id = threading.get_ident()
    thread_ids: list[int] = []
    open_started = threading.Event()
    open_release = threading.Event()
    read_started = threading.Event()
    read_release = threading.Event()

    class BlockingFile:
        def __init__(self):
            self._chunks = [b"chunk-1", b"chunk-2"]

        def __enter__(self):
            thread_ids.append(threading.get_ident())
            return self

        def __exit__(self, exc_type, exc, tb):
            thread_ids.append(threading.get_ident())

        def read(self, size):
            thread_ids.append(threading.get_ident())
            if not read_started.is_set():
                read_started.set()
                assert read_release.wait(timeout=2)
            return self._chunks.pop(0) if self._chunks else b""

    def fake_register_session(**kwargs):
        thread_ids.append(threading.get_ident())
        return object()

    def fake_open_file(**kwargs):
        thread_ids.append(threading.get_ident())
        open_started.set()
        assert open_release.wait(timeout=2)
        return BlockingFile()

    def fake_delete_session(**kwargs):
        thread_ids.append(threading.get_ident())

    with (
        mock.patch.object(
            smbclient, "register_session", side_effect=fake_register_session
        ),
        mock.patch.object(smbclient, "open_file", side_effect=fake_open_file),
        mock.patch.object(smbclient, "delete_session", side_effect=fake_delete_session),
    ):
        async with create_source(NASDataSource) as source:
            await source.ping()

            async def collect():
                return [
                    chunk
                    async for chunk in source.fetch_file_content(
                        path="\\1.2.3.4/share/file.bin"
                    )
                ]

            task = asyncio.create_task(collect())

            await asyncio.to_thread(open_started.wait, 2)
            open_ticks = 0
            while open_ticks < 4:
                open_ticks += 1
                await asyncio.sleep(0.005)
            assert not task.done()
            open_release.set()

            await asyncio.to_thread(read_started.wait, 2)
            read_ticks = 0
            while read_ticks < 4:
                read_ticks += 1
                await asyncio.sleep(0.005)
            assert not task.done()
            read_release.set()

            chunks = await task

    assert chunks == [b"chunk-1", b"chunk-2"]
    assert len(thread_ids) == 8
    assert len(set(thread_ids)) == 1
    assert thread_ids[0] != loop_thread_id


@pytest.mark.asyncio
async def test_fetch_file_content_bounds_reads_with_backpressure():
    read_calls = 0
    closed = False

    class ChunkedFile:
        def __init__(self):
            self._chunks = [b"one", b"two", b"three"]

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            nonlocal closed
            closed = True

        def read(self, size):
            nonlocal read_calls
            read_calls += 1
            return self._chunks.pop(0) if self._chunks else b""

    with mock.patch.object(smbclient, "open_file", return_value=ChunkedFile()):
        async with create_source(NASDataSource) as source:
            async with aclosing(
                source.fetch_file_content(path="\\1.2.3.4/share/file.bin")
            ) as stream:
                assert await anext(stream) == b"one"
                for _ in range(5):
                    await asyncio.sleep(0.005)
                assert read_calls == 1

                assert await anext(stream) == b"two"
                assert read_calls == 2

                assert [chunk async for chunk in stream] == [b"three"]
                assert read_calls == 4

    assert closed


@pytest.mark.asyncio
async def test_fetch_file_content_cancellation_mid_read_aborts_connection_and_closes_file():
    read_started = threading.Event()
    read_release = threading.Event()
    file_closed = threading.Event()
    session_deleted = threading.Event()
    disconnected_with: list[bool] = []
    thread_ids: list[int] = []

    class FakeConnection:
        def disconnect(self, close=True):
            disconnected_with.append(close)
            read_release.set()

    class StuckFile:
        def __enter__(self):
            thread_ids.append(threading.get_ident())
            return self

        def __exit__(self, exc_type, exc, tb):
            thread_ids.append(threading.get_ident())
            file_closed.set()

        def read(self, size):
            thread_ids.append(threading.get_ident())
            read_started.set()
            assert read_release.wait(timeout=2)
            raise SMBConnectionClosed()

    def fake_delete_session(**kwargs):
        thread_ids.append(threading.get_ident())
        session_deleted.set()

    with (
        mock.patch.object(smbclient, "open_file", return_value=StuckFile()),
        mock.patch.object(smbclient, "delete_session", side_effect=fake_delete_session),
    ):
        async with create_source(NASDataSource) as source:
            source._connection_cache["1.2.3.4:445"] = FakeConnection()

            async def consume():
                async for _ in source.fetch_file_content(
                    path="\\1.2.3.4/share/stuck.bin"
                ):
                    pass

            task = asyncio.create_task(consume())
            await asyncio.to_thread(read_started.wait, 2)
            worker_threads = (
                list(source._worker._executor._threads)
                if source._worker._executor is not None
                else []
            )

            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            await source.close()

            assert disconnected_with == [False]
            assert await asyncio.to_thread(file_closed.wait, 2)
            assert await asyncio.to_thread(session_deleted.wait, 2)

            for thread in worker_threads:
                thread.join(timeout=2)
                assert not thread.is_alive()

    assert len(set(thread_ids)) == 1


@pytest.mark.asyncio
async def test_fetch_file_content_cancellation_mid_open_closes_file_handle():
    open_started = threading.Event()
    open_release = threading.Event()
    file_closed = threading.Event()

    class SlowOpenFile:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            file_closed.set()

        def read(self, size):
            return b""

    def slow_open(**kwargs):
        open_started.set()
        assert open_release.wait(timeout=2)
        return SlowOpenFile()

    with mock.patch.object(smbclient, "open_file", side_effect=slow_open):
        async with create_source(NASDataSource) as source:

            async def consume():
                async for _ in source.fetch_file_content(
                    path="\\1.2.3.4/share/slow.bin"
                ):
                    pass

            task = asyncio.create_task(consume())
            await asyncio.to_thread(open_started.wait, 2)

            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            assert not file_closed.is_set()
            open_release.set()
            assert await asyncio.to_thread(file_closed.wait, 2)


@pytest.mark.asyncio
async def test_fetch_file_content_propagates_error_and_closes_file():
    closed = False

    class BrokenFile:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            nonlocal closed
            closed = True

        def read(self, size):
            msg = "read failed"
            raise RuntimeError(msg)

    with mock.patch.object(smbclient, "open_file", return_value=BrokenFile()):
        async with create_source(NASDataSource) as source:
            with pytest.raises(RuntimeError, match="read failed"):
                async for _ in source.fetch_file_content(
                    path="\\1.2.3.4/share/broken.bin"
                ):
                    pass

    assert closed


@pytest.mark.asyncio
async def test_network_drive_passes_driver_timeouts():
    class EmptyFile:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            pass

        def read(self, size):
            return b""

    with (
        mock.patch.object(smbclient, "register_session", return_value=object()) as reg,
        mock.patch.object(smbclient, "scandir", return_value=[]) as scandir,
        mock.patch.object(
            smbclient, "open_file", return_value=EmptyFile()
        ) as open_file,
        mock.patch.object(smbclient, "delete_session"),
    ):
        async with create_source(NASDataSource) as source:
            await source.ping()
            await source._scan_directory("some_path")
            _ = [
                chunk
                async for chunk in source.fetch_file_content(
                    path="\\1.2.3.4/share/a.txt"
                )
            ]

    assert reg.call_args.kwargs["connection_timeout"] == DEFAULT_SMB_TIMEOUT
    assert scandir.call_args.kwargs["connection_timeout"] == DEFAULT_SMB_TIMEOUT
    assert open_file.call_args.kwargs["connection_timeout"] == DEFAULT_SMB_TIMEOUT


def test_security_info_get_descriptor_passes_receive_timeout():
    security_info = SecurityInfo("user", "password", "1.2.3.4", timeout=15)
    descriptor = mock.Mock()
    descriptor.file_id = b"\x00" * 16
    descriptor.tree_connect.session.session_id = 1
    descriptor.tree_connect.tree_connect_id = 2
    descriptor.connection.send.return_value = "req"
    descriptor.connection.receive.return_value = {"data": mock.Mock()}

    with (
        mock.patch("connectors.sources.network_drive.netdrive.SMB2QueryInfoResponse"),
        mock.patch("connectors.sources.network_drive.netdrive.SMB2CreateSDBuffer"),
    ):
        security_info.get_descriptor(descriptor, info=0x4)

    descriptor.connection.receive.assert_called_once_with("req", timeout=15)


@pytest.mark.asyncio
async def test_get_access_control_linux_reads_csv_off_event_loop():
    loop_thread_id = threading.get_ident()
    csv_thread_ids: list[int] = []

    def fake_read_csv():
        csv_thread_ids.append(threading.get_ident())
        return [{"name": "user1", "user_sid": "S-1", "groups": ["S-11"]}]

    async with create_source(NASDataSource) as source:
        source._dls_enabled = MagicMock(return_value=True)
        source.drive_type = LINUX
        source.identity_mappings = "/a/b"
        source.read_user_info_csv = fake_read_csv

        docs = [doc async for doc in source.get_access_control()]

    assert len(docs) == 1
    assert csv_thread_ids and csv_thread_ids[0] != loop_thread_id


@pytest.mark.asyncio
async def test_close_while_ping_in_flight_deletes_session_once_connect_returns():
    connect_started = threading.Event()
    connect_release = threading.Event()
    session_deleted = threading.Event()
    thread_ids: list[int] = []

    def slow_register_session(**kwargs):
        thread_ids.append(threading.get_ident())
        connect_started.set()
        assert connect_release.wait(timeout=2)
        return object()

    def fake_delete_session(**kwargs):
        thread_ids.append(threading.get_ident())
        session_deleted.set()

    with (
        mock.patch.object(
            smbclient, "register_session", side_effect=slow_register_session
        ),
        mock.patch.object(smbclient, "delete_session", side_effect=fake_delete_session),
    ):
        async with create_source(NASDataSource) as source:
            task = asyncio.create_task(source.ping())
            await asyncio.to_thread(connect_started.wait, 2)
            worker_threads = (
                list(source._worker._executor._threads)
                if source._worker._executor is not None
                else []
            )

            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            await source.close()
            assert not session_deleted.is_set()

            connect_release.set()
            assert await asyncio.to_thread(session_deleted.wait, 2)

            for thread in worker_threads:
                thread.join(timeout=2)
                assert not thread.is_alive()

    assert len(thread_ids) == 2
    assert len(set(thread_ids)) == 1
