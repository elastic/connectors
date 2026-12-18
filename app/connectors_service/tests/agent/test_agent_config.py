#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
import warnings
from unittest.mock import MagicMock, Mock

from elastic_transport import SecurityWarning
from google.protobuf import json_format
from google.protobuf.struct_pb2 import Struct

from connectors.agent.config import ConnectorsAgentConfigurationWrapper
from connectors.config import add_defaults
from connectors.es.client import ESClient

CONNECTOR_ID = "test-connector"
SERVICE_TYPE = "test-service-type"


def prepare_unit_mock(fields, log_level):
    if not fields:
        fields = {}
    unit_mock = Mock()
    unit_mock.config = Mock()
    unit_mock.config.source = MagicMock()
    unit_mock.config.source.fields = fields
    unit_mock.config.source.__getitem__.side_effect = fields.__getitem__

    unit_mock.log_level = log_level

    return unit_mock


def prepare_agent_proto_unit_mock(config_dict, log_level):
    source = Struct()
    json_format.ParseDict(config_dict, source)

    unit_mock = Mock()
    unit_mock.config = Mock()
    unit_mock.config.source = source
    unit_mock.log_level = log_level

    return unit_mock


def prepare_config_wrapper():
    # populate with connectors list, so that we can test for changes in other config properties
    config_wrapper = ConnectorsAgentConfigurationWrapper()
    initial_config_unit = prepare_unit_mock({}, None)
    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=initial_config_unit,
    )
    return config_wrapper


def test_try_update_without_auth_data():
    config_wrapper = prepare_config_wrapper()

    unit_mock = prepare_unit_mock({}, None)

    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=unit_mock,
        )
        is False
    )


def test_try_update_with_api_key_auth_data():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in"

    config_wrapper = prepare_config_wrapper()
    unit_mock = prepare_unit_mock({"hosts": hosts, "api_key": api_key}, None)

    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=unit_mock,
        )
        is True
    )
    assert config_wrapper.get()["elasticsearch"]["host"] == hosts[0]
    assert config_wrapper.get()["elasticsearch"]["api_key"] == api_key


def test_try_update_with_non_encoded_api_key_auth_data():
    hosts = ["https://localhost:9200"]
    api_key = "something:else"
    encoded = "c29tZXRoaW5nOmVsc2U="

    config_wrapper = prepare_config_wrapper()
    source_mock = prepare_unit_mock({"hosts": hosts, "api_key": api_key}, None)

    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=source_mock,
        )
        is True
    )
    assert config_wrapper.get()["elasticsearch"]["host"] == hosts[0]
    assert config_wrapper.get()["elasticsearch"]["api_key"] == encoded


def test_try_update_with_basic_auth_auth_data():
    hosts = ["https://localhost:9200"]
    username = "elastic"
    password = "hold the door"

    config_wrapper = prepare_config_wrapper()
    unit_mock = prepare_unit_mock(
        {"hosts": hosts, "username": username, "password": password}, None
    )

    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=unit_mock,
        )
        is True
    )
    assert config_wrapper.get()["elasticsearch"]["host"] == hosts[0]
    assert config_wrapper.get()["elasticsearch"]["username"] == username
    assert config_wrapper.get()["elasticsearch"]["password"] == password


def test_try_update_with_ssl_verification_mode_none_disables_verify_certs():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in"

    config_wrapper = prepare_config_wrapper()
    unit_mock = prepare_agent_proto_unit_mock(
        {
            "hosts": hosts,
            "api_key": api_key,
            "ssl": {"verification_mode": "none"},
        },
        None,
    )

    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=unit_mock,
        )
        is True
    )
    es_config = config_wrapper.get_specific_config()["elasticsearch"]
    assert es_config["ssl"] is True
    assert es_config["verify_certs"] is False
    assert config_wrapper.get()["elasticsearch"]["verify_certs"] is False


def test_ssl_config_from_agent_applies_to_es_client_without_defaults():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in"

    config_wrapper = prepare_config_wrapper()
    unit_mock = prepare_agent_proto_unit_mock(
        {
            "hosts": hosts,
            "api_key": api_key,
            "ssl": {"verification_mode": "none"},
        },
        None,
    )

    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=unit_mock,
    )

    es_config = config_wrapper.get_specific_config()["elasticsearch"]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", category=SecurityWarning)
        client = ESClient(es_config)
    node = list(client.client.transport.node_pool.all())[0]
    assert node.config.verify_certs is False


def test_try_update_passes_output_headers_to_es_client():
    config_wrapper = prepare_config_wrapper()
    unit_mock = prepare_agent_proto_unit_mock(
        {
            "hosts": ["https://localhost:9200"],
            "api_key": "lemme_in",
            "headers": {"X-Elastic-App-Auth": "token"},
        },
        None,
    )

    assert config_wrapper.try_update(CONNECTOR_ID, SERVICE_TYPE, unit_mock) is True
    es_config = config_wrapper.get_specific_config()["elasticsearch"]
    assert es_config["headers"] == {"X-Elastic-App-Auth": "token"}
    client = ESClient(config_wrapper.get()["elasticsearch"])
    assert client.client._headers["x-elastic-app-auth"] == "token"


def test_try_update_detects_changed_header_value():
    config_wrapper = prepare_config_wrapper()

    def update(token):
        unit = prepare_agent_proto_unit_mock(
            {
                "hosts": ["https://localhost:9200"],
                "api_key": "lemme_in",
                "headers": {"X-Elastic-App-Auth": token},
            },
            None,
        )
        return config_wrapper.try_update(CONNECTOR_ID, SERVICE_TYPE, unit)

    assert update("old") is True
    ESClient(config_wrapper.get()["elasticsearch"])  # must not alter stored config
    assert update("old") is False
    assert update("new") is True


def test_try_update_drops_headers_removed_from_output():
    config_wrapper = prepare_config_wrapper()
    base = {"hosts": ["https://localhost:9200"], "api_key": "lemme_in"}

    def update(config):
        unit = prepare_agent_proto_unit_mock(config, None)
        return config_wrapper.try_update(CONNECTOR_ID, SERVICE_TYPE, unit)

    assert update({**base, "headers": {"X-Elastic-App-Auth": "token"}}) is True
    assert update(base) is True
    assert "headers" not in config_wrapper.get_specific_config()["elasticsearch"]


def test_try_update_ignores_null_headers():
    config_wrapper = prepare_config_wrapper()
    unit = prepare_agent_proto_unit_mock(
        {"hosts": ["https://localhost:9200"], "api_key": "k", "headers": None}, None
    )

    assert config_wrapper.try_update(CONNECTOR_ID, SERVICE_TYPE, unit) is True
    assert "headers" not in config_wrapper.get_specific_config()["elasticsearch"]


def test_try_update_without_headers_has_no_headers_key():
    config_wrapper = prepare_config_wrapper()
    unit_mock = prepare_agent_proto_unit_mock(
        {"hosts": ["https://localhost:9200"], "api_key": "lemme_in"}, None
    )

    config_wrapper.try_update(CONNECTOR_ID, SERVICE_TYPE, unit_mock)
    assert "headers" not in config_wrapper.get_specific_config()["elasticsearch"]


def test_try_update_with_ssl_verification_mode_full_enables_verify_certs():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in"

    config_wrapper = prepare_config_wrapper()
    unit_mock = prepare_agent_proto_unit_mock(
        {
            "hosts": hosts,
            "api_key": api_key,
            "ssl": {"verification_mode": "full"},
        },
        None,
    )

    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=unit_mock,
        )
        is True
    )
    es_config = config_wrapper.get_specific_config()["elasticsearch"]
    assert es_config["ssl"] is True
    assert es_config["verify_certs"] is True
    assert config_wrapper.get()["elasticsearch"]["verify_certs"] is True


def test_try_update_without_ssl_config_keeps_default_verify_certs():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in"

    config_wrapper = prepare_config_wrapper()
    unit_mock = prepare_unit_mock({"hosts": hosts, "api_key": api_key}, None)

    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=unit_mock,
        )
        is True
    )
    es_config = config_wrapper.get_specific_config()["elasticsearch"]
    assert "ssl" not in es_config
    assert "verify_certs" not in es_config
    assert config_wrapper.get()["elasticsearch"]["verify_certs"] is True


def test_try_update_multiple_times_does_not_reset_config_values():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in"

    log_level = "DEBUG"
    config_wrapper = prepare_config_wrapper()

    # First unit comes with elasticsearch data
    first_unit_mock = prepare_unit_mock({"hosts": hosts, "api_key": api_key}, None)

    # Second unit comes only with a log_level
    second_unit_mock = prepare_unit_mock({}, log_level)

    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=first_unit_mock,
        )
        is True
    )
    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=second_unit_mock,
        )
        is True
    )

    assert config_wrapper.get()["elasticsearch"]["host"] == hosts[0]
    assert config_wrapper.get()["elasticsearch"]["api_key"] == api_key
    assert config_wrapper.get()["service"]["log_level"] == log_level


def test_try_update_without_output_keeps_credentials_and_updates_connector():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in"
    new_connector_id = "another-connector"

    config_wrapper = prepare_config_wrapper()
    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock({"hosts": hosts, "api_key": api_key}, "DEBUG"),
    )

    # Agent reports only the input when just the connector id changed in the policy
    assert (
        config_wrapper.try_update(
            connector_id=new_connector_id,
            service_type=SERVICE_TYPE,
            output_unit=None,
        )
        is True
    )

    assert config_wrapper.get()["connectors"] == [
        {"connector_id": new_connector_id, "service_type": SERVICE_TYPE}
    ]
    assert config_wrapper.get()["elasticsearch"]["host"] == hosts[0]
    assert config_wrapper.get()["elasticsearch"]["api_key"] == api_key
    assert config_wrapper.get()["service"]["log_level"] == "DEBUG"


def test_try_update_without_output_and_without_changes():
    hosts = ["https://localhost:9200"]

    config_wrapper = prepare_config_wrapper()
    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock({"hosts": hosts, "api_key": "lemme_in"}, None),
    )

    assert (
        config_wrapper.try_update(
            connector_id=CONNECTOR_ID,
            service_type=SERVICE_TYPE,
            output_unit=None,
        )
        is False
    )


def test_has_elasticsearch_config():
    config_wrapper = prepare_config_wrapper()

    assert config_wrapper.has_elasticsearch_config() is False

    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock(
            {"hosts": ["https://localhost:9200"], "api_key": "lemme_in"}, None
        ),
    )

    assert config_wrapper.has_elasticsearch_config() is True


def test_config_changed_when_new_variables_are_passed():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in_lalala"

    new_config = {
        "connectors": [{"connector_id": CONNECTOR_ID, "service_type": SERVICE_TYPE}],
        "elasticsearch": {"hosts": hosts, "api_key": api_key},
    }

    config_wrapper = prepare_config_wrapper()

    assert config_wrapper.config_changed(new_config) is True


def test_config_changed_when_elasticsearch_config_changed():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in_lalala"

    starting_config = {
        "elasticsearch": {
            "hosts": hosts,
            "username": "elastic",
            "password": "hey-im-a-password",
        }
    }
    new_config = {
        "connectors": [{"connector_id": CONNECTOR_ID, "service_type": SERVICE_TYPE}],
        "elasticsearch": {"hosts": hosts, "api_key": api_key},
    }

    config_wrapper = prepare_config_wrapper()
    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock(starting_config, None),
    )

    assert config_wrapper.config_changed(new_config) is True


def test_config_changed_when_elasticsearch_config_did_not_change():
    hosts = ["https://localhost:9200"]
    api_key = "lemme_in_lalala"

    new_config = {
        "connectors": [{"connector_id": CONNECTOR_ID, "service_type": SERVICE_TYPE}],
        "elasticsearch": {"hosts": hosts, "api_key": api_key},
    }

    config_wrapper = prepare_config_wrapper()
    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock(new_config, None),
    )

    assert config_wrapper.config_changed(new_config) is True


def test_config_changed_when_log_level_config_changed():
    config_wrapper = prepare_config_wrapper()
    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock({}, "INFO"),
    )

    new_config = {
        "connectors": [{"connector_id": CONNECTOR_ID, "service_type": SERVICE_TYPE}],
        "service": {"log_level": "DEBUG"},
    }

    assert config_wrapper.config_changed(new_config) is True


def test_config_changed_when_log_level_config_did_not_change():
    config_wrapper = prepare_config_wrapper()
    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock({}, "INFO"),
    )

    new_config = {
        "connectors": [{"connector_id": CONNECTOR_ID, "service_type": SERVICE_TYPE}],
        "service": {"log_level": "INFO"},
    }

    assert config_wrapper.config_changed(new_config) is False


def test_config_changed_when_connectors_changed():
    config_wrapper = ConnectorsAgentConfigurationWrapper()

    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock({}, None),
    )

    new_config = {
        "connectors": [
            {"connector_id": "test-connector-2", "service_type": "test-service-type-2"}
        ],
    }

    assert config_wrapper.config_changed(new_config) is True


def test_config_changed_when_connectors_list_is_cleared():
    config_wrapper = ConnectorsAgentConfigurationWrapper()

    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock({}, None),
    )

    new_config = {
        "connectors": [],
    }

    assert config_wrapper.config_changed(new_config) is True


def test_config_changed_when_connectors_list_is_extended():
    config_wrapper = ConnectorsAgentConfigurationWrapper()

    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock({}, None),
    )

    new_config = {
        "connectors": [
            {"connector_id": CONNECTOR_ID, "service_type": SERVICE_TYPE},
            {"connector_id": "test-connector-2", "service_type": "test-service-type-2"},
        ],
    }

    assert config_wrapper.config_changed(new_config) is True


def test_config_changed_when_connectors_did_not_change():
    config_wrapper = ConnectorsAgentConfigurationWrapper()

    config_wrapper.try_update(
        connector_id=CONNECTOR_ID,
        service_type=SERVICE_TYPE,
        output_unit=prepare_unit_mock({}, None),
    )

    new_config = {
        "connectors": [{"connector_id": CONNECTOR_ID, "service_type": SERVICE_TYPE}],
    }

    assert config_wrapper.config_changed(new_config) is False


def test_agent_config_uses_the_service_polling_defaults():
    service = prepare_config_wrapper().get()["service"]
    defaults = add_defaults({})["service"]

    for setting in ("idling", "idling_after_error", "data_source_check_interval"):
        assert service[setting] == defaults[setting]
