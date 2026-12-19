#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

import socket
from unittest.mock import Mock

from connectors.sources.postgresql.replication import (
    quote_identifier,
    quote_literal,
    set_keepalive,
)


def test_quoting():
    assert quote_identifier('a"b') == '"a""b"'
    assert quote_literal("it's") == "'it''s'"


def test_keepalive_gives_up_after_about_the_network_timeout():
    sock = Mock()

    set_keepalive(sock, 60)

    options = {call.args[:2]: call.args[2] for call in sock.setsockopt.call_args_list}
    assert options[socket.SOL_SOCKET, socket.SO_KEEPALIVE] == 1
    idle = getattr(socket, "TCP_KEEPIDLE", None) or socket.TCP_KEEPALIVE
    assert options[socket.IPPROTO_TCP, idle] == 30
    assert options[socket.IPPROTO_TCP, socket.TCP_KEEPINTVL] == 10
    assert options[socket.IPPROTO_TCP, socket.TCP_KEEPCNT] == 3


def test_keepalive_without_a_timeout_and_on_a_system_that_lacks_an_option():
    sock = Mock()
    set_keepalive(sock, 0)
    sock.setsockopt.assert_called_once_with(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)

    sock = Mock()
    sock.setsockopt.side_effect = [None, OSError("unsupported"), None, None, None]
    set_keepalive(sock, 60)
    assert sock.setsockopt.call_count >= 3
