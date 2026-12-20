#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#

import socket

DEFAULT_NETWORK_TIMEOUT = 60


def quote_identifier(name):
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value):
    return "'" + value.replace("'", "''") + "'"


def set_keepalive(sock, seconds):
    """Lets the kernel end a connection whose other side has not answered for about `seconds`.

    The defaults of an operating system notice a silently dropped connection after hours.
    """
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    if not seconds:
        return
    options = (
        # macOS names the idle time TCP_KEEPALIVE.
        ("TCP_KEEPIDLE", max(seconds // 2, 1)),
        ("TCP_KEEPALIVE", max(seconds // 2, 1)),
        ("TCP_KEEPINTVL", max(seconds // 6, 1)),
        ("TCP_KEEPCNT", 3),
        # Linux only: data that is sent and not acknowledged, which keepalive probes do not cover.
        ("TCP_USER_TIMEOUT", seconds * 1000),
    )
    for name, value in options:
        option = getattr(socket, name, None)
        if option is None or (
            name == "TCP_KEEPALIVE" and hasattr(socket, "TCP_KEEPIDLE")
        ):
            continue
        try:
            sock.setsockopt(socket.IPPROTO_TCP, option, value)
        except OSError:
            pass
