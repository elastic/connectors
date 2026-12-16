#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""A client for the streaming replication protocol of PostgreSQL, which asyncpg does not speak.

It covers what logical replication needs: the startup of a `replication=database`
connection with password authentication and optional TLS, simple queries such as
`CREATE_REPLICATION_SLOT`, and the copy stream of `START_REPLICATION` with standby
status updates.
"""

import asyncio
import base64
import dataclasses
import hashlib
import hmac
import secrets
import socket
import ssl
import stringprep
import struct
import time
import unicodedata
from dataclasses import dataclass

PROTOCOL_VERSION = 196608
SSL_REQUEST_CODE = 80877103
READ_SIZE = 1 << 16
# Seconds between the Unix epoch and 2000-01-01, the epoch of PostgreSQL timestamps.
POSTGRES_EPOCH = 946684800
SCRAM_SHA_256 = "SCRAM-SHA-256"

AUTH_OK = 0
AUTH_CLEARTEXT = 3
AUTH_MD5 = 5
AUTH_SASL = 10
AUTH_SASL_CONTINUE = 11
AUTH_SASL_FINAL = 12


class ReplicationProtocolError(Exception):
    """The server sent something this client does not understand or support."""


class ReplicationServerError(Exception):
    """An `ErrorResponse` of the server."""

    def __init__(self, fields):
        self.severity = fields.get("S")
        self.sqlstate = fields.get("C")
        self.message = fields.get("M", "")
        self.detail = fields.get("D")
        self.hint = fields.get("H")
        text = self.message
        if self.detail:
            text += f" {self.detail}"
        if self.hint:
            text += f" {self.hint}"
        super().__init__(text)


@dataclass(frozen=True)
class XLogData:
    start_lsn: int
    wal_end: int
    data: bytes


@dataclass(frozen=True)
class Keepalive:
    wal_end: int
    reply_requested: bool
    # The clock of the server when it sent the message, in seconds since the Unix epoch.
    server_time: float | None = dataclasses.field(default=None, compare=False)


def parse_lsn(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) | int(low, 16)


def format_lsn(lsn):
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}"


def quote_identifier(name):
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value):
    return "'" + value.replace("'", "''") + "'"


def saslprep(password):
    """Normalizes a password as SCRAM requires. PostgreSQL uses a password that can't be normalized as it is."""
    if password.isascii():
        return password
    mapped = "".join(
        " " if stringprep.in_table_c12(char) else char
        for char in password
        if not stringprep.in_table_b1(char)
    )
    normalized = unicodedata.normalize("NFKC", mapped)
    prohibited = (
        stringprep.in_table_a1,
        stringprep.in_table_c12,
        stringprep.in_table_c21_c22,
        stringprep.in_table_c3,
        stringprep.in_table_c4,
        stringprep.in_table_c5,
        stringprep.in_table_c6,
        stringprep.in_table_c7,
        stringprep.in_table_c8,
        stringprep.in_table_c9,
    )
    if not normalized or any(
        check(char) for char in normalized for check in prohibited
    ):
        return password
    if any(stringprep.in_table_d1(char) for char in normalized) and (
        any(stringprep.in_table_d2(char) for char in normalized)
        or not stringprep.in_table_d1(normalized[0])
        or not stringprep.in_table_d1(normalized[-1])
    ):
        # Right-to-left text mixed with left-to-right text is prohibited as well.
        return password
    return normalized


class ScramClient:
    """The client side of SCRAM-SHA-256 without channel binding."""

    def __init__(self, password, nonce=None):
        self._password = saslprep(password).encode()
        self._nonce = nonce or base64.b64encode(secrets.token_bytes(18)).decode()
        self._first_bare = f"n=,r={self._nonce}"
        self._server_signature = None

    def first_message(self):
        return f"n,,{self._first_bare}".encode()

    def final_message(self, server_first):
        server_first = server_first.decode()
        attributes = dict(item.split("=", 1) for item in server_first.split(","))
        nonce = attributes["r"]
        if not nonce.startswith(self._nonce):
            msg = "The server answered the SCRAM exchange with another nonce."
            raise ReplicationProtocolError(msg)
        salted = hashlib.pbkdf2_hmac(
            "sha256",
            self._password,
            base64.b64decode(attributes["s"]),
            int(attributes["i"]),
        )
        client_key = hmac.digest(salted, b"Client Key", "sha256")
        stored_key = hashlib.sha256(client_key).digest()
        final_without_proof = f"c=biws,r={nonce}"
        auth_message = (
            f"{self._first_bare},{server_first},{final_without_proof}".encode()
        )
        signature = hmac.digest(stored_key, auth_message, "sha256")
        proof = bytes(a ^ b for a, b in zip(client_key, signature, strict=True))
        server_key = hmac.digest(salted, b"Server Key", "sha256")
        self._server_signature = hmac.digest(server_key, auth_message, "sha256")
        return f"{final_without_proof},p={base64.b64encode(proof).decode()}".encode()

    def verify(self, server_final):
        attributes = dict(
            item.split("=", 1) for item in server_final.decode().split(",")
        )
        signature = base64.b64decode(attributes.get("v", ""))
        if self._server_signature is None or not hmac.compare_digest(
            signature, self._server_signature
        ):
            msg = "The server did not prove that it knows the password."
            raise ReplicationProtocolError(msg)


def _cstring(text):
    return text.encode() + b"\x00"


def _message(kind, payload=b""):
    return kind + struct.pack("!I", len(payload) + 4) + payload


def _error_fields(payload):
    fields = {}
    for field in payload.split(b"\x00"):
        if field:
            fields[chr(field[0])] = field[1:].decode(errors="replace")
    return fields


class ReplicationConnection:
    """One `replication=database` connection.

    It runs simple queries until `start_replication`, after which `receive` returns
    the messages of the stream and `send_status` reports how far they were processed.
    """

    def __init__(self, reader, writer):
        self._reader = reader
        self._writer = writer
        self._buffer = bytearray()
        self._offset = 0
        self.parameters = {}
        self.streaming = False

    @classmethod
    async def connect(
        cls, host, port, user, password, database, ssl_context=None, wait_seconds=30
    ):
        async def _connect():
            reader, writer = await asyncio.open_connection(host, port)
            connection = cls(reader, writer)
            try:
                await connection._startup(user, password, database, ssl_context, host)
            except BaseException:
                connection.close()
                raise
            return connection

        return await asyncio.wait_for(_connect(), wait_seconds)

    async def _startup(self, user, password, database, ssl_context, host):
        sock = self._writer.get_extra_info("socket")
        if sock is not None:
            # The connection is idle while a snapshot is read, a silently dropped one should be noticed.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)

        self._writer.write(struct.pack("!II", 8, SSL_REQUEST_CODE))
        await self._writer.drain()
        offered = await self._reader.readexactly(1) == b"S"
        if ssl_context is not None:
            if not offered:
                msg = "The PostgreSQL server does not accept SSL connections."
                raise ReplicationProtocolError(msg)
            await self._writer.start_tls(ssl_context, server_hostname=host)
        elif offered:
            # Without verification the other connections of the connector still encrypt when the server can, and a server can demand it.
            unverified = ssl.create_default_context()
            unverified.check_hostname = False
            unverified.verify_mode = ssl.CERT_NONE
            await self._writer.start_tls(unverified, server_hostname=host)

        parameters = {
            "user": user,
            "database": database,
            "replication": "database",
            "application_name": "elastic-connectors",
            "client_encoding": "UTF8",
            # Values are sent as text, these settings make that text independent of the role's defaults.
            "DateStyle": "ISO",
            "IntervalStyle": "postgres",
            "extra_float_digits": "3",
        }
        payload = struct.pack("!I", PROTOCOL_VERSION)
        for name, value in parameters.items():
            payload += _cstring(name) + _cstring(value)
        payload += b"\x00"
        self._writer.write(struct.pack("!I", len(payload) + 4) + payload)
        await self._writer.drain()

        await self._authenticate(user, password)
        while True:
            kind, payload = await self._read()
            if kind == b"Z":
                return
            self._handle_common(kind, payload)

    async def _authenticate(self, user, password):
        scram = None
        while True:
            kind, payload = await self._read()
            if kind != b"R":
                self._handle_common(kind, payload)
                continue
            (code,) = struct.unpack_from("!I", payload)
            if code == AUTH_OK:
                return
            if code == AUTH_CLEARTEXT:
                self._send(b"p", _cstring(password))
            elif code == AUTH_MD5:
                salt = payload[4:8]
                inner = hashlib.md5(
                    (password + user).encode(), usedforsecurity=False
                ).hexdigest()
                outer = hashlib.md5(
                    inner.encode() + salt, usedforsecurity=False
                ).hexdigest()
                self._send(b"p", _cstring(f"md5{outer}"))
            elif code == AUTH_SASL:
                mechanisms = payload[4:].split(b"\x00")
                if SCRAM_SHA_256.encode() not in mechanisms:
                    msg = f"The PostgreSQL server offers none of the supported SASL mechanisms: {mechanisms}"
                    raise ReplicationProtocolError(msg)
                scram = ScramClient(password)
                first = scram.first_message()
                self._send(
                    b"p",
                    _cstring(SCRAM_SHA_256) + struct.pack("!I", len(first)) + first,
                )
            elif code == AUTH_SASL_CONTINUE and scram is not None:
                self._send(b"p", scram.final_message(payload[4:]))
            elif code == AUTH_SASL_FINAL and scram is not None:
                scram.verify(payload[4:])
            else:
                msg = f"The PostgreSQL server asks for authentication method {code}, which replication connections of the connector do not support. Use password authentication (scram-sha-256 or md5)."
                raise ReplicationProtocolError(msg)
            await self._writer.drain()

    def _send(self, kind, payload=b""):
        self._writer.write(_message(kind, payload))

    def _handle_common(self, kind, payload):
        if kind == b"E":
            raise ReplicationServerError(_error_fields(payload))
        if kind == b"S":
            name, value, _ = payload.split(b"\x00", 2)
            self.parameters[name.decode()] = value.decode()

    def _buffered(self):
        buffer, offset = self._buffer, self._offset
        if len(buffer) - offset < 5:
            return None
        end = offset + 1 + int.from_bytes(buffer[offset + 1 : offset + 5], "big")
        if len(buffer) < end:
            return None
        kind = bytes(buffer[offset : offset + 1])
        payload = bytes(buffer[offset + 5 : end])
        if end == len(buffer):
            buffer.clear()
            end = 0
        elif end > READ_SIZE:
            del buffer[:end]
            end = 0
        self._offset = end
        return kind, payload

    async def _fill(self):
        data = await self._reader.read(READ_SIZE)
        if not data:
            msg = "PostgreSQL closed the replication connection."
            raise ConnectionError(msg)
        self._buffer += data

    async def _read(self):
        while (message := self._buffered()) is None:
            await self._fill()
        return message

    async def _read_within(self, wait_seconds):
        """Returns the next message, or `None` if none arrived within `wait_seconds`."""
        while (message := self._buffered()) is None:
            try:
                # A cancelled read leaves what arrived in the stream, so nothing is lost.
                await asyncio.wait_for(self._fill(), wait_seconds)
            except asyncio.TimeoutError:
                return None
        return message

    async def query(self, sql):
        """Runs a simple query and returns the rows of its last result as dictionaries of text values."""
        self._send(b"Q", _cstring(sql))
        await self._writer.drain()
        columns, rows, error = [], [], None
        while True:
            kind, payload = await self._read()
            if kind == b"T":
                columns, rows = self._row_description(payload), []
            elif kind == b"D":
                rows.append(dict(zip(columns, self._data_row(payload), strict=True)))
            elif kind == b"E":
                # The server still sends ReadyForQuery after an error.
                error = ReplicationServerError(_error_fields(payload))
            elif kind == b"W":
                self.streaming = True
                return rows
            elif kind == b"Z":
                if error is not None:
                    raise error
                return rows
            else:
                self._handle_common(kind, payload)

    def _row_description(self, payload):
        (count,) = struct.unpack_from("!H", payload)
        offset = 2
        columns = []
        for _ in range(count):
            end = payload.index(b"\x00", offset)
            columns.append(payload[offset:end].decode())
            offset = end + 19
        return columns

    def _data_row(self, payload):
        (count,) = struct.unpack_from("!H", payload)
        offset = 2
        values = []
        for _ in range(count):
            (length,) = struct.unpack_from("!i", payload, offset)
            offset += 4
            if length < 0:
                values.append(None)
            else:
                values.append(payload[offset : offset + length].decode())
                offset += length
        return values

    async def start_replication(self, slot, lsn, publication):
        options = f"proto_version '1', publication_names {quote_literal(quote_identifier(publication))}"
        await self.query(
            f"START_REPLICATION SLOT {quote_identifier(slot)} LOGICAL {format_lsn(lsn)} ({options})"
        )
        if not self.streaming:
            msg = "PostgreSQL did not start the replication stream."
            raise ReplicationProtocolError(msg)

    async def receive(self, wait_seconds=None):
        """Returns the next `XLogData` or `Keepalive` of the stream, or `None` after `wait_seconds` without one."""
        while True:
            if wait_seconds is None:
                message = await self._read()
            else:
                message = await self._read_within(wait_seconds)
            if message is None:
                return None
            kind, payload = message
            if kind == b"d":
                if payload[:1] == b"w":
                    start_lsn, wal_end = struct.unpack_from("!QQ", payload, 1)
                    return XLogData(start_lsn, wal_end, payload[25:])
                if payload[:1] == b"k":
                    wal_end, sent, reply = struct.unpack_from("!QqB", payload, 1)
                    return Keepalive(
                        wal_end, bool(reply), sent / 1_000_000 + POSTGRES_EPOCH
                    )
            elif kind == b"c":
                msg = "PostgreSQL ended the replication stream."
                raise ConnectionError(msg)
            else:
                self._handle_common(kind, payload)

    def send_status(self, received, flushed, reply=False):
        """Tells the server that everything before `flushed` is stored, so the slot can release it."""
        now = int((time.time() - POSTGRES_EPOCH) * 1_000_000)
        payload = b"r" + struct.pack("!QQQqB", received, flushed, flushed, now, reply)
        self._send(b"d", payload)

    def close(self):
        if self._writer.is_closing():
            return
        if self.streaming:
            self._send(b"c")
        self._send(b"X")
        self._writer.close()
