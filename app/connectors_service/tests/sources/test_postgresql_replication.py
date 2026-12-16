#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Tests the replication protocol client and the pgoutput decoder against the bytes a server sends."""

import asyncio
import base64
import hashlib
import hmac
import socket
import ssl
import struct
from unittest.mock import Mock, patch

import pytest

from connectors.sources.postgresql import pgoutput
from connectors.sources.postgresql.replication import (
    LARGE_MESSAGE,
    LARGE_VALUE,
    READ_SIZE,
    Keepalive,
    ReplicationConnection,
    ReplicationProtocolError,
    ReplicationServerError,
    ScramClient,
    XLogData,
    format_lsn,
    parse_lsn,
    quote_identifier,
    quote_literal,
    saslprep,
    set_keepalive,
)


def message(kind, payload=b""):
    return kind + struct.pack("!I", len(payload) + 4) + payload


def authentication(code, payload=b""):
    return message(b"R", struct.pack("!I", code) + payload)


def error(sqlstate, text):
    fields = b"SERROR\x00" + b"C" + sqlstate.encode() + b"\x00M" + text.encode()
    return message(b"E", fields + b"\x00\x00")


def row_description(*names):
    payload = struct.pack("!H", len(names))
    for name in names:
        payload += name.encode() + b"\x00" + b"\x00" * 18
    return message(b"T", payload)


def data_row(*values):
    payload = struct.pack("!H", len(values))
    for value in values:
        if value is None:
            payload += struct.pack("!i", -1)
        else:
            payload += struct.pack("!i", len(value.encode())) + value.encode()
    return message(b"D", payload)


READY = message(b"Z", b"I")
COMPLETE = message(b"C", b"SELECT 1\x00")
COPY_BOTH = message(b"W", b"\x00\x00\x00")


def xlog_data(data, start=1, end=2):
    return message(b"d", b"w" + struct.pack("!QQQ", start, end, 0) + data)


def keepalive(end, reply=False):
    return message(b"d", b"k" + struct.pack("!QQB", end, 0, reply))


def text_tuple(*values):
    payload = struct.pack("!H", len(values))
    for value in values:
        if value is None:
            payload += b"n"
        elif value is pgoutput.UNCHANGED:
            payload += b"u"
        else:
            payload += b"t" + struct.pack("!I", len(value.encode())) + value.encode()
    return payload


def begin(final_lsn=10, xid=7):
    return b"B" + struct.pack("!QqI", final_lsn, 0, xid)


def commit(end_lsn, commit_lsn=None):
    return b"C" + struct.pack("!BQQq", 0, commit_lsn or end_lsn, end_lsn, 0)


def relation(oid, name, columns, schema="public", replica_identity="d"):
    payload = b"R" + struct.pack("!I", oid) + schema.encode() + b"\x00"
    payload += name.encode() + b"\x00" + replica_identity.encode()
    payload += struct.pack("!H", len(columns))
    for column in columns:
        payload += b"\x01" + column.encode() + b"\x00" + struct.pack("!Ii", 23, -1)
    return payload


def insert(oid, *values):
    return b"I" + struct.pack("!I", oid) + b"N" + text_tuple(*values)


def update(oid, new, old=None, old_kind=b"K"):
    payload = b"U" + struct.pack("!I", oid)
    if old is not None:
        payload += old_kind + text_tuple(*old)
    return payload + b"N" + text_tuple(*new)


def delete(oid, *values, kind=b"K"):
    return b"D" + struct.pack("!I", oid) + kind + text_tuple(*values)


def truncate(*oids):
    return b"T" + struct.pack(f"!IB{len(oids)}I", len(oids), 0, *oids)


class FakeWriter:
    def __init__(self):
        self.sent = b""
        self.closed = False

    def write(self, data):
        self.sent += data

    async def drain(self):
        pass

    def get_extra_info(self, name):
        return None

    def is_closing(self):
        return self.closed

    def close(self):
        self.closed = True

    def messages(self):
        """The typed messages that were sent, the untyped startup message is skipped."""
        sent, messages = self.sent, []
        while sent[:1] == b"\x00":
            (length,) = struct.unpack_from("!I", sent)
            sent = sent[length:]
        while sent:
            (length,) = struct.unpack_from("!I", sent, 1)
            messages.append((sent[:1], sent[5 : 1 + length]))
            sent = sent[1 + length :]
        return messages


def connection(*server_messages):
    reader = asyncio.StreamReader()
    for server_message in server_messages:
        reader.feed_data(server_message)
    writer = FakeWriter()
    return ReplicationConnection(reader, writer), reader, writer


async def connect(*server_messages, ssl_context=None, password="secret"):
    reader = asyncio.StreamReader()
    if server_messages[0] not in (b"S", b"N"):
        # The answer of a server without TLS to the request for it.
        reader.feed_data(b"N")
    for server_message in server_messages:
        reader.feed_data(server_message)
    writer = FakeWriter()
    writer.start_tls = Mock(side_effect=lambda *_, **__: asyncio.sleep(0))
    with patch("asyncio.open_connection", return_value=(reader, writer)):
        connected = await ReplicationConnection.connect(
            "db", 5432, "user", password, "shop", ssl_context=ssl_context
        )
    return connected, writer


@pytest.mark.parametrize(
    "text, number",
    [("0/0", 0), ("0/16B3748", 0x16B3748), ("16/B374D848", 0x16B374D848)],
)
def test_lsn_text_and_number(text, number):
    assert parse_lsn(text) == number
    assert format_lsn(number) == text


def test_quoting():
    assert quote_identifier('a"b') == '"a""b"'
    assert quote_literal("it's") == "'it''s'"


def test_saslprep_normalizes_like_the_server():
    assert saslprep("plain") == "plain"
    # A soft hyphen is dropped, a no-break space becomes a space and the ligature is decomposed.
    assert saslprep("a­b ﬁ") == "ab fi"
    # A password with a prohibited character is used as it is.
    assert saslprep("a\u0007é") == "a\u0007é"


async def test_startup_with_trust_authentication():
    connected, writer = await connect(
        authentication(0),
        message(b"S", b"server_version\x0017.2\x00"),
        message(b"K", b"\x00" * 8),
        READY,
    )

    assert connected.parameters == {"server_version": "17.2"}
    startup = writer.sent
    assert b"replication\x00database\x00" in startup
    assert b"user\x00user\x00" in startup
    assert b"database\x00shop\x00" in startup
    assert b"DateStyle\x00ISO\x00" in startup


async def test_startup_with_cleartext_and_md5_passwords():
    _, writer = await connect(authentication(3), authentication(0), READY)
    assert writer.messages() == [(b"p", b"secret\x00")]

    _, writer = await connect(authentication(5, b"salt"), authentication(0), READY)
    inner = hashlib.md5(b"secretuser").hexdigest()  # noqa: S324
    expected = hashlib.md5(inner.encode() + b"salt").hexdigest()  # noqa: S324
    assert writer.messages() == [(b"p", f"md5{expected}".encode() + b"\x00")]


async def test_startup_with_scram_proves_the_password_and_checks_the_server():
    password, salt, iterations = "pässword", b"0123456789abcdef", 4096
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    client_key = hmac.digest(salted, b"Client Key", "sha256")
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.digest(salted, b"Server Key", "sha256")

    client = ScramClient(password, nonce="clientnonce")
    assert client.first_message() == b"n,,n=,r=clientnonce"
    server_first = (
        f"r=clientnonceSERVER,s={base64.b64encode(salt).decode()},i={iterations}"
    )
    final = client.final_message(server_first.encode()).decode()
    without_proof, proof = final.rsplit(",p=", 1)
    assert without_proof == "c=biws,r=clientnonceSERVER"

    auth_message = f"n=,r=clientnonce,{server_first},{without_proof}".encode()
    signature = hmac.digest(stored_key, auth_message, "sha256")
    recovered_key = bytes(
        a ^ b for a, b in zip(base64.b64decode(proof), signature, strict=True)
    )
    assert hashlib.sha256(recovered_key).digest() == stored_key

    server_signature = hmac.digest(server_key, auth_message, "sha256")
    client.verify(b"v=" + base64.b64encode(server_signature))
    with pytest.raises(ReplicationProtocolError, match="did not prove"):
        client.verify(b"v=" + base64.b64encode(b"x" * 32))


def test_scram_rejects_another_nonce():
    client = ScramClient("secret", nonce="mine")
    with pytest.raises(ReplicationProtocolError, match="another nonce"):
        client.final_message(b"r=theirs,s=c2FsdA==,i=1")


async def test_startup_runs_the_scram_exchange():
    with (
        patch.object(ScramClient, "final_message", return_value=b"final") as final,
        patch.object(ScramClient, "verify") as verify,
    ):
        _, writer = await connect(
            authentication(10, b"SCRAM-SHA-256-PLUS\x00SCRAM-SHA-256\x00\x00"),
            authentication(11, b"server-first"),
            authentication(12, b"server-final"),
            authentication(0),
            READY,
        )

    first, last = writer.messages()
    assert first[1].startswith(b"SCRAM-SHA-256\x00")
    assert b"n,,n=,r=" in first[1]
    assert last == (b"p", b"final")
    final.assert_called_once_with(b"server-first")
    verify.assert_called_once_with(b"server-final")


async def test_startup_fails_with_the_error_of_the_server():
    with pytest.raises(ReplicationServerError) as raised:
        await connect(error("28P01", "password authentication failed"))

    assert raised.value.sqlstate == "28P01"
    assert "password authentication failed" in str(raised.value)


async def test_startup_refuses_authentication_it_does_not_support():
    with pytest.raises(ReplicationProtocolError, match="password authentication"):
        await connect(authentication(7))
    with pytest.raises(ReplicationProtocolError, match="SASL mechanisms"):
        await connect(authentication(10, b"OAUTHBEARER\x00\x00"))


async def test_startup_with_ssl_upgrades_the_connection_first():
    context = Mock()
    connected, writer = await connect(
        b"S", authentication(0), READY, ssl_context=context
    )

    assert writer.sent.startswith(struct.pack("!II", 8, 80877103))
    writer.start_tls.assert_called_once_with(context, server_hostname="db")
    assert connected.parameters == {}

    with pytest.raises(ReplicationProtocolError, match="does not accept SSL"):
        await connect(b"N", ssl_context=context)


async def test_startup_without_verification_encrypts_when_the_server_can():
    connected, writer = await connect(b"S", authentication(0), READY)

    ((context,), options) = writer.start_tls.call_args
    assert context.verify_mode == ssl.CERT_NONE
    assert options == {"server_hostname": "db"}
    assert connected.parameters == {}


def test_saslprep_leaves_mixed_text_directions_alone():
    # A right-to-left letter next to a left-to-right one is prohibited, the server uses such a password as it is.
    assert saslprep("\u2167\u05d0a") == "\u2167\u05d0a"
    assert saslprep("\u05d0\u00ad\u05d0") == "\u05d0\u05d0"


async def test_query_returns_rows_as_text():
    connected, _, writer = connection(
        row_description("slot_name", "snapshot_name"),
        data_row("slot", None),
        COMPLETE,
        READY,
    )

    assert await connected.query("CREATE_REPLICATION_SLOT x LOGICAL pgoutput") == [
        {"slot_name": "slot", "snapshot_name": None}
    ]
    assert writer.messages() == [
        (b"Q", b"CREATE_REPLICATION_SLOT x LOGICAL pgoutput\x00")
    ]


async def test_query_raises_the_error_after_the_server_is_ready_again():
    connected, reader, _ = connection(
        error("42704", "replication slot does not exist"),
        READY,
        row_description("a"),
        data_row("1"),
        COMPLETE,
        READY,
    )

    with pytest.raises(ReplicationServerError) as raised:
        await connected.query("broken")
    assert raised.value.sqlstate == "42704"
    assert await connected.query("SELECT 1") == [{"a": "1"}]


async def test_start_replication_and_receive():
    connected, reader, writer = connection(
        COPY_BOTH,
        keepalive(100, reply=True),
        xlog_data(insert(5, "1"), start=90, end=120),
        message(b"N", b"notice\x00\x00"),
        keepalive(130),
    )

    await connected.start_replication("slot", 0x16B3748, "pub")

    assert writer.messages() == [
        (
            b"Q",
            b"START_REPLICATION SLOT \"slot\" LOGICAL 0/16B3748 (proto_version '1', publication_names '\"pub\"')\x00",
        )
    ]
    assert await connected.receive(1) == Keepalive(100, True)
    assert await connected.receive(1) == XLogData(90, 120, insert(5, "1"))
    assert await connected.receive(1) == Keepalive(130, False)


async def test_start_replication_needs_a_copy_stream():
    connected, _, _ = connection(COMPLETE, READY)

    with pytest.raises(ReplicationProtocolError):
        await connected.start_replication("slot", 0, "pub")


async def test_receive_waits_no_longer_than_asked_and_loses_nothing():
    whole = xlog_data(insert(5, "1"), start=1, end=2)
    connected, reader, _ = connection(COPY_BOTH)
    await connected.start_replication("slot", 0, "pub")

    reader.feed_data(whole[:7])
    assert await connected.receive(0.01) is None
    reader.feed_data(whole[7:])
    assert await connected.receive(0.01) == XLogData(1, 2, insert(5, "1"))
    assert await connected.receive(0.01) is None


async def test_receive_without_a_limit_waits_for_the_next_message():
    connected, reader, _ = connection(COPY_BOTH)
    await connected.start_replication("slot", 0, "pub")

    waiting = asyncio.create_task(connected.receive())
    await asyncio.sleep(0)
    reader.feed_data(keepalive(9))
    assert await waiting == Keepalive(9, False)


async def test_receive_reads_many_messages_from_one_packet():
    messages = [xlog_data(insert(5, str(number)), end=number) for number in range(3000)]
    connected, reader, _ = connection(COPY_BOTH, b"".join(messages))
    await connected.start_replication("slot", 0, "pub")

    received = [await connected.receive(1) for _ in messages]

    assert [item.wal_end for item in received] == list(range(3000))


async def test_receive_raises_when_the_stream_ends():
    connected, reader, _ = connection(COPY_BOTH, error("57P01", "terminating"))
    await connected.start_replication("slot", 0, "pub")
    with pytest.raises(ReplicationServerError, match="terminating"):
        await connected.receive(1)

    connected, reader, _ = connection(COPY_BOTH, message(b"c"))
    await connected.start_replication("slot", 0, "pub")
    with pytest.raises(ConnectionError, match="ended the replication stream"):
        await connected.receive(1)

    connected, reader, _ = connection(COPY_BOTH)
    await connected.start_replication("slot", 0, "pub")
    reader.feed_eof()
    with pytest.raises(ConnectionError, match="closed the replication connection"):
        await connected.receive(1)


async def test_send_status_reports_the_flushed_position():
    connected, _, writer = connection()

    connected.send_status(300, 200, reply=True)

    ((kind, payload),) = writer.messages()
    assert kind == b"d"
    assert payload[:1] == b"r"
    received, flushed, applied = struct.unpack_from("!QQQ", payload, 1)
    assert (received, flushed, applied) == (300, 200, 200)
    assert payload[-1] == 1


async def test_close_ends_the_stream_once():
    connected, _, writer = connection(COPY_BOTH)
    await connected.start_replication("slot", 0, "pub")
    writer.sent = b""

    connected.close()
    connected.close()

    assert writer.messages() == [(b"c", b""), (b"X", b"")]
    assert writer.closed


def test_decode_transaction_boundaries():
    assert pgoutput.decode(begin(final_lsn=10, xid=7)) == pgoutput.Begin(10, 7)
    assert pgoutput.decode(commit(30, commit_lsn=20)) == pgoutput.Commit(20, 30)


def test_decode_relation():
    assert pgoutput.decode(
        relation(16385, "orders", ["tenant", "seq"], replica_identity="f")
    ) == pgoutput.Relation(16385, "public", "orders", "f", ("tenant", "seq"))
    assert (
        pgoutput.decode(relation(1, "pg_class", [], schema="")).schema == "pg_catalog"
    )


def test_decode_changes():
    assert pgoutput.decode(insert(5, "1", None, "x")) == pgoutput.Insert(
        5, (b"1", None, b"x")
    )
    assert pgoutput.decode(update(5, ("1", pgoutput.UNCHANGED))) == pgoutput.Update(
        5, None, (b"1", pgoutput.UNCHANGED)
    )
    assert pgoutput.decode(update(5, ("2", "b"), old=("1", None))) == pgoutput.Update(
        5, (b"1", None), (b"2", b"b")
    )
    assert pgoutput.decode(
        update(5, ("2", "b"), old=("1", "a"), old_kind=b"O")
    ) == pgoutput.Update(5, (b"1", b"a"), (b"2", b"b"))
    assert pgoutput.decode(delete(5, "1", None)) == pgoutput.Delete(5, (b"1", None))
    assert pgoutput.decode(truncate(5, 6)) == pgoutput.Truncate((5, 6))
    assert repr(pgoutput.UNCHANGED) == "UNCHANGED"


def test_decode_skips_messages_without_changes():
    assert pgoutput.decode(b"Y" + b"\x00" * 8) is None
    assert pgoutput.decode(b"O" + b"\x00" * 9) is None


def test_decode_rejects_binary_values():
    binary = b"I" + struct.pack("!I", 5) + b"N" + struct.pack("!H", 1) + b"b"
    with pytest.raises(pgoutput.PgOutputError, match="Unsupported column value"):
        pgoutput.decode(binary + struct.pack("!I", 1) + b"x")


async def test_keepalive_has_the_clock_of_the_server():
    connected, _, _ = connection(
        COPY_BOTH, message(b"d", b"k" + struct.pack("!QqB", 100, 2_500_000, 0))
    )
    await connected.start_replication("slot", 0x16B3748, "pub")

    keepalive_message = await connected.receive(1)

    assert keepalive_message == Keepalive(100, False)
    assert keepalive_message.server_time == pgoutput.POSTGRES_EPOCH + 2.5


BIG = "x" * (LARGE_MESSAGE + 1000)


async def streaming_connection(network_timeout=60):
    reader = asyncio.StreamReader()
    reader.feed_data(COPY_BOTH)
    connected = ReplicationConnection(reader, FakeWriter(), network_timeout)
    await connected.start_replication("slot", 0, "pub")
    return connected, reader


@pytest.mark.parametrize(
    "change, expected",
    [
        (
            insert(5, "17", BIG, "small"),
            pgoutput.Insert(5, (b"17", pgoutput.UNCHANGED, b"small")),
        ),
        (
            update(5, ("18", BIG, None), old=("17", BIG, "old"), old_kind=b"O"),
            pgoutput.Update(
                5,
                (b"17", pgoutput.UNCHANGED, b"old"),
                (b"18", pgoutput.UNCHANGED, None),
            ),
        ),
        (
            update(5, ("18", BIG, pgoutput.UNCHANGED)),
            pgoutput.Update(5, None, (b"18", pgoutput.UNCHANGED, pgoutput.UNCHANGED)),
        ),
        (
            delete(5, "17", BIG, kind=b"O"),
            pgoutput.Delete(5, (b"17", pgoutput.UNCHANGED)),
        ),
    ],
)
async def test_large_row_change_arrives_without_its_large_values(change, expected):
    connected, reader = await streaming_connection()
    largest = 0
    fill = connected._fill

    async def _fill():
        nonlocal largest
        await fill()
        largest = max(largest, len(connected._buffer))

    connected._fill = _fill
    reader.feed_data(xlog_data(change, start=3, end=4))
    reader.feed_data(xlog_data(insert(5, "19"), start=5, end=6))

    first = await connected.receive(1)
    second = await connected.receive(1)

    assert (first.start_lsn, first.wal_end) == (3, 4)
    assert len(first.data) < 100
    assert pgoutput.decode(first.data) == expected
    assert second == XLogData(5, 6, insert(5, "19"))
    assert largest <= 2 * READ_SIZE


async def test_values_up_to_the_size_of_a_key_are_kept_in_a_large_change():
    connected, reader = await streaming_connection()
    key = "k" * LARGE_VALUE
    reader.feed_data(xlog_data(insert(5, key, BIG)))

    change = pgoutput.decode((await connected.receive(1)).data)

    assert change.new == (key.encode(), pgoutput.UNCHANGED)


async def test_large_change_that_stops_arriving_ends_the_connection():
    connected, reader = await streaming_connection(network_timeout=0.05)
    reader.feed_data(xlog_data(insert(5, "17", BIG))[:5000])

    with pytest.raises(ConnectionError, match="middle of a message"):
        await connected.receive(1)


async def test_large_messages_that_are_no_row_change_are_read_whole():
    connected, reader = await streaming_connection()
    names = [f"column_{index}_{'n' * 60}" for index in range(20000)]
    described = relation(5, "wide", names)
    assert len(described) > LARGE_MESSAGE
    reader.feed_data(xlog_data(described))

    assert pgoutput.decode((await connected.receive(1)).data).columns == tuple(names)


async def test_startup_remembers_the_pid_of_the_backend():
    connected, _ = await connect(
        authentication(0), message(b"K", struct.pack("!II", 4711, 99)), READY
    )

    assert connected.backend_pid == 4711


async def test_identify_system():
    connected, _, writer = connection(
        row_description("systemid", "timeline", "xlogpos", "dbname"),
        data_row("7719732891114029100", "3", "0/16B3748", "shop"),
        COMPLETE,
        READY,
    )

    assert await connected.identify_system() == ("7719732891114029100", 3)
    assert writer.messages() == [(b"Q", b"IDENTIFY_SYSTEM\x00")]


async def test_timeline_history_tells_where_the_server_left_each_timeline():
    content = (
        "1\t0/3000148\tno recovery target specified\n\n"
        "# a comment\n"
        "2\t0/5000000\tbefore 2024-01-01\n"
    )
    connected, _, writer = connection(
        row_description("filename", "content"),
        data_row("00000003.history", content),
        COMPLETE,
        READY,
    )

    assert await connected.timeline_history(3) == {1: 0x3000148, 2: 0x5000000}
    assert writer.messages() == [(b"Q", b"TIMELINE_HISTORY 3\x00")]


async def test_first_timeline_has_no_history():
    connected, _, writer = connection()

    assert await connected.timeline_history(1) == {}
    assert writer.messages() == []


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
