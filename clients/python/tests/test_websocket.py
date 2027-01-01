"""The WebSocket transport without a Ruvio server: URL and token rules, the frame codec, and both clients
against a local fake gateway on a free port."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
import socket
import threading

import pytest

import ruvio
import ruvio.asyncio
from ruvio._websocket import BINARY, CLOSE, PING, PONG, Decoder, bearer_token, frame, mask, split_url

DEADLINE = 10.0


# ---------------------------------------------------------------- address and token


def test_url_defaults_and_paths():
    assert split_url("ws://h").url == "ws://h/ws"
    assert split_url("wss://h/").port == 443
    assert split_url("ws://h:80/ws").authority == "h"
    assert split_url("ws://h:81/a/b?x=1")[3:5] == ("h:81", "/a/b?x=1")
    assert split_url("wss://[::1]:8443").authority == "[::1]:8443"


def test_parse_url_takes_percent_encoded_credentials():
    assert ruvio.parse_url("wss://app:p%40ss@h:9/x") == {"websocket_url": "wss://h:9/x", "username": "app", "password": "p@ss"}
    assert ruvio.parse_url("ws://:pw@h") == {"websocket_url": "ws://h/ws", "password": "pw"}


@pytest.mark.parametrize("url", ["http://h", "ws://h/#f", "ws://h#", "ws://", "ws://h:0", "ws://h:99999", "ws://h/a b"])
def test_bad_urls_are_refused(url):
    with pytest.raises(ValueError):
        split_url(url)


def test_token_forms():
    assert bearer_token("u", "p") == "u:p"
    assert bearer_token(None, "p") == "p"
    assert bearer_token(None, "a:b") == "default:a:b"


@pytest.mark.parametrize("password", ["se cret", "se\r\ncret", "sécret"])
def test_a_token_that_cannot_be_sent_is_refused_without_showing_it(password):
    with pytest.raises(ValueError) as caught:
        ruvio.Ruvio(websocket_url="ws://h", password=password)
    assert password not in str(caught.value)


@pytest.mark.parametrize("make", [ruvio.Ruvio, ruvio.asyncio.Ruvio])
@pytest.mark.parametrize(
    "options",
    [
        {},
        {"password": "p", "seeds": ["a:1"]},
        {"password": "p", "sentinel_master": "m"},
        {"password": "p", "cluster": True},
        {"password": "p", "read_policy": "replica"},
        {"password": "p", "unix_socket_path": "/x"},
        {"password": "p", "tls": True},
    ],
)
def test_options_that_do_not_fit_are_argument_errors(make, options):
    with pytest.raises(ValueError):
        make(websocket_url="ws://h", **options)


def test_cluster_class_refuses_a_websocket_address():
    with pytest.raises(ValueError):
        ruvio.ClusterRuvio(websocket_url="ws://h", password="p")


def test_explicit_credentials_win_and_defaults_are_silently_off():
    client = ruvio.Ruvio.from_url("ws://a:b@h:9", password="c", read_policy="primary")
    o = client._conn.opts
    assert (o.username, o.password, o.host, o.port, o.follow_primary) == ("a", "c", "h", 9, False)
    assert o.handshake() == []
    assert client.dedicated()._conn.opts.websocket_url == "ws://h:9/ws"


# ---------------------------------------------------------------- codec


@pytest.mark.parametrize("length", [0, 1, 3, 4, 5, 125, 126, 127, 65535, 65536, 300_001])
def test_masking_equals_the_byte_by_byte_definition_and_keeps_the_input(length):
    data = bytearray(i * 7 % 256 for i in range(length))
    before = bytes(data)
    key = bytes((0, 255, 17, 0))
    assert mask(memoryview(data), key) == bytes(b ^ key[i % 4] for i, b in enumerate(before))
    assert data == before


@pytest.mark.parametrize("length,header", [(0, 2), (125, 2), (126, 4), (65535, 4), (65536, 10)])
def test_client_frames_are_masked_with_the_shortest_header(length, header):
    out = frame(BINARY, b"x" * length)
    assert len(out) == header + 4 + length
    assert out[0] == 0x82 and out[1] & 0x80
    assert mask(out[header + 4 :], out[header : header + 4]) == b"x" * length


def server_frame(first: int, payload: bytes = b"") -> bytes:
    n = len(payload)
    if n < 126:
        head = bytes((first, n))
    elif n < 65536:
        head = bytes((first, 126)) + n.to_bytes(2, "big")
    else:
        head = bytes((first, 127)) + n.to_bytes(8, "big")
    return head + payload


def test_frames_are_decoded_at_every_split():
    long = bytes(i % 256 for i in range(300))
    stream = b"".join(
        (
            server_frame(0x02, b"first "),
            server_frame(0x89, b"hi"),
            server_frame(0x80, b"second "),
            server_frame(0x82),
            server_frame(0x8A, b"late pong"),
            server_frame(0x89),
            server_frame(0x82, long),
            server_frame(0x88, b"\x03\xe8"),
            b"ignored",
        )
    )
    for split in range(len(stream) + 1):
        decoder, out = Decoder(), bytearray(1000)
        written = 0
        for part in (stream[:split], stream[split:]):
            written += decoder.decode(memoryview(part), memoryview(out)[written:])[1]
        assert out[:written] == b"first second " + long, split
        assert decoder.control == [(PING, b"hi"), (PING, b""), (CLOSE, b"\x03\xe8")], split
        assert decoder.closed


def test_a_full_destination_stops_the_decoder_and_a_long_frame_uses_eight_length_bytes():
    payload = b"y" * 70_000
    stream = memoryview(server_frame(0x82, payload))
    decoder, got = Decoder(), bytearray()
    while stream:
        out = bytearray(1000)
        used, written = decoder.decode(stream, memoryview(out))
        stream = stream[used:]
        got += out[:written]
    assert got == payload


@pytest.mark.parametrize(
    "stream",
    [
        bytes((0x82, 0x81, 0, 0, 0, 0, 1)),  # masked
        server_frame(0x81, b"text"),
        server_frame(0xC2, b"x"),
        server_frame(0x80, b"x"),
        server_frame(0x09, b"x"),
        server_frame(0x89, bytes(126)),
        server_frame(0x83, b"x"),
        server_frame(0x02, b"x") + server_frame(0x82, b"x"),
    ],
    ids=["masked", "text", "reserved", "continues-nothing", "fragmented-ping", "long-ping", "opcode", "nested"],
)
def test_bad_frames_are_refused(stream):
    with pytest.raises(ruvio.ProtocolError):
        Decoder().decode(memoryview(stream), memoryview(bytearray(512)))


# ---------------------------------------------------------------- both clients against a fake gateway


def _read_frame(stream):
    first, second = stream.read(2)
    n = second & 0x7F
    if n == 126:
        n = int.from_bytes(stream.read(2), "big")
    elif n == 127:
        n = int.from_bytes(stream.read(8), "big")
    assert second & 0x80, "client frame without a mask"
    key = stream.read(4)
    return first & 0x0F, mask(stream.read(n), key)


def _accept(head: str) -> bytes:
    key = next(line.split(":", 1)[1].strip() for line in head.split("\r\n") if line.lower().startswith("sec-websocket-key:"))
    return base64.b64encode(hashlib.sha1(key.encode() + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())


async def _join(thread):
    """Waits without blocking the event loop, which still has to close the asyncio client's socket."""
    await asyncio.get_running_loop().run_in_executor(None, thread.join, DEADLINE)
    assert not thread.is_alive(), "fake gateway still running"


@contextlib.asynccontextmanager
async def fake_gateway(script, status=b"101 Switching Protocols", body=b"", first=b""):
    """Serves one connection. ``first`` is sent in the same write as the response header; ``script(conn, stream)``
    then plays the gateway. Yields ``(url, request_heads)``; a failure inside the server fails the test."""
    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(DEADLINE)
    heads, failures = [], []

    def serve():
        try:
            conn, _ = listener.accept()
            with conn:
                conn.settimeout(DEADLINE)
                stream = conn.makefile("rb")
                head = b""
                while not head.endswith(b"\r\n\r\n"):
                    head += stream.readline() or b"\r\n"
                heads.append(head.decode())
                if status.startswith(b"101"):
                    headers = b"Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + _accept(heads[0]) + b"\r\n"
                else:
                    headers = b"Content-Length: %d\r\n" % len(body)
                conn.sendall(b"HTTP/1.1 " + status + b"\r\n" + headers + b"\r\n" + (first or body))
                if script:
                    script(conn, stream)
        except BaseException as exc:  # noqa: BLE001
            failures.append(exc)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield f"ws://127.0.0.1:{listener.getsockname()[1]}", heads
    finally:
        await _join(thread)
        listener.close()
        if failures:
            raise failures[0]


async def _done(value):
    return await value if hasattr(value, "__await__") else value


def _client(kind, url, **options):
    options.setdefault("password", "pw")
    cls = ruvio.Ruvio if kind == "sync" else ruvio.asyncio.Ruvio
    return cls(websocket_url=url, parser="python", socket_timeout=DEADLINE, **options)


KINDS = ["sync", "asyncio"]


@pytest.mark.parametrize("kind", KINDS)
async def test_pings_between_fragments_are_answered_and_a_close_breaks_the_connection(kind):
    seen = []

    def script(conn, stream):
        seen.append(_read_frame(stream))
        conn.sendall(server_frame(0x80, b"llo\r\n") + server_frame(0x88, b"\x03\xe8"))
        # the pong for the ping of the first write, then the close that answers ours
        seen.extend((_read_frame(stream), _read_frame(stream)))

    # a ping and the first fragment arrive in the same write as the response header
    first = server_frame(0x89, b"marco") + server_frame(0x02, b"$5\r\nhe")
    async with fake_gateway(script, first=first) as (url, heads):
        client = _client(kind, url)
        assert await _done(client.get("k")) == "hello"
        with pytest.raises(ruvio.ConnectionError):
            await _done(client.get("k"))
        await _done(client.close())
    assert "GET /ws HTTP/1.1\r\n" in heads[0] and "Authorization: Bearer pw\r\n" in heads[0]
    assert (BINARY, b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n") in seen
    assert (PONG, b"marco") in seen
    assert (CLOSE, b"\x03\xe8") in seen


@pytest.mark.parametrize("kind", KINDS)
async def test_a_reply_larger_than_every_buffer_arrives_in_one_frame(kind):
    value = b"z" * 400_000

    def script(conn, stream):
        _read_frame(stream)
        conn.sendall(server_frame(0x82, b"$%d\r\n%s\r\n" % (len(value), value)))
        assert _read_frame(stream)[0] == CLOSE

    async with fake_gateway(script) as (url, _):
        client = _client(kind, url, decode_responses=False)
        assert await _done(client.get("k")) == value
        await _done(client.close())


@pytest.mark.parametrize("kind", KINDS)
async def test_a_bad_frame_is_a_protocol_error(kind):
    def script(conn, stream):
        _read_frame(stream)
        conn.sendall(server_frame(0x81, b"+OK\r\n"))
        stream.read()

    async with fake_gateway(script) as (url, _):
        client = _client(kind, url)
        with pytest.raises(ruvio.ProtocolError):
            await _done(client.ping())
        await _done(client.close())


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize(
    "status,error,expected",
    [
        (b"401 Unauthorized", "WRONGPASS invalid username-password pair", ruvio.ResponseError),
        (b"503 Service Unavailable", "ERR too many WebSockets", ruvio.ConnectionError),
    ],
)
async def test_a_refused_upgrade_carries_the_status_and_the_text(kind, status, error, expected):
    body = json.dumps({"error": error}).encode()
    async with fake_gateway(None, status=status, body=body) as (url, _):
        client = _client(kind, url)
        with pytest.raises(expected) as caught:
            await _done(client.ping())
        assert error in str(caught.value)
        if expected is ruvio.ConnectionError:
            assert "503" in str(caught.value)


@pytest.mark.parametrize("kind", KINDS)
async def test_the_connect_timeout_covers_the_upgrade(kind):
    with socket.create_server(("127.0.0.1", 0)) as silent:  # accepts by backlog, never answers
        client = _client(kind, f"ws://127.0.0.1:{silent.getsockname()[1]}", connect_timeout=0.2)
        with pytest.raises(ruvio.TimeoutError):
            await _done(client.ping())


@pytest.mark.parametrize("kind", KINDS)
async def test_a_wrong_accept_value_and_an_endless_header_are_refused(kind):
    for answer in (
        b"HTTP/1.1 101 x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: bm8=\r\n\r\n",
        b"HTTP/1.1 101 x\r\nX: " + b"a" * 17000,
    ):
        with socket.create_server(("127.0.0.1", 0)) as listener:
            listener.settimeout(DEADLINE)

            def serve():
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(DEADLINE)
                    conn.recv(4096)
                    with contextlib.suppress(OSError):
                        conn.sendall(answer)
                        conn.recv(4096)

            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            client = _client(kind, f"ws://127.0.0.1:{listener.getsockname()[1]}", connect_timeout=DEADLINE)
            with pytest.raises(ruvio.ConnectionError):
                await _done(client.ping())
            await _join(thread)
