# MIT License - Copyright (c) 2026 Salih Cantekin. See LICENSE.
"""RESP over a WebSocket (the HTTP gateway's ``/ws``): URL, upgrade and frame codec shared by both clients,
and the socket-like object of the sync client.

The codec does no I/O. Message boundaries carry no meaning: the payload of the server's binary frames is
copied into the reply parser's buffer as it arrives.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import ssl
import threading
import time
from typing import Any, List, NamedTuple, Optional, Tuple
from urllib.parse import unquote, urlsplit

from .errors import ConnectionError, ProtocolError, make_error

CONTINUATION, BINARY, CLOSE, PING, PONG = 0, 2, 8, 9, 10
MAX_HEADER_BYTES = 16 * 1024
MAX_ERROR_BYTES = 8 * 1024
BUFFER_BYTES = 64 * 1024

_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
NORMAL_CLOSURE = b"\x03\xe8"


class Target(NamedTuple):
    tls: bool
    host: str
    port: int
    authority: str  # the Host header: the port only when it is not the scheme's default
    path: str
    url: str  # normalized, without credentials
    username: Optional[str]
    password: Optional[str]


def _visible(text: str) -> bool:
    return all("!" <= ch <= "~" for ch in text)


def split_url(url: str) -> Target:
    """Takes a ``ws://`` or ``wss://`` address apart. An empty path or ``/`` means ``/ws``.

    Raises:
        ValueError: Another scheme, a fragment, no host, a bad port, or characters a request cannot carry.
    """
    u = urlsplit(url)
    if u.scheme not in ("ws", "wss"):
        raise ValueError(f"unsupported WebSocket URL scheme {u.scheme!r}: use ws or wss")
    if "#" in url:
        raise ValueError("a WebSocket URL cannot have a fragment")
    host = u.hostname
    if not host:
        raise ValueError("the WebSocket URL has no host")
    tls = u.scheme == "wss"
    default = 443 if tls else 80
    port = default if u.port is None else u.port
    if not port:
        raise ValueError("the WebSocket URL has an invalid port")
    path = u.path if u.path not in ("", "/") else "/ws"
    if u.query:
        path += "?" + u.query
    name = f"[{host}]" if ":" in host else host
    if not _visible(name):
        name = name.encode("idna").decode("ascii")
    if not _visible(name) or not _visible(path):
        raise ValueError("the WebSocket URL has characters that must be percent-encoded")
    authority = name if port == default else f"{name}:{port}"
    return Target(
        tls,
        host,
        port,
        authority,
        path,
        f"{u.scheme}://{authority}{path}",
        unquote(u.username) if u.username else None,
        unquote(u.password) if u.password else None,
    )


def bearer_token(username: Optional[str], password: Optional[str]) -> str:
    """The token of the upgrade request. The messages of its errors never hold it.

    Raises:
        ValueError: No password, or characters outside visible ASCII.
    """
    if not password:
        raise ValueError("a WebSocket address needs a password")
    if username:
        token = f"{username}:{password}"
    else:
        # the gateway reads "user:password", so a bare password with a colon names the default user
        token = f"default:{password}" if ":" in password else password
    if not _visible(token):
        raise ValueError("the username and password of a WebSocket address must be visible ASCII, without spaces")
    return token


def mask(data: Any, key: bytes) -> bytes:
    """``data`` XOR the 4-byte ``key`` repeated, as one big-integer operation; ``data`` is not changed."""
    n = len(data)
    pad = (key * ((n + 3) // 4))[:n]
    return (int.from_bytes(data, "little") ^ int.from_bytes(pad, "little")).to_bytes(n, "little")


def frame(opcode: int, payload: Any) -> bytes:
    """One final, masked client frame."""
    n = len(payload)
    if n < 126:
        head = bytes((0x80 | opcode, 0x80 | n))
    elif n < 65536:
        head = bytes((0x80 | opcode, 0x80 | 126)) + n.to_bytes(2, "big")
    else:
        head = bytes((0x80 | opcode, 0x80 | 127)) + n.to_bytes(8, "big")
    key = os.urandom(4)
    return b"".join((head, key, mask(payload, key)))


class Decoder:
    """Takes server frames apart, wherever the bytes were split."""

    __slots__ = ("remaining", "opcode", "control", "closed", "_head", "_payload", "_fragmented")

    def __init__(self) -> None:
        self.remaining = 0  # payload bytes of the current frame still to come
        self.opcode = CONTINUATION
        self.control: List[Tuple[int, bytes]] = []  # pings and the close, for the caller to answer and clear
        self.closed = False
        self._head = bytearray()
        self._payload = bytearray()
        self._fragmented = False

    def decode(self, src: memoryview, dst: memoryview) -> Tuple[int, int]:
        """Copies data payload from ``src`` into ``dst``; returns ``(consumed, written)``. Stops when ``src``
        is used up, ``dst`` is full or a close frame ends the stream.

        Raises:
            ProtocolError: A frame a server must not send.
        """
        i = written = 0
        end = len(src)
        room = len(dst)
        while i < end and not self.closed:
            left = self.remaining
            if not left:
                self._head.append(src[i])
                i += 1
                self._header()
                continue
            n = min(left, end - i)
            if self.opcode >= CLOSE:
                self._payload += src[i : i + n]
            else:
                n = min(n, room - written)
                if not n:
                    break
                dst[written : written + n] = src[i : i + n]
                written += n
            i += n
            self.remaining = left - n
            if not self.remaining and self.opcode >= CLOSE:
                self._end_control()
        return i, written

    def _header(self) -> None:
        head = self._head
        if len(head) < 2:
            return
        first, second = head[0], head[1]
        if first & 0x70:
            raise ProtocolError("WebSocket frame with reserved bits set")
        if second & 0x80:
            raise ProtocolError("masked WebSocket frame from the server")
        length = second & 0x7F
        need = 4 if length == 126 else 10 if length == 127 else 2
        if len(head) < need:
            return
        if need > 2:
            length = int.from_bytes(head[2:], "big")
        head.clear()
        opcode = first & 0x0F
        last = bool(first & 0x80)
        if (opcode == BINARY and not self._fragmented) or (opcode == CONTINUATION and self._fragmented):
            self._fragmented = not last
        elif opcode not in (CLOSE, PING, PONG) or not last or length > 125:
            raise ProtocolError(f"unexpected WebSocket frame (opcode {opcode}, final {last}, {length} bytes)")
        self.opcode = opcode
        self.remaining = length
        if not length and opcode >= CLOSE:
            self._end_control()

    def _end_control(self) -> None:
        payload = bytes(self._payload)
        self._payload.clear()
        if self.opcode == CLOSE:
            self.closed = True
        if self.opcode != PONG:
            self.control.append((self.opcode, payload))
        self.opcode = CONTINUATION


class Upgrade:
    """The HTTP upgrade: send :attr:`request`, then :meth:`feed` what arrives until it returns the bytes
    that follow the response header (the start of the first frame)."""

    __slots__ = ("request", "_accept", "_buf")

    def __init__(self, target: Target, username: Optional[str], password: Optional[str]) -> None:
        token = bearer_token(username, password)
        key = base64.b64encode(os.urandom(16))
        self._accept = base64.b64encode(hashlib.sha1(key + _GUID).digest()).decode("ascii")
        self.request = (
            f"GET {target.path} HTTP/1.1\r\nHost: {target.authority}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
            f"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key.decode('ascii')}\r\nAuthorization: Bearer {token}\r\n\r\n"
        ).encode("ascii")
        self._buf = bytearray()

    def feed(self, data: bytes) -> Optional[bytes]:
        """``None`` while the response is incomplete.

        Raises:
            ResponseError: The gateway refused the token (401).
            ConnectionError: Any other answer than a valid 101.
        """
        buf = self._buf
        buf += data
        end = buf.find(b"\r\n\r\n")
        if end < 0 or end > MAX_HEADER_BYTES:
            if len(buf) > MAX_HEADER_BYTES:
                raise ConnectionError("WebSocket upgrade: the response header is too long")
            return None
        lines = buf[:end].decode("latin-1").split("\r\n")
        status = lines[0].split(" ", 2)
        if len(status) < 2 or not status[0].startswith("HTTP/1.") or not status[1].isdigit():
            raise ConnectionError("WebSocket upgrade: the server did not answer with HTTP")
        headers: dict = {}
        for line in lines[1:]:
            name, _, value = line.partition(":")
            name = name.strip().lower()
            value = value.strip()
            headers[name] = f"{headers[name]}, {value}" if name in headers else value
        rest = bytes(buf[end + 4 :])
        if status[1] != "101":
            length = headers.get("content-length", "")
            if length.isdigit() and len(rest) < min(int(length), MAX_ERROR_BYTES):
                return None
            raise _refusal(int(status[1]), rest[:MAX_ERROR_BYTES])
        connection = [t.strip().lower() for t in headers.get("connection", "").split(",")]
        if (
            headers.get("upgrade", "").lower() != "websocket"
            or "upgrade" not in connection
            or headers.get("sec-websocket-accept") != self._accept
        ):
            raise ConnectionError("WebSocket upgrade: invalid 101 response")
        return rest


def _refusal(status: int, body: bytes) -> Exception:
    try:
        text = str(json.loads(body.decode("utf-8", "replace"))["error"])
    except (ValueError, KeyError, TypeError):
        text = ""
    if status == 401:
        return make_error(text or "NOAUTH the gateway refused the token")
    return ConnectionError(f"WebSocket upgrade refused with status {status}" + (f": {text}" if text else ""))


def check_alpn(tls: Any) -> None:
    """``tls`` is the ``ssl`` socket or object of a wss connection; the upgrade needs HTTP/1.1."""
    if tls.selected_alpn_protocol() not in (None, "http/1.1"):
        raise ConnectionError("WebSocket needs HTTP/1.1, the TLS handshake selected another protocol")


class WebSocket:
    """The part of ``socket.socket`` the sync client uses, over an upgraded socket."""

    __slots__ = ("_sock", "_decoder", "_raw", "_start", "_end", "_lock", "_torn", "_write_wait")

    def __init__(self, sock: socket.socket, rest: bytes, write_wait: float) -> None:
        self._sock = sock
        self._decoder = Decoder()
        self._raw = memoryview(bytearray(max(BUFFER_BYTES, len(rest))))
        self._raw[: len(rest)] = rest
        self._start = 0
        self._end = len(rest)
        self._lock = threading.Lock()  # a pong must not land inside a data frame
        self._torn = False  # a frame went out only in part: nothing may follow it
        self._write_wait = write_wait  # for a pong, whatever timeout the reader has set

    def settimeout(self, value: Optional[float]) -> None:
        self._sock.settimeout(value)

    def gettimeout(self) -> Optional[float]:
        return self._sock.gettimeout()

    def sendall(self, data: bytes) -> None:
        out = frame(BINARY, data)
        with self._lock:
            self._write(out)

    def _write(self, out: bytes) -> None:
        if self._torn:
            raise ConnectionError("the connection is broken")
        self._torn = True
        self._sock.sendall(out)
        self._torn = False

    def recv_into(self, buf: memoryview) -> int:
        """Payload bytes of the server's frames; ``0`` once the server closed."""
        sock = self._sock
        decoder = self._decoder
        timeout = sock.gettimeout()
        # pings must not stretch the reader's timeout
        deadline = time.monotonic() + timeout if timeout else None
        shortened = False
        try:
            while True:
                if self._start == self._end:
                    if decoder.closed:
                        return 0
                    if decoder.remaining and decoder.opcode < CLOSE:  # straight into the parser's buffer
                        n = sock.recv_into(buf[: min(len(buf), decoder.remaining)])
                        decoder.remaining -= n
                        return n
                    n = sock.recv_into(self._raw)
                    if not n:
                        return 0
                    self._start, self._end = 0, n
                used, written = decoder.decode(self._raw[self._start : self._end], buf)
                self._start = self._end if decoder.closed else self._start + used
                if decoder.control:
                    self._answer()
                if written:
                    return written
                if deadline is not None:
                    left = deadline - time.monotonic()
                    if left <= 0:
                        raise socket.timeout("timed out")
                    sock.settimeout(left)
                    shortened = True
        except ssl.SSLWantReadError:
            raise BlockingIOError from None
        except ProtocolError:
            self._torn = True
            sock.close()
            raise
        finally:
            if shortened and sock.fileno() >= 0:
                sock.settimeout(timeout)

    def _answer(self) -> None:
        control, self._decoder.control = self._decoder.control, []
        sock = self._sock
        timeout = sock.gettimeout()
        sock.settimeout(self._write_wait)
        try:
            for opcode, payload in control:
                with self._lock:
                    try:
                        self._write(frame(PONG if opcode == PING else CLOSE, payload if opcode == PING else payload[:2]))
                    except OSError as exc:
                        if opcode == PING:
                            raise ConnectionError(f"cannot answer a ping: {exc}") from exc
        finally:
            sock.settimeout(timeout)

    def close(self) -> None:
        sock = self._sock
        if not self._torn and not self._decoder.closed and self._lock.acquire(False):
            try:
                sock.settimeout(0)
                sock.send(frame(CLOSE, NORMAL_CLOSURE))
            except (OSError, ValueError):
                pass
            finally:
                self._torn = True
                self._lock.release()
        sock.close()


def dial(o: Any) -> WebSocket:
    """TCP, TLS and the upgrade, all within ``o.connect_timeout``. ``o`` is the client's options."""
    target = split_url(o.websocket_url)
    upgrade = Upgrade(target, o.username, o.password)
    deadline = None if o.connect_timeout is None else time.monotonic() + o.connect_timeout

    def left() -> Optional[float]:
        if deadline is None:
            return None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise socket.timeout("timed out")
        return remaining

    sock = socket.create_connection((target.host, target.port), timeout=o.connect_timeout)
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if o.tls_context is not None:
            sock.settimeout(left())
            sock = o.tls_context.wrap_socket(sock, server_hostname=o.tls_server_name or target.host)
            check_alpn(sock)
        sock.settimeout(left())
        sock.sendall(upgrade.request)
        while True:
            sock.settimeout(left())
            data = sock.recv(4096)
            if not data:
                raise ConnectionError("connection closed during the WebSocket upgrade")
            rest = upgrade.feed(data)
            if rest is not None:
                return WebSocket(sock, rest, o.connect_timeout or 5.0)
    except BaseException:
        sock.close()
        raise
