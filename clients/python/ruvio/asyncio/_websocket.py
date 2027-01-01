# MIT License - Copyright (c) 2026 Salih Cantekin. See LICENSE.
"""The asyncio side of the WebSocket transport: a protocol that feeds the reply parser from frames and a
transport wrapper that puts each write into one. The codec is :mod:`ruvio._websocket`."""

from __future__ import annotations

import asyncio
from typing import Any, Callable, Optional, Tuple

from .._websocket import BINARY, BUFFER_BYTES, CLOSE, NORMAL_CLOSURE, PING, PONG, Decoder, Upgrade, check_alpn, frame, split_url
from ..errors import ConnectionError, ProtocolError
from .client import _Proto


class _Transport:
    """What the client calls on a transport."""

    __slots__ = ("raw", "closed")

    def __init__(self, raw: asyncio.Transport) -> None:
        self.raw = raw
        self.closed = False

    def write(self, data: bytes) -> None:
        if not self.closed:
            self.raw.write(frame(BINARY, data))

    def control(self, opcode: int, payload: bytes) -> None:
        if not self.closed:
            self.raw.write(frame(opcode, payload))

    def close(self, code: bytes = NORMAL_CLOSURE) -> None:
        # the close frame only joins the write buffer, so this never waits
        self.control(CLOSE, code)
        self.closed = True
        self.raw.close()


class _WsProto(_Proto):
    def __init__(self, parser: Any, loop: asyncio.AbstractEventLoop, on_push: Optional[Callable[[Any], None]], upgrade: Upgrade) -> None:
        super().__init__(parser, loop, on_push)
        self.upgrade: Optional[Upgrade] = upgrade  # None once the server accepted it
        self.ready: "asyncio.Future[None]" = loop.create_future()
        self.decoder = Decoder()
        self.raw = memoryview(bytearray(BUFFER_BYTES))
        self.direct = False  # the read went straight into the parser's buffer

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = _Transport(transport)  # type: ignore[arg-type,assignment]
        transport.write(self.upgrade.request)  # type: ignore[attr-defined,union-attr]

    def get_buffer(self, sizehint: int) -> memoryview:
        decoder = self.decoder
        self.direct = bool(decoder.remaining) and decoder.opcode < CLOSE
        if self.direct:
            return self.parser.get_buffer(16384)[: decoder.remaining]
        return self.raw

    def buffer_updated(self, nbytes: int) -> None:
        if self.direct:
            self.decoder.remaining -= nbytes
            super().buffer_updated(nbytes)
            return
        data = self.raw[:nbytes]
        if self.upgrade is not None:
            try:
                rest = self.upgrade.feed(bytes(data))
            except Exception as exc:  # noqa: BLE001 - raised by the dial
                if not self.ready.done():
                    self.ready.set_exception(exc)
                self.transport.raw.close()  # type: ignore[union-attr]
                return
            if rest is None:
                return
            self.upgrade = None
            if not self.ready.done():
                self.ready.set_result(None)
            data = memoryview(rest)
        self._frames(data)

    def _frames(self, data: memoryview) -> None:
        transport: _Transport = self.transport  # type: ignore[assignment]
        decoder = self.decoder
        while data and not transport.closed:
            try:
                used, written = decoder.decode(data, self.parser.get_buffer(len(data)))
            except ProtocolError as exc:
                self._fail(exc)
                transport.close(b"\x03\xea")
                return
            data = data[used:]
            if written:
                super().buffer_updated(written)
            if decoder.control:
                control, decoder.control = decoder.control, []
                for opcode, payload in control:
                    if opcode == PING:
                        transport.control(PONG, payload)
                    else:  # connection_lost then fails what is pending, as after a TCP close
                        transport.close(payload[:2])

    def connection_lost(self, exc: Optional[BaseException]) -> None:
        if not self.ready.done():
            self.ready.set_exception(ConnectionError("connection closed during the WebSocket upgrade"))
        super().connection_lost(exc)


async def connect(
    opts: Any, parser: Any, loop: asyncio.AbstractEventLoop, on_push: Optional[Callable[[Any], None]]
) -> Tuple[Any, _Proto]:
    """TCP, TLS and the upgrade, as ``loop.create_connection`` returns them; the caller bounds the time."""
    target = split_url(opts.websocket_url)
    upgrade = Upgrade(target, opts.username, opts.password)
    tls: dict = {}
    if opts.tls_context is not None:
        tls = {"ssl": opts.tls_context, "server_hostname": opts.tls_server_name or target.host}
    transport, proto = await loop.create_connection(lambda: _WsProto(parser, loop, on_push, upgrade), target.host, target.port, **tls)
    try:
        if tls:
            check_alpn(transport.get_extra_info("ssl_object"))
        await proto.ready
    except BaseException:
        transport.close()
        raise
    return transport, proto
