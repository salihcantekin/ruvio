"""``with_fallback``: only an outage reaches the fallback."""

import asyncio
import contextlib
import socket
import threading

import pytest

import ruvio
import ruvio.asyncio
from conftest import addr

CASES = [
    (ruvio.ResponseError("LOADING dataset"), True),
    (ruvio.ResponseError("MASTERDOWN link"), True),
    (ruvio.ResponseError("CLUSTERDOWN down"), True),
    (ruvio.ConnectionError("closed"), True),
    (ruvio.TimeoutError("slow"), True),
    (ruvio.ResponseError("TRYAGAIN moving"), False),
    (ruvio.ResponseError("READONLY replica"), False),
    (ruvio.ResponseError("NOREPLICAS"), False),
    (ruvio.WrongTypeError("WRONGTYPE key"), False),
    (ValueError("other"), False),
]


def _raise(error):
    raise error


@pytest.mark.parametrize("error,outage", CASES)
def test_only_an_outage_reaches_the_fallback(error, outage):
    assert ruvio.is_outage(error) is outage

    async def call():
        raise error

    async def fallback(cause):
        return "fallback"

    for run in (
        lambda: ruvio.with_fallback(lambda: _raise(error), lambda cause: "fallback"),
        lambda: asyncio.run(ruvio.asyncio.with_fallback(call, fallback)),
    ):
        if outage:
            assert run() == "fallback"
        else:
            with pytest.raises(type(error)) as raised:
                run()
            assert raised.value is error


def test_a_server_that_drops_the_connection_reaches_the_fallback():
    listener = socket.create_server(("127.0.0.1", 0))

    def drop():
        with contextlib.suppress(OSError):
            while True:
                listener.accept()[0].close()

    threading.Thread(target=drop, daemon=True).start()
    port = listener.getsockname()[1]
    try:
        def call():
            with ruvio.Ruvio("127.0.0.1", port, socket_timeout=10) as client:
                return client.get("key")

        assert ruvio.with_fallback(call, lambda cause: "fallback") == "fallback"
    finally:
        listener.close()


def test_a_wrongtype_reply_reaches_the_caller():
    host, port = addr()
    with ruvio.Ruvio(host, port, db=3, socket_timeout=10) as client:
        client.delete("fallback:list")
        client.rpush("fallback:list", "a")
        with pytest.raises(ruvio.WrongTypeError):
            ruvio.with_fallback(lambda: client.get("fallback:list"), lambda cause: pytest.fail("fallback ran"))
        client.delete("fallback:list")
