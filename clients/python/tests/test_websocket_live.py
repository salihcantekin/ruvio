"""WebSocket against the gateway scripts/run_with_servers.sh starts: RUVIO_WS_URL, RUVIO_WSS_URL (trust
RUVIO_TLS_CA) and RUVIO_WS_PASSWORD. Skipped without them. Every case runs on the sync and on the asyncio client."""

from __future__ import annotations

import asyncio
import os
import time
import uuid

import pytest

import ruvio
import ruvio.asyncio

URL = os.environ.get("RUVIO_WS_URL")
WSS_URL = os.environ.get("RUVIO_WSS_URL")
CA = os.environ.get("RUVIO_TLS_CA")
PASSWORD = os.environ.get("RUVIO_WS_PASSWORD")
PARSER = os.environ.get("RUVIO_TEST_PARSER", "auto")

pytestmark = pytest.mark.skipif(not (URL and PASSWORD), reason="RUVIO_WS_URL and RUVIO_WS_PASSWORD are not set")


async def run(value):
    """The result of a call on either client kind."""
    return await value if hasattr(value, "__await__") else value


def connect(kind, url=None, **options):
    options.setdefault("password", PASSWORD)
    options.setdefault("socket_timeout", 10.0)
    options.setdefault("parser", PARSER)
    cls = ruvio.Ruvio if kind == "sync" else ruvio.asyncio.Ruvio
    return cls.from_url(url or URL, **options)


@pytest.fixture(params=["sync", "asyncio"])
def kind(request):
    return request.param


@pytest.fixture
async def client(kind):
    c = connect(kind)
    yield c
    await run(c.close())


def key(name):
    return f"ws:{name}:{uuid.uuid4().hex}"


async def test_set_get_and_pipeline(client):
    k = key("set")
    assert await run(client.set(k, "value")) is True
    assert await run(client.get(k)) == "value"
    pipe = client.pipeline(transaction=False)
    for i in range(200):
        pipe.set(f"{k}:{i}", i)
    pipe.get(f"{k}:199")
    assert (await run(pipe.execute()))[-1] == "199"


async def test_a_large_value_and_a_large_pipeline(client):
    k = key("big")
    value = "0123456789" * 30_000
    await run(client.set(k, value))
    assert await run(client.get(k)) == value
    pipe = client.pipeline(transaction=False)
    for _ in range(10):
        pipe.get(k)
    assert await run(pipe.execute()) == [value] * 10


async def test_multi_exec(client):
    k = key("tx")
    pipe = client.pipeline()
    pipe.incr(k)
    pipe.incr(k)
    assert await run(pipe.execute()) == [1, 2]


async def test_a_blocking_pop_is_served_by_a_push_from_another_connection(kind, client):
    k = key("pop")
    worker = client.dedicated()
    try:
        if kind == "sync":
            waiting = asyncio.get_running_loop().run_in_executor(None, worker.blpop, k, 8)
        else:
            waiting = asyncio.ensure_future(worker.blpop(k, 8))
        await run(client.rpush(k, "job"))
        assert list(await asyncio.wait_for(waiting, 10)) == [k, "job"]
    finally:
        await run(worker.close())


async def test_pubsub(client):
    channel = key("channel")
    ps = await run(client.pubsub())
    try:
        await run(ps.subscribe(channel))
        assert (await run(ps.get_message(timeout=10))).kind == "subscribe"
        assert await run(client.publish(channel, "news")) == 1
        message = await run(ps.get_message(timeout=10))
        assert (message.kind, message.data) == ("message", "news")
        assert await run(ps.get_message(timeout=0)) is None
        await run(ps.ping("still there"))
        assert (await run(ps.get_message(timeout=10))).kind == "pong"
    finally:
        await run(ps.close())


async def test_a_wrong_password_is_the_error_of_a_refused_auth(kind):
    client = connect(kind, password="not-the-password")
    with pytest.raises(ruvio.ResponseError) as caught:
        await run(client.ping())
    assert "not-the-password" not in str(caught.value)
    await run(client.close())


async def test_the_default_user_can_be_named(kind):
    client = connect(kind, username="default")
    assert await run(client.ping())
    await run(client.close())


async def test_select_is_sent_and_kept_across_a_reconnect(kind):
    client = connect(kind, db=3)
    other = connect(kind)
    try:
        k = key("db")
        await run(client.set(k, "three"))
        assert await run(other.get(k)) is None
        await run(other.select(3))
        assert await run(other.get(k)) == "three"
        await run(client.delete(k))
    finally:
        await run(client.close())
        await run(other.close())


async def test_a_killed_connection_is_reopened(kind, client):
    killer = connect(kind)
    try:
        ident = await run(client.client_id())
        assert await run(killer.client_kill(id=ident)) == 1
        # the command that finds the drop raises; asyncio may notice it first and reconnect without an error
        deadline = time.monotonic() + 10
        current = ident
        while current == ident:
            assert time.monotonic() < deadline, "no new connection after CLIENT KILL"
            try:
                current = await run(client.client_id())
            except ruvio.ConnectionError:
                pass
    finally:
        await run(killer.close())


@pytest.mark.skipif(not (WSS_URL and CA), reason="RUVIO_WSS_URL and RUVIO_TLS_CA are not set")
async def test_wss_trusts_the_given_ca_and_refuses_without_it(kind):
    client = connect(kind, WSS_URL, tls_ca_file=CA)
    k = key("tls")
    value = "t" * 300_000
    await run(client.set(k, value))
    assert await run(client.get(k)) == value
    ps = await run(client.pubsub())
    await run(ps.subscribe(k))
    assert (await run(ps.get_message(timeout=10))).kind == "subscribe"
    assert await run(ps.get_message(timeout=0)) is None
    await run(ps.close())
    await run(client.close())
    distrusting = connect(kind, WSS_URL)
    with pytest.raises(ruvio.ConnectionError):
        await run(distrusting.ping())
    await run(distrusting.close())
