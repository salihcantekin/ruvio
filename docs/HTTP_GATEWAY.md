# HTTP gateway

`ruvio gateway` serves Ruvio commands over HTTP. Use it where a RESP connection cannot get in
(a host that lets only HTTP through, such as Azure App Service) or cannot get out (a serverless
function, a tool that only speaks HTTP). Everywhere else connect with RESP: it is faster.

There are two ways in, on the same port:

| | For | What works |
| --- | --- | --- |
| [WebSocket](#websocket) (`/ws`) | the Ruvio clients (C#, Rust, Go, Java, Python, Node) | everything a RESP connection does, on one server |
| [JSON requests](#requests) | `@upstash/redis`, `curl`, any HTTP library | single commands, pipelines and transactions |

The gateway is a second process. It reaches the server through RESP like any client, so the
server runs the same code with and without it.

## Start it

**Next to a server.** One setting makes the server start a gateway, restart it if it dies, and
stop it on shutdown:

```bash
RUVIO_REQUIREPASS=change-me RUVIO_HTTP_ADDR=127.0.0.1:8080 ruvio

curl http://127.0.0.1:8080/ -H "Authorization: Bearer change-me" -d '["SET","greeting","hello"]'
# {"result":"OK"}
```

With the Docker image:

```bash
docker run --rm -p 127.0.0.1:8080:8080 \
  -e RUVIO_REQUIREPASS=change-me -e RUVIO_HTTP_ADDR=0.0.0.0:8080 salihcantekin/ruvio:linux
```

The server needs a password (`requirepass` or an ACL user); without one every HTTP request is
answered with 401. With TLS on the RESP port `http_address` is refused: start the gateway by
itself.

**By itself**, on the same machine or another one that reaches the server:

```bash
ruvio gateway --address 127.0.0.1:8080 --backend 10.0.0.5:6379
ruvio gateway --address 127.0.0.1:8080 --backend cache.internal:6379 --backend-ca ca.pem  # TLS to the server
```

One gateway talks to one server. It does not follow `MOVED`, so with a cluster of several
machines it serves only the slots of its server, and after a failover it has to be pointed at
the new primary.

### On Azure App Service

App Service lets in only HTTP, to one port of the container. Run the Docker image as a custom
container with these application settings:

| Setting | Value |
| --- | --- |
| `RUVIO_REQUIREPASS` | a long random password |
| `RUVIO_HTTP_ADDR` | `0.0.0.0:8080` |
| `WEBSITES_PORT` | `8080` |

- Turn on **HTTPS Only** and **Always On**. App Service ends TLS in front of the container, and
  unloads an idle app without Always On.
- Keep the plan at **one instance**. Every further instance is another, empty Ruvio, and
  requests are spread over them.
- A restart or a platform update starts a new container. The default durability keeps data in
  memory only, so the cache is empty afterwards. `/home` is a network share, which is
  [not supported for durable data](CONFIGURATION.md).

These steps follow the App Service documentation; they have not been run on App Service yet.

## WebSocket

The Ruvio clients take a `ws://` or `wss://` address. In C#:

```csharp
await using var connection = await RuvioConnection.ConnectAsync(new RuvioClientOptions
{
    WebSocketUrl = new Uri("wss://my-ruvio.azurewebsites.net"),
    Password = secret,
});
```

| Client | Option |
| --- | --- |
| C# | `RuvioClientOptions.WebSocketUrl`, or the `WebSocketUrl` configuration key |
| Rust | `ClientOptions::websocket_url` (`wss://` needs the `tls` feature) |
| Go | `Options.WebSocketURL` |
| Java | `RuvioOptions.builder().webSocketUrl(...)` |
| Python | `Ruvio.from_url("wss://...")` or `websocket_url=`, sync and asyncio |
| Node | `createClient({ webSocketUrl })` or `createClient('wss://...')` |

The [Operator UI](UI_CONNECTIONS.md#through-the-http-gateway) takes the address as its host.

Each WebSocket is one connection to the server, so pipelines, transactions with `WATCH`, blocking
commands, `SELECT` and Pub/Sub work as they do over TCP, and binary values are not changed. What
differs:

- **One server.** The clients do no cluster routing, replica reads or failover following over a WebSocket.
- **A password is needed**, and it may hold only visible ASCII characters without spaces.
- **It is slower than TCP**; see [Speed](#speed).

To write a client of your own: open a WebSocket (version 13) on `/ws` with
`Authorization: Bearer <password>` or `<user>:<password>`, and send and receive RESP in binary
messages. The connection is logged in already. A reply can span messages and a message can hold many
replies. The gateway sends a ping every 50 seconds, so that proxies do not close an idle
connection. Refused upgrades are 401 (no token, or the server refused it), 426 (not a WebSocket
request) and 503 (server unreachable, or `RUVIO_GATEWAY_MAX_WEBSOCKETS` reached), with the same JSON
error as below. A browser page cannot set the `Authorization` header and so cannot connect.

## Requests

Every command is a JSON array of strings; numbers and booleans are also accepted and sent as
text. The token is the password of the default user, or `user:password` for an
[ACL user](CONFIGURATION.md). The request then has exactly that user's rights.

| Request | Body | Reply |
| --- | --- | --- |
| `POST /` | `["SET","k","v"]` | `{"result":"OK"}`, or 400 with `{"error":"ERR ..."}` |
| `POST /pipeline` | `[["INCR","n"],["GET","k"]]` | a list with one `result` or `error` per command; the commands are not atomic |
| `POST /multi-exec` | the same | the same list, run in `MULTI`/`EXEC`; 400 and no change when a command is refused before `EXEC` |
| `GET /health` | | 200 when the server answers, 503 when it does not; no token needed |
| `GET /` | | 200 while the gateway runs; no token needed |

Nil is `null`, integers are JSON numbers (a JavaScript client rounds those above 2^53), and
lists are JSON lists. A value that is not UTF-8 loses its invalid bytes; send
`Upstash-Encoding: base64` to get every string as base64 instead (`OK` stays as it is).

One command that the gateway refuses, or the server would not parse, refuses the whole request
before anything runs.

### Status codes

| Code | Meaning | Did the command run? |
| --- | --- | --- |
| 400 | bad body, refused command, or the error reply of a single command | no for a refusal; otherwise what the error says |
| 401 | no token, or the server refused it | no |
| 408, 413 | the body was too slow or too large | no |
| 502 | the connection to the server broke while waiting for the reply | unknown |
| 503 | the server cannot be reached, or too many requests at once | no |
| 504 | the server did not answer in time | unknown |

The gateway never sends a command twice. After 502 or 504 repeat only what is safe to repeat.

### Commands that are refused

Requests share connections, so the gateway refuses commands that wait or change the
connection: blocking commands (`BLPOP`, `XREAD BLOCK`, `FILLGET` with a wait, `WAIT`), `SUBSCRIBE`
and its relatives, `MULTI`, `EXEC`, `WATCH`, `AUTH`, `SELECT`, `HELLO` and `CLIENT`. It also
refuses the ones that operate the server (the ACL category `@admin`, such as `CONFIG`, `ACL`
and `SAVE`). `PUBLISH` works. Requests use logical database 0.

### Upstash clients

The requests have the shape of the Upstash REST API, so `@upstash/redis` works with the
gateway's address as `url` and the password as `token`. Of 30 calls tried with version 1.41.1,
27 behave as the library expects. The others: `JSON.GET` and `JSON.NUMINCRBY` with a `$` path
return the value without the outer list, and `subscribe` (server-sent events) is not there.
Commands in the URL (`GET /get/key`) are not supported.

## What is missing

Of both ways in:

- **One server behind it.** It does not follow `MOVED` or a failover.
- **No TLS and no request log of its own.** It reports nothing about itself beyond `/health` and its error log;
  the server's `INFO` counts its commands like any other client's.
- **No limit on wrong passwords per address.** Logins with unknown tokens are throttled together (16 at a time),
  so use a long random password and let the proxy in front limit callers.

Of JSON requests, compared with a RESP connection or a WebSocket:

- **No blocking commands and no subscriptions.** There are no server-sent events.
- **No `WATCH` and no open transaction.** `/multi-exec` runs a fixed list. For a write that depends on a read use a
  conditional command (`SET ... IFEQ`, `SETV`) or a script.
- **Binary data goes out but not in.** A JSON string is text, so a value or key that is not UTF-8 cannot be sent;
  encode it yourself (base64, for example).
- **Values are bounded by the request body**, 1 MiB by default (`RUVIO_GATEWAY_MAX_BODY_BYTES`).
- **Logical database 0 only.**
- **Two Upstash differences**: `JSON` replies for a `$` path are not wrapped in a list, and commands in the URL are
  not read.

Not tried yet: a real Azure App Service, and Windows and macOS.

## Limits

Environment variables of the gateway; a server with `http_address` hands them to the one it
starts.

| Variable | Default | |
| --- | --- | --- |
| `RUVIO_GATEWAY_ADDR` | `127.0.0.1:8080` | same as `--address` |
| `RUVIO_GATEWAY_BACKEND` | `127.0.0.1:6379` | same as `--backend` |
| `RUVIO_GATEWAY_BACKEND_CA` | | same as `--backend-ca` |
| `RUVIO_GATEWAY_CONNECTIONS` | 2 | RESP connections per user |
| `RUVIO_GATEWAY_THREADS` | number of cores, at most 4 | |
| `RUVIO_GATEWAY_MAX_BODY_BYTES` | 1048576 | |
| `RUVIO_GATEWAY_MAX_BATCH` | 1000 | commands in one request |
| `RUVIO_GATEWAY_MAX_CONNECTIONS` | 4096 | HTTP connections; more wait to be accepted |
| `RUVIO_GATEWAY_MAX_REQUESTS` | 1024 | requests at once; more get 503 |
| `RUVIO_GATEWAY_MAX_WEBSOCKETS` | 1024 | open WebSockets; more get 503 |
| `RUVIO_GATEWAY_TIMEOUT_MS` | 30000 | for the body, and again for the reply |

All HTTP clients reach the server from the gateway's address, so `max_per_ip` counts the
gateway's connections together: 2 per user with the default, and one for each WebSocket. Raise it
(256 by default) when more WebSockets than that are open at once.

## Security

- **The gateway has no TLS of its own.** The password is in every request. Put it behind
  something that ends TLS (App Service, a reverse proxy, a load balancer), and never serve a
  public address without it. It logs a warning when its address is not loopback.
- Give each application its own ACL user with only the commands and keys it needs, instead of
  the default user's password.
- A server without a password is never served, protected mode or not.
- A changed password or a removed user stops working for JSON requests within 60 seconds, the
  longest a connection to the server is kept. An open WebSocket is like an open RESP connection:
  a changed password counts from the next connect.
- The gateway sends no CORS headers, so a web page of another origin cannot read replies. Keep
  the password out of browsers.

## Speed

Measured with one core for the server and one for the gateway, 50 HTTP connections and 64-byte
values ([record](evidence/2027-01-01-http-gateway.md)): 52,000 to 55,000 requests per second
with a median of 0.9 ms, and about a million commands per second in `/pipeline` requests of 50.
RESP without a gateway reached 133,000 per second with a median of 0.35 ms on the same
machine. Over a real network the HTTP round trip and TLS weigh more than either.

Over a WebSocket, on the same machine ([record](evidence/2027-01-01-gateway-websocket.md)):
53,000 to 68,000 commands per second from 50 connections with one command at a time (median 0.6
to 0.8 ms), and 1.3 to 1.5 million per second in pipelines of 50. Without the gateway the same
load reached 133,000 and 3.0 million.

To get the most out of JSON requests, keep HTTP connections open and put several commands in one
`/pipeline`.
