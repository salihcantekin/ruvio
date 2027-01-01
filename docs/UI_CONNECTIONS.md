# Connecting the Operator UI to Ruvio

The Operator UI is a small web server. It opens its own connection to Ruvio and
shows the result in your browser, so the address you give it is an address *as
seen from the UI process*, not from your browser. This page covers the setups
people actually use.

| Setup | Host to enter in the UI |
| --- | --- |
| UI binary and Ruvio on the same machine | `127.0.0.1` |
| UI in Docker, Ruvio as a binary on the same machine | `host.docker.internal` |
| UI and Ruvio in one Docker Compose file | the Ruvio service name, for example `ruvio` |
| Ruvio on another machine | that machine's name or IP |
| Ruvio where only HTTP gets in (Azure App Service) | the gateway's address, for example `wss://my-ruvio.azurewebsites.net` |

## Ruvio's own address

A Ruvio binary listens on `127.0.0.1:6379` unless told otherwise. That address
is reachable only from the same machine, and a Docker container is not the same
machine. To let a container reach it, bind a non-loopback address and secure it:

```text
# Linux or macOS
./ruvio --address 0.0.0.0:6379 --requirepass change-me

# Windows PowerShell
.\ruvio.exe --address 0.0.0.0:6379 --requirepass change-me
```

The same settings exist as environment variables (`RUVIO_ADDR`,
`RUVIO_REQUIREPASS`) and in `ruvio.toml` (`address`, `security.requirepass`).
Without a password, a non-loopback bind keeps protected mode on and rejects
clients that are not on loopback, which includes the container. On a network you
already trust you can instead set `RUVIO_ALLOW_UNAUTHENTICATED=true` and
`RUVIO_PROTECTED_MODE=false`.

Binding to all addresses can make Windows Defender Firewall ask for permission.
Allow it for private networks, or add a rule for the ports Ruvio uses:

```text
New-NetFirewallRule -DisplayName "Ruvio" -Direction Inbound -Protocol TCP -LocalPort 6379-6380 -Action Allow
```

## UI in Docker, Ruvio on the same machine

```text
docker run --rm -p 8080:8080 \
  -e RUVIO_UI_TARGET_HOST=host.docker.internal \
  -e RUVIO_UI_TARGET_PORT=6379 \
  -e RUVIO_UI_TARGET_PASSWORD=change-me \
  salihcantekin/ruvio-ui:linux
```

Open `http://127.0.0.1:8080`. Inside the container `localhost` is the container
itself; `host.docker.internal` is the machine that runs Docker. Docker Desktop on
Windows and macOS defines that name. On Linux add
`--add-host=host.docker.internal:host-gateway` to the `docker run` command.

The `RUVIO_UI_TARGET_*` variables only fill in the sign-in form. The UI sends `RUVIO_UI_TARGET_PASSWORD` to Ruvio when you sign in to that host and port with an empty password field; it is never sent to the browser. Anyone who can open the UI port can sign in that way, so publish the port only to machines you trust (`-p 127.0.0.1:8080:8080`). You can leave
them out and type the host, port and password on the sign-in screen. When
`RUVIO_UI_TARGET_HOST` or `RUVIO_UI_TARGET_PORT` is set, it overrides the
address the browser remembers from an earlier sign-in. If the form still shows
an old host, update the UI image.

If you do not need a container, the UI is also released as a plain binary for
Windows, macOS and Linux. It runs on the same machine as Ruvio and connects to
`127.0.0.1`, with no Docker networking involved.

## Ruvio with TLS

When the server has `tls_cert` and `tls_key` set, its client port speaks TLS only, and the UI must be told so, because the UI connects with plain TCP by default:

```text
docker run --rm -p 127.0.0.1:8080:8080 \
  -v /path/to/ca.pem:/ca.pem:ro \
  -e RUVIO_UI_TARGET_HOST=ruvio.internal \
  -e RUVIO_UI_TLS=true \
  -e RUVIO_UI_TLS_CA=/ca.pem \
  salihcantekin/ruvio-ui:linux
```

The UI checks the certificate chain and that the certificate names the host you sign in to. `RUVIO_UI_TLS_CA` is the PEM file of the CA that signed the server certificate (leave it out for a certificate from a public CA). If the server demands client certificates, add `RUVIO_UI_TLS_CLIENT_CERT` and `RUVIO_UI_TLS_CLIENT_KEY`. When the certificate is issued for a DNS name but you sign in by IP address, set `RUVIO_UI_TLS_SERVER_NAME` to that name. `RUVIO_UI_TLS_INSECURE=true` skips the check and removes the protection TLS gives against someone in the middle; use it only for a throwaway test. The setting applies to every connection the UI opens, so all shards and nodes it reaches must use TLS.

## Through the HTTP gateway

When only HTTP reaches the server, start its [HTTP gateway](HTTP_GATEWAY.md) and give the UI the gateway's address as the host. The port field disappears, because the address has its own (80 for `ws://`, 443 for `wss://`), and an empty path means `/ws`:

```text
docker run --rm -p 127.0.0.1:8080:8080 \
  -e RUVIO_UI_TARGET_HOST=wss://my-ruvio.azurewebsites.net \
  salihcantekin/ruvio-ui:linux
```

- **A password is needed**; the gateway serves no server without one. `RUVIO_UI_TARGET_PASSWORD` works as it does for a host and port.
- **Use `wss://` outside your own machine.** The password is in the request that opens the connection. The certificate is checked; the `RUVIO_UI_TLS_*` settings (a private CA, a client certificate) apply without `RUVIO_UI_TLS`. With `RUVIO_UI_TLS=true` a `ws://` address is refused.
- **The UI shows one node**, the one behind the gateway. When the server has more shards or replicas, Overview, Data scans and Pub/Sub cover that node only, and the **Notice** button in the header says how many are left out.

The UI process opens this connection, not your browser.

## More than one shard

A server started with `--shards 2` listens on the bind port and the next one:
shard 0 on `6379`, shard 1 on `6380`. You only sign in to one of them. Any shard
port serves every key, because a command for a key owned by another shard is
forwarded to it.

After sign-in the UI asks that server for its shard map (`CLUSTER SHARDS`) and
then opens a connection to each shard, and to each replica that finished
copying, at the host and port the server names. That is what fills Overview and
the Cluster screen. In a multi-node cluster (`cluster_topology`) the server lists
the other groups by their primary only, so the UI asks each of those primaries
for its own replicas.

- The host in the map is the server's `advertised_host` (`RUVIO_ADVERTISE_HOST`,
  `--advertised-host`), which is `127.0.0.1` by default. Set it to a name the UI
  can reach: `host.docker.internal` for a UI container on the same machine, the
  service name in Docker Compose, or the machine's name for a remote server.
- If the server still names `127.0.0.1` and you signed in with another host, the
  UI reaches the shards through the host you signed in with and shows a notice.
  This is a fallback; setting `advertised_host` is the permanent fix.
- Every shard port must be reachable, not only the one you sign in to: publish
  `-p 6379-6380:6379-6380` for a Ruvio container, and allow both ports in the
  firewall. If a published port differs from the bind port, also set
  `RUVIO_ADVERTISE_PORT` to the published port of shard 0 (shard `i` is that
  port plus `i`).

Two shards in one server, UI in Docker, Windows:

```text
.\ruvio.exe --address 0.0.0.0:6379 --shards 2 --requirepass change-me --advertised-host host.docker.internal
```

## When it does not connect

| Message or sign | Likely cause | Fix |
| --- | --- | --- |
| `Connection refused` for every shard, sign-in worked | The server names its shards `127.0.0.1` and the UI is not on that machine | Set `RUVIO_ADVERTISE_HOST`; update the UI to a release with the loopback fallback |
| `Connection refused` at sign-in | Ruvio binds only `127.0.0.1`, or the firewall blocks the port | Bind `0.0.0.0`, allow the port |
| `a WebSocket connection needs a password` | A gateway address without a password | Enter the password |
| `WebSocket URL: the scheme must be ws or wss` | An `https://` address | Write it as `wss://` |
| `NOAUTH` or `DENIED Ruvio is running in protected mode` | Non-loopback client without a password | Set `requirepass` and give the UI the password |
| Only one shard appears, notice says cluster mode is disabled | The server is older than 0.3.3, or runs one shard | Run Ruvio 0.3.3 or newer with `--shards 2` |
| A shard shows `Up` but empty metrics | Another program owns that port, for example a Redis on `6380` | Free the port or move the other program |
| `host.docker.internal` does not resolve (Linux) | Docker on Linux does not define it | Add `--add-host=host.docker.internal:host-gateway` |

## Coordinators

With `ruvio coordinator` running, the Cluster screen can also show the
coordinators: which one leads, each group's agreed primary and epoch, how many
members answer, the slot move or rebalance in progress, and the failovers seen
while the screen is open. Give the UI process their addresses and the
coordinators' `secret`:

```text
docker run --rm -p 127.0.0.1:8080:8080 \
  -e RUVIO_UI_TARGET_HOST=ruvio-1 \
  -e RUVIO_UI_COORDINATORS=ruvio-1:26400,ruvio-2:26400,ruvio-3:26400 \
  -e RUVIO_UI_COORDINATOR_SECRET=change-me \
  salihcantekin/ruvio-ui:linux
```

The secret stays in the UI process; the browser never receives it. The UI sends
the coordinators only `INFO`, `SENTINEL masters`, `SENTINEL replicas` and
`COORDINATOR STATUS`, and has no way to send anything else to them, so it cannot
move slots or fail a group over. The coordinators' `secret` gives full control
to whoever holds it, so keep the UI's port private. Connections to the
coordinators are plain TCP; a coordinator port with TLS (`tls_cert`) is not
supported by this version of the UI.

See also [SETUP](SETUP.md), [CONFIGURATION](CONFIGURATION.md) and the
[connection model](CONNECTION_MODEL.md).
