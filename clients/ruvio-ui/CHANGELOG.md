# Changelog

Notable changes to `ruvio-ui`, the web console (Docker image and host binaries). New entries go under "Unreleased"; `scripts/release_version.py` moves them under the version number when the package is released.

## Unreleased

- Connect through the server's [HTTP gateway](https://github.com/salihcantekin/ruvio/blob/main/docs/HTTP_GATEWAY.md): enter its `ws://` or `wss://` address as the host, or set it in `RUVIO_UI_TARGET_HOST`; the port is then not used and a password is needed. For a server where only HTTP gets in, such as Azure App Service. `wss://` checks the certificate and takes the `RUVIO_UI_TLS_*` settings without `RUVIO_UI_TLS`. A gateway reaches one node: with more shards or replicas the UI shows that node only and says so. Checked against a real server and gateway with one and two shards, over `ws://` and `wss://`; on a real App Service: not checked.

## 0.2.1 - 2026-11-29

- The console's session id no longer falls back to `Math.random()`: where the browser has neither `crypto.randomUUID` nor `crypto.getRandomValues`, loading the console now fails with an error instead of using a guessable id (every current browser has `getRandomValues`, also on plain HTTP). Verified: the console's unit tests (`npm test` in `clients/ruvio-ui/web`).
- Overview: a **Restart** panel lists every answering node with its durability profile. "Restart..." opens a confirmation that says what a stop costs (under `memory` every key is lost and a tick is required; the UI then sends `SHUTDOWN NOSAVE`), then sends `SHUTDOWN` to that node and waits until it answers again. It needs a server with `SHUTDOWN` (the `dev` server) and an ACL user that may run it, and a supervisor that starts the node again. Checked with browser tests on a mocked API (desktop and phone) and unit tests; against a real node and a real supervisor: not checked.
- UI session generation falls back gracefully when `crypto.randomUUID` is unavailable, fixing blank screen errors when accessing the UI over plain HTTP IP addresses in non-secure contexts.

- Database selector in the header: a compact dropdown of databases 0 to 15 that lists the number of keys in each one (read with `INFO keyspace` when the menu opens) and dims empty databases. The active database is updated automatically when `SELECT` is executed from the console or any other command; in a cluster only database 0 can be chosen.

- New **Cluster** screen, read only: groups (by each node's `cluster-group`, else by process), shards with every slot range, a slot map, primaries and replicas with how far each replica is behind, and the cluster map version every node serves.
- Optional coordinator view: set `RUVIO_UI_COORDINATORS` (`host:port,host:port`) and `RUVIO_UI_COORDINATOR_SECRET` to show the leader, each group's agreed primary, epoch, members answering and state, the slot move or rebalance in progress, and the failovers seen while the screen is open. The secret never reaches the browser, and the UI sends the coordinators only `INFO`, `SENTINEL masters`, `SENTINEL replicas` and `COORDINATOR STATUS`.
- New **Dashboard** screen (below Console): time charts of the INFO fields, chosen from 13 (commands per second, command mix, network bytes per second, connections, clients, charged memory, memory breakdown, keys, expired and evicted keys, WAL records, bytes not yet on disk, largest buffers, replication send lag), over the last 5, 15 or 30 minutes, added up or one line per node. The choice is remembered in the browser. Charts are drawn from the same single `INFO` per node each refresh already reads, so they add no load on the server; readings are kept in the tab for up to 30 minutes.
- Overview: keys and memory per shard, a slot map, and a "Needs attention" list (a node not answering, a persistence error, a fenced primary, a replica whose link is down or that takes a full copy, nodes on different cluster map versions, slots not covered).
- Fixed: a shard that owns several slot ranges (after `COORDINATOR MOVE`, `COORDINATOR REBALANCE` or `RUVIO MOVESLOTS`) was listed once per range, so Overview counted its keys and memory more than once and a scan of the selected shards read it twice. Shards now come from `CLUSTER SHARDS`, numbered by their first slot, and keys and memory are summed over primaries only.
- Fixed: one slow or unreachable node no longer holds up every other request. Each connection has its own lock, node readings are taken in parallel with a 1 s connect and 2 s read limit, and a node whose connect failed is not dialled again for 3 s.
- After a failover or slot move raises the cluster map version, the UI reads the topology again by itself.
- The Cluster menu entry, the Overview replica column and the replication chart show only when there is a cluster: more than one server process, a replica, a `cluster-group`, or coordinators configured.
- Website Get started page: the Operator UI section shows the Dashboard and Cluster screens, with new screenshots from a two-group cluster with coordinators.

## 0.2.0 - 2026-10-29

- TLS to the target: set `RUVIO_UI_TLS=true` to connect to the Ruvio server over TLS, with the certificate chain and host name checked. `RUVIO_UI_TLS_CA` (PEM file of the CA to trust), `RUVIO_UI_TLS_CLIENT_CERT` and `RUVIO_UI_TLS_CLIENT_KEY` (mutual TLS), `RUVIO_UI_TLS_SERVER_NAME` and `RUVIO_UI_TLS_INSECURE=true` (skip verification, tests only) refine it. Without `RUVIO_UI_TLS` the UI connects as before.
- Security: `GET /api/defaults` no longer returns `RUVIO_UI_TARGET_PASSWORD`. The UI applies it itself when you sign in to the configured target host and port with an empty password field, so the sign-in form now shows an empty password. API calls without an `x-ruvio-session` header are refused (the page and its assets do not need one) instead of sharing one `default` session. Every response carries `X-Content-Type-Options`, `X-Frame-Options: DENY`, a `frame-ancestors 'none'` content security policy and `Referrer-Policy`. The UI still connects to any host and port typed into the sign-in form; publish its port only to machines you trust.
- New workbench form for `SET … IFGT` and `IFLT` (keep the highest or lowest number). The forms for TRANSFER, HTRANSFER, RENEW, ZPOPBYSCORE, ZMOVEDUE, LIMIT SLIDING and TOKENS, and the lifetime on INCR were already there.

## 0.1.9 - 2026-10-17

- New Dusk Rust theme, matching the project site. Every color and font is in `web/src/tokens.css`.
- New **Console** screen: run server commands with formatted, size-capped replies, copy and download of the full result, confirmation before destructive commands, history, and full screen.
- Command arguments are always sent as text. Setting an expiry no longer fails with "invalid type: integer".
- Shard health is collapsible and starts collapsed; shard notices moved to a header button.
- When the server names its shards `127.0.0.1` and you signed in with another host, shards are reached through that host. See `docs/UI_CONNECTIONS.md`.

## 0.1.8 - 2026-10-17

No recorded changes.

## 0.1.7

Earlier versions were not recorded in a changelog.
