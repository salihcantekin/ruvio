# Changelog

Notable changes to the Node.js client `ruvio-client` on npm. New entries go under "Unreleased"; `scripts/release_version.py` moves them under the version number when the package is released.

## Unreleased

- Connect through the HTTP gateway's WebSocket: a `ws://` or `wss://` address as the `createClient` argument or the new `webSocketUrl` option. One server only; needs a server whose gateway serves `/ws`. Nothing changes for TCP and TLS connections.
- Documentation: the README says from which version the outage fallback is available.
- `withFallback(call, fallback)` and `isOutage`. Runs the fallback only when Ruvio is unreachable or not serving (failed or closed connection, timeout, `LOADING`, `MASTERDOWN`, `CLUSTERDOWN`); other errors propagate as before. Nothing changes for existing calls (issue #510).

## 0.3.1 - 2026-11-29

- `shutdown` sends `SHUTDOWN [SAVE|NOSAVE]`: the server stops like `SIGTERM`; under durability `memory` it refuses without `NOSAVE`.
- Cluster mode: a `READONLY` reply (the node that owned the slot was demoted by a failover) now reloads the slot table, and when the table names another node the command is sent there once. `READONLY` comes before a command runs, so the retry cannot apply it twice. Before, the client kept writing to the demoted node and got `READONLY` until something else reloaded the table. A keyless command still returns the error. Nothing changes on the success path (issue #406).

## 0.3.0 - 2026-10-29

- The blocking-command wait parser uses a regular expression that is linear in the argument length (the old one could backtrack on long runs of zeros; the argument was already bounded, so no behaviour changes).
- Fixed: TLS to a host given as an IP address no longer sets `servername`, so Node does not print its DEP0123 deprecation warning; a host name still sets it.
- `renew(key, token, ttlMs)` sends the server's `RENEW`: it extends a `LEASE` or `SEMAPHORE` holder by its token without releasing it (true when the token is a live holder). Lock and lease handles gain `renew(ttlMs)`. Needs a server that has `RENEW`.
- `isTransient(err)` and `mayHaveRun(err)` sort an error for a retry policy of your own (cockatiel, a loop): transient means trying again later can succeed (`ConnectionError`, including a command timeout, or the replies `LOADING`, `MASTERDOWN`, `CLUSTERDOWN`, `TRYAGAIN`, `READONLY`, `NOREPLICAS`); may have run is false only for a server error reply other than `NOREPLICAS`. The same rules as the other clients. Nothing changes on the command path.
- `idemAbort(key, fingerprint, owner)` sends `IDEM key ABORT fingerprint owner`: it removes a pending record of that owner and fingerprint so the next `idemBegin` acquires the key at once, and resolves `true`/`false` (`false` for a missing key, a completed record or another owner). `idempotent` takes `opts.abortOnError` (default `false`); when set, a throwing `fn` sends `ABORT` and the original error is rethrown (a failed abort is ignored). The default behavior is unchanged. Needs a server that has `IDEM ... ABORT`.
- The reply parser refuses a bulk string over 64 MiB and an array, set, push or map over 1,048,576 elements as a protocol error before it allocates, the same limits as the Rust and C# clients. Before, Node.js had no limit.
- `evalCached(script, keys, args)` runs a script by its SHA1 and sends the whole script only when the shard answers `NOSCRIPT` (`EVALSHA`, then `EVAL` once). The SHA1 is computed in the client; nothing changes for `eval` and `evalsha`.
- A cluster client now retries `-TRYAGAIN` up to 7 times, after waits doubling from 5 ms to 320 ms (635 ms in all), instead of 3 times after 5, 10 and 20 ms. A slot range moving between the nodes of a cluster is frozen for a few hundred milliseconds (about 170-240 ms in a local test), so the caller saw `TRYAGAIN` on every such move before. Only `TRYAGAIN` replies wait; other replies are unchanged.
- Fixed: following a failover after a `READONLY` reply skipped the node that refused in every round of the search, so a replica promoted a moment later (the usual case after the primary dies: the reconnect lands on the replica during the election) was used only once all rounds had run out, about 7 s with the default backoff. The refusing node is now skipped only while it still says `master` (a replaced primary does); once it answers `ROLE` as a replica, a later round takes it when it says `master`. Nothing changes while the connection is healthy.
- A standalone client with two or more `seeds`, or with the new `sentinelMaster` option (a coordinator name, asked with `SENTINEL get-master-addr-by-name`), finds the primary again after a failover. A reconnect asks `ROLE` on the seeds and connects to the node that answers `master`; a reply `READONLY` makes the client find the primary, move there and send the refused command once more (not for a command inside a `MULTI` opened with `call`, or in a pipeline or `multi()` batch). `followPrimary: false` turns it off. Nothing is sent while the connection is healthy. The `connect` event now carries the address, and `disconnect` the lost address as a second argument.
- `clientDurability(replicas, timeoutMs?)` for `CLIENT DURABILITY`, and a `durability` connection option (`{ replicas, timeoutMs? }`) that sends it on every (re)connect, so replies wait until that many replicas have the data on disk. Nothing is sent when the option is not set.
- `ClusterClient` follows `-ASK slot host:port` (sends `ASKING` and the command to the named node in one write; the slot map is not changed) and retries `-TRYAGAIN` (see the entry above for the schedule). `MOVED` and `ASK` share the 3-redirect limit per command; only error replies are checked, so normal replies cost nothing extra.
- **Behavior change:** `StreamEntry.fields` is now an array of `[name, value]` pairs in stored order instead of an object, so a field name written twice is no longer collapsed to its last value and numeric names such as `"2"` and `"1"` keep their order; use `Object.fromEntries(entry.fields)` for the old shape. Applies to `xrange`, `xrevrange`, `xread`, `xreadgroup`, `xclaim` and `xautoclaim`.
- **Behavior change:** `commandTimeoutMs` is now 30000 by default (was 0, no limit); `0` turns it off. A blocking command gets its own wait on top (`BLPOP k 5` may take 5 s plus the timeout; a wait of 0, or one the client cannot parse, has no deadline; a pipeline takes its largest wait), and a Pub/Sub or `MONITOR` connection never times out while it waits for messages (issue #48 follow-up).
- The command timeout adds no work per command: only frames whose command may block (`BLPOP`, `XREAD`, `WAIT` and the like) are scanned for their wait; one interval timer per connection does the rest, as before (issue #48 follow-up).
- `moveSlots(first, last, shard)` and `moveSlotsStatus()` for `RUVIO MOVESLOTS`, which moves a slot range to another shard of the same server.
- `hmset(key, fields)` sends `HMSET` (multi-field `HSET` that replies `OK`; Redis marks it deprecated) (issue #26).
- `commandTimeoutMs` option: the connection fails (pending calls reject with a `ConnectionError`, a later command reconnects) when replies are outstanding and none arrives for that long. `connectTimeoutMs` now defaults to 5000 ms (was no limit; `0` still means none), as in the other clients (issue #48).
- `readPolicy` option on `ClusterClient` (`'primary'` by default, `'prefer-replica'`, `'replica'`; new `ReadPolicy` type): reads go to one replica per shard, picked when the slot map loads. A pipeline goes to replicas only when every command in it is a read. A replica that cannot be opened or answers `LOADING` is skipped until the next load.
- `replicaOf(host, port)`, `replicaOfNoOne(force)` and `role()` for `REPLICAOF` and `ROLE`.
- `seeds` option (`host:port` strings) on every client: tried in order instead of `host`/`port`. A dropped connection reconnects starting with the next seed; a cluster reloads its slot map from the other known nodes and then the seeds when no open socket answers. `seeds` with `path` throws `TypeError`.
- TTL on create: an optional `ttl` (seconds; whole numbers send `EX`, fractions send `PX`) on `incr`, `decr`, `incrby`, `decrby`, `incrbyMax`, `incrbyfloat`, `hincrby`, `zincrby`, `setbit`, `jsonSet`, `jsonSetAs`, and in `ZAddOptions`, `GeoAddOptions` (new type), `XAddOptions` and `BfInsertOptions`. The deadline is set only when the call creates the key. A `ttl` that is not positive and finite rejects with `RangeError` before anything is sent. New `TtlOptions` type.
- `expire`, `pexpire`, `expireat` and `pexpireat` take an optional trailing `ExpireCondition` (`NX`, `XX`, `GT`, `LT`).
- `zpopbyscore` and `zmovedue` send `ZPOPBYSCORE` and `ZMOVEDUE`: take the due members of a sorted set (score up to a bound), or move them to the tail of a list, in one call.
- New `transfer(source, destination, amount, max?)` and `htransfer(key, from, to, amount, max?)` for the server's `TRANSFER` and `HTRANSFER`: they return `[a, b]` after the move, or `null` when nothing moved.

- `limitSliding`, `limitTokens`, `limitSlidingWithRetry` and `limitTokensWithRetry` for the `SLIDING` and `TOKENS` modes of `LIMIT` (needs a server that has them).

## 0.2.0 - 2026-10-17

- Named keyword constants next to the string unions (`GeoUnit.Km`, `GeoOrder`, `ListSide`, `InsertPosition`, `BitOp`, `BitUnit`, `Aggregate`, `ScanType`, `ExpireCondition`), sent from pre-encoded buffers. `ScanOptions.type` is typed by `ScanType`; `BitfieldType` is now `` `i${number}` | `u${number}` ``; `BitfieldOp` builds `BITFIELD` sub-operations. String literals keep working.
- `StreamTrim` (`MAXLEN` / `MINID`, exact `=` or approximate `~`) is accepted by `xtrim` and as `XAddOptions.trim`; `InfoSection` types `info()`, `ClientType` types `clientList()`; both send pre-encoded buffers. New helpers `StreamId` (`*`, `$`, `>`, `-`, `+`), `ScoreBound` and `LexBound` return the strings the range methods accept. The client has no `CHANGES SUBSCRIBE` API, so no change-type set was added.

## 0.1.2 - 2026-10-17

- Cluster routing is cheaper: a command whose first argument is its key is routed without scanning the key rules, a cluster batch is routed in one pass into reused scratch and written unchanged when every command goes to one node, and only error replies are checked for `MOVED`. See `docs/evidence/2026-10-16-client-cluster-routing.md`.
- The cluster client now takes each command's key positions from the server's command table instead of its own hand-kept lists. This fixes routing of `GEORADIUS` and `GEORADIUSBYMEMBER` with `STORE` / `STOREDIST`, which used to ignore the destination key.
- **Behaviour change:** the cluster client now follows up to 3 `MOVED` redirects per command (was 1) before returning the `MOVED` error. A `MOVED` to a known node only repoints that slot; the whole slot table is re-read only when the named node is unknown or on the second `MOVED` for the same command (it used to be re-read once a second slot had moved, whichever command saw it).

## 0.1.1

- Same code as 0.1.0.

## 0.1.0

- First release.
