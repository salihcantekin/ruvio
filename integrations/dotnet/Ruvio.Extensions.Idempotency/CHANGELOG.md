# Changelog

Notable changes to the NuGet package `Ruvio.Extensions.Idempotency`. New entries go under "Unreleased"; `scripts/release_version.py` moves them under the version number when the package is released.

## Unreleased

## 0.2.0 - 2026-11-29

- `RuvioIdempotentExecutor` has a constructor overload taking an `ILogger`; the DI registration passes one. When the server rejects `IDEM ABORT` (a server from before it), `AbortOnException` logs one warning per process instead of failing silently.
- Needs Ruvio.Client 0.4.0; `AbortOnException` needs a server with `IDEM ABORT`.
- Docs: the README lists what this package checks while the host starts.
- Startup check: host start fails when the client (or the keyed client for `ClientKey`) is not registered, instead of on the first resolve. The package now references `Microsoft.Extensions.Options` for it.
- `RuvioIdempotentExecutorOptions.AbortOnException` (off by default): when the work throws or is cancelled, the pending record is given up with `IDEM ... ABORT`, so the next call with the same key runs at once instead of getting `Pending` until the retention ends. The exception still reaches the caller; a failed abort leaves the record pending. Each freed record counts as `outcome = aborted`. Needs a server with `IDEM ... ABORT`.
- First version: `RuvioIdempotentExecutor.ExecuteOnceAsync` runs work once per key outside HTTP (message consumers, background jobs, gRPC) with the native `IDEM` command and replays the stored result (bytes, JSON through `JsonTypeInfo<T>`, or none) to repeats; `Pending` and `Conflict` report a running or failed attempt and other input under the same key. `AddRuvioIdempotentExecutor` registers it (`KeyPrefix`, `DefaultRetention`, `ClientKey`). Counter `ruvio.idempotency.outcomes`.
