[Ruvio](../../README.md) / [Docs](../README.md) / Measurement records

# Measurement records

Each file is one dated measurement: the machine, the build, the method and the numbers as they were recorded that day. A record is not updated afterwards, so its commit, its numbers and its "open" notes describe that date only. A new measurement goes in a new file named `YYYY-MM-DD-topic.md`. Rules for measuring are in [PERFORMANCE](../PERFORMANCE.md) and [BENCHMARKING](../BENCHMARKING.md).

Current numbers are on the [performance](https://ruviodb.com/benchmarks/) and [memory](https://ruviodb.com/benchmarks/#memory) pages; hours-long cluster runs are on the [long-run tests](https://ruviodb.com/testing/) page.

| Date | Record | What it measured |
| --- | --- | --- |
| 2027-01-01 | [HTTP gateway: WebSocket](2027-01-01-gateway-websocket.md) | RESP over a WebSocket through `ruvio gateway` against RESP on one cloud machine |
| 2027-01-01 | [HTTP gateway](2027-01-01-http-gateway.md) | Requests per second, latency and memory of `ruvio gateway` against RESP on one cloud machine |
| 2026-12-23 | [Azure 24-hour soak, second run](2026-12-23-azure-24h-soak.md) | 23 hours of load and 80 faults after the fixes that followed the first run: 14 criteria passed, 4 failed (four clean service stops, since traced to Ubuntu's automatic update, and what followed them; memory growth in two processes) and 1 was not measured; `durable` lost nothing and the run did not pass |
| 2026-11-28 | [Azure 24-hour soak](2026-11-28-azure-24h-soak.md) | 23 hours of load and 80 faults on a three-node cluster with a coordinator: 13 of 19 criteria passed, five failed (slot-move anomalies, unexplained failovers, memory growth) and one was not measured; the run did not pass |
| 2026-11-27 | [Eviction and client failovers](2026-11-27-eviction-and-client-faults.md) | Every `maxmemory` policy under sustained writes inside a 256 MiB cgroup against redis-server, and the six clients writing and reading through two primary kills with TLS off and on, on a debug build |
| 2026-11-27 | [Azure short check](2026-11-27-azure-short-check.md) | `hot_path` instruction counts against the baseline, and eight commands at pipeline 16 and 1 against Redis 8.10.2, one round on one Azure EPYC 9V74 VM |
| 2026-10-28 | [Mac after the hot-path changes](2026-10-28-mac-hot-path.md) | 60 commands and 12 data structures against Redis on a Mac, the `dev` head after the hot-path pull requests next to the commit before them and the 2026-10-14 record |
| 2026-10-26 | [Shard scaling](2026-10-26-azure-shard-scaling.md) | `SET`/`GET` at 1, 4 and 8 shards with a cluster-aware client against Redis and a Redis Cluster, the one-port forwarding path before and after its fix, and one-shard rows, on one Azure EPYC 9V74 VM |
| 2026-10-16 | [Eight shards against Redis](2026-10-16-azure-8-shards.md) | 60 commands and 12 data structures, Ruvio with eight shards against one Redis core and an eight-node Redis Cluster on one Azure EPYC 9V74 VM; one-shard control run |
| 2026-10-16 | [Client cluster routing cost](2026-10-16-client-cluster-routing.md) | CPU and allocation per request on the cluster path against the plain path, before and after, for all six clients on a 4-shard local server |
| 2026-10-11 | [Azure command comparison](2026-10-11-azure-command-comparison.md) | 60 commands and 12 data structures against Redis 8.10.2, throughput and memory, one Azure EPYC VM |
| 2026-10-01 to 2026-10-07 | [Benchmark results](2026-10-07-benchmark-results.md) | Native Redis comparison and native JSON vs RedisJSON on an Apple silicon Mac, capped Docker Desktop comparison, hash-field TTL, sorted-set pop, `SEMAPHORE` and `INCRBY MAX` commands |
| 2026-10-03 | [.NET scenario lab](2026-10-03-dotnet-scenario-lab.md) | k6 load on a .NET API using Ruvio or Redis through the C# client, persistence on and off, client multiplexing |
| 2026-09-28 | [Bare metal](2026-09-28-bare-metal.md) | Cherry EPYC 7313P Linux host: matrix against Redis, durability profiles, 15-minute soaks, `kill -9` trials |
| 2026-09-28 | [String memory density](2026-09-28-string-memory-density.md) | Where a string key paid memory in the Cherry soak, and the order of work that followed |
