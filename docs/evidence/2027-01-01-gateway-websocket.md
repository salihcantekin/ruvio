# HTTP gateway: RESP over a WebSocket

2027-01-01, feature branch, `release-fast` build. Cloud x86 container (Xeon, 2.3 GHz, 4 cores),
Linux, loopback, no TLS. The server (1 shard) ran on core 0, the gateway (1 thread) on core 1.
`redis-benchmark` (2 threads, 64-byte values) ran on cores 2 and 3. It does not speak WebSocket,
so a small bridge on the same two cores turned each of its connections into one WebSocket; its
work is part of the numbers, and the gateway's core was not full.

| Load | Round 1 | Round 2 | Median latency | Gateway core |
| --- | ---: | ---: | ---: | ---: |
| WebSocket, 50 connections, GET | 68,454/s | 68,493/s | 0.6 ms | 70 to 75 % |
| WebSocket, 50 connections, SET | 59,880/s | 53,191/s | 0.8 ms | |
| WebSocket, 4 connections, pipelines of 50, GET | 1.50 M/s | 1.33 M/s | 0.12 ms | 51 % |
| WebSocket, 4 connections, pipelines of 50, SET | 1.33 M/s | 1.50 M/s | 0.12 ms | |
| RESP without a gateway, 50 connections, GET | 133,156/s | 133,245/s | 0.36 ms | |
| RESP without a gateway, 50 connections, SET | 133,156/s | 133,156/s | 0.37 ms | |
| RESP without a gateway, 4 connections, pipelines of 50, GET | 2.99 M/s | 3.00 M/s | 0.05 ms | |
| RESP without a gateway, 4 connections, pipelines of 50, SET | 3.00 M/s | 3.00 M/s | 0.05 ms | |

Resident memory of the gateway: 12.9 MB at start, 20.4 MB after the load.

Not measured: the clients' own cost of framing, the `release` profile, several gateway threads,
other CPUs, Windows and macOS, a real network, TLS, and Azure App Service.
