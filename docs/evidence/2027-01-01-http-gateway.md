# HTTP gateway: first measurement

2027-01-01, feature branch, `release-fast` build. Cloud x86 container (Xeon, 2.3 GHz, 4 cores),
Linux, loopback, no TLS. The server (1 shard) ran on core 0, the gateway (1 thread) on core 1
and the load generator on cores 2 and 3. 50 keep-alive connections, 64-byte values, two rounds
of 3 seconds each.

| Load | Round 1 | Round 2 | Median latency | p99 | Server core | Gateway core |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `POST /` GET | 55,480/s | 55,110/s | 0.9 ms | 1.4 ms | 30 % | 100 % |
| `POST /` SET | 54,615/s | 52,366/s | 0.9 ms | 1.9 ms | 32 % | 100 % |
| `POST /pipeline`, 50 GETs | 20,823 requests/s (1.04 M commands/s) | 21,053 (1.05 M) | 2.3 ms | 3.6 ms | 29 % | 100 % |
| RESP without a gateway, GET (`redis-benchmark`, 50 connections) | 133,156/s | | 0.35 ms | | | |
| RESP without a gateway, SET | 133,215/s | | 0.34 ms | | | |

Resident memory of the gateway: 8.6 MB at start, 11.8 MB after the load. The binary with the
gateway is 2.8 MB (3.3 %) larger in this unstripped profile.

Not measured: the `release` profile, several gateway threads, other CPUs, Windows and macOS, a
real network, TLS, and Azure App Service.
