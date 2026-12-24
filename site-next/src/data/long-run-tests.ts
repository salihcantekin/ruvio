// Long runs of a multi-node cluster, shown on /testing/. One entry per run worth showing; newest first.
// The tool and its plans are in tests/soak/ of the repository; numbers come from each run's status.json
// and check.json.

export type LongRun = {
  date: string;
  title: string;
  environment: string;
  duration: string;
  tested: string[];
  result: string[];
  /** "passed" when every check passed; "mixed" when some failed or were not measured. */
  outcome?: "passed" | "mixed";
};

export const longRuns: LongRun[] = [
  {
    date: "2026-12-22",
    title: "A second twenty-three hours of load and failures",
    environment: "Azure, 3 nodes (4 vCPU, 16 GB, one 1 TB Premium SSD each) and a load machine (8 vCPU)",
    duration: "23 hours of load with 80 faults of twelve kinds; the first 2 and the last 3 hours had none",
    outcome: "mixed",
    tested: [
      "56 million counter, list and register operations in three modes, plus locks, semaphores, transfers and idempotent requests, every one recorded and checked at the end",
      "A background load of six processes over a key space of a million keys",
      "80 faults of twelve kinds: primary, replica and coordinator leader killed, a replica frozen, a whole machine killed or cut off the network, network delay and loss, the coordinator leader partitioned, slots moved between groups, and every data process killed and restarted",
      "19 pass or fail checks; 14 passed, 4 failed and 1 was not measured",
    ],
    result: [
      "Passed: no acknowledged write lost or read stale in the mode that waits for both replicas (23.7 million operations), none lost after the three full restarts, no slot-move anomaly, every fault healed within 7.6 seconds of its end (a slot move within 20), no crash message in any log, memory of the coordinators, descriptors, write-ahead log and Raft log bounded",
      "Writes lost or read stale in the weaker modes (186 lost, 41 stale) all fall inside the windows of a machine cut off the network or a primary killed, as documented for those modes",
      "Failed: four clean service stops by systemd on three machines, two failovers after them and 859 operations with an unknown outcome outside the fault windows. A later look traced the stops to Ubuntu's automatic package update: it restarted the same services on a test machine, and the traffic of this run fits it, but the run kept no system journal to prove it. The stops explain at most 371 of the 859; most of the others came from short disk freezes that a fault of Ruvio made worse. That fault is fixed after 0.5.0, and the fix has not been through a long run yet",
      "Failed: the memory of two of the six data processes kept growing in the last hours; the cause is not known. The first run showed this on three",
      "Environment: 4 disk stalls of the virtual machines (30.6 seconds in all, longest 14.8), no CPU steal, the data disks used at most 22 % of their I/O limit",
      "Not measured: whether every lock is linearizable, the checker was not installed on the load machine. The run did not pass",
    ],
  },
  {
    date: "2026-11-27",
    title: "Twenty-three hours of load and failures",
    environment: "Azure, 3 nodes (4 vCPU, 16 GB, one 1 TB Premium SSD each) and a load machine (8 vCPU)",
    duration: "23 hours of load with 80 faults of twelve kinds; the 3 quiet hours at the end had none",
    outcome: "mixed",
    tested: [
      "55.9 million counter, list and register operations in three modes, plus locks, semaphores, transfers and idempotent requests, every one recorded and checked at the end",
      "A background load of six processes over a key space of a million keys",
      "80 faults: primary, replica and coordinator leader killed, a replica frozen, a whole machine killed or cut off the network, network delay and loss, the coordinator leader partitioned, slots moved between groups, and every data process killed and restarted three times",
      "19 pass or fail checks; 13 passed, 5 failed and 1 was not measured",
    ],
    result: [
      "Passed: no acknowledged write lost or read stale in the mode that waits for both replicas, none lost on the group that syncs every write after the three full restarts, every fault healed within 7.3 seconds of its end (a slot move within 34), no crash, no panic, replica lag under 0.8 seconds, descriptors, threads, write-ahead log and Raft log bounded, free disk never below 94 %",
      "Failed: 17 failovers, five of them with no injected fault (two on a host whose disk stalled, two after a one to two second delay of the coordinator leader's write that no measurement explains); the writes of the weaker modes that were lost or read stale were all around a failover",
      "Failed: the memory of the data nodes kept growing by 9 to 21 MB an hour in the last hours after the faults had ended; the cause is not known",
      "Failed: eight anomalies around one slot move that overlapped a failover; 549 operations with an unknown outcome outside the fault windows, most within a minute of a failover or a disk stall; one slow p99 after a coordinator leader kill",
      "Not measured: whether every lock is linearizable, the checker did not finish on a history this long. The run did not pass",
    ],
  },
  {
    date: "2026-11-13",
    title: "Twelve hours of load and failures",
    environment: "Azure, 3 nodes (4 vCPU, 16 GB, one 128 GB Premium SSD each) and a load machine (8 vCPU)",
    duration: "12 hours: 2 quiet hours, 7.5 hours with a fault every 10 to 15 minutes, 2.5 quiet hours",
    tested: [
      "25.2 million counter, list and register operations in three modes (async replication, writes that wait for both replicas, the official Python client), every one recorded and checked at the end",
      "A background load of 6,000 operations per second over a key space of a million keys, part of them expiring and coming back",
      "34 faults of ten kinds: primary, replica and coordinator leader killed, a replica frozen, a whole machine killed or cut off the network, network delay and packet loss, the coordinator leader cut off from the other coordinators, slots moved between groups, and every data process killed and restarted at once",
      "17 pass or fail checks on correctness, recovery, failovers, latency, throughput, memory, file descriptors, disk and the coordinators' Raft log",
    ],
    result: [
      "No acknowledged write lost, duplicated, invented or out of order and no stale read, in any of the three modes",
      "Every fault recovered: the slowest 9.7 seconds after the fault ended, the median 3 seconds; a slot move took at most 13 seconds",
      "No failover the test did not cause, no crash; after a full restart the group that syncs every write lost nothing",
      "Memory, descriptors, the write-ahead log and the Raft log stayed bounded; free disk never fell below 94 %",
      "All 17 checks passed. Latency followed the cloud disks: when two hosts' disks slowed for the last hours, writes that wait for both replicas went from about 22 to 30 ms at the median",
    ],
  },
  {
    date: "2026-10-26",
    title: "Throughput as shards are added",
    environment: "Azure F16as_v6 (16 cores): servers on 8 cores, load on the other 8",
    duration: "24 minutes, 3 rounds of every row",
    tested: [
      "SET and GET at 1, 4 and 8 shards with a cluster-aware client",
      "A client that does not route: every connection on one port, the server forwards each command",
      "One shard: SET, GET, INCR, LPUSH and LPOP",
    ],
    result: [
      "4 shards: 6.8M SET and 5.4M GET per second, against 1.25M and 1.5M on one shard",
      "One port: 4 shards 0.88M SET / 1.05M GET, 8 shards 1.22M SET per second, up from 0.65M after the forwarding fix",
      "One shard: SET, GET and INCR at 1.09M, LPUSH 0.92M, LPOP 0.86M per second at pipeline 16; the full tables are on the benchmarks page",
    ],
  },
  {
    date: "2026-10-26",
    title: "Memory under a steady load",
    environment: "Azure, 3 nodes (4 vCPU, 16 GB each) and a load machine",
    duration: "2 hours",
    tested: [
      "5.1 million reads and writes on a data set of fixed size, so memory growth cannot come from the data",
      "Faults while the load runs: network delay and packet loss, replicas killed and restarted",
      "Process memory and the server's own count of its data, sampled every 10 seconds",
    ],
    result: [
      "Writes that waited for both replicas: none lost, duplicated or out of order",
      "Every fault recovered, the slowest in 30 seconds",
      "The server's count of its data stayed flat; each process stayed under 17 MB, growing at most 0.6 MB an hour",
    ],
  },
  {
    date: "2026-10-26",
    title: "Failures under load",
    environment: "Azure, 3 nodes (4 vCPU, 16 GB each) and a load machine",
    duration: "3 hours",
    tested: [
      "9.1 million counter, list and register operations, every one recorded and checked at the end",
      "23 faults of seven kinds: primary, replica and coordinator leader killed, a whole machine killed, a replica frozen, a machine cut off the network, network delay and packet loss",
    ],
    result: [
      "Writes that waited for both replicas: none lost, duplicated, invented or out of order",
      "Every fault recovered, the slowest in 33 seconds",
      "Without the replica wait, a failover can lose the last acknowledged writes, as documented for that mode",
    ],
  },
];
