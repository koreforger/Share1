# Mmap, REST and memory measurements

Measured on Windows x64, 20 logical CPUs, .NET 10.0.4, approximately 32 GiB RAM. Client and server share the machine. Synthetic sparse data: 33,000,000 wealth keys, 10,000 payment values and 500,000 geo points. Half hits/half misses. Mixed batches contain ten operations (about 60% wealth, 20% payment, 10% exact geo, 10% proximity). Negative caching is disabled to measure the transports.

Latest matrix: [comparison-20261201-095111](results/comparison-20261201-095111/comparison.json); measured 2026-12-01T07:52:53.9908802+00:00. Each concurrency step has 2s warmup and 5s measurement. The earlier [8-second repeat](results/comparison-20261201-010606/comparison.json) shows expected run-to-run variation. Exact executable/library hashes and startup measurements are in each launch.json. Final control-plane activation reporting was corrected after the matrix; normal lookup implementations are unchanged.

## Throughput and latency

| Transport | Best validated ops/s | Concurrency at best | P99 per ten-operation batch at best |
|---|---:|---:|---:|
| rest-json | 724,499 | 16 | 1.0487 ms |
| rest-binary | 764,348 | 16 | 1.1700 ms |
| mmap | 10,072,092 | 16 | 0.0298 ms |

| Concurrent workers | JSON REST ops/s | Binary REST ops/s | Mmap mixed batch ops/s |
|---:|---:|---:|---:|
| 1 | 96,401 | 155,629 | 1,579,610 |
| 2 | 185,254 | 289,256 | 3,075,565 |
| 4 | 324,432 | 472,691 | 5,846,089 |
| 8 | 508,399 | 724,305 | 8,922,136 |
| 16 | 724,499 | 764,348 | 10,072,092 |
| 32 | 691,370 | 755,524 | 9,911,727 |
| 64 | 587,504 | 745,318 | 8,342,213 |

Mmap's best mixed-batch throughput is 13.2× binary REST's best on this host. All measured operations are checked against the oracle; every phase passed with zero errors/mismatches. Mmap phases made zero lookup HTTP requests (status/reload control traffic is separate). The primitive Exists check allocated zero managed bytes across 100,000 calls, including mapping-handle acquisition.

Individual synchronous wealth calls peaked at 2,831,709 ops/s with 2 workers and stopped scaling well after that. This is a distinct wealth-only workload: each call acquires/releases a protected mapping handle, whereas a mixed batch pins once for ten operations. It is evidence of shared handle-lock contention at high concurrency, not a reason to claim unlimited local scaling. Prefer batching for concurrent workloads. REST also reaches a CPU/serialization plateau; more workers eventually increase tail latency without improving capacity.

These are application-level throughput and batch-latency measurements, including request construction, decoding and result validation. They are not nanosecond intrinsic binary-search timings. Startup hashes/validates all files and warms pages, so this is warm mmap, not a cold-disk or paging benchmark. REST over loopback shares CPU with its client; results do not measure network/HTTP-proxy/TLS capacity or multi-host horizontal scaling.

## Memory

| Mode | Peak client private commit | Peak server private commit | Peak client working set | Peak server working set |
|---|---:|---:|---:|---:|
| rest-json | 48.3 MiB | 12.1 MiB | 82.6 MiB | 291.8 MiB |
| rest-binary | 47.7 MiB | 10.9 MiB | 79.8 MiB | 291.0 MiB |
| mmap | 42.9 MiB | 3.1 MiB | 347.9 MiB | 283.7 MiB |
| mmap refresh | 39.6 MiB | 261.6 MiB | 603.6 MiB | 693.1 MiB |
| REST binary refresh | 37.3 MiB | 392.2 MiB | 68.6 MiB | 667.5 MiB |

Active mapped payload including headers is 275.1 MiB. File-backed pages can appear in both server and client working sets while sharing physical RAM: **do not add the two working sets as unique RAM**. Sharing applies when clients map the same files; separate per-client copies do not guarantee sharing. Private commit measures process allocation; working set measures currently resident pages; virtual address size is neither. At least 7.2 GiB of host physical memory remained available across these runs; no run triggered the harness's below-10%-available pressure indicator. SQL Docker memory is separate (3 GiB container limit, 2 GiB SQL target).

## Refresh under load

| Mode | Duration | Validated operations | Completed reloads | Reload failures | P99 batch | Server private start → end |
|---|---:|---:|---:|---:|---:|---:|
| mmap refresh | 60s | 667,337,870 | 4 | 0 | 0.0301 ms | 3.08 → 3.12 MiB |
| REST binary refresh | 60s | 49,554,850 | 4 | 0 | 1.1243 ms | 7.09 → 7.56 MiB |

Raw refresh evidence: [mmap](results/refresh-mmap-33m/stress.json), [binary REST](results/refresh-rest-33m/stress.json). Timelines sample every250ms and retain private start/end and transient peaks. Source parsing/sorting allocates a temporary Int64 vector; old/new mappings coexist during validation and reader draining. Server private commit returning near baseline after refresh is consistent with releasing those build allocations. A high working-set peak during a swap is expected and does not by itself show a leak.

The typed stress harness intentionally allocates operation/batch/result objects: cumulative allocated bytes can reach hundreds of gigabytes per minute even with only tens of MiB retained. That is allocation/GC traffic, not retained RAM. The primitive mmap Exists path is allocation-free; use it or batch APIs according to workload rather than interpreting benchmark-generator churn as a server leak.

## Should memory be a concern?

There is no immediate memory-pressure or retained-server-growth signal at this dataset size on this machine. Budget for active/fallback/build files and temporary source vectors, especially when refresh overlaps existing readers. Each extra 300,000 wealth keys adds about 2.29 MiB to one mapped generation per week (about 119 MiB/year); rebuild vector capacities grow in steps and retained disk generations multiply storage. Configure admission limits and monitor private commit, available RAM, refresh duration and stale-generation age.

A 60-second refresh test cannot establish absence of a slow leak or safety under paging. Before production, run a multi-hour soak on target hardware with production data, real SQL extraction, multiple clients, refresh/failover, constrained memory and agreed P99 limits. Measure cold faults/paging and system commit separately; the available-memory heuristic is not a complete OS pressure diagnosis. Full-size sources here are files; SQL integration/failover tests use a small real SQL dataset.

## Fixed offered rate

[Real binary REST open-loop evidence](results/open-loop-rest-33m/stress.json): 10,000 batches/sec offered for 10s with 16 workers; 100,000 offered, 0 dropped, 0 failed, 0 mismatches. Achieved 99,998 validated operations/sec; scheduled P99 0.2221ms. This is a below-capacity fixed-rate check, not an overload-capacity claim.
