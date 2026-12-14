# Standalone cache baseline — 30 November 2026

These are observed development-machine results, not production performance guarantees. All business requests went through the C# library into the release Rust service over loopback HTTP. Both processes ran on the same 20-logical-processor Windows x64 machine; the client used .NET 8.0.34.

## Full-size mixed workload

Input: **33,000,000 Wealth Client keys, 10,000 payment values, 500,000 geo points**. Account keys are spaced by two, allowing random hits and interleaved in-range misses. Mixed traffic: approximately 60% wealth existence, 20% payment fetch, 10% geo exact existence, 10% proximity; 50% expected hits; 10 operations per request. Each concurrency step had 3 seconds of warmup and 10 seconds of measurement.

| Concurrent callers | Batch requests/s | Validated lookups/s | P99 batch latency | Failures / incorrect results |
|---:|---:|---:|---:|---:|
| 1 | 5,956 | 59,565 | 0.544 ms | 0 / 0 |
| 8 | 44,135 | 441,354 | 0.778 ms | 0 / 0 |
| 32 | 72,545 | 725,454 | 2.168 ms | 0 / 0 |
| 64 | 64,029 | 640,289 | 3.531 ms | 0 / 0 |

Across the four measured steps, **18,667,540 lookup results were validated**. Payment checks included every returned value field. Highest observed throughput was at 32 callers; increasing to 64 reduced throughput and increased tail latency. The server sampled working set peaked at about 337 MiB across these phases. At 32 callers, server CPU time averaged about 6.82 logical-core equivalents and the generator about 5.53; colocated CPU and memory contention affect these results.

Evidence: [full JSON](results/baseline-33m-sparse-mixed/stress.json), [CSV](results/baseline-33m-sparse-mixed/stress.csv), [startup and executable fingerprint](results/baseline-33m-sparse-mixed/launch.json).

Reproduce:

```powershell
pwsh -File scripts/stress-cache.ps1 -WealthCount 33000000 -PaymentCount 10000 -GeoCount 500000 `
  -Concurrency '1,8,32,64' -BatchSize 10 -Duration 10 -Warmup 3
```

## Offered-rate and overload checks

The fixed-rate check offered **1,000 batches/s**, with 32 in-flight slots, against the same full-size data. All 5,000 offered requests / 50,000 operations completed correctly with no drops. See [fixed-rate report](results/fixed-rate-33m/stress.json) and [console query output](results/fixed-rate-33m/query.json).

The deliberate-overload check offered **100,000 batches/s** with only one in-flight slot for three seconds. It admitted 11,415 requests and rejected 288,585 of 300,000 offered arrivals: a **96.195% admission failure rate**. Admitted requests had no transport or correctness failures, but the run correctly returned failure because arrivals were dropped. Its sub-millisecond admitted-request P99 does not describe the rejected traffic. See [overload report](results/overload-33m/stress.json).

An earlier contiguous-key run and a small smoke run are retained under `results/`; the sparse-key table above is the primary throughput baseline. Result files capture their own options and binary fingerprints where available. Subsequent harness changes added metric fields and tightened open-loop timing; the closed-loop dispatch/workload in the table is unchanged.

## Verification and limits

The solution builds with zero warnings/errors. Eighteen console/library tests pass, including live Rust integration, histogram math, generator/oracle agreement, incorrect-answer detection, overload accounting, cancellation and fixed-rate duration accounting.

No numerical SLA was supplied, so passing means correct results and no failed/dropped traffic, not approval of a production latency target. Only a short warm workload was measured. This is JSON HTTP with in-memory indexes and synthetic data; SQL, mmap, replication, failover, cold-cache behavior, sustained refresh and production network/TLS remain outside these results. Use the [benchmark guide](README.md) for longer tests and target-environment acceptance.
