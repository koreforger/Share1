# Cache console and stress tests

The .NET 10 console app at `dotnet/Dcs.MemLib.Sample` uses **Dcs.MemLib for every business lookup**. It supports interactive queries, deterministic test-data generation and automated load testing. The PowerShell wrapper builds/starts its own release Rust service on loopback and always stops that process afterward. Original `data/` fixtures are never changed.

See [the mmap/REST comparison](COMPARISON.md) for current measurements. [BASELINE.md](BASELINE.md) preserves the earlier in-memory JSON implementation as historical context.

## Query a running service

From the repository root, start `cargo run --release` in one terminal. In another:

```powershell
dotnet run --project dotnet/Dcs.MemLib.Sample -c Release -- query --account 10000000001
dotnet run --project dotnet/Dcs.MemLib.Sample -c Release -- query --latitude -26.2041 --longitude 28.0473 --distance 500
dotnet run --project dotnet/Dcs.MemLib.Sample -c Release -- --help
```

Query prints JSON with wealth membership, the payment value, proximity result, generation and freshness diagnostics. No arguments performs the default sample query. The old single-URL invocation still works.

## Reproducible full-size baseline

```powershell
pwsh -File scripts/stress-cache.ps1 `
  -WealthCount 33000000 -PaymentCount 10000 -GeoCount 500000 `
  -Concurrency '1,8,32,64' -BatchSize 10 -Duration 10 -Warmup 3
```

This generates separate streaming JSON input and `workload.json` under `benchmarks/data-sparse-33000000-10000-500000/`. Generation does not retain millions of managed row objects. Wealth and payment keys are spaced by two: hits select existing keys and misses select interleaved gaps, so miss searches traverse the actual key range. Geo points occupy a deterministic latitude/longitude grid. Exact keys include the accuracy flag. Proximity hits are offset from stored points by about 11 metres with a 250-metre search radius; misses are far outside the generated region.

The wrapper reuses matching generated input on subsequent runs, records startup time and executable hashes in `launch.json`, and saves the server logs plus `stress.json` and `stress.csv` in a timestamped result directory. Generated large data directories are ignored by Git. To choose a durable result name, add `-OutputDir benchmarks/results/my-run`. Only use `-NoBuild` after building the solution and release Rust executable yourself.

For a quick test, defaults use one million wealth keys, ten thousand payments and ten thousand geo points. `-Duration` and `-Warmup` are seconds **per concurrency step**. The mixed workload is approximately 60% wealth exists, 20% payment fetch, 10% geo exists and 10% proximity. Default hit probability is 50%. `-Workload wealth|payment|geo|mixed`, `-HitRatio 0|0.5|1`, and `-Distribution uniform|hot` explore different patterns. Hot distribution sends 80% of choices to the first 1,024 keys (or the complete dataset when smaller).

## Fixed offered rate, overload and soak testing

```powershell
# Fixed-rate validation: one offered batch every millisecond, 32 in-flight limit.
pwsh -File scripts/stress-cache.ps1 -Rate 1000 -Concurrency '32' -Duration 15 -Warmup 3

# Deliberate overload: expected to report drops and return failure.
pwsh -File scripts/stress-cache.ps1 -Rate 100000 -Concurrency '1' -Duration 5 -Warmup 0

# Longer soak with full-size data; use a separate load-generator host for capacity claims.
pwsh -File scripts/stress-cache.ps1 -WealthCount 33000000 -GeoCount 500000 `
  -Concurrency '32' -Duration 1800 -Warmup 10
```

Rate is **HTTP batch requests per second**, not lookups per second. At batch size 10, 1,000 requests/s offers 10,000 lookups/s. A zero rate selects closed-loop saturation: each worker waits for its prior response. A positive rate schedules arrivals independently of responses, admits only available concurrency slots, and records rejected arrivals as drops. There is no unbounded queue or retained task per completed request. Scheduling delays are included in a separate scheduled-latency histogram; late arrivals after the scheduling window are dropped rather than burst-replayed.

Closed-loop throughput tests self-throttle during server stalls and do not establish a fixed-arrival latency SLA. In fixed-rate mode, report **both drops and scheduled latency**; percentiles only describe admitted requests. Windows timer scheduling and load-generator CPU limit how precisely very high rates can be offered. No latency-correction formula is substituted for observed measurements.

## Testing an already-running service

Start the Rust service with the generated input directory, then run:

```powershell
dotnet run --project dotnet/Dcs.MemLib.Sample -c Release -- stress `
  --url http://127.0.0.1:7196/ `
  --manifest benchmarks/data-sparse-33000000-10000-500000/workload.json `
  --concurrency 1,8,32 --batch-size 10 --duration 30 --warmup 5 `
  --workload mixed --distribution uniform --hit-ratio 0.5 `
  --output benchmarks/results/manual.json
```

Omit `--manifest` only when the service uses the original bundled sample fixtures. Counts and a correctness preflight must match before measurement; every loaded response is also checked under stress. Payment fetches compare all fields, not just non-null status. A manifest is an oracle for these generated datasets, not an adapter for arbitrary production data.

Additional direct CLI options: `--rate`, `--seed`, `--timeout`, `--server-pid` (local server process metrics), and `--max-p99-ms` (gate on scheduled P99). Seeded request sequences are reproducible per worker; wall-clock scheduling and request counts are not deterministic across runs. Ctrl+C stops scheduling, cancels pending calls and saves completed measurement phases when cancellation occurs after preflight.

## Metrics and pass/fail rules

- Warmup is excluded; all in-flight requests are drained at phase end and included in elapsed throughput time.
- Separate counts for offered/admitted/successful/failed/canceled requests, mismatched operations, hits, misses and dropped arrivals.
- Report validated operations per second separately from batch requests per second. Failed requests are never treated as misses.
- Request latency includes batch construction, HTTP, decoding and correctness validation. It is **not** individual binary-search latency. P50/P95/P99 use fixed-memory logarithmic histograms with approximately 1% bucket bounds. Both failures and successes have latency samples.
- Client CPU time, managed allocation/GC counts and sampled working-set peaks are recorded. Optional local server CPU/working set are sampled every 250 ms. A CPU core equivalent of 1 means one logical core's CPU time per elapsed second; working-set samples can miss transient peaks.
- The report records OS, runtime, process architecture, logical processor count, dataset counts, options and observed generations. The wrapper adds service/client/library SHA-256 hashes and total source bytes.
- Any transport/protocol failure, correctness mismatch, cancellation, drop, zero completed requests, or exceeded optional P99 limit fails the phase. Exit codes: 0 pass, 1 setup/usage failure, 2 failed stress run, 130 cancellation. The wrapper exits nonzero when the console fails. Failed warmup/setup aborts before measurement rather than reporting a passing baseline.

Build and verify:

```powershell
dotnet build dotnet/Dcs.Cache.sln -c Release
dotnet run --project dotnet/Dcs.MemLib.Tests -c Release
pwsh -File scripts/test-dotnet.ps1
```

Harness tests check histogram math, CLI bounds, generator/oracle agreement, non-overwrite behavior, incorrect-result detection, open-loop drops/draining and cancellation. Library tests additionally verify transport/protocol failures and live service parity.

## Scope of the baseline

Current runs compare JSON REST, binary REST and C# mmap over the same immutable sorted/KD files. The full-size workload uses synthetic file input; real SQL extraction, replication/failover and TLS have separate smaller integration tests. A co-located generator does not establish network or production capacity. Repeat with production data, separate generators, agreed latency/resource limits, cold/page-pressure scenarios and a prolonged soak.

## Transport and refresh matrices

```powershell
pwsh -File scripts/compare-transports.ps1
pwsh -File scripts/stress-cache.ps1 -NoBuild -Transport mmap -WealthCount 33000000 -GeoCount 500000 -Concurrency 16 -Duration 60 -Warmup 3 -ReloadEvery 10
pwsh -File scripts/stress-cache.ps1 -NoBuild -Transport rest -Protocol binary -WealthCount 33000000 -GeoCount 500000 -Concurrency 16 -Duration 60 -Warmup 3 -ReloadEvery 10
```

Use `-Transport rest|mmap|auto`, `-Protocol json|binary`, `-Style batch|direct` (direct is wealth-only). Every mmap measurement must have ActualHttpLookupRequests=0; control-plane status/reload requests are distinct. Primitive allocation checks exclude setup. The wrapper records startup separately and reuses immutable snapshots; use RefreshBeforeTest to force a source rebuild. Raw CLI also accepts `--negative-cache true` for repeated-miss experiments.

Resource timelines sample working set, private commit, managed heap/allocation, CPU and host available memory every250ms. Peaks are retained while long timelines decimate to bounded size. Mapped working sets overlap physical file-backed pages: never add server and client working sets as unique RAM. Cumulative allocated bytes are allocation traffic, not retained memory. Compare private start/end, transient refresh peaks and free host RAM; the pressure label is a simple available-memory heuristic, not a full paging/commit diagnosis.
