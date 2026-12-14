# Negative-cache pressure harness

Run from the repository root with PowerShell5.1, Rust and .NET10 installed:

```powershell
powershell.exe -NoProfile -File scripts\test-negative-pressure.ps1 -Clients 4 -Concurrency 4 -Capacity 100000 -Duration 125
powershell.exe -NoProfile -File scripts\test-negative-pressure.ps1 -Clients 4 -Concurrency 4 -Capacity 100000 -Duration 125 -Rate 500
```

Each run requires a fresh output directory. It starts its own debug Rust process, isolated snapshot/source directory and independent C# client processes. It refuses an occupied port; default17250. It does not attach to or stop an existing server. Generated bearer credentials stay in child environment variables and are not written to reports. Ctrl+C cancels the run and cleans up only its owned process tree.

Clients fill100k wealth negatives each, plus an unchanged payments control cache. Three distinct probe keys become present in wealth generations2/3/4 at roughly20/60/100 seconds. The oracle checks answers against the published dataset generation. Test-only HTTP handlers hold old negative replies and catalogue replies across each publication, then release them into the real SDK; all required injections must occur. The unchanged control must retain its generation and entries. Errors, mismatches and unknown technical statuses never count as successful absence.

`Rate=0` is closed-loop saturation. Positive `Rate` is **batches per second per client**, with64 operations/batch. It is not individual requests/second for the whole run. Fixed offered load has a bounded queue of four times each client's concurrency; scheduled latency includes queue time. Arrivals rejected at capacity are counted as dropped rather than queued without limit. A run with dropped arrivals fails no-drop admission acceptance even when completed answers are correct. Above-capacity safety must be assessed separately from a throughput/latency SLO.

Evidence includes `run.json`, ownership/progress files, publications, per-client bounded timelines/resource samples, `result.json` and `cleanup.json`. Inspect zero errors/mismatches, required publications/delayed replies, final probe visibility, unchanged controls, queue drops and process memory. A false/interrupted result remains failed; successful cleanup does not make the workload pass. Progress is written while running so an interrupted run is inspectable.

The December1 development queued fixed-rate run validated16m operations with zero errors/mismatches/drops and24 forced old replies. Earlier zero-queue admission failures and an intentional overload run are retained under `benchmarks/results/negative-pressure-*`; see WORK_LOG.md. These are125-second development checks, not24/72-hour stability evidence or approved production capacity. NC-04/TEST-01/02 remain open.

## Intentional overload and recovery

Pass `-ExpectOverload -Rate 50000` to test above-capacity admission separately from the no-drop capacity case. It requires positive rate and actual dropped arrivals, while still requiring zero errors/mismatches, all publications/delayed replies, bounded stored-entry budgets and successful recovery. Each client drains its bounded arrival queue, then executes100 low-rate validation batches; RecoveryPassed must be true. This flag does not silently tolerate incorrect results or failed requests. Reports preserve TotalDropped, SafetyPassed and RecoveryPassed independently.

Use `-ServerExecutable <verified-candidate>` with `-NoBuild` to exercise an isolated release without relinking another running executable. Build the harness first. Current local evidence includes two clients with100000 negatives each, three invalidations within two minutes, below-capacity100 and overload50000 batches/second/client. Local pressure success does not close the deferred soak or deployed resource-budget gates.
