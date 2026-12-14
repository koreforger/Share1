# Qualification profiles and remaining deployment evidence

Run the finite extended local profile from source with Windows PowerShell5.1:

```powershell
powershell.exe -NoProfile -File scripts\verify-local.ps1 -IncludeQualification
```

It implies SQL integration and retains one unchanged-source input fingerprint, per-step logs, fixture results and a tested ZIP. It includes ordinary generation/Rust/Vue/.NET8/10/native/SQL/NGINX/package gates, documentation field/link/JSON coverage, multiprocess mmap lifecycle, an owned-process memory limit, isolated backup/restore, full-volume SQL and below/above-capacity negative caching. A failure, interruption or missing required step is not a pass. Source changes require a new full run. Hosted CI and production deployment are not performed by this command.

## Individually repeatable tests

| Test | Command / evidence |
| --- | --- |
| Deterministic parser/snapshot boundaries | cargo test --locked --all-targets;20k seeded binary mutations, every short envelope/file truncation, rehashed invalid headers, empty/single/boundary sorted search versus an independent oracle |
| Replication faults | cargo test --locked --test replication; corrupt/truncated/header/denied/stalled peers, next-peer recovery,20 cancellations with no staging orphan, successful retry |
| Windows mmap lifecycle | scripts/test-mmap-lifecycle.ps1 -ServerExecutable PATH -Framework net8.0 (and net10.0); four independent readers,20 swaps, pinned leases, reader crash, owner disposal, locked cleanup and reclamation |
| Bounded process commit | scripts/test-resource-pressure.ps1 -ServerExecutable PATH;32MiB Job Object applies only to its owned child, failed allocation preserves last-good, abrupt restart resumes the same acknowledged intent |
| SQL fencing and activation faults | scripts/test-sql-migrations.ps1; restricted login,96 concurrent stale writer attempts plus current-writer create/reset retries, captured/newer intents, post-commit manifest failure and withheld publication response reconciliation |
| SQL restore | scripts/test-sql-restore.ps1; actual checksum backup/restore/DBCC, rewind refusal, preserved checkpoint, acknowledged post-backup gap, missing-checkpoint limitation and explicit new identity/fresh root |
| SQL volume | scripts/test-sql-volume.ps1;33m wealth/500k geo/10k payment rows, observed snapshot transaction,300k concurrent growth, old coherent snapshot and next-extraction visibility, SQL CPU/I/O/version store/process memory and post-drain samples |
| Negative cache | scripts/test-negative-pressure.ps1 -Clients 2 -Concurrency 4 -Capacity 100000 -Duration 125 -Rate 100; repeat with -Rate 50000 -ExpectOverload. Zero incorrect answers/errors, required delayed old replies/publications, bounded queue/entries, explicit drops and100 recovery batches/client |
| Monitor | scripts/test-monitor.ps1 and scripts/test-monitor-faults.ps1; memory/latency/build/disk/commit persistence, recovery/unknown handling, failed sibling visibility, bounded/redacted output and owned live outage; actual64MiB fixture allocation/disk files with nine end-to-end alert/recovery rules |

The scripts require their documented local toolchains and the owned development SQL container. ServerExecutable must be an isolated candidate; do not relink a running executable. Test processes clear ambient DCS settings and use separate roots/credentials/ports. SQL fixtures create/drop only UUID-owned databases/logins/backups; the shared development database is not a migration target. Production data is never copied into these fixtures.

## Interpretation of memory and load evidence

Retain server/client private commit and working sets separately. Mmap working sets can contain shared file pages and must not be added as unique physical memory. Source-build and negative-entry byte budgets are allocation estimates, not OS RAM ceilings. The Job Object test proves bounded failure/recovery of an individual process; it does not prove whole-host low-commit behavior. SQL active-request CPU counters are cumulative per request; do not sum repeated samples. SQL-reported process memory may differ from host/container accounting.

Below-capacity acceptance requires zero dropped arrivals. Intentional overload acceptance requires actual bounded queue drops, correct completed answers, bounded stored resources and post-drain recovery; it does not meet a no-drop production SLO. Three rapid invalidations and a finite run cannot prove a multi-hour leak is absent. Compare equivalent post-warmup/post-drain windows, not only sampled peaks. Long-duration soaks remain deferred by the owner.

## Inputs still needed for deployed acceptance

| Roadmap scope | Required external input or execution |
| --- | --- |
| PLAN-02 | Approved offered workload/concurrency, latency percentiles, visibility/failover/recovery targets, RAM/commit/disk budgets, topology and supported framework versions |
| HOST-02/c, TEST-10 | Elevated disposable Windows host and selected dedicated service/monitor identities; actual SCM install/update/rollback/recovery, ACL/secret access and rotations. Current workspace session is not elevated |
| OPS-04, SQL-01/c | Approved monitor/SQL authentication identities, production certificate trust, enabled event-log/collector delivery and deployed migration/restore rehearsal |
| TEST-05, TEST-08 | Disposable fault host/volume for the remaining write/flush/power-loss/lost-leader-disk, disk-full/slow-disk, cold paging and whole-host commit scenarios. Local commit/manifest/replication failures are covered; these remaining physical cases are not inferred |
| TEST-11, TEST-14 | Selected independent nodes/generators/network/DNS/certificates, proxy rollout/canary/rollback and the actual production alert destination/response drill |
| TEST-01/02 and NC-04 soak portion | Owner reopens the explicitly deferred24/72-hour runs on a frozen candidate with approved budgets |
| TEST-15 | Only applicable if Linux becomes a supported runtime target. Current service/SDK deployment qualification is Windows; the Linux NGINX test container does not qualify a Linux service |

These are inspectable remaining gates, not missing GUID/string/concurrency/retention implementation. ROADMAP.md in the source checkout remains the checklist of record. [Installation](INSTALLATION.md), [runbooks](RUNBOOKS.md) and [release evidence](RELEASE.md) describe the actual deployment/recovery procedures and their limits. ProductionQualified stays false until the applicable external gates have evidence.
