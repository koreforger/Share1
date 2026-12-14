# Monitoring with Windows PowerShell 5.1

This is the first production-readiness increment (OPS-01/OPS-02). It is read-only: it does not restart nodes, delete snapshots, reload datasets or change SQL. Metrics/alerts added by later roadmap items will extend this guide. Defaults are starting points, **not approved production SLOs**.

## Run locally

Use Windows PowerShell (`powershell.exe`), not a requirement for PowerShell7. For an interactive development server:

```powershell
powershell.exe -NoProfile -File scripts\monitor-cache.ps1 -Endpoint http://127.0.0.1:7196/ -ProcessId 1234 -SnapshotRoot C:\DcsCache\Snapshots -OutputDirectory C:\DcsCache\Monitor -PolicyFile scripts\monitor-policy.example.json
```

Replace1234 with the actual service process ID. For an installed service, use `-ServiceName DcsCache` instead of `-ProcessId`; this resolves the current service PID on each sample. PID plus process start time identifies a process, so CPU/growth baselines reset when a PID is reused. A fixed ProcessId intentionally alerts when that process disappears; use ServiceName to follow SCM restarts. Actual SCM installation/identity testing is still TEST-10, not implied by monitor unit tests.

Run one monitor per node, directly against that node. Do not calculate node counter rates through a load balancer that alternates nodes. Monitor the proxy endpoint separately for availability. Local host counters describe the **monitor host**, and local process counters describe the configured PID, not a remote server. To measure a remote machine's memory, run a monitor on that machine; the tool never pretends local RAM is remote RAM.

Default interval5s. `-IntervalSeconds` accepts0.1..3600; intervals below1s are for tests and add noticeable API/CIM overhead. No overlapping sampling tasks are queued if sampling takes longer than the interval. Each HTTP request has one absolute `-RequestTimeoutSeconds` budget (default3, range1..30), including trickling body reads. Responses are bounded; redirects and invalid certificates are not bypassed.

`-MaxSamples 12` runs a finite check. Zero (default) runs until stopped. Exit0 means a finite run ended without active alerts; exit2 means active sustained alerts; exit1 means setup/logging/internal failure. This is not production certification. Interrupted/forcibly terminated monitors cannot guarantee a final summary or exit code.

The output directory is exclusively locked for one monitor. Use different directories for different nodes or configurations. Nothing reads or deletes files outside the exact owned log filenames for rotation.

## Credentials and permissions

The monitor reads `/health/cache`, `/v1/catalogue` and `/metrics`. Use an approved Reader identity scoped to the datasets being monitored. It does not need the privileged resource API: process counters come from Windows. The monitor account must be permitted to read the chosen process, CIM counters and snapshot metadata. Missing permission/data is recorded as unavailable, with coverage flags, rather than silently turned into a healthy zero.

Credentials can come from `DCS_MONITOR_TOKEN` or `-TokenFile` containing a Windows DPAPI-encrypted SecureString. A TokenFile takes precedence. Do not pass a plaintext token on the command line. To create a protected token file interactively under the identity that will run the monitor:

```powershell
Read-Host 'Reader token' -AsSecureString | ConvertFrom-SecureString | Set-Content -LiteralPath C:\DcsCache\Secrets\monitor-token.dpapi
```

Provision the directory and restrictive ACLs first. DPAPI user protection requires the same user/machine context; it is not a portable plaintext secret. Do not assume a developer's token file can be decrypted by a service/task account. Keep tokens out of policy/probe files. No exception messages, request/response bodies, environment dumps or credentials enter monitor logs. Use HTTPS with normal chain/name validation across machines.

## What is measured

| Metric | Meaning |
|---|---|
| PrivateBytes | Process private commit; a better retained-allocation signal than working set alone |
| WorkingSetBytes | Resident process pages, including shared mapped pages; never sum client/server sets as unique RAM |
| PrivateGrowthBytesPerMinute | Endpoint slope across the retained observation window; unknown until the minimum window has elapsed |
| CpuCorePercent / CpuHostPercent | CPU-time delta relative to wall time;100 core-percent is one logical core; host-percent divides by logical CPU count |
| Handles / Threads | Local process counts for leak/resource trend inspection |
| AvailablePhysicalBytes / CommitFraction | Local host physical headroom and system committed-bytes/commit-limit ratio |
| PagesInputPerSecond | Host paging activity; not itself proof that the cache is causing paging |
| HealthLatencyMs | Successful health request round trip; **not business request P99** |
| LookupLatencyMs | Optional synthetic lookup round trip; not a histogram of real application traffic |
| LookupOperationsPerSecond | Delta of the node's lookup counter, with resets excluded; unknown until two usable samples |
| SnapshotAgeSeconds | Creation age, not proof that the source/SQL authority is current |
| MetadataUnverified | Missing/unverified authority metadata or verification age over configured maximum |
| ObservedLagSeconds | How long this monitor has observed a dataset behind committed head; not historical replication time before monitor startup |
| DiskFreeBytes | Free bytes on the volume holding SnapshotRoot |
| UnreferencedSnapshotBytes | Snapshot files absent from active/previous/fallback manifests; can include legitimate grace-period files |
| OldestPartialAgeSeconds | Age of a leftover/in-progress partial; investigate persistent old partials |

Disk sampling reads manifests with delete-sharing enabled so it does not block atomic manifest replacement. It never opens account/value payloads and does not decide which file is safe to delete. A retained-file alert may mean normal grace periods, orphans or held mappings; it is not a diagnosis that all such bytes are leaked.

For an optional real lookup probe, pass `-LookupProbeFile` containing a bounded JSON batch, for example:

```json
{"operations":[{"operation":"wealth_clients_exists","account_number":12345}]}
```

Choose a designated synthetic/non-sensitive key. Its existence is irrelevant to probe success: Found and NotFound are valid; technical statuses fail the probe. The tool logs only timing/failure, never the key or returned values. It does not assert business correctness or bypass negative-cache tests. Probe traffic affects lookup counters.

The monitor consumes the Rust lookup histogram and can alert on its interval P99 bucket upper bound. SDK negative-cache metrics are available separately through the opt-in Dcs.MemLib .NET meter; this script does not attach a .NET collector. See [telemetry definitions and limits](TELEMETRY.md). No monitor run replaces soak testing.

## Thresholds, persistence and recovery

Copy `scripts/monitor-policy.example.json` and tune it for the node/workload. Unknown keys and unsafe numeric bounds are rejected. Zero disables a numeric threshold; boolean availability checks remain active. `MinLookupOperationsPerSecond` defaults0 because idle services are legitimate. Only enable it where a known offered workload should be present.

`RaiseAfterSamples=3` requires three consecutive breached samples. Recovery requires `ClearAfterSamples=3` consecutive healthy readings. `ClearRatio=0.9` adds hysteresis: a high threshold at1GiB recovers below0.9GiB; a low threshold at1GiB recovers above1/0.9GiB. Unknown readings never clear an active alert. Alerts emit once on transition, not every sample; recovery emits once. State is per monitor run, not reconstructed from prior-run alerts. Run IDs and startup events distinguish restarts.

Default private limit1GiB, growth64MiB/minute, available RAM1GiB, commit fraction0.9, health1,000ms and synthetic lookup100ms are illustrative. Long refreshes may legitimately require different limits/persistence. Growth defaults to a300-second window with60-second minimum; window storage caps at3,600 readings. Incident history caps at120 readings and1MiB serialized data. These are logical payload limits, not an exact CLR heap ceiling.

Use `DatasetMaxAgeSeconds`, e.g. `{"1":600,"2":7200}`, for per-dataset snapshot-age thresholds. Authority age defaults30s, observed lag60s, disk free2GiB, unreferenced snapshots1GiB and partial age300s. Normal refresh peaks are not by themselves leaks. Compare private memory after warmup/drain, source/generation age, GC/allocation data and host pressure over time.

## Logs and incident evidence

- `samples.jsonl`: allow-listed sample/coverage fields, run ID, datasets, active alert IDs.
- `samples.csv`: concise counters suitable for plotting; blanks are unknown, not zero.
- `events.jsonl`: monitor startup, process identity change, alert and recovery transitions.
- `incidents.jsonl`: policy/events plus bounded recent samples on alert. `Truncated=true` means a configured record budget shortened the incident; inspect surrounding logs.

`LogMaxBytes` defaults10MiB **per file**, with `LogBackups=5`. Each stream keeps the active file plus `.1`–`.5`, so size across all streams is larger than10MiB. Rotation retains whole records and CSV headers. Keep output on an appropriately secured volume. The monitor fails rather than silently dropping output if logging is impossible. Configure an external supervisor to detect exit1/no recent samples; a dead monitor cannot alert on itself.

Task Scheduler registration and optional Windows Application event-log delivery are available through the scripts below. Email/webhook delivery and automatic remediation are not implemented. Stdout events and rotated files can be consumed by your existing collector. Do not feed alert text into a command evaluator.

## Scheduling and event-log delivery

Run under Windows PowerShell 5.1. Choose a monitoring identity with read access to the service process, snapshot metadata and protected token/policy files, plus write access to its output directory. The default task identity is LocalService. For a dedicated account, obtain a PSCredential locally and pass `-Credential`; never paste a password into chat or put it in script arguments. A DPAPI token file must be encrypted by the same Windows identity that will run the monitor. A token encrypted by your interactive user cannot simply be handed to LocalService.

```powershell
powershell.exe -NoProfile -File scripts\register-monitor-task.ps1 -TaskName DcsCacheMonitor -Endpoint https://cache.example/ -ServiceName DcsCache -SnapshotRoot C:\DcsCache\snapshots -TokenFile C:\DcsCache\secrets\monitor.dpapi -PolicyFile C:\DcsCache\monitor-policy.json -OutputDirectory C:\DcsCache\logs\monitor -StartNow
Get-ScheduledTask -TaskPath '\' -TaskName DcsCacheMonitor
Get-ScheduledTaskInfo -TaskPath '\' -TaskName DcsCacheMonitor
powershell.exe -NoProfile -File scripts\remove-monitor-task.ps1 -TaskName DcsCacheMonitor
```

Provision paths, ACLs and the identity's DPAPI token before registration. The installer supports `-WhatIf`; it registers only in the root task folder and refuses to overwrite a task without its ownership marker. Removal stops/removes only that owned task and retains logs/credentials. Tasks run indefinitely, ignore overlapping starts, and restart at most three times one minute apart after failure. An external supervisor must still detect exhausted restart attempts or missing recent samples.

`-InteractiveCurrentUser` is a development option: it runs only while that user is logged on. It is not an unattended production identity. `scripts/test-monitor-task.ps1` verifies a real three-sample scheduled run with DPAPI credentials and paths containing spaces, then removes its own task and service fixture. Its test policy disables host load thresholds; it still checks actual process and service coverage. Production identity/ACL qualification remains TEST-10/OPS-04.

For Application events, provision `-EventLogSource DcsCacheMonitor` with `-CreateEventLogSource` under an authorized administrator, or use an existing source in the allowed DcsCacheMonitor namespace. Pass that source when scheduling/running the monitor. Alert/recovery event IDs are 4001/4002. Event delivery failures are recorded locally and make a finite run fail. Enabled event-log delivery and production collector routing remain unqualified; local file/stdout delivery is tested.

## Verification and roadmap

The monitor reads detailed `/health/cache` diagnostics even when `/health/ready` returns503. Each dataset sample retains `Availability`, `Enabled`, nullable `SnapshotAgeSeconds`/`SourceAgeSeconds` and nullable `Unavailable`. Missing ages remain null. `dataset_unavailable_<id>` alerts independently of whole-node readiness, including missing optional caches; an intentionally disabled dataset is not an availability breach. Unknown availability never clears an active alarm. An unknown/disabled age also cannot falsely clear an existing age alarm; inspect the configuration change before acknowledging that alarm externally. `NodeDegraded` and `UnavailableDatasetCount` are recorded in JSON samples. These diagnostics do not establish current SQL authority when catalogue verification is unavailable.

```powershell
powershell.exe -NoProfile -File scripts\test-monitor.ps1
powershell.exe -NoProfile -File scripts\test-monitor.ps1 -SkipLive
```

The live test creates its own tiny file-mode node on17241, uses a separate trickling-response fixture on17242, then stops only those owned processes/jobs. It retains evidence under `.local/monitor-test-<id>/result.json`. Tests cover hysteresis, recovery/unknown readings, dataset-specific thresholds, bounded rotation/incidents, PID-reuse rate reset, real counters,401 handling, one overall HTTP timeout, live probe/redaction and subsequent outage detection. They do not prove multi-hour stability or real service-account/SCM behavior.

In a source checkout, read ROADMAP.md and WORK_LOG.md to resume; release archives carry deployment guides and their own bundle manifest rather than mutable development logs. Progress can also be inspected with `powershell.exe -NoProfile -File scripts\roadmap-status.ps1 -AsJson`.

## Long-running build detection

`MaxBuildDurationSeconds` defaults900 seconds (illustrative); zero disables this threshold. The service exposes `build.admission.oldest_active_build_ms` from the monotonic lifetime of actual admitted work, including blocking work whose async caller was cancelled. The monitor records OldestActiveBuildSeconds in JSON/CSV and raises build_stuck with the same persistence/hysteresis as other rules. An idle node reports zero. Missing/invalid/old-server readings remain unknown and cannot clear an existing alert.

Per-dataset failed build rows also raise refresh_failed while a different cache is building successfully. This prevents aggregate building state from hiding a failed sibling. Diagnose the dataset/source/budget before creating more intents. A long legitimate build may need a larger site threshold; no task is killed by this alert.

## End-to-end fault drill

Run scripts/test-monitor-faults.ps1 for an owned loopback diagnostic fixture: actual64MiB process-memory growth and orphan/partial files, controlled service age/build/metadata values and health/lookup delays. The native PS5.1 monitor must raise all nine targeted alerts, record bounded/redacted incidents, then clear them after actual memory/file release and healthy diagnostics. This validates parsing/counters/policy/output together; the fixture is explicitly synthetic, not a Rust production endpoint. Normal scripts/test-monitor.ps1 separately probes an actual Rust service and outage. Production event-log/collector routing still requires its own identity/alert drill.

Disk accounting includes bounded fallback-schema-N.json cohorts as well as active/previous/fallback. Files retained for compatible older readers are referenced storage, not disposable orphan bytes. Corrupt or excessive cohort manifests produce unknown/error coverage rather than a false healthy reading.
