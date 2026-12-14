# Build, compatibility and release evidence

The source of acceptance is the current ROADMAP.md and WORK_LOG.md, plus the exact verification result and bundle hash. A previous green run does not qualify later source changes. Development acceptance is distinct from deployed production qualification.

From a Windows build host with PowerShell5.1, Rust, Node/npm, installed .NET8/10 SDKs/runtimes and the development Docker SQL/NGINX prerequisites:

```powershell
powershell.exe -NoProfile -File scripts\verify-local.ps1 -IncludeSql
```

The runner acquires one verification lock, inventories inputs, runs generation drift/format/lint/Rust/Vue/framework/native/SQL/proxy gates and builds unique isolated release executables. It packages the exact candidate, validates the extracted ZIP and rejects corrupt/unlisted/incomplete payloads. Inputs are hashed again at completion; source drift fails the run. ROADMAP/WORK_LOG are mutable acceptance records excluded from that inventory. Inspect every result's Passed, Steps, Skipped, SourceFingerprint and ProductionQualified fields.

The bundle record contains ArchivePath, ArchiveSha256 and SourceFingerprint. Keep it with result.json, inputs.json, release.json, per-step logs and referenced fixture results. SHA256 protects artifact identity; it is not a publisher signature. ZIP paths/manifests are deterministic in meaning, but timestamps/toolchains and unique candidate names mean byte-identical cross-host ZIPs are not promised. Record rustc, SDK/runtime and Node versions from the verification output. Hosted CI integration and artifact signing are deployment decisions not silently supplied by the local runner.

Only distribute the ZIP belonging to the **latest successful unchanged-source** run. Install into a fresh staging/version directory; never build over a running executable. Retain the previous verified package, profiles, migration ledger and backup/checkpoints. Test-package.ps1 takes ArchivePath plus optional ExpectedArchiveSha256/ExpectedSourceFingerprint to check a handed-off archive; it starts only owned local fixtures and does not install SCM.

Contract versions use explicit semantic layout fingerprints and declared historical decoder membership. See [SCHEMA_COMPATIBILITY.md](SCHEMA_COMPATIBILITY.md), [WIRE_FORMAT.md](WIRE_FORMAT.md) and [SQL_MIGRATIONS.md](SQL_MIGRATIONS.md). Deploy compatible readers and services before new publishers/clients. Preserve older schema cohorts until the supported client and rollback windows end. An identical record width is not compatibility proof. Source/migration registration changes fence old writers; automatic Windows rollback refuses a changed contract fingerprint.

For release approval retain the old/new client/server matrix on both frameworks, actual mmap/JSON/binary/Auto values/errors, additive-cache behavior, negative invalidation and repeated swaps. The NGINX drill covers synthetic TLS/readiness/drain/retry/rollback; the SQL suite covers isolated restricted-login migrations, fencing and compatible upgrades. These do not substitute for the intended independent hosts/network/account/certificate, pressure, backup/restore and long-duration gates.

Production approval requires the outstanding checklist evidence and approved workload/latency/freshness/RPO/RTO/resource limits. A run with skipped or deferred qualification must retain those exclusions. Never label a development ZIP production-qualified by editing a manifest or checking an unexecuted task.

For the extended local qualification profile, run the same script with -IncludeQualification. This implies IncludeSql and adds33m wealth/500k geo/10k payment extraction, concurrent300k growth, sampled SQL request CPU/I/O/version store/process memory, actual backup/restore, both-framework multiprocess mmap lifecycles and below/above-capacity negative-cache recovery. It remains a finite development run, with explicit deferred soak and deployed/privileged qualification. Source inventory and package gates apply to the whole extended run.

QUALIFICATION.md lists every finite profile command and the remaining deployed/privileged/soak exclusions. The extended run also limits only its owned Windows child to32MiB process commit and checks graceful allocation refusal or allocator exhaustion, last-good preservation and same-intent restart recovery.
