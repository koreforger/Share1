# DCS Cache

Working Rust service, generated Rust/C# contracts, .NET SDK, stress console and embedded Vue 3 administration. The four original V3 specifications remain the design baseline. [Implementation status](IMPLEMENTATION_STATUS.md) distinguishes capabilities from production acceptance gates.

**Current progress and resume point:** [production roadmap](ROADMAP.md) and [engineering work log](WORK_LOG.md). Unchecked qualification gates remain unverified even when implementation tests pass.

[Explicit schema compatibility](SCHEMA_COMPATIBILITY.md) and [NGINX configuration/testing](NGINX.md) describe versioned decoders and the development proxy.

Configuration additions: [runtime policy](RUNTIME_POLICY.md). Administration: [durable refresh states and diagnostics](REFRESH_OPERATIONS.md). Client behavior and negative-cache budgets: [SDK guide](dotnet/README.md).

[Service/SDK telemetry](TELEMETRY.md) documents metrics, histogram units, memory categories, PowerShell P99 bounds and opt-in .NET collection.

[Freshness routing](FRESHNESS_ROUTING.md) describes JSON/binary preferences, per-dataset peer resolution, bounded hints/deadlines and server-first rollout.

[Configuration](CONFIGURATION.md), [Windows deployment tooling and open qualification](WINDOWS_DEPLOYMENT.md), and [protected service credentials](SERVICE_SECRETS.md) describe the current install/configuration work. HOST-02 remains open.

[Versioned SQL migrations](SQL_MIGRATIONS.md) separates production schema deployment from development provisioning/seeding and describes the tested restricted runtime role. Production identity/TLS qualification remains open.

[Adding a registered cache](EXTENDING_CACHES.md) shows generated bindings, file/SQL source registration, mmap paths, authorization/tests and coordinated rollout limits.

Local verification: `powershell.exe -NoProfile -File scripts/verify-local.ps1 -IncludeSql`. This runs Rust/generation/lint, Vue, live .NET8/10, GUID/string/nullable and schema1/schema2 compatibility matrices, expanded registry, native PS5.1, actual NGINX TLS/readiness/draining and extracted-package gates, with retained logs/input fingerprints under `.local/verification-*`. Omit `-IncludeSql` only when SQL checks are intentionally skipped; the report records that exclusion. `-SkipPackage` similarly produces a partial run. Hosted CI and production proxy deployment are deferred. A passing local report is not production qualification.

Packages use unique paths, synthetic example data and per-file hashes; validation starts the executable extracted from the ZIP and compares every embedded UI asset. It also exercises the packaged clients and rejects corrupt, unlisted or missing SDK contents. Artifact hashes identify this build; byte-identical ZIPs across machines/timestamps are not promised. Existing release folders are not overwritten. Verification builds an isolated candidate binary, preserving a running preview executable. Docker Linux containers, the cached NGINX test image and OpenSSL (Git for Windows is supported) are required for the local proxy drill.

[PowerShell5.1 monitoring](MONITORING.md): `powershell.exe -NoProfile -File scripts/monitor-cache.ps1 -Endpoint http://127.0.0.1:7196/ -ProcessId 1234`. Replace1234 with your service PID. Progress: `powershell.exe -NoProfile -File scripts/roadmap-status.ps1`.

## Run

Requires Rust (tested 1.100), Node/npm to rebuild the UI, and .NET 10 SDK for the console/tests. Libraries target .NET 8 and 10. Run from this directory:

```powershell
npm --prefix web ci
npm --prefix web run build
cargo build --release
.\target\release\dcs-cache-service.exe --refresh-seconds 0
```

Open `http://127.0.0.1:7196/admin`. The release executable embeds Vue assets; Node is unnecessary at runtime. Defaults read tiny `data/` fixtures and persist immutable files under `snapshots/`. Restart serves validated snapshots before refreshing. Default scheduling is 300 seconds; zero disables it. Never modify published files.

Anonymous local reads are enabled by default. Set `DCS_ADMIN_TOKEN` for administration. UI bearer tokens remain in memory only. Non-loopback listeners require authentication and native TLS or an explicit TLS proxy.

## Docker SQL Server

```powershell
pwsh -File scripts/initialize-sql.ps1
pwsh -File scripts/test-sql.ps1
pwsh -File scripts/run-sql-cache.ps1
```

Development SQL Server 2022 runs in `dcs-cache-v3-sql`, bound to `127.0.0.1:11433`, database `DcsCache`. Container limit: 3 GiB; SQL target: 2 GiB. The password and reusable admin token are Windows DPAPI encrypted under ignored `.local/`. Helpers inject environment credentials without printing them. Development uses SQL authentication and trusts its SQL certificate. Production requires validated TLS and a dedicated identity in the migration's `dcs_cache_service` role, not `sa`.

The migration creates the isolated `dcs` schema, illustrative source tables, lease/counter/catalogue, audit, durable refresh intents and fenced procedures. Container restarts retain its writable layer; deleting the development container deletes that storage. Use persistent storage and backups for durable deployment.

Two nodes, separate terminals:

```powershell
pwsh -File scripts/run-sql-cache.ps1 -Node cache-a -Port 7196 -Peers http://127.0.0.1:7197
pwsh -File scripts/run-sql-cache.ps1 -Node cache-b -Port 7197 -Peers http://127.0.0.1:7196
```

Each node needs its own snapshot root. SQL serializes publication and mutations under a renewable lease, epoch and process incarnation. Followers authenticate downloads, validate complete files before activation, and forward writes with caller credentials and original idempotency keys. SQL failure suspends writes while validated last-good data stays readable.

## Contracts and clients

`contracts/datasets.json`: WealthClients Int64 set; GeoLocations composite set with spherical proximity; PaymentFrequency Int64 map with a 36-byte value. `build.rs` generates Rust automatically. Regenerate inspectable outputs:

```powershell
cargo run --bin contract-gen -- contracts/datasets.json contracts.generated.rs
cargo run --bin contract-gen -- --csharp contracts/datasets.json dotnet/Dcs.MemLib/Contracts.g.cs

dotnet build dotnet/Dcs.Cache.sln -c Release
dotnet pack dotnet/Dcs.MemLib -c Release -o dotnet/artifacts
dotnet pack dotnet/Dcs.MemLib.DependencyInjection -c Release -o dotnet/artifacts
```

The generator emits explicit codecs, domain accessors, interfaces and batch bindings. Adding a dataset also requires controlled service/SQL registry bindings and compatibility tests. See [C# usage](dotnet/README.md), [wire layout](WIRE_FORMAT.md), [benchmarks](benchmarks/README.md) and [measured comparison](benchmarks/COMPARISON.md).

## APIs

| Endpoint | Purpose |
|---|---|
| `GET /health/live` | Anonymous liveness |
| `GET /health/ready`, `/health/cache`, `/v1/datasets` | Authorized serving status, counts, generations, build state |
| `GET /v1/session` | Caller roles/scopes |
| `GET /v1/catalogue` | Cached authority metadata and verification age |
| `POST /v1/lookups` | Mixed JSON or DCL3 `application/vnd.dcs.lookup` batch |
| `POST /v1/lookup` | Single JSON operation |
| `GET /v1/wealth-clients/{account}/exists` | Membership |
| `GET /v1/payment-frequency/{account}[/exists]` | Fetch/membership |
| `GET /v1/geo-locations/exists`, `/is-close-to` | Query-string geographic operations |
| `POST /v1/admin/datasets/{id}/reload`, `/reset` | Durable non-destructive rebuild, HTTP 202 |
| `POST`, `PUT`, `DELETE /v1/admin/datasets/{id}/items` | SQL-first mutations, HTTP 202 |
| `GET /v1/admin/operations/{uuid}` | Pending, committed-not-active or active status |
| `GET /v1/admin/operations` | Administrator audit list |
| `GET /v1/admin/resources` | Administrator native server/host memory |
| `GET /v1/datasets/{id}/snapshots/{generation}` | Administrator/replication download |
| `GET /metrics` | Authorized Prometheus counters/gauges |

Durable writes require `Idempotency-Key` (1–200 UTF-8 bytes). Reuse it after an uncertain response. SQL commit and activation are separate: HTTP 202 is not proof of visibility. Sets allow create/delete; map update requires a complete value. Reset publishes higher generations without clearing good data or rewinding counters. File mode permits reload/reset and rejects source mutations. Legacy global `/v1/admin/reload` is synchronous convenience, not the durable API.

```json
{"operations":[{"operation":"wealth_clients_exists","account_number":9223372036854775807},{"operation":"payment_frequency_fetch","account_number":10000000001},{"operation":"geo_locations_is_close_to","latitude":-26.2041,"longitude":28.0473,"distance_metres":500}]}
```

Technical failure/denial is never ordinary absence. Avoid JavaScript Number for Int64; the Vue UI uses lossless JSON. Coordinates are WGS84 degrees; distance is metres on a sphere of radius 6,371,008.8 m. Accuracy participates in exact membership. Antimeridian/poles/negative zero canonicalize. Invalid coordinates, negative and nonfinite distances fail validation.

## Verify

```powershell
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
pwsh -File scripts/test-dotnet.ps1
pwsh -File scripts/test-sql.ps1
pwsh -File scripts/test-cluster.ps1 -NoBuild -FaultTests
pwsh -File scripts/test-tls.ps1
npm --prefix web test
pwsh -File scripts/compare-transports.ps1
```

Ordinary cargo tests skip Docker SQL explicitly; its wrapper enables it. Cluster fault tests stop/restart only the owned Docker container and create isolated cluster/root identities. Logs/results remain under `.local/`.

## Configuration

Run `--help`. Main controls: `DCS_SQL_CONNECTION`, `DCS_NODE_ID`, `DCS_CLUSTER_NAME`, `DCS_ADVERTISE_URL`, `DCS_PEERS`, `DCS_SNAPSHOT_ROOT`; `DCS_READER_TOKEN`, `DCS_WRITER_TOKEN`, `DCS_ADMIN_TOKEN`, `DCS_REPLICATION_TOKEN`; `DCS_AUTH_FILE`; `DCS_TLS_CERT`, `DCS_TLS_KEY`; `DCS_REFRESH_SECONDS`, `DCS_REFRESH_POLICY` (e.g. `{"1":300,"2":3600,"3":60}`); `DCS_MAX_INFLIGHT` (256), `DCS_REQUEST_TIMEOUT_SECONDS` (30), `DCS_MAX_BUILD_MEMORY_BYTES` (2 GiB), `DCS_MIN_FREE_BYTES` (128 MiB), `DCS_MIN_RECORDS` (wealth minimum 1), `DCS_MAX_DROP_FRACTION` (0.5 for prior counts ≥1,000), `DCS_RETENTION_SECONDS` (minimum 60).

Build admission bounds source allocations with transient headroom; it is not an OS RSS limit. Independent dataset builds can run concurrently under explicit worker/class/aggregate-memory limits; publication/activation remains serialized and merges current siblings. Suspicious extraction retains good data and reports retrying failure. Retention preserves current and per-dataset fallback files and defers deletion of Windows mappings still in use.

Auth file: JSON array of `{ "subject":"app", "token_sha256":"<64 hex chars>", "roles":["reader"], "datasets":[1] }`. Configure filesystem ACLs separately: snapshot file access grants the whole dataset. Keep secrets out of command lines/logs. Native TLS periodically reloads valid PEM replacements and retains the prior certificate on failure. `--healthcheck` supports explicit configured trust. `--windows-service` provides SCM hosting named `DcsCache`; local development runs interactively. See [operations](OPERATIONS.md).

## Installation and developer guides

Start with [installation](INSTALLATION.md), [configuration](CONFIGURATION.md), [adding a cache](EXTENDING_CACHES.md), [SDK lifetime and usage](SDK_GUIDE.md), [monitoring](MONITORING.md), [incident/restore runbooks](RUNBOOKS.md) and [release evidence](RELEASE.md). Guides ship under docs/ in the release ZIP. Mmap filenames are generated; configure snapshot_root on the node and LocalSnapshotRoot in clients.

`powershell.exe -NoProfile -File scripts/verify-local.ps1 -IncludeQualification` adds full33m SQL extraction with concurrent300k growth, actual backup/restore, Windows multiprocess mmap lifecycle on both frameworks, documentation coverage, and below/above-capacity negative-cache recovery to the ordinary gates. It implies IncludeSql, uses owned disposable databases/processes, retains evidence and leaves ProductionQualified=false. It does not run the deferred24/72-hour soaks or privileged/deployed-host qualification.

See [qualification commands and remaining deployment inputs](QUALIFICATION.md) for the exact finite tests and externally dependent gates. The extended profile also exercises an owned Windows service process under a32MiB commit limit and verifies last-good/same-intent restart recovery.
