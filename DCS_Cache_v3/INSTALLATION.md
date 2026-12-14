# Install, verify and remove DCS Cache on Windows

The supported development target is Windows with Windows PowerShell5.1. The ZIP contains a native Rust server with embedded Vue assets, a contract generator, .NET8/10 console applications, SDK NuGets, SQL migrations and operational scripts. Rust, Node and the .NET SDK are build prerequisites; the native server does not require them on the destination. Install the matching .NET runtime for clients. Clean-host/native dependency and dedicated-account qualification remain explicit production gates.

## Inspect the artifact

Obtain the ZIP and its SHA256 from the same approved verification record. Run `Get-FileHash <archive> -Algorithm SHA256` and compare the complete hash before extraction. Extract into a new staging directory; do not extract over the running service or state. Inspect PACKAGE.txt and bundle-manifest.json for the contract/source fingerprint and file inventory. Source verification uses `scripts/verify-local.ps1 -IncludeSql`; package acceptance runs the extracted executables and both client frameworks, not just files in the build tree.

Keep executable/version storage, mutable state, secrets and monitor evidence in separate dedicated directories. Back up configuration, approved credential originals, deployment records and SQL independently. Machine-DPAPI service files cannot be moved to another host as a portable secret backup.

## Prepare configuration and authority

1. Select the service/monitor identities and approved SQL authentication; provision logon rights and network/TLS access through the host's normal administration process.
2. For SQL mode, apply the checksummed migrations with a privileged deployment identity using [SQL_MIGRATIONS.md](SQL_MIGRATIONS.md). Provision source tables/data and explicit runtime grants separately; production migrations do not seed demo data. Generate/review/register the exact application contract. Runtime must not run as sa or the migration administrator.
3. Provision protected service credentials using [SERVICE_SECRETS.md](SERVICE_SECRETS.md); grant the actual service identity read access. Provision a separate monitor Reader token in the monitor's user-DPAPI format. Neither format is a plaintext JSON credential file.
4. Create a version1 profile using [CONFIGURATION.md](CONFIGURATION.md). Set absolute source/state/secret/certificate paths, ignore_environment:true and explicit service_account/snapshot_readers declarations. SQL peers share authority/contract but have distinct node IDs, URLs and roots. For standalone mode, create all source JSON files named by the contract.
5. Validate from the staged package:

```powershell
.\server\dcs-cache-service.exe --validate-config --require-absolute-paths --config-file C:\DcsCacheConfig\service.json
.\scripts\deploy-cache.ps1 -Action Plan -InstallRoot C:\DcsCacheApp -StateRoot D:\DcsCacheState -ConfigFile C:\DcsCacheConfig\service.json -SourceExecutable C:\DcsCacheStage\server\dcs-cache-service.exe
```

Replace the example paths with the selected host paths. Plan performs no installation; offline validation cannot prove deployed permissions or connectivity. Review the planned effective managed source/snapshot paths before applying.

## Install and verify

Run the reviewed Install action in an elevated Windows PowerShell5.1 session. Exact Install/Update/Rollback/Recover/Remove parameters, account credential handling and interruption journals are in [WINDOWS_DEPLOYMENT.md](WINDOWS_DEPLOYMENT.md). File mode needs SourceDataDirectory on first install. Never put secrets into SCM binPath or command arguments.

Check SCM state, authenticated `/health/ready`, `/health/cache`, `/v1/catalogue`, `/metrics` and a synthetic known-present and known-absent lookup. Required cache absence must produce readiness503; a technical lookup error must not become false absence. For SQL, submit one authorized durable test intent with a retained idempotency key and verify its exact active generation. Confirm read-only mmap clients can read their root and cannot alter files. Denied identities must be tested separately.

Register the independent [monitor task](MONITORING.md) under the selected monitor identity. Configure actual site budgets; shipped thresholds are examples. Verify a deliberate service outage raises an alert, restoration clears it after hysteresis, and the external collector detects missing monitor samples. Configure [NGINX](NGINX.md) only with provisioned backend/frontend trust, protected readiness and expected cluster identity.

## Upgrade, recover and uninstall

Retain the current executable/profile hashes and SQL backup/checkpoints before upgrade. Apply only additive reviewed migrations; deploy compatible readers before writers and preserve schema cohorts. Run deployment Plan, then Update and the same read/admin/monitor checks. The deployment tool refuses automatic rollback across contract fingerprints; use [SCHEMA_COMPATIBILITY.md](SCHEMA_COMPATIBILITY.md) and a reviewed migration for that case.

If interrupted, preserve pending/current/previous deployment journals and use Recover with an explicit Target or Previous selection. Do not repair SCM paths or delete journals by hand. [RUNBOOKS.md](RUNBOOKS.md) describes cache/SQL failure recovery.

Remove unregisters only the owned service. Remove the owned monitor task separately with remove-monitor-task.ps1. State, source, secrets, versions and evidence are retained. Their eventual deletion follows the operator's retention/backup policy; uninstall does not recursively erase them. Verify no service/task points to the retired package before archiving it.
