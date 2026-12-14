# Windows deployment tooling — qualification still open

The code provides `scripts/deploy-cache.ps1` actions Plan, Install, Update, Rollback and Remove. It targets the native service name DcsCache (one SCM instance per host), uses content-addressed executable versions and nonsecret per-deployment profiles, protects managed directories, configures bounded SCM recovery, and preserves cache/source/credential/version files during removal. This session is not elevated: actual SCM create/update/rollback/remove and clean-host/account acceptance have **not** run. HOST-02/TEST-10 remain unchecked.

Build a fresh executable into a separate staging target so an existing preview is not overwritten:

```powershell
npm --prefix web ci
npm --prefix web run build
cargo build --release --target-dir target\deployment
```

Prepare the approved service identity (and SQL logon/permissions if applicable), TLS/proxy, protected credential file and nonsecret profile using [configuration](CONFIGURATION.md) and [credential provisioning](SERVICE_SECRETS.md). `service_account` must be explicitly declared. A dedicated account needs its approved service-logon rights and locally supplied PSCredential on initial installation; password values never belong in a profile. Actual identity/ACL/SQL/TLS policy still needs owner approval/qualification.

Plan with ordinary PS5.1; no SCM/cache/install/state changes occur:

```powershell
powershell.exe -NoProfile -File scripts\deploy-cache.ps1 -Action Plan -InstallRoot C:\DcsCacheApp -StateRoot D:\DcsCacheState -ConfigFile C:\DcsCacheConfig\service.json -SourceExecutable C:\build\dcs-cache-service.exe
```

For initial standalone file mode, also pass `-SourceDataDirectory C:\source-fixtures`; SQL mode does not require those source fixtures. The managed state layout supplies source/ and snapshots/ paths, overriding those profile paths. Snapshot reader identities receive read/execute only; service receives Modify on snapshots and read/execute on installation/source directories. Operators/SYSTEM/Administrators retain management access. Unrelated nonempty directories, reparse traversal, unowned existing services and hash mismatches are refused.

After elevated test-host qualification, the apply form is:

```powershell
# Run in an elevated Windows PowerShell5.1 session, with the approved account.
.\scripts\deploy-cache.ps1 -Action Install -InstallRoot C:\DcsCacheApp -StateRoot D:\DcsCacheState -ConfigFile C:\DcsCacheConfig\service.json -SourceExecutable C:\build\dcs-cache-service.exe -StartNow
.\scripts\deploy-cache.ps1 -Action Update -InstallRoot C:\DcsCacheApp -StateRoot D:\DcsCacheState -ConfigFile C:\DcsCacheConfig\service.json -SourceExecutable C:\build\next\dcs-cache-service.exe
.\scripts\deploy-cache.ps1 -Action Rollback -InstallRoot C:\DcsCacheApp -StateRoot D:\DcsCacheState
.\scripts\deploy-cache.ps1 -Action Remove -InstallRoot C:\DcsCacheApp -StateRoot D:\DcsCacheState
```

For a custom account, obtain `$credential=Get-Credential` locally and pass `-Credential $credential` on Install. Updates do not change the service account. Install without StartNow registers the stopped service; an update of a running service restarts it. Startup wait defaults300s, configurable15..3600; stop wait is30s. Recovery is three restarts60s apart, with a24h reset window, including service-reported failures. These values still need target qualification.

After starting, verify authenticated /health/ready, /v1/catalogue, /metrics and an allowed synthetic lookup against the intended node, then exercise admin intent visibility. Start the independently credentialed [monitor task](MONITORING.md). SCM Running is not a full traffic/SLO check. Install the intended .NET8/10 client runtime separately; Node/Rust toolchains are build prerequisites, not server runtime prerequisites. Clean-host native dependency qualification remains open.

## Deployment evidence and interruption

Managed roots contain ownership markers. State holds current-deployment.json, previous-deployment.json and, during changes/failure, pending-deployment.json. Records contain executable/profile hashes and paths, contract fingerprint and account name, never credential values. Profiles reference protected credential files. Existing versions and state are retained for investigation; no recursive cache/root deletion is performed.

Normal Rollback restores the recorded previous executable/profile only when its hashes match and its contract fingerprint matches current. This is a necessary guard, not proof of the full old/new SQL/SDK/schema compatibility matrix. Contract-changing rollback requires the migration/compatibility runbook and TEST-11/12 acceptance.

If an apply fails after SCM path change, the pending journal may disagree with current-deployment.json; subsequent changes intentionally refuse until reconciled. Preserve all records/files and inspect SCM PathName/state against journal Target/Previous. Run Action Recover with RecoveryTarget Previous to restore the previous deployment, or Target to complete the interrupted deployment. Both selections validate hashes, ownership, account and contract compatibility before changing SCM. Recover defaults to Previous; when the interrupted first installation has no previous deployment, it removes that owned service registration and preserves all files. A journal left before initial service creation can be archived without SCM mutation. Foreign service paths or ownership marks are refused.

Apply actions hold an exclusive deployment lock and recheck the preflight state before mutation. Recovery archives the pending journal; it does not edit snapshot manifests. A stuck StartPending service is not forcibly killed. **Privileged interruption/failure-path qualification remains outstanding within HOST-02.**

Current proof: `powershell.exe -NoProfile -File scripts/test-deploy-plan.ps1` passes7 checks: real native configuration preflight, Plan/WhatIf nonmutation, unrelated-directory preservation, recovery ownership/selection guards and actual first-install journal archival with no registered service. It does not demonstrate privileged SCM operations. Native `scripts/test-config.ps1` passes13 checks including protected credentials, profile precedence, validation without listener/storage creation and an authenticated standalone service.
