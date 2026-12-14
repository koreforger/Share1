# Operations runbook

## Filesystem and identities

Give every node a distinct service-owned snapshot directory. Service identity has create/write/delete; local SDK identities have read-only access to the datasets they are permitted to see. REST scopes do not protect files from a process that can read them. Exclude snapshot roots from tools that modify files in place. Allow sufficient free space for active, previous and building copies; retention is not an immediate delete guarantee on Windows.

Use `DCS_AUTH_FILE` hashed bearer identities with reader, dataset_writer, administrator or replication roles and explicit dataset IDs. Keep replication credentials separate in production. Credentials belong in a protected deployment secret mechanism; do not commit them or place them in process arguments. Dev DPAPI files are tied to the Windows user and machine. SQL migration is a privileged deployment action; service runtime should use its `dcs_cache_service` database role. Its procedures use ownership chaining and runtime is granted source/catalogue SELECT rather than arbitrary DML.

## Startup, readiness and refresh

Liveness proves the process, not dataset currentness. Ready/cache status proves validated serving data, including degraded data during SQL outages. Load balancers must use authenticated readiness as configured; inspect mutation_available separately for writer operations. Stop admitting traffic before draining during upgrades.

Read source-read age, authority verification age, actual per-dataset generation and stale/freshness-unknown flags together. HTTP success does not refresh SQL verification. Per-dataset schedules create durable intent; failed builds retry without clearing good data. Row-count minimum/drop and memory/disk budgets can block publication. Inspect last_error/build rather than repeatedly issuing new reload keys.

For a durable reload/reset, POST with a stable Idempotency-Key and retain the returned operation_id. Poll `/v1/admin/operations/{id}` until state active. SQL committed-not-active means the mutation is durable and refresh still needs to catch up. Retry an uncertain HTTP result with the same key/payload/identity. A changed payload under that key conflicts. Do not turn retries into fresh operation keys.

## Native TLS and Windows hosting

Set DCS_TLS_CERT and DCS_TLS_KEY to protected PEM files containing the full chain and matching key. The host reloads valid replacements periodically, retaining the previous config on failure. Advertise HTTPS URLs with DNS names in the certificate. Configure trusted production roots for peers/clients; the Docker helper's TrustServerCertificate option is development-only. `scripts/test-tls.ps1` creates an isolated short-lived certificate without installing machine trust and verifies explicit trust/default rejection.

Windows SCM hosting is compiled into the executable with `--windows-service`, service name DcsCache, stop/shutdown handlers and graceful drain. Install through your normal elevated deployment mechanism with an absolute executable path, absolute data/snapshot paths, protected environment/secrets and a dedicated account. Do not pass secrets in binPath. Example service registration (requires an administrator; this repository does not install it automatically):

```powershell
New-Service -Name DcsCache -DisplayName 'DCS Cache' -BinaryPathName '"C:\DcsCache\dcs-cache-service.exe" --windows-service --listen 127.0.0.1:7196 --snapshot-root C:\DcsCache\snapshots --data-dir C:\DcsCache\data' -StartupType Automatic
```

Provision that account/environment before starting it. SCM installation, recovery policy, account permissions and long startup behavior require a drill on the intended deployment host; compile coverage is not production installation certification.

## Failover, upgrade and restoration

SQL lease expiry permits another process incarnation to acquire a higher epoch. Old publication/mutation transactions are fenced inside the same SQL transaction, not by a prior application check. A returning old node follows the current writer; it does not preempt it. During SQL loss, keep serving validated last-good mappings and suspend writes. On restart with SQL offline, freshness is unknown. After authority returns, catch up to committed manifests before treating data as current.

Corrupt immutable files are never overwritten under the same generation identity. Recover per-dataset last-good files; when the committed head has no usable copy, a proven leader rebuilds a higher generation. Preserve active/previous/fallback manifests together when backing up local roots. Never delete state.json or sql-authority.json to silence a diagnostic.

Local persistent counters/checkpoints reject observed SQL identity, epoch or reservation rollback. They cannot prove the absence of an arbitrary database backup restore when every observing node/checkpoint was also lost. For uncertain SQL restore: stop all writers, retain evidence, verify monotonic authority beyond every prior reservation/epoch OR establish a new cluster identity with new roots and clients. Do not silently reuse counters or cluster identities. Recovery is a coordinated operator procedure.

Deploy compatible schema readers first, then publishers. Unsupported schema/kind must retain existing good maps or use compatible remote fallback. Retain prior executable/package and old snapshots for rollback, but never roll SQL generation/epoch backwards. Test the actual proxy, certificates, SQL availability, disk-full behavior and upgrade/rollback sequence before production sign-off.
