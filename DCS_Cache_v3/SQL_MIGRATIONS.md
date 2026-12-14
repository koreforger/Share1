# SQL installation and schema changes

Production database provisioning, schema migration, source population and runtime credentials are separate steps. The service never runs DDL. SQL-01 remains open for the approved production identity/authentication, certificate chain and deployment/restore qualification. The Docker checks below establish least-privilege behavior on the development instance; they do not qualify production TLS or Windows integrated runtime authentication.

## Provision and preview

Have the database operator provision a dedicated application database on SQL Server2022 (the currently tested version), enable ALLOW_SNAPSHOT_ISOLATION and approve its version-store/disk capacity. The migration runner refuses system databases and requires snapshot isolation already ON. Database creation and isolation changes are absent from migrations. Back up an existing database and rehearse the migration/restore on a copy before rollout.

Use Windows PowerShell5.1 with a separate migration identity that can create/alter this application's schema, procedures, view, role and migration ledger. Do not grant those rights to the running cache. The production entry point requires Encrypt=True and TrustServerCertificate=False. Supply a certificate-valid server name and the approved authentication configuration; credentials are never accepted as command-line string parameters or written to migration output.

```powershell
$connection = Read-Host 'Migration connection string (including explicit Database and TLS settings)' -AsSecureString
.\scripts\apply-sql-migrations.ps1 -ConnectionString $connection -WhatIf
.\scripts\apply-sql-migrations.ps1 -ConnectionString $connection
```

WhatIf connects and reads migration/isolation state, but creates no ledger, tables, application lock or source data. It reports version/file/SHA256/state without connection values. It is a database preview, not an offline syntax check. Command timeout defaults300s (5..3600); migration lock wait is15s. The process returns an error on validation/SQL failure. Inspect the database with the deployment operator; raw driver text is deliberately withheld because it can expose connection/source values.

## Migration history and failure behavior

`sql/migrations/manifest.json` lists contiguous ordered versions. Each file is a reviewed UTF8 SQL script with GO batch boundaries; sqlcmd directives, USE and database provisioning directives are refused. All pending files and ledger writes run in one database transaction under an exclusive transaction-owned application lock. A failure rolls back the transaction, including transactional DDL and migration records. A lost commit response can leave the operator uncertain whether commit succeeded: reconnect and preview/reapply the identical bundle. The ledger resolves the result through version and exact file-byte SHA256.

`dbo.DcsCacheMigrations` stores version, filename, checksum and application UTC. Applied files are immutable, including whitespace/newlines. Do not edit an applied baseline; add a new numbered migration and manifest entry. Keep exact release bytes during packaging. A checksum difference, missing history step or database newer than the bundle refuses application. Schema downgrade is not implemented by running an old bundle. Binary rollback must use a compatible schema; restore/rewind requires the coordinated authority recovery runbook and remains TEST-12.

Baseline1 also adopts a legacy development database: existing control/source tables are retained, procedures/view are updated and historical activation visibility is backfilled. This is not a general schema repair tool. Incompatible column types or constraints must be diagnosed and migrated explicitly. The activation backfill may scan generation history; rehearse lock duration and timeout on realistic retained history. No production source rows are inserted or reset by the baseline.

Migration2 backfills ReservationRevisions from the three legacy captured columns and changes reservation, refresh-attempt and publication procedures to use rows keyed by dataset. Legacy columns remain for historical inspection and default to zero on new reservations; they are no longer authoritative. Migration3 adds the operator-owned dataset registry and compiled-contract pin. **Drain existing writers before applying these migrations and registration together.** A schema upgrade alone leaves lease acquisition disabled until a contract is registered. Old binaries that do not supply the registered contract hash cannot renew leases. This is a coordinated upgrade, not qualified rolling compatibility.

## Register the compiled contract

Generate a reviewed registration artifact from the exact contract bytes used to compile the service:

```powershell
cargo run --bin contract-gen -- --sql-registration contracts/datasets.json contract-registration.sql
.\scripts\register-sql-contract.ps1 -ConnectionString $connection -RegistrationFile .\contract-registration.sql -WhatIf
.\scripts\register-sql-contract.ps1 -ConnectionString $connection -RegistrationFile .\contract-registration.sql
```

The registration script uses the separate operator identity and the same validated production TLS requirement. Its preview validates and hashes the artifact without connecting or changing SQL. Apply executes all generated GO batches in one transaction under a registration application lock. It installs a static ApplySourceMutation procedure, records per-dataset definition hashes and the exact contract SHA256, and adds missing intents for existing clusters. A changed contract fences current writers by advancing epochs and expiring leases atomically; identical replay preserves epochs. A failure rolls back metadata, fencing and procedure changes together. After an uncertain commit, inspect ContractState and rerun the identical artifact; do not invent a different contract.

Registration permits additions while preserving every existing dataset's name, kind, schema and ordered key/value field definitions. Removal, ID reassignment and changed existing layouts are refused and need a separately designed coordinated migration. Even formatting-only contract changes change the compiled hash and fence writers. One registered compiled contract applies to the database and all its cache clusters. Deploy matching service binaries and clients together; old mmap membership remains incompatible. A new leader may inspect an older committed subset to rebuild the complete registered head, but cannot activate that subset as a complete store.

Source tables and explicit runtime SELECT grants remain operator-provisioned through reviewed migrations; registration neither creates nor seeds them. Names derive from PascalCase dataset/field identifiers and ambiguous SQL names are rejected during generation. Keep source tables and generated procedures under the same approved owner. Mutation statements name columns explicitly; no runtime dynamic SQL or broad execution grant is introduced. Mutations validate typed keys/values before computing their idempotency fingerprint. Numeric keys must be JSON integers; unexpected fields, invalid GUIDs, missing values and out-of-range values fail before SQL I/O. Spatial keys are canonicalized consistently. Deletes contain only key fields. Reload/reset retain their existing payload fingerprint behavior.

## Runtime identity

Migration004 adds independent publication. New runtimes submit only rebuilt generation metadata; Publish merges those entries with the current SQL head while holding the cluster fencing lock, then returns the committed merged manifest. Unselected datasets keep their latest committed entries. Revision satisfaction, operation activation and attempt completion apply only to newly replaced datasets and captured revisions. Empty/foreign/uncaptured/duplicate/regressing publication requests are refused. A lost response is reconciled against the immutable generation's exact replacement metadata; it does not establish fresh authority verification. Apply migration004 before deploying this runtime; it fails safely against an older Publish signature. Older full-head calls remain accepted, but this is not rolling-release qualification (COMPAT-01).

Partial heads and node-local partial availability are explicit: missing required datasets keep readiness503, while healthy datasets remain readable. Known committed but missing/corrupt files are recovered independently; corrupt immutable filenames are never overwritten. A leader can publish a higher replacement generation from the source. Existing valid pinned mappings stay usable during catch-up. Disabled-node policy pauses its refreshes and omits it from that node's catalogue without erasing the SQL head for other nodes.

The operator creates the approved login/database user and adds it to `dcs_cache_service`. Keep the application schema and its objects owned by the deployment owner (dbo); runtime relies on ownership chaining inside the explicitly granted stored procedures. Runtime receives EXECUTE only on Lease, Reserve, StartRefreshAttempt, FailRefreshAttempt, Publish and ApplyOperation, plus SELECT on the three source tables, intent/attempt/operation status and immutable generation catalogue used by the current service. The old blanket EXECUTE grant on schema dcs is revoked. Future procedures are not automatically executable by runtime.

Runtime needs no sysadmin, db_owner, CREATE TABLE, ALTER, direct INSERT/UPDATE/DELETE, registry/contract/ledger edits or database-provisioning permission. ApplySourceMutation is callable through the ownership chain from the fenced ApplyOperation procedure; runtime has no direct EXECUTE grant on it. Use [protected service credentials](SERVICE_SECRETS.md) for the runtime SQL connection and validate the actual account/certificate chain on the deployment host. Different source bindings or extra procedures require reviewed versioned grants.

## Development and proof

`pwsh -File scripts/initialize-sql.ps1` is explicitly development-only: it starts the owned Docker SQL fixture, creates DcsCache/enables snapshot isolation, invokes the versioned engine, generates/registers the current contract, then separately applies `sql/development-seed.sql`. It requires the Rust toolchain. The development certificate is trusted only by this helper; it is not an example production TLS configuration. `sql/001-cache.sql` is retired and fails with directions to the runner.

Run `powershell.exe -NoProfile -File scripts/test-sql-migrations.ps1` with the development container available. It creates a uniquely named isolated database/login, verifies read-only preview, empty production sources, idempotent replay, checksum refusal, transaction rollback, future-version refusal, denied DDL/direct DML/ledger changes/future-procedure execution, then runs actual Rust authority/source/mutation/publication/failed-attempt tests as the restricted login. It removes only its own database/login and retains redacted evidence under `.local/sql-migration-test-*/result.json`. An interrupted process can leave those named fixtures for operator review; no wildcard cleanup is performed.

`scripts/test-sql.ps1` retains the broader development database regression. Ordinary cargo test skips SQL integration unless invoked explicitly; it must never be reported as database qualification.

Migration005 adds default-disabled, horizon-guarded history retention and fenced abandoned-publication reconciliation. Migration006 adds explicit schema decoder registration and version-aware publication. Apply all migrations before using this release's generated registration, even for schema1. See SCHEMA_COMPATIBILITY.md and RUNTIME_POLICY.md for proof/expiry/cohort rules.

