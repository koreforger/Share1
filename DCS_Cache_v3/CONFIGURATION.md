# Current configuration reference

This describes implemented configuration. Per-dataset desired freshness, source deadlines, orphan retention and named extraction-memory classes are available under runtime_policy.dataset_overrides/resource_classes; see RUNTIME_POLICY.md. Dataset enablement/readiness, bounded concurrent builds, retention and versioned GUID/string schemas are implemented. This reference and RUNTIME_POLICY.md describe their effective settings; production qualification remains on ROADMAP.md.

## Per-instance profile

Use `--config-file C:\DcsCache\service.json`, or bootstrap with `DCS_CONFIG_FILE`. The UTF8 JSON profile (optional UTF8 BOM accepted for PS5.1) is bounded64KiB and requires `format_version:1`. Unknown fields, wrong types and plaintext credential fields are rejected. Example:

```json
{
  "format_version":1,
  "ignore_environment":true,
  "service_account":"DOMAIN\\approved-cache-account",
  "listen":"127.0.0.1:7196",
  "node_id":"cache-a",
  "cluster_name":"DCS-CACHE",
  "data_dir":"C:\\DcsCacheState\\source",
  "snapshot_root":"C:\\DcsCacheState\\snapshots",
  "secrets_file":"C:\\ProgramData\\DcsCacheSecrets\\service.dpapi",
  "refresh_seconds":300,
  "runtime_policy":{"max_downloads":2},
  "snapshot_readers":["DOMAIN\\approved-local-cache-readers"]
}
```

`service_account` and `snapshot_readers` are deployment declarations; loading them does not change the process identity or ACLs. The deployment helper uses them explicitly. Validate under the actual service identity before production acceptance.

With a profile, `ignore_environment` defaults true: ambient DCS_* values are ignored, while explicit CLI arguments override profile fields. DCS_CONFIG_FILE can still choose the profile when no CLI path is provided. Without a profile, legacy CLI > environment > defaults applies. Setting `ignore_environment:false` explicitly enables CLI > environment > profile > defaults, including legacy credential overrides. Managed service deployment requires true to avoid machine-wide environment surprises.

Credential fields come from [protected service secrets](SERVICE_SECRETS.md), with explicit legacy CLI/environment overrides only where enabled. Never put token/password values in the profile or SCM command line. No hot reload of the profile, auth rules or protected secrets is implemented; restart after changes. Native TLS certificate/key files are reloaded periodically (currently60 seconds).

## Implemented application settings

Profile names are snake_case; CLI names replace underscores with hyphens. The environment names below apply only when environment loading is enabled.

| Profile / CLI | Environment | Default / meaning |
| --- | --- | --- |
| listen | DCS_LISTEN | 127.0.0.1:7196 |
| data_dir | DCS_DATA_DIR | data; standalone JSON source directory |
| snapshot_root | DCS_SNAPSHOT_ROOT | snapshots; exclusive local writer root |
| node_id | DCS_NODE_ID | cache-local |
| cluster_name | DCS_CLUSTER_NAME | DCS-CACHE-LOCAL; SQL cluster namespace |
| advertise_url | DCS_ADVERTISE_URL | Derived loopback URL; set the reachable URL for real clusters |
| peers | DCS_PEERS | Empty array; environment is comma-separated base URLs |
| refresh_seconds | DCS_REFRESH_SECONDS | 300; zero disables periodic refresh |
| retention_seconds | DCS_RETENTION_SECONDS | 300; main executable enforces minimum60 seconds |
| min_free_bytes | DCS_MIN_FREE_BYTES | 134217728; additional build disk headroom |
| auth_file | DCS_AUTH_FILE | Optional hashed-token dataset/role rules |
| tls_cert / tls_key | DCS_TLS_CERT / DCS_TLS_KEY | Optional PEM pair; partial configuration is rejected |
| behind_tls_proxy | DCS_BEHIND_TLS_PROXY | false; explicit protected TLS-proxy deployment |
| secrets_file | DCS_SECRET_FILE | Optional Windows DPAPI credential file |

The following profile fields currently have environment forms, not individual CLI switches:

| Profile | Environment | Default |
| --- | --- | --- |
| runtime_policy | DCS_RUNTIME_POLICY | [Validated policy defaults](RUNTIME_POLICY.md) |
| refresh_policy | DCS_REFRESH_POLICY | Empty ID-to-seconds map, inheriting refresh_seconds |
| max_inflight | DCS_MAX_INFLIGHT | 256; supported1..4096 |
| request_timeout_seconds | DCS_REQUEST_TIMEOUT_SECONDS | 30; supported1..3600 |
| max_build_memory_bytes | DCS_MAX_BUILD_MEMORY_BYTES | 2147483648; build admission estimate, not an OS process ceiling |
| min_records | DCS_MIN_RECORDS | {"1":1}; per-dataset minimum rows |
| max_drop_fraction | DCS_MAX_DROP_FRACTION | 0.5; finite0..1 |
| duplicate_policy | DCS_DUPLICATE_POLICY | Reject; explicit set-only deduplicate by dataset |

Standalone source filenames are generated from each contract dataset name plus .json; the default contract uses wealth_clients.json, geo_locations.json and payment_frequency.json. Publish source changes atomically; do not edit files while readers/builders consume them. Production SQL uses the fenced schema/source procedures; development bootstrap/SA configuration is not the production identity/migration process.

SQL connection and bearer credentials use protected fields, or legacy DCS_SQL_CONNECTION / DCS_READER_TOKEN / DCS_WRITER_TOKEN / DCS_REPLICATION_TOKEN / DCS_ADMIN_TOKEN when enabled. Only the admin token has a legacy CLI switch; keep production secrets out of arguments. The default development listener allows anonymous local reads when no Reader/auth rules are configured. Non-loopback listeners require authentication and native TLS or an explicit protected TLS proxy.

## Mmap paths and monitoring

Set the server snapshot_root and each local SDK client's LocalSnapshotRoot to the same authorized node directory. Physical filenames are generated immutable `{dataset}-{generation}-{uuid}.snapshot` names, recorded in active/previous/fallback manifests. They are not fixed filenames to overwrite or an SDK option to guess. Keep separate node roots. Do not manually rename/edit published files. SDK identities need read access; service identity needs write/delete for staging/retention.

See [SDK options/lifetime](SDK_GUIDE.md), [monitor configuration](MONITORING.md), [metrics](TELEMETRY.md) and [freshness routing](FRESHNESS_ROUTING.md). Snapshot byte size, process private commit and resident working set are different quantities.

## Offline validation

```powershell
.\target\debug\dcs-cache-service.exe --validate-config --require-absolute-paths --config-file C:\DcsCache\service.json
```

Validation checks schema/types, credentials decryption/shape, SQL connection syntax, resource bounds, absolute/local snapshot paths and TLS parsing. It creates no snapshot root, acquires no writer lock and opens no listener/SQL connection. Its JSON summary contains presence flags, nonsecret settings and contract fingerprint; never credential values. Source contents, target service permissions and SQL/network connectivity are explicitly unvalidated. Test this with `powershell.exe -NoProfile -File scripts/test-config.ps1`.

## Deployment declarations and launch modes

`format_version` is required and must be1. `ignore_environment` defaults true when a profile is loaded. `service_account` is an optional deployment declaration with no runtime default; managed installation requires an explicit approved account. `snapshot_readers` defaults to an empty list and grants only the readers explicitly declared during deployment. Neither field changes the current process identity. The `config_file` bootstrap path comes from --config-file or DCS_CONFIG_FILE and is not a JSON profile property.

`--validate-config` validates without binding a listener, opening SQL or creating a cache root. Add `--require-absolute-paths` for deployment preflight. This cannot prove the selected account can read secrets, reach SQL or validate a deployed TLS chain. `--windows-service` starts the native SCM dispatcher (service name DcsCache); use only under SCM. `--healthcheck` is a finite loopback liveness check, not a replacement for authenticated application readiness. `--help` and `--version` report executable capabilities without loading a profile.

Every profile/runtime policy change requires restart, except successful native PEM certificate reloads. Changing source rows requires a durable reload/scheduled refresh; replacing an immutable snapshot in place is invalid. Contract changes require regeneration, build, SQL registration/migration where applicable, and compatible rollout. Request/client settings do not dynamically reconfigure server budgets.

## Standalone development profile

Use absolute paths appropriate to the host, and create complete source files before starting:

```json
{"format_version":1,"ignore_environment":true,"listen":"127.0.0.1:7196","node_id":"cache-local","cluster_name":"DCS-CACHE-LOCAL","data_dir":"C:\\DcsCacheState\\source","snapshot_root":"C:\\DcsCacheState\\snapshots","refresh_seconds":0,"runtime_policy":{"max_concurrent_builds":1}}
```

This is loopback file mode. It deliberately has no SQL or deployment credentials and is unsuitable for remote exposure. Generated snapshots contain validated immutable data; a source file is not itself an mmap file.

## Two-node SQL profile pattern

Provision SQL authority once, use the same cluster_name and registered contract on both nodes, distinct node_id/advertise_url/listen and **separate local snapshot roots**. Each node references its own locally provisioned secrets_file containing the approved SQL and peer credentials. For example node A uses advertise_url https://cache-a.example.test:7196 and peers [https://cache-b.example.test:7196]; B reverses them. Configure tls_cert/tls_key with the matching DNS SAN and normal trusted chains; set listen to the actual host interface. These example names are placeholders, not reachable endpoints. Do not add trust bypasses to production profiles.

The SQL lease decides the writer; peers and NGINX do not elect one. A second standalone file node creates its own identity and is not automatically a replica. For local synthetic TLS/network qualification use scripts/test-nginx.ps1; for restricted SQL behavior use scripts/test-sql-migrations.ps1. MONITORING.md and NGINX.md define node and proxy monitoring separately.
