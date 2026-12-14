# Runtime policy

Set `DCS_RUNTIME_POLICY` to a JSON object before starting the Rust service. Omitted properties use the defaults below. Unknown properties and unsafe bounds fail startup. Changes require a service restart. This supplements the existing CLI/environment configuration; it contains no credentials.

```powershell
$env:DCS_RUNTIME_POLICY='{"max_downloads":4,"peer_read_timeout_ms":500,"replication_bytes_per_second":10485760,"retry_max_seconds":120}'
```

| Property | Default | Units / behavior |
| --- | ---: | --- |
| lease_seconds | 10 | SQL authority lease; 3–300 seconds |
| lease_renew_seconds | 3 | Renewal interval; positive and less than half the lease |
| lease_check_timeout_seconds | 6 | Overall renewal deadline; positive and shorter than lease |
| sql_connect_timeout_seconds | 5 | Per TCP connection and TLS/login stage; no greater than renewal deadline |
| sql_source_timeout_seconds | 180 | Overall SQL source extraction deadline and default per-dataset source deadline for SQL/files; 1–3600 seconds |
| metadata_poll_seconds | 2 | Local/SQL activation and pending-intent polling; 1–300 seconds |
| peer_connect_timeout_ms | 2000 | TCP/TLS peer connect bound; 1–60000 milliseconds |
| peer_read_timeout_ms | 250 | Overall forwarded lookup deadline; 1–60000 milliseconds |
| peer_metadata_poll_seconds | 5 | Peer catalogue discovery interval; 0 disables, maximum300 seconds |
| peer_knowledge_ttl_seconds | 15 | Per-dataset routing-hint lifetime; 1–3600 seconds |
| peer_write_timeout_seconds | 10 | Overall forwarded mutation deadline; 1–3600 seconds |
| peer_download_timeout_seconds | 120 | Overall inbound snapshot fetch deadline; 1–86400 seconds |
| max_downloads | 2 | Concurrent outgoing snapshot streams; 1–64; excess gets HTTP 429 |
| refresh_jitter_seconds | 15 | Additional random delay after each scheduled refresh tick; 0–300 seconds |
| retry_min_seconds | 2 | First failed background build/activation retry delay |
| retry_max_seconds | 60 | Exponential retry cap; at least minimum, at most 3600 seconds |
| max_batch_operations | 1000 | JSON and binary operation limit; 1–1000 |
| max_request_bytes | 1048576 | HTTP request body limit; 256–1048576 bytes |
| max_response_bytes | 2097152 | Forwarded lookup/admin byte cap and conservative local lookup response-admission budget; 256–2097152 bytes |
| replication_bytes_per_second | 0 | Aggregate outgoing snapshot payload pace per node; 0 unlimited, otherwise 1024–10737418240 bytes/second |
| authority_max_age_seconds | 30 | Age after which SQL-backed lookup authority is reported unknown; 1–3600 seconds |

The request middleware's existing `DCS_REQUEST_TIMEOUT_SECONDS` remains an outer bound on forwarding. Lower peer deadlines can shorten it. Snapshot streaming holds its download slot until the stream is consumed or dropped. Throttling uses one node-wide pacing gate, with no burst allocation or unbounded queued payloads. Cancelled waits release the gate without reserving future bandwidth. A receiver's download deadline must accommodate snapshot size divided by the sender's configured rate, plus I/O and competing transfers.

Retries are tracked separately per dataset; a failed standalone dataset does not prevent another due dataset from building. Repair/peer activation uses its own backoff. Successful work clears its failure streak. A restart resets backoff, while durable intents remain pending. Scheduled refresh uses a skipped-tick timer so delays do not generate an unbounded catch-up queue.

The peer read deadline is shared across concurrently forwarded dataset groups. Peer availability observations are bounded hints, not authority; see [freshness routing](FRESHNESS_ROUTING.md). Metadata discovery uses at most three concurrent requests, without an accumulating timer backlog. Explicit peers are limited to16 valid HTTP(S) base URLs; redirects are disabled.

Independent builds can extract and write concurrently. Set `max_concurrent_builds` (1..32, default1); each named resource class also accepts `max_concurrent_builds` (1..32, default1). The existing node `max_build_memory_bytes` is an aggregate reservation ceiling: two builds each reserving the whole node budget cannot run together. Use smaller named class budgets for deliberate parallelism. Reservations estimate source/build memory and do not measure process RAM.

Same-dataset builds exclude one another; full builds reserve all enabled datasets. File generation reservations are serialized. SQL publications preserve reservation order and allow failed/cancelled gaps. Only publication and activation are serialized: each completed candidate merges with the current live store, persists its manifests, and installs before releasing that lock. Catch-up shares activation reconciliation and cannot regress healthy siblings. Cleanup excludes builds and inbound downloads, including blocking work whose async caller was cancelled. `/admin/status`, `/admin/operations` and diagnostics expose per-dataset build outcomes and current worker/dataset/class/estimated-memory admission. Configuration changes require restart.

## Dataset overrides

Within runtime_policy in the service profile (or the DCS_RUNTIME_POLICY JSON), add overrides keyed by registered dataset ID:

```json
{"dataset_overrides":{"1":{"desired_freshness_seconds":60,"source_timeout_seconds":45,"retention_seconds":900}}}
```

Unknown IDs/properties fail validation. Omitted values inherit the source deadline/global retention or leave the freshness target unspecified. Desired freshness is1..31536000 seconds, source deadline1..3600 seconds and retention60..2592000 seconds. SQL's overall extraction deadline still caps the whole build, even if one dataset's override is longer. Its dataset deadline includes query submission, metadata and every streamed row. A timeout drops the connection/transaction; later extraction uses a new connection.

Optional named extraction-memory classes share a node's global build budget:

Build admission atomically reserves dataset ownership and estimated memory before SQL generation reservation. The reservation stays with actual blocking work if an awaiting caller is cancelled, then remains held through publication. SQL publication tickets preserve reservation order; failed/cancelled attempts leave safe holes. Default concurrency is one; max_concurrent_builds exposes bounded parallel scheduling. Each class also defaults to one worker; class byte budgets alone do not raise concurrency.

```json
{"resource_classes":{"small":{"max_build_memory_bytes":67108864}},"dataset_overrides":{"1":{"resource_class":"small","source_timeout_seconds":45}}}
```

At most32 classes are allowed; names are1..64 ASCII letters/digits/underscore/hyphen. Class budgets must be at least1MiB and cannot exceed the node's max_build_memory_bytes. Undefined classes fail startup. Extraction reserves at most one third of the class budget for retained source buffers, also bounded by the remaining shared extraction budget. The rest leaves headroom for normalization/sort/writer work. These are allocation-budget estimates, not process private-commit/working-set limits; driver, runtime, mappings and other allocations are excluded. An oversized source fails its build and retains last-good data. Builds can overlap within the configured global/class worker and aggregate byte limits; publication/activation stay serialized.

File extraction checks its monotonic dataset deadline before/after reads and after decoding, including fixed-map sources. A blocked operating-system read cannot be forcibly interrupted; the worker retains its admission permit until that read actually returns. Late data cannot be published. These deadlines apply to extraction, not sorting/snapshot build time. Local-file work follows the same configured global/class admission limits.

The dataset status response reports effective source_timeout_seconds/retention_seconds/resource_class/build_memory_budget_bytes and a freshness object with desired_freshness_seconds, source_age_ms and within_desired_freshness. A missing/zero/future source timestamp has unknown age/compliance (null); snapshot creation time is not substituted for a source observation. Without a target, compliance is null. Freshness targets provide degradation diagnostics, never hard expiry. Partial availability and required/optional readiness are implemented as described below.

File and SQL nodes can start with only some validated mappings. Per-dataset overrides `enabled` and `readiness_required` default true. Disabling a dataset requires explicitly setting `readiness_required:false`; at least one dataset must remain enabled. Missing required mappings make `/health/ready` return503, while `/health/cache` and `/v1/datasets` return200 diagnostics. Missing optional mappings leave readiness200/degraded. Missing lookups return DatasetUnavailable, including within otherwise successful batches; they never become NotFound. Disabled datasets are excluded from extraction/recovery, forwarding, catalogue membership and administrative actions; pending intents remain paused. Enabled missing sources retry independently and recover without replacing healthy datasets. SQL leaders merge replacements into the committed head under fencing; disabling a cache on one node never deletes another node's globally committed generation. SQL deployments require migration004 before this runtime is started.

With no saved identity and unreachable SQL, startup exposes liveness and authenticated diagnostics with cluster_id=null/read_ready=false. Lookup/catalogue/admin-operation routes return503 without a cluster identity header; no fictitious manifest is persisted. Background renewal adopts the real identity after SQL returns, then workers fetch/build caches independently. A saved validated identity remains usable during SQL outages; a different returned SQL identity cannot enable writes or replace it. Coordinated restore/reset is an explicit operator action. Local mmap SDK outcomes conservatively keep metadata verification unknown: validated file integrity alone does not establish current SQL authority. Primitive synchronous lookups return values without freshness metadata.

Status keeps read_ready=true when required validated data is usable, including when SQL verification is unavailable or a source-age target is exceeded. The separate degraded flag and bounded per-dataset degradation_reasons identify dataset_unavailable, authority_unverified, behind_committed, source_too_old and source_age_unknown. Rows distinguish active_generation from last-known committed_generation, with fallback=true when behind; unknown committed generation is null. Unavailable counts/bytes/ages are null and active generation is0. authoritative_metadata_verified and authority_verification_age_ms prevent a last observation being mistaken for current SQL knowledge. The UI displays these states; a stale generation remains queryable.

Retention applies to eligible orphan snapshot files for that dataset. Active, previous and fallback manifests remain protected regardless of age. Unknown-file IDs use global retention. Cleanup is still triggered by builds; independent cleanup scheduling and SQL/history retention remain RETAIN-01. Retention is not a disk-space guarantee or permission to discard the last usable copy.

Local lookup admission uses generated worst-case JSON value sizes plus bounded result/envelope overhead. Both transports use this conservative budget because binary lookups may forward as JSON. A fetch batch can therefore receive HTTP413 below the1000-operation ceiling; send fewer operations. Rejection happens before value decoding/serialization and increments dcs_lookup_response_budget_rejected_total. It is never reported as a cache miss. This also bounds large field-name/value expansions; it is not a process-RAM ceiling.

File-source readers reject raw JSON string tokens above64KiB (including quotes) and numeric tokens above128 bytes before parser scratch buffers can grow unbounded. These limits apply to lexical input, in addition to typed row/allocation validation. Current fixed scalar/UUID representations fit well below them. Blocking extraction/build work retains its capacity permit if the awaiting caller is cancelled; another reader cannot start until the actual worker exits. The returned permit remains held through publication/activation. This does not forcibly interrupt an OS disk read.

SQL extraction validates result column count/types from metadata before consuming rows. Variable-width or wrong scalar types reject extraction; nullable scalar columns still fail if a required value is null. This prevents a wrong source schema from allocating an oversized text/blob row before typed conversion rejects it.

Verification: policy parsing/validation, retry bounds/reset, pacing/cancellation, JSON/binary batch parity, HTTP body limit, and download admission tests run with `cargo test --all-targets`. SQL integration is explicit through `scripts/test-sql.ps1`; ordinary tests skip it.

## Retention and expired idempotency keys

`retention` is a nested runtime policy object. Defaults: `cleanup_interval_seconds:60` (1..86400), `snapshot_generations:2` (2..100), `history_batch_size:1000` (1..10000), `history_seconds:null`, `retry_horizon_seconds:null`. Snapshot age remains the global/per-dataset retention setting. Both age and count must permit deletion; active, previous, fallback, SQL head and pending-publication files are always protected. Cleanup runs independently of builds. Builds and inbound downloads hold maintenance admission through their actual work; sharing violations are deferred and counted.

Control-history expiry is disabled unless `history_seconds` is explicitly set. It then requires an explicit `retry_horizon_seconds`, at least3600 seconds and no greater than history retention (maximum10 years). Local history expires only completed active records, measured from completion. SQL retention is leader-fenced, bounded per cycle and preserves pending/recent operations, referenced catalogue entries, current heads and recent per-dataset generations. Sequence/epoch high water and refresh intent revisions never reset. Apply migration005 before using these SQL features. A history record may remain longer because it is still referenced or a batch limit was reached.

Before SQL publication, the node persists `pending-publications.json`. Unknown outcomes remain protected across restart. Exclusive maintenance reconciles each pending generation under the SQL lease lock: a committed generation remains catalogued, and removing an abandoned reservation fences any delayed publication before its files become eligible for age cleanup. Invalid journals/history stop cleanup; repair from trusted state rather than deleting evidence. The journal has a1024-entry safety bound and blocks more builds until reconciliation succeeds.

After the configured horizon and terminal completion, an expired idempotency key can be treated as a new request; clients must never reuse expired keys. Keep the default unlimited history unless the business retry horizon is agreed. Export control-history backups through the database backup/archive process before enabling destructive expiry if long-term audit is required. This application does not delete or rotate external backups. `/admin/status` exposes the last maintenance result and removal counts; cleanup deferred/deleted counters remain in service telemetry.
