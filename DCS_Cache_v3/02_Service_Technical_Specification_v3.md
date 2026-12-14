# DCS Cache Service — Technical Specification

**DCS-CACHE-SVC-TS | Revision 3.0 | 30 November 2026**  
Rust service · dcs-app-service-memcache

## 1. Workspace and dependencies
Implement contract and single-node data path before cluster complexity. Suggested crates: memcache-domain (IDs/schema/errors), memcache-config, memcache-datasets, memcache-sql, memcache-snapshot, memcache-lookup, memcache-protocol, memcache-cluster, memcache-api and memcache-host. Maintain migrations, integration tests and generated shared contracts. Start with modules if separate crates add friction. Candidate dependencies: tokio, axum, tower, memmap2, serde, tracing, sha2; evaluate a supported SQL Server driver (Tiberius or approved alternative). Do not assume SQLx supports SQL Server. Validate versions, licensing, TLS and Windows authentication compatibility before selecting libraries. Windows service lifecycle, graceful shutdown and 64-bit deployment are required; Linux portability is desirable.

## 2. Dataset registry and onboarding
Single shared IDL describes permanent numeric DatasetId (u32, never reused), stable name, SchemaVersion, dataset kind, key/value encodings, stride/offsets, normalization, null representation and compatible versions. Generate deterministic Rust and C# definitions, codecs and fixtures. Rust-specific registry binds controlled SELECT/stored procedure, row mapper, validation and mutation policy. Conceptual DatasetDefinition trait exposes DATASET_ID, NAME, SCHEMA_VERSION, Key, Value, kind, sql, normalize_key, map_row and validate; use typed adapters for heterogeneous registry. No caller-supplied SQL or runtime structural schema changes.

Onboard by allocating ID, defining schema and business semantics, deciding duplicates (reject default; first/last wins only explicitly with deterministic source order), mapping SQL types, configuring connection/schedule/timeout/concurrency/criticality/retention and write permissions, generating client artefacts, validating fixtures and testing realistic volume. Strings specify UTF-8, max byte length, case, trim, Unicode normalization and normalization algorithm version. Nulls use explicit markers; never depend on native language object layout. Dataset policy includes desired freshness and allowed operations. Reject invalid rows by default; any alternative policy must be explicit and audited.

## 3. Configuration and resource budgets
Illustrative initial settings, all operational values configurable; secrets referenced, never embedded:
```yaml
service:
  node_id: CACHE01
  cluster_id: DCS-CACHE-PROD
  listen: 0.0.0.0:7196
  protocol: https
  snapshot_root: 'D:\DcsCache\Snapshots'
cluster:
  lease_duration_seconds: 10
  lease_renew_seconds: 3
  replication_peers: [CACHE02]
refresh:
  max_concurrent: 2
  jitter_seconds: 15
datasets:
  account:
    enabled: true
    refresh_interval_seconds: 300
    command_timeout_seconds: 180
    readiness_required: true
```
Also configure request limits, forwarding deadlines, per-dataset memory/build concurrency class, disk watermarks, retention age/count, replication bandwidth/concurrency, retry/backoff and startup warming. No hardcoded deployment values. Validate configuration and reject unsafe combinations. Use local storage; NVMe preferred where available, benchmark actual disks. Check disk headroom for active, previous, staged, replication partial and scratch files before starting work; throttle or defer rebuilds before endangering reads. Do not delete last valid snapshot to meet watermarks.

## 4. SQL authority and fencing
SQL Server is sole authority. LeaderLease has ClusterId nvarchar(100) PK, LeaderNodeId nvarchar(200), process incarnation ID, LeadershipEpoch bigint, LeaseUntilUtc datetime2(3), UpdatedUtc datetime2(3), RowVersion rowversion. Each process uses unique incarnation even if hostname repeats. Lease acquisition and renewal use SERIALIZABLE transaction or equivalent UPDLOCK/HOLDLOCK on the same row; read SQL UTC time after acquiring lock. If unowned/expired, increment epoch and assign node/incarnation; otherwise only same incarnation may renew unexpired lease. No automatic failback. An ambiguous SQL outcome is not proof. Stop accepting writer work on uncertainty; cancel ongoing work where possible. A paused old process cannot authorize publication or mutation. Local monotonic deadline is an additional conservative stop mechanism, not authority. Never hold lease lock during long file build or network transfer.

Control tables (logical schema; migrations and stored procedures implement these constraints):
| Table | Key and required fields |
|---|---|
| DatasetSequence | ClusterId, DatasetId PK; LastReservedGeneration bigint nonnegative. |
| GenerationCatalogue | ClusterId, DatasetId, GenerationId PK; epoch, schema, format, full hash, byte length, record count, source watermark, source read time, commit time, originating node/incarnation. Immutable committed rows. |
| DatasetHead | ClusterId, DatasetId PK; latest committed generation FK; monotonically advances only. |
| RefreshIntent | ClusterId, DatasetId PK; requested revision, satisfied revision, last error/attempt; durable coalesced work. |
| OperationLog | ClusterId, operation ID; caller/dataset/action, idempotency key and request fingerprint, outcome, target intent revision, timestamps, epoch; unique caller-scoped idempotency key. |

Generation reservation uses a short fenced transaction to increment the persistent sequence before build. Gaps are valid; never reuse a number. Publish only if proposed generation exceeds DatasetHead and reservation belongs to the authorized build. Serialize lease validation, catalogue insertion and head update in the same transaction. Store reservation identity/epoch durably (e.g. separate reservation row); no uncommitted generation is eligible for activation. Use consistent lock ordering (lease then dataset then operation rows). All critical write procedures validate current node, incarnation, epoch and unexpired SQL lease under locks; lease takeover cannot interleave with commit. A final check just before commit is useful, but correctness comes from serialization, not a check outside the transaction. Transactions should be short. Treat SQL commit timeout as unknown; query committed record by identity before retrying. SQL restore must not silently rewind counters or reuse generation IDs; recover maxima from trusted catalogue/snapshots or explicitly establish a new cluster identity and coordinated client reset. Normal failover uses same SQL authority.

## 5. Shared binary snapshot format
V3 defines fixed little-endian bytes, not native struct dumps. Shared IDL generates explicit offsets, sizes, encoders/decoders and language accessors; Protobuf is suitable for control messages, not direct fixed-stride mapped records. Rust repr(C) and C# explicit layout may be used only with generated size/offset checks; prefer explicit byte access. No 64-byte alignment per record. Align regions to 8 bytes (or larger only by explicit schema); header is 128 bytes. All reserved bytes zero. All unsigned size calculations checked, reject overflow and out-of-bounds. Generation and epoch positive signed-64 range to match SQL bigint.

| Offset (hex) | Bytes | Field |
|---|---:|---|
| 00 | 8 | Magic ASCII `MMCACHE\0` |
| 08 | 2 | Format major = 3 |
| 0A | 2 | Header length = 128 |
| 0C | 4 | DatasetId |
| 10 | 4 | SchemaVersion |
| 14 | 1 | DatasetKind |
| 15 | 1 | KeyEncoding |
| 16 | 1 | ValueEncoding |
| 17 | 1 | Endianness = 1 (little endian) |
| 18 | 8 | GenerationId |
| 20 | 8 | LeadershipEpoch |
| 28 | 8 | CreatedUtc Unix milliseconds |
| 30 | 8 | RecordCount |
| 38 | 8 | KeyRegionOffset |
| 40 | 8 | KeyRegionLength |
| 48 | 8 | ValueRegionOffset |
| 50 | 8 | ValueRegionLength |
| 58 | 32 | SHA-256 of whole file with these 32 bytes zeroed |
| 78 | 4 | Key stride (bytes) |
| 7C | 4 | Value stride (bytes; 0 for set) |

Header fields are independent of runtime object alignment. Initial enum proposal: kinds 1=set, 2=fixed map, 3=variable map; keys 1=int64, 2=GUID, 3=UTF-8; values 0=none, 1=fixed, 2=variable. Reject unknown combinations. Freeze enum/schema contract in phase 1. Fixed set: sorted key array; fixed map: sorted keys followed by parallel fixed values at ValueRegionOffset + index * ValueStride. Signed int64 compares numerically (not lexicographic little-endian bytes); GUID uses RFC canonical network-order bytes, compared lexicographically; C# must not use mixed-endian default Guid byte array. String set proposal: fixed 16-byte index entries (u64 absolute string offset, u32 length, u32 reserved), followed by UTF-8 byte pool within key region, sort by normalized UTF-8 bytes. Variable map later: fixed value index (u64 absolute offset, u32 length, u32 reserved) followed by value pool within value region. Validate every offset/length, nonoverlap, strides, sorted uniqueness, count, key encoding, schema, padding, hash, expected catalogue identity and total length. Empty sets are valid only when SQL read succeeded and dataset policy permits; suspicious row-count drops alert and can require approval before publication. Full hash is checked at build/receive and trusted startup; do not hash on every lookup.

## 6. Build, commit, activation and crash recovery
1. Current leader acquires per-dataset refresh guard, captures requested intent revision, reserves generation and records expected epoch. Only one build per dataset per leader; bound global concurrency.
2. Stream controlled SQL rows with timeout and consistent source read (snapshot isolation or agreed equivalent, not NOLOCK). Capture source watermark/consistent-read start and mutation intent revision visible to the source. Use bounded memory or temporary sorted runs; use SQL ordering only if canonical order is guaranteed. Sort and deduplicate deterministically; do not retain whole SQL row objects unnecessarily.
3. Write unique staging file with final reserved generation and epoch, explicit header and regions. Validate, compute full hash, write hash, flush file and metadata to durable local storage, reopen and independently validate. Never map/serve uncommitted staging data.
4. In short fenced SQL transaction insert immutable catalogue row and update DatasetHead atomically. Check reservation and monotonicity. On failure keep active data; orphan staged file is reclaimed after grace period and reconciliation. If outcome uncertain, resolve via SQL before activation.
5. After confirmed commit atomically replace local active manifest referencing exact immutable generation file and committed metadata; then swap in-process handle. Manifest is local cache of SQL authorization, not authority. Serialize activations per dataset and reject regression. Existing readers pin old handles. Publish events and schedule replication; no reader waits for peers.
6. On crash between commit and activation, reconcile catalogue and local staged/final files on restart; activate only matching committed data. If committed latest file lost with leader, locate a validated peer copy or build and commit a higher generation under current leader. Keep last usable snapshot meanwhile; never synthesize same generation with different bytes. Catalogue distinguishes committed head from node availability.
7. Persist locally verified committed metadata alongside snapshot for SQL-offline restart; validate against stored hash and schema. Protect metadata via ACL; never infer commitment from filename/header alone. If newest file corrupt, serve previously authorized fallback as degraded without lowering known head; track actual serving generation separately. Do not automatically reactivate an older file as new authoritative state. Record and alert fallback.

Windows: generation-specific files and atomic same-volume manifest replacement; explicitly test sharing flags, flush and crash recovery semantics. Never overwrite mapped bytes. No assumption that rename plus flush is a cross-resource transaction. Use recovery reconciliation to bridge SQL and filesystem.

## 7. Refresh and reset
Leader schedules independent dataset refreshes, jitter, bounded concurrency and per-dataset guards; coalesce scheduled/manual triggers into at most one pending follow-up build. Durable RefreshIntent revision increments for mutations and administrative requests; restart/new leader reconciles unsatisfied intents. Mark satisfied only for a committed build whose source read includes requested revision (capture intent before consistent source read; if source database differs, use a validated source watermark or conservative repeat). Never lose a newer request when completing an older build. Failures log attempt/error, backoff and retain old snapshot. Authorized reset is a durable forced rebuild, not deletion or immediate logical retirement: old generation remains serving and replicable until replacement validated. Operation status shows pending/building/committed/active/failed-retrying; reset can survive leader loss. No reset rewinds sequences or erases negative caches before new publication.

## 8. Replication and generation catalogue
Followers poll committed catalogue or receive authenticated hints; hints are not authority. Compare dataset, schema, generation, hash. Download via authenticated direct peer channel to unique .partial, never serve/map as active until complete and validated. Verify file length, header, full hash and committed metadata; flush and move to generation path, atomically activate if newer; report node active generation/readiness. Out-of-order transfers cannot replace newer active files. Resume ranges only when stable identity/hash/length are guaranteed; otherwise restart. Retain active plus at least one prior valid file and minimum configured age; keep files needed by in-flight downloads. A recovered node with valid stale required data can serve as degraded, not advertise latest unless verified. Prefer catch-up, do not make freshness a hard availability condition.

GET /v1/catalogue returns per-dataset latest committed generation, schema, authoritative verification time (SQL read timestamp), known node-active availability and degraded state. Servers refresh metadata asynchronously from SQL; return last verified values when offline with original timestamp and verification age, never refresh timestamp merely because HTTP succeeded. Use monotonic elapsed time on server/client with conservative transport age and bounded clock skew; if uncertain mark metadata unverified. Separate committed head, node-active generation and freshness. No SQL query on every business lookup. Metadata authorization follows dataset permissions.

## 9. Lookup engine and HTTP contract
Binary search over mapped fixed-width keys, no business object materialization for exists. For fixed maps index corresponding value; borrow only within pinned handle lifetime. Validate key type/length and normalize consistently. Rust uses Arc-style handles with safe lifetime acquisition. Use synchronous cheap operations on request worker or bounded CPU pool based on measurement; isolate blocking page faults/build work from async executor if necessary.

| Endpoint | Function |
|---|---|
| GET /health/live | Process/event loop liveness. |
| GET /health/ready | Required dataset read availability, degraded metadata. |
| GET /health/cache | Detailed protected state, freshness and lease. |
| GET /v1/datasets | Authorized dataset catalogue/status. |
| GET /v1/catalogue | Lightweight authoritative generation metadata. |
| POST /v1/lookups | Single or mixed dataset binary batch. |
| GET /v1/datasets/{id}/snapshots/{generation} | Authorized snapshot download/replication. |
| POST /v1/admin/datasets/{id}/reload | Durable immediate refresh intent; forward. |
| POST /v1/admin/datasets/{id}/reset | Non-destructive forced rebuild; forward. |
| POST/PUT/DELETE /v1/admin/datasets/{id}/items | Authorized SQL-first mutations; forward. |
| GET /v1/admin/operations/{id} | Authorized operation status. |

Management JSON remains versioned; shared Protobuf schema may encode control-plane messages where appropriate. Lookup binary envelope proposal (freeze with fixtures in phase 1): little endian header: magic 4 bytes `DCL3`, u16 protocol major=3, u16 flags=0, 16-byte canonical request UUID, u32 operation count. Request record: u32 record byte length (excluding length field), u32 operation ID, u32 DatasetId, u32 SchemaVersion, u8 opcode (1 exists, 2 fetch), 3 reserved zero bytes, i64 MinPreferredGeneration (0 unknown), u32 key byte length, canonical key bytes. Response same header with response flag=1; record: u32 length, u32 operation ID, u32 DatasetId, u32 SchemaVersion, i64 actual generation (0 unavailable), u8 status, u8 stale/degraded flags (bit 0 stale, bit 1 freshness unknown), u16 reserved, u32 value length, value bytes. Status codes proposal: 1 Found, 2 NotFound, 3 DatasetUnavailable, 4 InvalidKey, 5 SchemaMismatch, 6 NotAuthorised, 7 Failed. Exists returns no value; fetch returns canonical value bytes. Include diagnostic correlation via request ID; administrative MutationCommitted is not a lookup status. Limit body, op count, key/value and response lengths; reject malformed envelopes before unbounded allocations; reject duplicate op IDs, unknown mandatory flags and unexpected trailing bytes. Per-operation invalid key/schema/auth errors remain distinct. HTTP-level auth, malformed envelope, overload and technical failures use appropriate status, never NotFound for data absence unless operation status says so.

Group by dataset, capture one active generation per group. Compare preferred generation per dataset (max requested in group). If local valid data is behind, optionally forward group once to an authenticated known fresher peer using remaining deadline and no forwarding loops. If no fresher response, serve validated local stale data, mark actual generation and degradation; do not fail simply for being behind. If no valid local data, attempt peer then DatasetUnavailable. Return original operation IDs/order. NGINX only routes ready nodes; no custom header routing or global scalar generation for multi-dataset batches. One public HTTP exchange remains normal; internal forwarding is bounded and measured. No SQL on read path.

## 10. Mutations and follower forwarding
Any ready node accepts authorized mutation/reload/reset; follower resolves current leader from SQL lease state and forwards original caller identity using signed internal context or approved service identity. Direct internal endpoint, no public NGINX loop, bounded timeout and at most one topology refresh/retry. Public response never asks caller to discover leader. Require stable idempotency key for mutation and admin intent; preserve across retry. SQL transaction locks lease and verifies incarnation/epoch, authorizes dataset, validates request, applies mutation, audit, idempotency outcome and increments durable refresh revision in same transaction. Reuse stored outcome for same key/fingerprint; reject key reuse with different payload. Unknown commit outcome reconciled by key before retry. Keep idempotency records for configured retry horizon, document expiry; client must not reuse expired keys. If data and lease are not in same transactional SQL authority, deployment must establish equivalent atomic fencing before enabling writes (otherwise disable mutations).

Return committed operation ID after SQL commit; snapshot visibility asynchronous. Optional bounded waitForGeneration checks actual source intent revision, not merely any higher generation. Status reports committed-not-published and active state by node. No in-place snapshot edits. No complex distributed mutation queue; durable intent is SQL state. Delta overlays delayed until measured rebuild latency violates approved visibility target.

## 11. Readiness, retention, security and diagnostics
| Condition | Readiness |
|---|---|
| No valid required dataset | Not ready; partial dataset status explicit. |
| Valid required data, SQL down or lease transition | Read-ready, degraded; mutations unavailable. |
| Replication behind | Read-ready, degraded; prefer newer peer where feasible. |
| Corrupt snapshot with valid prior fallback | Read-ready, degraded; alert and repair. |
| Mutation forwarding fails | Read-ready; technical mutation failure. |

Retain active and one previous valid generation minimum plus age policy; never remove sole valid copy. Release service handles only after readers finish. On Windows external C# processes can hold files; attempt safe deletion only when eligible, defer sharing violations, alert long-lived locks and disk thresholds. On Linux unlink semantics differ; retain policy regardless. Cleanup abandoned reservations/build/partial files only after age and authoritative reconciliation; protect active files and downloads. Restrict snapshot paths to controlled roots, avoid traversal, enforce least privilege, TLS, dataset-level auth, separate replication access and audit. Do not log sensitive keys. Monitor leadership epoch, renew latency, commit/activation/replication lag, source age, row counts, build phases, failure reason, disk space, handle retention, request latency/throughput, peer forwarding and degraded results. Separate readiness from mutation capability.

## 12. Verification and delayed items
Mandatory golden fixtures, property tests for ordering/overflow/malformed input, empty and boundary records, 27-million-record benchmark, corruption/truncation/duplicate tests, lease pause and failover, interrupted replication, disk exhaustion, restart at each publication boundary, idempotency and commit-before-refresh crash, NGINX readiness and security tests. See roadmap for gates. Delay geospatial, sharding, delta overlay, advanced index, compiled plans and external consensus until measured triggers. No library or benchmark is represented as validated yet.
