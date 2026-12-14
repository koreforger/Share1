# DCS Cache Platform — Requirements & Architecture

**DCS-CACHE-REQ | Revision 3.0 | 30 November 2026**  
Digital Crime Solutions · Consolidated implementation baseline, subject to review

## 1. Purpose and architectural principles
The platform provides high-volume transaction and fraud-processing applications with low-latency access to large, relatively stable reference datasets. SQL Server is authoritative; Rust builds immutable binary snapshots; C# reads local memory mappings or uses batched HTTP. NGINX provides a stable remote endpoint. A single elected writer publishes authoritative generations; any number of readers consume them. This avoids repeated SQL calls and HTTP round trips, shares OS file-backed pages between local processes, and limits allocation and deserialization costs. Rust is selected for predictable resource control, native file access, memory safety and concurrency; unsafe mapping code remains isolated and reviewed.

**Availability over freshness:** valid last-known-good data is preferable to no data. Preserve the last usable snapshot indefinitely during outages, including across restarts. Never treat a transport, authorization, corruption or schema failure as absence. Continue reads using stale validated data; expose its age and degradation. Suspend authoritative writes and publications when SQL leadership cannot be proven. No new consensus or messaging system is required.

## 2. Components and topology
| Component | Responsibility |
|---|---|
| dcs-app-service-memcache (Rust) | SQL loading, snapshot build/validation, lookups, HTTP, generation catalogue, lease, replication, mutation and reset coordination. |
| dcs-app-package-memlib (C#) | Typed dataset APIs, local mmap and remote transports, mixed batches, generation tracking and bounded remote negative cache. |
| SQL Server | Source of data, transactional lease/fencing, persistent generation authority, mutation audit/idempotency and durable refresh intent. |
| NGINX | Load balance ready read nodes; no leadership decisions or per-dataset routing intelligence. |
| Shared schema IDL and build tooling | Generate compatible Rust/C# contracts, codecs and dataset APIs; verify fixtures in CI. |

Deploy two or more service nodes with complete replicated datasets, not shards. Local clients share the local node's snapshot files; remote clients use HTTPS. A follower may forward a bounded request internally to a fresher peer or current leader. No public client must discover leaders. SQL unavailability prevents new authoritative publications and mutations but does not prevent validated reads. No automatic failback.

## 3. Functional requirements (original IDs retained)
| ID | Requirement |
|---|---|
| FR-001 | Configurable HTTP/HTTPS port and listener; production HTTPS. |
| FR-002 | Compile-time dataset registry with controlled SQL and mapping. |
| FR-003 | Any practical number of datasets within configured resources. |
| FR-004 | Existence, fetch, batch, dataset status and full authenticated snapshot transfer. |
| FR-005 | Independent scheduled and authorized on-demand refresh. |
| FR-006 | Immutable read-only memory-mapped snapshots. |
| FR-007 | Int64, GUID and string keys; flat fixed-width values first. |
| FR-008 | One logical request spans multiple datasets. |
| FR-009 | Selected datasets support authorized SQL-first REST mutations. |
| FR-010 | Two or more load-balanced nodes; one writer, eventual full replication. |
| FR-011 | Automatic takeover after SQL-confirmed expiry; no automatic failback. |
| FR-012 | Followers transparently forward mutations; no public NotLeader response. |
| FR-013 | Retain last validated snapshot indefinitely during upstream outages; never clear it to refresh. |
| FR-014 | Suspend writer operations without current SQL leadership proof. |
| FR-015 | Authoritative publication and mutations must be fenced within SQL transactions serialized against lease changes. |
| FR-016 | Activate only validated files matching committed catalogue metadata; normal activation never regresses. |
| FR-017 | Persistent, increasing per-dataset generation numbers; no reuse across failover. |
| FR-018 | Client high-water mark per dataset never decreases during process lifetime. |
| FR-019 | Remote requests include per-dataset preferred generation; prefer fresh data, permit marked stale fallback. |
| FR-020 | Never admit a negative result older than the known generation; isolate partitions by generation. |
| FR-021 | Background catalogue polling independent of requests; invalidate only changed datasets. |
| FR-022 | Bypass negative cache if authoritative metadata is too old; keep serving valid snapshots. |
| FR-023 | Authorized reset requests durable, non-destructive and forwarded to leader; retire only after replacement. |
| FR-024 | Shared language-neutral schema generates both language contracts and fixed layout codecs; CI parity mandatory. |
| FR-025 | Expose liveness, readiness, detailed freshness and operational telemetry; benchmark stampedes and test failover. |

## 4. Dataset and storage model
| Kind | Scope |
|---|---|
| Int64Set | Initial; sorted fixed-width signed keys. |
| GuidSet | Initial after Int64; canonical 16-byte encoding. |
| StringSet | Initial after fixed-width keys; explicit UTF-8, normalization, trimming, case and length rules. |
| FixedValueMap | Initial; key index corresponds to flat fixed-width value index. |
| VariableValueMap | Later initial release / next minor release, only if required; offset/length index. |
| Geospatial | DELAYED; establish spatial semantics first. |

Dataset definitions are compile-time; runtime configuration controls operational policy. Each generation uses one immutable file by default. 27 million int64 keys occupy 216 MB excluding header/padding; no initial sharding. Use sorted arrays and binary search; benchmark alternatives only if necessary. Include dataset ID, schema and format version, generation, epoch, timestamps, record count, region offsets/lengths and full SHA-256. Build offline, validate and flush, commit authoritative metadata, atomically activate a local manifest, replicate and retain previous valid data. Never overwrite a mapped snapshot. Local reads perform no network/SQL call; primitive existence lookup allocates no managed object after handle acquisition. Returned business values may be decoded/copied; no blanket zero-allocation promise for all APIs.

## 5. Client contract and consistency
Consumers ask business questions rather than reference cache names or topology. Example:
```csharp
var batch = lookupBatchFactory.Create();
var account = batch.Account.Exists(accountNumber);
var profile = batch.Profile.Fetch(customerNumber);
var username = batch.Username.Exists(userName);
await batch.SubmitAsync(cancellationToken);
```
Direct typed APIs and batch APIs use the same semantics. LocalOnly, RemoteOnly and Auto modes select transport per dataset; synchronous APIs require guaranteed local access, while async APIs are transport-agnostic. A batch can use different generations across datasets, but operations on one dataset should share a captured generation per execution group. The preferred generation is not a hard global consistency barrier. Return actual generation and stale/degraded diagnostics; stale data is usable, not falsely described as current. If no valid snapshot exists for a dataset, return DatasetUnavailable, never NotFound. No cross-dataset atomic snapshot is promised.

Negative caching is remote-only initially. Poll authoritative catalogue independently of lookups; apply atomic generation partition replacement and a bounded TTL/capacity. During metadata failure bypass cached misses, not the underlying service. A local snapshot may still be served stale. Readiness must not reject a valid snapshot solely because it is old; required datasets without any valid fallback make a node not ready. Per-dataset availability remains visible. Operators can reset/rebuild without destroying valid data.

## 6. Security, operations and deployment
Separate Reader, DatasetWriter, Administrator and replication/service permissions. Authenticate and authorize each dataset operation, forward signed caller context or approved service identity, audit mutations/admin actions, protect snapshot download as full-dataset access. Use TLS verification, filesystem ACLs and approved secret storage; no tokens or raw sensitive keys in logs. Restrict control tables and fenced stored procedures to service identities. SQL and NGINX deployment, certificates, Windows service accounts, local disk and backup/restore procedures are deployment prerequisites. NGINX redundancy is an operational decision; a single proxy is a remote-read single point of failure.

Health and telemetry distinguish liveness, read readiness, mutation availability, age, committed versus active generation, replication lag, SQL lease and errors, disk and memory pressure, negative cache hit rate and lookup latency. Freshness targets are per dataset, not hard expiration. Validate startup and rolling upgrades; retain compatible snapshots during schema transition.

## 7. Acceptance and delivery
See 04 for phased gates and benchmarks, 02 for authoritative service and binary protocol, 03 for SDK implementation. Required: local allocation-free existence; one external HTTP request for a normal multi-dataset batch (ten operations test); valid reads through rebuild, replication or SQL failure; corrupted/partial file never activated; no stale epoch commit; no regression of high-water marks; stale fallback accurately reported; same public async API regardless of transport. All performance claims require measurement on target Windows hardware.

## 8. Deferred scope and decision status
Geospatial, automatic sharding, delta overlays, perfect hash/roaring bitmap/Eytzinger index, compiled lookup plans, complex nested values, advanced consensus and request coalescing remain deferred until measured or concrete need. No distributed write-forwarding queues; durable SQL intent is not a new queue infrastructure. Proposed defaults in 02/03 and numerical acceptance targets in 04 require deployment owner validation. V3 is a design baseline, not proof of implemented or tested software.
