# DCS Cache Platform — Risk Register & Delivery Roadmap

**DCS-CACHE-RISK | Revision 3.0 | 30 November 2026**  
Digital Crime Solutions · Design verification and implementation gates

## 1. Consolidated risk register
Severity is a design assessment, not a measured failure probability. Each mitigation is specified in 01–03; verification remains outstanding until tests pass.

| ID / risk | Severity | Mitigation and verification |
|---|---|---|
| R01 Negative cache staleness/stampede | High | Independent catalogue poll, authoritative age, atomic per-dataset partitions, TTL/capacity; all-negative test, late response race and spike benchmark. |
| R02 Generation regression | High | Persistent reserved sequence, SQL head CAS under lock, high-water mark, per-dataset preferred routing; out-of-order replication and delayed result tests. |
| R03 Infrastructure outage | High | Retain validated last-known-good indefinitely; no error-as-absence; suspend writes, test SQL/proxy/peer failures and restart. |
| R04 Binary drift | High | Single IDL, explicit offsets/full hash, generated codecs and fixtures; test GUID, signed ordering, nulls, strings and mixed versions. |
| R05 Split-brain publication | High | Same-row serialized SQL fencing for publication and mutation; freeze old leader across expiry, attempt stale commit; zero unauthorized commits. |
| R06 Commit versus filesystem crash | High | Reserve before build, durable staged file, commit metadata before activation, reconcile on restart; fail at every transition including lost leader disk. |
| R07 Generation-aware routing | Medium–High | Simple NGINX, bounded service forwarding, explicit stale fallback; mixed-dataset and unavailable-peer tests. |
| R08 Mutation visibility/idempotency | High | Fenced transaction includes durable intent, audit and outcome; reconcile uncertain commit, follow-up builds and failover; no duplicate effects. |
| R09 Refresh resource pressure | High | Consistent SQL read, bounded sort/build concurrency and disk budgets; realistic load during refresh, measure version store, CPU, I/O and memory. |
| R10 Windows mmap lifecycle | Medium–High | Immutable names, safe handles, atomic manifests, deferred deletion and disk alarms; multiprocess Windows stress and crash tests. |
| R11 Catalogue false freshness | Medium–High | Authority verification age distinct from HTTP success, bypass negative cache under uncertainty; SQL-down follower tests. |
| R12 Reset semantics | Medium | Durable coalesced intent, no deletion, retain old until validated replacement; crash/failure and repeated reset tests. |
| R13 Rolling upgrade | High | Explicit protocol/schema versions, compatible readers or dual remote codecs; rolling matrix and rollback. |
| R14 Operational visibility | Medium–High | Readiness separated from freshness/mutation capability; dashboards and alerts for age, skew, errors and capacity; simulated incidents. |
| R15 Security and permissions | High | TLS, dataset auth, scoped identity, ACL, signed forwarding, audit, restricted SQL procedures; negative authorization and path tests. |
| R16 SQL restore / sequence rollback | High | Preserve generation/epoch monotonicity or explicit new cluster identity and coordinated reset; restore drill. |
| R17 Proxy and driver dependency | Medium–High | Validate SQL driver and auth on Windows, deploy redundant proxy if required, verify actual NGINX health behavior; failover drill. |

## 2. Delivery phases
Preserve the original staged development approach while bringing contract and fencing decisions forward. Do not implement every deferred optimization before measuring. Exit gates are mandatory, not claims of completion.

### Phase 1 — Contracts, SQL authority and single-node core
Freeze IDL, binary offsets/enums, request/response framing and SQL migrations/procedures; test sequence reservations, fencing and compatibility fixtures. Build Rust core with config, Int64Set/fixed Int64Map, controlled SQL streaming, validated immutable snapshots and atomic local activation. Expose basic HTTP and health. Gate: golden fixtures pass in Rust and C#, stale epoch transaction fails, crash recovery does not lose last good snapshot. Driver/Windows service/SQL isolation validated on target environment.

### Phase 2 — Rust performance and remote batch engine
Implement grouped binary lookups, GUID/string support, request bounds, management APIs and benchmark actual 27-million-row dataset. Test SQL extraction, sorting, validation, file flush and warm/cold mmap behavior. Gate: parity, realistic volume, normal batch uses one public request, resource budgets agreed and measured. No advanced index without evidence.

### Phase 3 — C# local SDK
Generated domain interfaces, safe read-only mmap, generation manager, typed direct/batch operations and startup diagnostics. Gate: local allocation-free primitive existence, malformed fixture rejection, concurrent reader safety, Windows locked-file/retention tests; no use-after-disposal.

### Phase 4 — C# remote SDK and negative cache
Remote binary client, mixed transports, catalogue polling, high-water/partition state and failure semantics. Gate: all-negative workload discovers new generation, late old result cannot pollute current partition, stale metadata bypass, mixed batches and partial failure behavior, TTL/capacity bounds. Measure benefits with negative cache enabled/disabled.

### Phase 5 — Cluster and replication
Activate SQL lease renewal/failover and committed catalogue authority, follower replication, NGINX readiness, internal generation-aware routing, non-destructive reset and durable intent. Implement follower forwarding infrastructure and test with administrative reload/reset before enabling data mutation. Gate: freeze/partition leader at every publish boundary; zero unauthorized commits; no regression; valid old data remains readable during resets and peer/SQL failure; recovery after committed head lost; proxy and rolling deployment tests.

### Phase 6 — Mutations and production hardening
Authorized create/update/delete, transactional fencing/idempotency/audit and durable refresh intent, status endpoint and optional bounded wait. Test commit-before-response, commit-before-refresh and duplicate forwarding. Run combined chaos/stampede/resource tests, security checks and operator runbooks. Gate: no duplicate committed effects or lost intents; mutation visibility meets agreed per-dataset targets; deploy/rollback drill succeeds. No production sign-off until all applicable gates and owner-defined performance targets pass.

## 3. Verification matrix
| Scenario | Required observable result |
|---|---|
| Old leader paused after lease check, new leader acquires epoch | Old epoch cannot commit catalogue or SQL mutation; old authorized data can still be read. |
| SQL commit succeeds but response lost | Reconcile by reservation/idempotency identity; no duplicate commit or generation reuse. |
| Crash after catalogue commit before activation/replication | Recover exact matching file or rebuild higher generation; previous valid snapshot remains usable. |
| Corrupt, truncated or interrupted download | No activation; previous snapshot retained; alert and retry. |
| Out-of-order follower transfer | No normal active generation regression. |
| All C# requests hit negative cache | Independent poll observes newer authoritative generation and invalidates affected partition. |
| Follower returns old catalogue while SQL unavailable | Verification age not renewed; negative bypass; validated snapshot reads continue. |
| Old negative response arrives after invalidation | Cannot enter active partition or lower high-water mark. |
| Mixed batch hits multiple datasets at unequal generations | One normal public request; bounded internal forwarding; actual per-op generation and stale flags. |
| Disk full / SQL timeout / suspicious empty source | Fail build safely; old valid file remains; alert and backoff. |
| Reset while serving traffic, then leader crash | Durable intent survives; no destructive purge. |
| Mutation retry after ambiguous commit | Same outcome for same key/payload; no second change; pending intent persists. |
| Windows client holds previous map during cleanup | No invalidation of live handle; deletion deferred, alarm if retention grows. |
| Older client meets incompatible schema | Compatible fallback or explicit technical error, never false absence. |

## 4. Benchmark and acceptance targets
Baseline with actual datasets and key distributions, warm/cold page cache, concurrent readers, refresh/replication running, hits/misses and realistic 10+ operation batches. Compare existing solution, Rust remote, C# mmap and negative cache enabled/disabled. Record CPU, working set, shared file-backed pages, private allocations, page faults, SQL load, version-store growth, disk/network throughput, build duration, replication lag, queue lengths and P50/P95/P99 latency. Record hardware, OS, disk, network, dataset schema and test seed. Run Windows first; repeat on Linux before supporting it.

Hard gates: zero unauthorized publication/mutation commits; no corrupt/partial activation; no false NotFound caused by technical failures; no normal generation regression; zero managed allocations per primitive local existence after handle acquisition; one public HTTP request for ordinary ten-operation remote batch; retain valid data through failure. Test reset under sustained traffic with no failures attributable to reset when valid snapshots remain. Do not claim universal zero downtime or zero-copy for every operation.

Numerical latency, sustained throughput, build/replication duration, mutation visibility, CPU/RAM/disk budgets and desired age targets are not specified by the source documents. Set measurable targets with deployment owner after baseline; record P95/P99 and peak during refresh, not only average. Proposed initial configuration values are not performance guarantees. Stampede acceptance requires measured peak impact within agreed resource/latency limits; add coalescing only if needed.

## 5. Deployment and operational checklist
Confirm SQL driver/auth/TLS, database permissions and transactional colocation; deploy SQL migrations before cluster enablement. Provision Windows service identities, snapshot root ACLs, certificates and rotation, disk headroom, protected logs and metrics. Validate NGINX edition/configuration supports required readiness behavior (use external health-aware orchestration if needed); no dataset-routing logic in proxy. Document redundant proxy option. Verify node IDs and process incarnations, configured peers, clock monitoring, schema versions and compatible clients. Warm or recover required snapshots before accepting traffic; stale valid snapshots may be read-ready. Run canary then rolling upgrades, preserve compatible artifacts and test rollback. Operators need runbooks for SQL outage, lease transition, missing/corrupt head, stuck refresh intent, disk pressure, locked files, schema mismatch and sequence restore. No emergency reset may delete the only valid dataset.

## 6. Deliberate trade-offs and change trace
No external Raft/Paxos cluster, no distributed forwarding queues, no request coalescing until measured. Preserve original dataset APIs, transport choices, onboarding, security, batch protocol, retention and deferred features. V2 FR-01–12 are incorporated as V3 FR-013–024 (related requirements grouped by intent, not a one-to-one numbering mapping); observability/chaos/stampede requirements are FR-025 and gates above. V3 replaces UUID generation ordering with persistent SQL sequence; changes V2 allocation-after-build to reserve-before-build; expands truncated 64-byte header to full 128-byte contract; removes per-record 64-byte alignment; moves preferred generation from scalar header to per-operation field; places freshness routing in service; makes invalidation atomic and verification authoritative; clarifies reset as durable rebuild, not purge. Original lease defaults, negative TTL/capacity and suggested polling values remain configurable proposals. New SQL schemas, binary offsets, enum values, protocol framing, intent bookkeeping and forwarding policy are engineering proposals introduced to resolve gaps; freeze them in phase 1 after owner review. This package is consolidated design, not implementation validation.

Source basis: DCS Cache Platform Requirements and Architecture v1.0; DCS Cache Service Technical Specification v1.0; DCS Cache Client Technical Specification v1.0; System Requirements Specification v2.0; Architecture and Low-Level Design v2.0; Risk Register, Verification Plan and Roadmap v2.0; architecture review discussion on November 30, 2026. Some V2 table cells were visibly clipped/overlapping; the visible provisions and prior discussion establish intended changes, but unreadable text is not represented as verbatim recovered material.
