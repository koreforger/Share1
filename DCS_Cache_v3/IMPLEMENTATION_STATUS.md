# Implementation and acceptance status

The repository now implements the requested illustrative datasets end to end. This is a working development release, not a claim that every production exit gate in the original V3 roadmap has been certified.

| Area | Implemented | Verification |
|---|---|---|
| Contracts | Deterministic Rust/C# structs, explicit codecs, interfaces, typed sync/async and batches | Golden values, generator validation and checked-in drift tests |
| Storage | Immutable mmap, full hash/header/order validation, independent dataset recovery, persistent generations, atomic manifest activation, retained fallback and safe reader lifetime | Rust corrupt-head/pinned-reader tests; live C# mmap/fallback/allocation tests |
| Query | Int64 set/map, exact geographic composite and spherical KD proximity | Mixed JSON/binary/mmap parity; poles/antimeridian/accuracy; 33m sparse account benchmark |
| SQL | Snapshot-isolated extraction, source allocation bounds, lease/incarnation fencing, persistent reservations, committed manifests | Live Docker SQL stale-writer/reservation/publication/mutation tests |
| Admin | SQL-first CRUD, durable reload/reset intent, caller-scoped idempotency, audit and activation polling | Duplicate keys/conflicts, forwarded operations and refresh tests |
| Cluster | Renewal, bounded one-hop read preference, authenticated streaming replication, write forwarding, lease failover, higher-generation repair | Two-node replication/failover/rejoin; lost corrupt head repair; SQL-offline restart |
| SDK | LocalOnly/RemoteOnly/Auto, partial batch completion, bounded DCL3/JSON, cluster identity, generation high water, bounded negative cache with independent metadata polling | Live parity, no HTTP local reads, zero primitive allocations, stale metadata/cache capacity, safe read retry, DI singleton |
| Host/security | Dataset-scoped hashed bearer rules, separate replication role, native TLS/reload, request/build/download bounds, resources and Prometheus, SCM host | Authorization tests, native TLS trust/rejection; Windows compile and interactive execution |
| UI | Embedded Vue3 overview, exact Int64 query explorer, durable reload/reset, SQL CRUD, operation history, resource counters | Browser exercised auth, max-Int64 lookup, dataset reload and active status |
| Stress | Closed/open-loop correctness oracle, concurrency ramps, JSON/binary/mmap, direct/batch, refresh overlap, client/server memory/CPU/GC timelines | Reports under benchmarks/results; benchmark report distinguishes warmed mapping from private RAM |

Production acceptance still needs owner-defined SLOs; production data/isolation and extraction performance; prolonged soak and cold/page-pressure tests; exhaustive freeze/crash-at-each-commit-boundary fault injection; proxy/rolling upgrade/rollback drills; target Windows SCM/account/ACL installation; production certificate rotation; real SQL backup/restore rehearsal; and security review. A short local benchmark does not replace these gates. Test workloads use synthetic file sources at full volume and a small real SQL integration dataset, not a 33m-row SQL source extraction.

Deferred scope from V3 remains deferred: sharding, delta snapshots, distributed negative cache, variable-size values, arbitrary runtime schemas/SQL, advanced index variants and automatic reconciliation of arbitrary SQL backup restores. Generated file/SQL bindings now support additional registered sets/fixed value records without core edits. SQL registration requires an operator-reviewed contract and coordinated deployment; explicit fingerprint-proven rolling decoder compatibility is implemented and tested locally; deployed rollout qualification remains open. See EXTENDING_CACHES.md and the source-of-truth ROADMAP.md. Geo snapshot kind4 is a documented extension with strict compatibility rejection.
