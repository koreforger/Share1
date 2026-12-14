# DCS Cache Client — Technical Specification

**DCS-CACHE-CLI-TS | Revision 3.0 | 30 November 2026**  
C# SDK · dcs-app-package-memlib

## 1. Public API and project boundaries
The public API is strongly typed and dataset-centric; callers do not specify cache names, generation identifiers, serialization or servers. Target the lowest approved modern .NET LTS that supports required APIs; confirm target and Windows deployment support before packaging. Nullable references, cancellation, dependency injection and strict linting are required. Keep separate abstractions for generation management, transport, codec and execution; no global mutable service locator. Suggested projects/namespaces: Dcs.MemLib.Abstractions, Generated, Core, Local, Remote, Generation, NegativeCache, CodeGen, Tests. Separate privileged admin client surface.

```csharp
services.AddDcsMemLib(options =>
{
    options.Mode = AccessMode.Auto;
    options.LocalSnapshotRoot = @"D:\DcsCache\Snapshots";
    options.RemoteBaseAddress = new Uri("https://dcs-memcache/");
    options.NegativeCacheTtl = TimeSpan.FromMinutes(5);
    options.NegativeCacheCapacityPerDataset = 100_000;
});
```
Illustrative defaults; configuration must be validated and per-dataset overrides supported. Use singleton thread-safe dataset accessors where appropriate; register one background generation worker per configured endpoint/security scope, not per dataset or request.

```csharp
public interface IAccount
{
    bool Exists(long accountNumber);
    ValueTask<bool> ExistsAsync(long accountNumber,
        CancellationToken ct = default);
    ValueTask<ExistsManyResult<long>> ExistsManyAsync(
        ReadOnlyMemory<long> keys, CancellationToken ct = default);
}
public interface IProfile
{
    ProfileRecord? Fetch(long customerNumber);
    ValueTask<ProfileRecord?> FetchAsync(long customerNumber,
        CancellationToken ct = default);
    bool TryFetch(long customerNumber, out ProfileRecord value);
}
```
Synchronous methods are local-only fast paths; never block on remote I/O. Throw a clear transport-requires-async exception where local access is not guaranteed. Use async methods in transport-agnostic code. Ordinary NotFound is false/null, not an exception. A stale result remains a result from a valid generation; optionally expose typed diagnostic metadata without changing simple business return types.

## 2. Schema generation and onboarding
Consume shared IDL from the authoritative contract repository (02). Verify permanent numeric DatasetId, supported SchemaVersion, canonical key encoding, value offsets/stride, explicit null markers, signed numeric and GUID ordering, string normalization. Generate deterministic interfaces, wrappers, records, batch builder extensions, codecs and golden fixtures. Do not rely on CLR object layout or ordinary Protobuf wire format for mapped bytes. No Reflection.Emit or runtime schema discovery required. Generate explicit field decoding or validated blittable layout; check sizeof/offset/stride in both languages. Source generator or build-time generator is acceptable, outputs reproducible in CI. CI verifies actual Rust files with C# decoder and identical logical local/remote answers. New dataset requires registry binding, unit/property tests, compatibility checks and deployment package release.

## 3. Transport selection and local memory mapping
LocalOnly, RemoteOnly, Auto. Auto resolves independently per dataset: prefer compatible validated local snapshot, even stale during upstream outage; if missing/incompatible, use remote. A configurable freshness preference may attempt fresher remote when available without discarding valid local fallback. Local corruption logs high severity; use validated previous snapshot or remote according to policy. Never hide technical failure as absence. Expose actual transport, generation and degraded diagnostics. Do not perform filesystem reads/validation on every lookup; use cached handles and background generation manager.

Open mapping read-only with least-privilege ACLs and explicit sharing flags tested on Windows. Validate header, dataset, schema, expected committed manifest metadata, lengths, offsets and count using checked arithmetic before view access. Validate hash according to trusted snapshot acceptance policy; do not hash on each lookup. Never map uncommitted/partial files as serving data. Restrict unsafe code to reviewed internal namespace/assembly. Use sorted array binary search and explicit field decode. Primitive local exists should be allocation-free after acquiring handle; returning records can copy/decode; no public Span, pointer, accessor or ref struct outlives operation. Do not expose writable views.

Use immutable generation handles with safe reference acquisition and release: acquire under short lock or atomic reference protocol that cannot resurrect a disposed mapping; atomically replace current handle; retire old after all readers release; dispose candidate that loses an activation race. No consumer manages mapping lifetime. Periodic manifest polling is correctness mechanism; FileSystemWatcher only accelerates. Read complete manifest defensively, open and validate target, compare generation with active/high-water state, activate only authorized newer file. Existing readers continue on pinned handles. On corrupt new file keep old. Explicit degraded fallback may serve an older authorized generation without decreasing high-water mark. Across restart initialize from validated local manifest and latest available catalogue, not untrusted filename. Old in-process mappings are released after readers finish; service handles cross-process Windows deletion retry.

## 4. Remote execution
Shared HttpClient via IHttpClientFactory or equivalent long-lived handler. HTTPS with identity/TLS validation; HTTP/2 where supported, independent application binary envelope. Use protocol in 02, numeric dataset IDs, schema, operation ID, canonical bytes and per-dataset MinPreferredGeneration. Validate response length, envelope/version/request ID, operation IDs (exact expected set, no duplicates), dataset/schema, statuses, actual generations and value lengths before decoding. One bounded safe retry for idempotent reads when no valid response; obey overall deadline and cancellation. Never silently retry mutations without stable idempotency key. Do not use a stale response to lower known generation. Accept explicitly degraded valid answers when fresher data unavailable; never cache their negative result if below high-water mark or metadata unverified. No per-request SQL or catalogue call in normal path.

## 5. Generation tracking and negative cache
Per dataset maintain one immutable state containing MaxSeenGeneration, metadata verification state and generation-specific negative-cache partition. Publish with compare-and-swap or synchronized equivalent; Interlocked/volatile on the number alone does not coordinate dictionary state. High-water mark increases only from trusted committed catalogue or validated serving response; never regress due to delayed messages. Latest known committed generation and actual serving generation are separate. A fallback can serve older data without lowering high-water mark.

Background GET /v1/catalogue independent of lookup traffic (even if all requests are cache hits). Suggested configurable interval 5–10 seconds with random 0–20% jitter, max metadata staleness 30 seconds, bounded timeout/backoff. Use authoritative verification timestamp/age from 02; successful HTTP alone is not freshness proof. A lower/older catalogue response cannot overwrite newer state or make its verification fresh. Track verification age conservatively with monotonic elapsed time; if uncertain, bypass negative caching. Start with negative cache disabled until trustworthy metadata is obtained; stale metadata disables cache reads and admissions, not underlying lookups. Resume only with valid freshness and generation state. Poll once per service/security scope and obtain all authorized dataset entries; per-dataset state isolated. Include known generation on remote operations, not a scalar header for entire batch.

Negative cache stores only confirmed NotFound from current known generation, with valid metadata. Key logically dataset + generation + canonical key, isolated by endpoint/security scope; no local mmap negative cache initially. Defaults: 5-minute absolute TTL and 100,000 entries per dataset, configurable; global capacity/memory budget also enforced. Approximate LRU or segmented clock acceptable; no global hot-path lock. Never extend TTL simply on hit. Technical failures, schema/auth errors, timeouts and stale lower-generation misses are ineligible. Invalidation is dataset-specific atomic partition replacement; retire old partitions safely within global budget. A late insertion into a retired partition must never become visible to current readers. Before accepting cache hit or admitting a miss, capture state and verify still current at operation linearization; if changed, bypass/retry within budget. In-flight operations may finish against captured generation, but must not repopulate active partition. If remote result advances generation during a batch, re-evaluate cached misses for that dataset before returning (bounded requery or explicit stale diagnostic under fallback policy). Stampede benchmark before adding coalescing; jitter polling reduces synchronized invalidation but does not guarantee elimination of spikes.

## 6. Typed batching and execution
```csharp
var batch = lookupBatchFactory.Create();
LookupHandle<bool> account = batch.Account.Exists(accountNumber);
FetchHandle<ProfileRecord> profile = batch.Profile.Fetch(customerNumber);
LookupHandle<bool> username = batch.Username.Exists(userName);
await batch.SubmitAsync(cancellationToken);
if (account.Value && profile.Found)
{
    ProfileRecord value = profile.Value;
}
```
Each operation returns a typed handle bound to a unique operation ID; repeated datasets/keys allowed. Builders are not thread-safe; freeze once on submit, no additions thereafter. Handles cannot be read before completion and become immutable. One operation failure must not erase independent successful operations.

1. Freeze builder; validate op/key/payload limits and schema; capture transport and generation state by dataset.
2. Execute local groups with one pinned generation per group; group remote operations; apply eligible negative hits before encoding. Deduplication optional only if results mapped to every original ID.
3. Send remaining operations in one binary HTTP request to NGINX; if all are valid negative hits, no business HTTP request is needed. Background catalogue polling still runs.
4. Decode per-operation results, update high-water marks atomically and complete handles. If newer generation conflicts with earlier cached misses, use bounded reconciliation described in section 5; under exceptional transitions an additional HTTP exchange may be necessary. Keep actual generation metadata and stale flags; do not claim a globally atomic batch.
5. Complete after local and remote groups finish, preserving partial failures. Whole remote transport failure may throw SubmitAsync with completed local handles accessible via explicit result/status contract; unresolved remote handles carry technical failure, not false. Cancellation leaves pending handles canceled. Define exact exception/status contract in generated SDK tests.

| Result | Behavior |
|---|---|
| Found | True or typed value; optional stale diagnostics. |
| NotFound | False/null; cache only eligible current generation. |
| DatasetUnavailable | Technical failure; no usable generation. |
| InvalidKey | Per-operation validation failure. |
| SchemaMismatch | Technical incompatibility; high-severity diagnostic. |
| NotAuthorised | Permission error; never cache. |
| Failed | Preserve correlation ID; never cache. |
| Transport failure | Bounded retry then typed exception/status; preserve completed local results. |

Direct async APIs share the batch execution/codec/transport engine; single direct operation need not allocate a public builder. Stable exceptions include DcsLookupTransportException, DcsSnapshotCorruptException, DcsSchemaMismatchException and DcsDatasetUnavailableException. No throwing for ordinary absence. Expose per-operation result status for mixed/partial results; Value access on failed handles must throw or explicitly require result inspection, never default silently.

## 7. End-to-end usage
```csharp
public sealed class FraudCheck
{
    private readonly ILookupBatchFactory _batches;

    public FraudCheck(ILookupBatchFactory batches) => _batches = batches;

    public async ValueTask<FraudContext> BuildAsync(
        long accountNumber, long customerNumber, string userName,
        CancellationToken cancellationToken)
    {
        var batch = _batches.Create();
        var account = batch.Account.Exists(accountNumber);
        var profile = batch.Profile.Fetch(customerNumber);
        var username = batch.Username.Exists(userName);
        await batch.SubmitAsync(cancellationToken);
        return new FraudContext(
            AccountExists: account.Value,
            Profile: profile.Found ? profile.Value : null,
            UsernameExists: username.Value);
    }
}
```
Same business code for local, remote or mixed batches. Example assumes successful operations; production consumers define their own handling for technical exceptions and optional degradation diagnostics.

## 8. Compatibility, packaging and security
New dataset is additive; renaming preserves stable ID and migration compatibility. Offset/type change increments schema; reader supports explicit decoder version range, not implicit layout matching. Optional fields require explicit compatibility rule. Protocol extensions use lengths/version and reserved optional flags; unsupported mandatory versions fail safely. Retire datasets after deprecation. Roll out compatible server support before new clients; retain compatible previous snapshots or provide compatible remote codec during transition. A v1/v2 snapshot must not be interpreted as v3 without explicit converter/decoder. Test old/new client-service combinations before removing old support. Publish package only after cross-language CI passes. Prefer .NET LTS approved by deployment owner. Credentials never logged; filesystem ACL read-only, TLS chain verified, no per-operation arbitrary endpoint/path/dataset override. Separate privileged admin surface. A local file grants full dataset access; enforce host permissions accordingly.

## 9. Telemetry and acceptance
Counters/timers: local/remote volume, P50/P95/P99 latency, batch size, not-found, negative hit/admission/eviction, invalidation spikes, metadata age, generation switches, stale fallback and error classes. Startup list of datasets/modes/compatible generations; optional Activity tags and diagnostic result. No sensitive keys or tokens by default. Mandatory tests: golden files across every encoding, property tests for empty/single/max/malformed records, local/remote parity, concurrent generation swaps including disposal race, metadata expiry, all-negative workload, delayed stale response, race admission after invalidation, bounded capacity/TTL, mixed batches/repeated keys/partial failures, cancellation/retry and malformed protocol. Test allocation-free existence after acquisition; one external HTTP request in normal multi-dataset batch. Verify no reads outside validated mapped regions and Windows cleanup under multiple processes.

## 10. Delayed client items
Compiled LookupPlan (only if batch overhead measured); local negative cache (only if mapped search bottleneck); zero-copy public value views (only proven need); geospatial clients (after service contract); advanced bulk streaming (when bounded batch insufficient); client snapshot download (remote bootstrap use case); request coalescing (only after stampede benchmark). No implementation or test execution is claimed in this design.
