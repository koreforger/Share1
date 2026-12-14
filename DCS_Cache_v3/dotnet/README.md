# Dcs.MemLib

Typed .NET 8/10 SDK. Console/tests target .NET 10. Core library has no external NuGet dependency; optional DI is separate. Reuse a thread-safe SDK per endpoint/identity and dispose it at shutdown. Caller owns HttpClient by default.

```csharp
using Dcs.MemLib;
using var http = new HttpClient();
using var cache = new DcsCacheClient(http, new Uri("http://127.0.0.1:7196/"),
    options: new DcsCacheOptions { UseBinaryProtocol = true });
bool exists = await cache.WealthClients.ExistsAsync(10000000001);
PaymentFrequencyValue? value = await cache.PaymentFrequency.FetchAsync(10000000001);
bool nearby = await cache.GeoLocations.IsCloseToAsync(-26.2041, 28.0473, 500);
var batch = cache.CreateBatch();
var account = batch.WealthClients.Exists(10000000001);
var profile = batch.PaymentFrequency.Fetch(10000000001);
await batch.SubmitAsync();
Console.WriteLine($"{account.Value}, {profile.Value?.Profile}");
```

Batch methods enqueue; SubmitAsync executes one public request for remote work. A broken connection/response stream permits one safe retry within the original deadline. Authentication, protocol and ordinary HTTP errors are not retried. Cancellation propagates. Binary/JSON responses are bounded and validated, including stable cluster identity. Int64 and canonical GUID encoding agree with Rust.

Both transports send per-dataset known generation preferences. JSON uses the optional min_preferred_generations envelope field once a requested generation is known; upgrade servers before this JSON SDK because old servers reject that field. See [freshness routing and rollout limits](../FRESHNESS_ROUTING.md).

## Mmap and Auto

```csharp
using var cache = new DcsCacheClient(http, new Uri("http://127.0.0.1:7196/"),
    options: new DcsCacheOptions {
        Mode = CacheAccessMode.Auto,
        LocalSnapshotRoot = @"C:\cache\snapshots-cache-a",
        UseBinaryProtocol = true
    });
bool exists = cache.WealthClients.Exists(10000000001);
var detailed = await cache.WealthClients.ExistsDetailedAsync(10000000001);
Console.WriteLine($"{detailed.Transport} g{detailed.Generation} stale={detailed.IsStale}");
```

Modes: LocalOnly, RemoteOnly(default), Auto. Sync methods require validated local mappings, never block on HTTP, and primitive Exists allocates no managed memory. Auto selects independently per dataset. Mixed batches preserve successful local handles when remote fallback fails; SubmitAsync still throws. Detailed results expose actual transport/generation, stale state, metadata verification, source-read and creation timestamps.

Background polling validates full hashes/layout/records before swapping immutable handles. Readers pin old mappings until finished. A corrupt head retains/reopens authorized per-dataset fallback without lowering generation knowledge. LocalOnly uses zero lookup HTTP. Local source time alone does not prove SQL freshness. Never edit published files; enforce read-only filesystem ACLs.

## Negative cache

Remote negative caching is opt-in: EnableNegativeCache=true. Only verified nonstale NotFound from the current generation is admitted. Independent catalogue polling discovers updates during all-negative traffic; stale/failed metadata bypasses caching while real reads continue. Default absolute TTL: five minutes. Capacity: 100,000/dataset, 300,000 total. Security-scope changes clear eligibility; late lower results cannot regress knowledge. GetDiagnostics reports HTTP requests, mapped bytes/errors, cache hits/admissions/evictions and metadata age.

Use a separate HttpClient/SDK per identity/endpoint. ExpectedClusterId pins a deployment; local/REST mismatches fail closed. Never disable HTTPS verification in production.

Negative stores use per-dataset LRU eviction and an absolute TTL: a hit does not extend lifetime. Defaults are 64MiB of estimated stored entries per dataset and 192MiB globally, in addition to the entry limits above. Per-dataset overrides are copied and validated when the client is constructed:

```csharp
var options = new DcsCacheOptions {
    EnableNegativeCache = true,
    GlobalNegativeCacheCapacity = 200_000,
    GlobalNegativeCacheMaxEstimatedBytes = 64L * 1024 * 1024,
    NegativeCachePolicies = new Dictionary<uint, NegativeCacheDatasetPolicy> {
        [1] = new() {
            Capacity = 100_000,
            MaxEstimatedBytes = 32L * 1024 * 1024,
            Ttl = TimeSpan.FromMinutes(2),
            MaxMetadataAge = TimeSpan.FromSeconds(10)
        }
    }
};
```

Omitted overrides inherit their global/default setting. Current dataset IDs are1 wealth,2 geo and3 payments. An entry's budget estimate is128 bytes plus twice the canonical key's character count. It excludes CLR/container overhead, temporary allocations and short-lived retired reader references; it is **not a process memory limit**. Measure private bytes and working set separately. A generation/scope change retires affected entries and releases their stored-entry budget. Unchanged datasets keep their entries. Metadata expiry bypasses admission/hits until eligible authority is known; it does not convert failures to NotFound.

`GetDiagnostics()` additionally exposes `NegativeEntryCount`, `NegativeEstimatedBytes`, `NegativeInvalidations` and `NegativeAdmissionRejections`, with per-dataset eligibility/generation/entry counts. High rejection counts can indicate an intentional global cap; investigate alongside metadata age and hit rate. Poll diagnostics at monitoring intervals, not on every lookup.

For the multi-process,100k-entry/client, three-generation pressure scenario, see [negative-cache pressure testing](Dcs.Cache.NegativePressure/README.md). Production soak and approved resource limits remain separate acceptance gates.

Set `EnableTelemetry=true` to export the `Dcs.MemLib` .NET meter: lookup latency by bounded transport, outcomes, HTTP sends, negative-cache events and live mapped/entry/estimated-byte gauges. It defaults off. See [collection and metric meanings](../TELEMETRY.md); callbacks use weak references and disposed clients leave the gauge registry. Default primitive mmap calls retain their zero-allocation behavior.

## DI and administration

```csharp
services.AddDcsMemLib(o => {
    o.Endpoint = new Uri("https://cache.example/");
    o.Cache = new DcsCacheOptions { UseBinaryProtocol = true };
    o.ConfigureHttpClient = http => http.DefaultRequestHeaders.Authorization =
        new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);
});
// Inject IWealthClients, IGeoLocations, IPaymentFrequency or ILookupBatchFactory.
```

Generated interfaces share one singleton SDK. DI owns its factory-created HttpClient. Manual construction defaults to caller ownership; disposeHttpClient:true transfers ownership explicitly.

DcsAdminClient is separate from lookup interfaces. It provides durable reload/reset, SQL CRUD, operation status and WaitForActiveAsync. Supply a stable idempotency key; reuse it after uncertain writes. HTTP 202 is not activation. Writes are never automatically retried. Sets reject updates; payment update requires all fields. Absence is false/null; technical/denied statuses throw on simple Value/Found or remain inspectable in detailed results.

Build/test/package commands and deterministic generation are in the root README. Live tests verify Rust/C# JSON/binary/mmap parity, zero-allocation primitive reads, corrupt-head fallback and partial mixed-transport failure.

Generated value decoders now support additional fixed record types across JSON, binary and mmap. Fetch methods retain their concrete generated return type. Missing fields, wrong value types, invalid Boolean bytes and nonfinite value fields are technical failures. Snapshot activation validates values before mapping them as usable data. Expanded fixtures also run on the installed .NET8 runtime, including an80-field value record; this does not replace production framework/topology qualification.

Generated spatial/radius key validation runs before JSON/binary I/O. Invalid entries complete with InvalidKey and Transport="validation" while valid entries share one normal request; an all-invalid batch sends none. Simple Value/Found access throws for the invalid entry, while its detailed outcome remains inspectable. If another operation's transport fails, completed validation outcomes remain available alongside failed handles. The meter normalizes validation-only/mixed executions to its bounded mixed transport label.
