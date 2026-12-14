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

Both transports send per-dataset known generation preferences. JSON uses the optional min_preferred_generations envelope field once a requested generation is known; upgrade servers before this JSON SDK because old servers reject that field. See [freshness routing and rollout limits](FRESHNESS_ROUTING.md).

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

For the multi-process,100k-entry/client, three-generation pressure scenario, see [negative-cache pressure testing](NEGATIVE_PRESSURE.md). Production soak and approved resource limits remain separate acceptance gates.

Set `EnableTelemetry=true` to export the `Dcs.MemLib` .NET meter: lookup latency by bounded transport, outcomes, HTTP sends, negative-cache events and live mapped/entry/estimated-byte gauges. It defaults off. See [collection and metric meanings](TELEMETRY.md); callbacks use weak references and disposed clients leave the gauge registry. Default primitive mmap calls retain their zero-allocation behavior.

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

## Cancellation and error handling

Pass a CancellationToken to async operations and SubmitAsync. A batch is a single-use submission; its handles become readable after completion. Caller cancellation propagates and is not interpreted as absence. A shared execution deadline covers retries/reconciliation. Dispose the SDK after in-flight application work has drained; do not construct an SDK per request, reuse a disposed instance, or change an HttpClient's identity while it is in use.

Use ExistsDetailedAsync/FetchDetailedAsync for an inspectable LookupOutcome. A confirmed NotFound is a business absence. DatasetUnavailable, SchemaMismatch, InvalidKey, denied access, bad framing, transport timeout and cancellation are technical outcomes; do not catch all exceptions and return false. Simple Value access throws for unsuccessful outcomes. Log safe status/transport/generation, never bearer credentials or business keys. Mixed batches may retain successful local/validation handles when another remote group fails; inspect completed handles if SubmitAsync throws.

RemoteOnly is appropriate when the client cannot read a node's immutable directory. LocalOnly permits no lookup HTTP; it still requires a validated manifest and supports synchronous low-allocation access. Auto can combine local datasets and one remote request for remaining operations. Mmap bypasses HTTP authentication; read-only filesystem ACLs enforce its security boundary. Host different security scopes in separate roots if filesystem readers must not see all published datasets.

Generated GuidSet/StringSet methods follow the same Exists/ExistsDetailedAsync/batch pattern as Int64 sets. GUID identity uses RFC bytes. String keys trim the versioned25-character whitespace set, preserve case/composition and reject invalid/empty/over512-byte identities before I/O. The application contract defines the concrete interfaces; the three example cache names are not a registry limit.

## Runnable programs

From source: dotnet run --project dotnet/Dcs.MemLib.Sample -- --help. The installed bundle provides client/net8.0 and client/net10.0 console programs; invoke the DLL matching the installed runtime with --help before choosing transport/workload options. The console supports query/stress modes and writes bounded latency/resource evidence. Scripts compare-transports.ps1 and stress-cache.ps1 orchestrate actual mmap versus REST tests; their parameters are discoverable with Get-Help <script> -Detailed. These programs use the same generated library shipped as NuGet packages.

The optional DI package targets both supported frameworks. Register one endpoint/identity per service provider. Separate privileged DcsAdminClient from reader-only application interfaces and credentials. A stable mutation key must be persisted by the caller before submission; after an uncertain response retry the same payload/key/identity, obtain operation_id and wait for active state. A202 response only acknowledges intent, not local visibility. Reset/reload affect generation/negative-cache eligibility and must not be used as a high-frequency health probe.

## Option defaults and restart scope

Options are copied at construction and are not a live configuration API. Construct a new SDK to change them; keep the old one until application readers drain. Endpoint, execution timeout and HttpClient ownership are constructor arguments. Configure authentication on the owned/shared HttpClient before use.

| Option | Default / scope |
| --- | --- |
| Mode | RemoteOnly; LocalOnly and Auto require an authorized LocalSnapshotRoot |
| LocalSnapshotRoot | null; server-generated manifest directory, not an individual filename |
| ManifestPollInterval | 1 second, positive; background local validation/swap |
| UseBinaryProtocol | false; JSON default |
| ExpectedClusterId | null; optional explicit identity pin |
| EnableNegativeCache | false; only verified eligible remote misses |
| NegativeCacheCapacityPerDataset | 100000, valid1..1000000 |
| GlobalNegativeCacheCapacity | 300000, valid1..3000000 |
| NegativeCacheMaxEstimatedBytesPerDataset | 64MiB estimated stored entries |
| GlobalNegativeCacheMaxEstimatedBytes | 192MiB estimated stored entries |
| NegativeCacheTtl | 5 minutes absolute; positive and at most7 days |
| MaxMetadataAge | 30 seconds, positive; bypass cached negatives when older |
| CataloguePollInterval | 5 seconds, positive; independent of lookup traffic |
| NegativeCachePolicies | empty; keyed by registered dataset ID, overriding Capacity/MaxEstimatedBytes/Ttl/MaxMetadataAge |
| EnableTelemetry | false; opt-in bounded .NET meter |

Zero is not a disable value for cache sizes/timeouts; use EnableNegativeCache=false. Constructor validation rejects unknown dataset overrides and unsafe policy bounds. Estimated-byte budgets exclude transient allocations and CLR overhead. MappedBytes is file extent, not private commit or resident pages. SDK diagnostics are monitoring snapshots rather than a synchronization or mutation API.
