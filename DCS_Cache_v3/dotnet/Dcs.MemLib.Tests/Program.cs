using System.Net;
using System.Text;
using System.Text.Json;
using Dcs.MemLib;
using Dcs.Cache.ConsoleApp;
using Microsoft.Extensions.DependencyInjection;

var tests = new List<(string Name, Func<Task> Run)>();
void Test(string name, Func<Task> action) => tests.Add((name, action));
void Assert(bool condition, string message = "Assertion failed") { if (!condition) throw new Exception(message); }
void Throws<T>(Action action) where T : Exception
{
    try { action(); } catch (T) { return; }
    throw new Exception($"Expected {typeof(T).Name}");
}
async Task ThrowsAsync<T>(Func<Task> action) where T : Exception
{
    try { await action(); } catch (T) { return; }
    throw new Exception($"Expected {typeof(T).Name}");
}
static HttpResponseMessage Json(string json,string cluster="test-cluster"){var response=new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(json, Encoding.UTF8, "application/json") };response.Headers.Add("X-Dcs-Cluster-Id",cluster);return response;}
async Task Until(Func<bool> condition){var start=System.Diagnostics.Stopwatch.StartNew();while(!condition()){if(start.Elapsed>TimeSpan.FromSeconds(5))throw new Exception("Condition timed out.");await Task.Delay(10);}}
static string Result(int dataset = 1, string status = "found", string value = "null", string error = "null", ulong generation = 1) =>
    $$"""{"dataset_id":{{dataset}},"generation":{{generation}},"status":"{{status}}","value":{{value}},"error":{{error}}} """;
static string Batch(params string[] results) => "{\"results\":[" + string.Join(',', results) + "]}";
static DcsCacheClient Client(HttpClient http, TimeSpan? timeout = null) => new(http, new Uri("http://localhost/cache/"), timeout);

Test("future source timestamps remain unknown instead of appearing freshly observed",async()=>{
    foreach(var timestamp in new[]{0L,DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeMilliseconds(),DateTimeOffset.UtcNow.AddSeconds(-1).ToUnixTimeMilliseconds()}){
        using var http=new HttpClient(new Stub((_,_)=>Task.FromResult(Json($$"""{"results":[{"dataset_id":1,"generation":1,"status":"found","value":null,"error":null,"freshness_unknown":false,"source_read_unix_ms":{{timestamp}}}]}"""))));
        using var client=Client(http);var result=await client.WealthClients.ExistsDetailedAsync(1);
        Assert(result.Value&&result.MetadataVerified);
        if(timestamp==0||timestamp>DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())Assert(!result.FreshnessKnown&&result.SourceAgeMs is null);else Assert(result.FreshnessKnown&&result.SourceAgeMs>=0);
    }
});

Test("JSON sends independent known generation preferences and preserves stale high water",async()=>{
    var calls=0;using var http=new HttpClient(new Stub(async(request,ct)=>{
        using var body=JsonDocument.Parse(await request.Content!.ReadAsStringAsync(ct));
        if(++calls==1)Assert(!body.RootElement.TryGetProperty("min_preferred_generations",out _));
        else Assert(body.RootElement.GetProperty("min_preferred_generations").GetProperty("1").GetUInt64()==5);
        return Json(Batch(Result(generation:calls==1?5UL:4UL)));
    }));
    using var client=Client(http);
    Assert(await client.WealthClients.ExistsAsync(1));
    var result=await client.WealthClients.ExistsDetailedAsync(1);
    Assert(result.IsStale&&client.LatestKnownGeneration(1)==5);
});

Test("fixed codecs match Rust byte layout and canonical GUID", () =>
{
    var value = new PaymentFrequencyValue(-7, long.MaxValue, 2, 12, Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"));
    var expected = Convert.FromHexString("f9ffffffffffffffffffff7f020000000c00000000112233445566778899aabbccddeeff");
    Assert(value.Encode().SequenceEqual(expected));
    Assert(PaymentFrequencyValue.Decode(expected) == value);
    foreach (var length in Enumerable.Range(0, 36)) Throws<ArgumentException>(() => PaymentFrequencyValue.Decode(expected.AsSpan(0, length)));
    Throws<ArgumentException>(() => PaymentFrequencyValue.Decode(new byte[37]));
    var key = new WealthClientsKey(long.MinValue);
    Assert(WealthClientsKey.Decode(key.Encode()) == key);
    var geo = new GeoLocationKey(-26.0, 28.0, true);
    Assert(GeoLocationKey.Decode(geo.Encode()) == geo);
    var bytes = geo.Encode(); bytes[16] = 2;
    Throws<ArgumentException>(() => GeoLocationKey.Decode(bytes));
    return Task.CompletedTask;
});

Test("mixed typed batch makes one request and preserves Int64", async () =>
{
    var calls = 0;
    using var http = new HttpClient(new Stub(async (request, ct) =>
    {
        calls++;
        Assert(request.RequestUri!.AbsolutePath == "/cache/v1/lookups");
        using var json = JsonDocument.Parse(await request.Content!.ReadAsStringAsync(ct));
        var ops = json.RootElement.GetProperty("operations");
        Assert(ops.GetArrayLength() == 2,"Invalid spatial input must be removed before I/O.");
        Assert(ops[0].GetProperty("account_number").GetInt64() == long.MaxValue);
        Assert(ops[0].GetProperty("operation").GetString() == "wealth_clients_exists");
        Assert(!ops[0].TryGetProperty("DatasetId", out _));
        return Json(Batch(Result(), Result(3, "not_found")));
    }));
    var client = Client(http);
    var batch = client.CreateBatch();
    var wealth = batch.WealthClients.Exists(long.MaxValue);
    var payment = batch.PaymentFrequency.Fetch(1);
    var geo = batch.GeoLocations.Exists(91, 0, true);
    Throws<InvalidOperationException>(() => _ = wealth.Value);
    await batch.SubmitAsync();
    Assert(calls == 1 && wealth.Value && payment.Value is null);
    Assert(geo.Result.Status == LookupStatus.InvalidKey && !geo.Result.FreshnessKnown);
    Assert(geo.Result.Transport=="validation");
    Throws<DcsLookupException>(() => _ = geo.Value);
    Throws<DcsLookupException>(() => _ = geo.Found);
    Throws<InvalidOperationException>(() => batch.SubmitAsync());
    Throws<InvalidOperationException>(() => batch.WealthClients.Exists(2));
});

Test("all invalid spatial keys complete locally for JSON and binary without HTTP",async()=>{
    foreach(var binary in new[]{false,true}){
        var calls=0;using var http=new HttpClient(new Stub((_,_)=>{calls++;throw new Exception("Invalid key reached HTTP.");}));
        using var client=new DcsCacheClient(http,new Uri("http://localhost/"),options:new(){UseBinaryProtocol=binary});
        var batch=client.CreateBatch();var invalid=new[]{batch.GeoLocations.Exists(double.NaN,0,true),batch.GeoLocations.Exists(0,double.PositiveInfinity,false),batch.GeoLocations.Exists(91,0,true),batch.GeoLocations.IsCloseTo(0,0,-1),batch.GeoLocations.IsCloseTo(0,0,double.NaN)};
        await batch.SubmitAsync();Assert(calls==0);
        foreach(var handle in invalid){Assert(handle.Result.Status==LookupStatus.InvalidKey&&handle.Result.Transport=="validation");Throws<DcsLookupException>(()=>_=handle.Value);}
    }
});
Test("invalid key result survives failure of another operations transport",async()=>{
    using var http=new HttpClient(new Stub((_,_)=>Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable))));using var client=Client(http);
    var batch=client.CreateBatch();var invalid=batch.GeoLocations.Exists(double.NaN,0,true);var remote=batch.WealthClients.Exists(1);
    await ThrowsAsync<DcsTransportException>(()=>batch.SubmitAsync());
    Assert(invalid.IsCompleted&&invalid.Failure is null&&invalid.Result.Status==LookupStatus.InvalidKey);
    Assert(remote.IsCompleted&&remote.Failure is DcsTransportException);Throws<DcsLookupException>(()=>_=invalid.Value);Throws<DcsTransportException>(()=>_=remote.Value);
});
Test("binary mixed batch sends only valid keys once and restores independent handles",async()=>{
    var calls=0;using var http=new HttpClient(new Stub(async(request,ct)=>{
        calls++;var body=await request.Content!.ReadAsByteArrayAsync(ct);
        Assert(System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(body.AsSpan(24,4))==1);
        Assert(System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(body.AsSpan(36,4))==1);
        var bytes=new byte[76];body.AsSpan(0,28).CopyTo(bytes);bytes[6]|=1;System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(28,4),44);body.AsSpan(32,12).CopyTo(bytes.AsSpan(32,12));System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(44,8),1);bytes[52]=1;
        var response=new HttpResponseMessage(HttpStatusCode.OK){Content=new ByteArrayContent(bytes)};response.Content.Headers.ContentType=new("application/vnd.dcs.lookup");response.Headers.Add("X-Dcs-Cluster-Id","test-cluster");return response;
    }));
    using var client=new DcsCacheClient(http,new Uri("http://localhost/"),options:new(){UseBinaryProtocol=true});var batch=client.CreateBatch();var invalid=batch.GeoLocations.IsCloseTo(0,0,double.PositiveInfinity);var valid=batch.WealthClients.Exists(long.MaxValue);
    await batch.SubmitAsync();Assert(calls==1&&valid.Value&&invalid.Result.Status==LookupStatus.InvalidKey);Throws<DcsLookupException>(()=>_=invalid.Value);
});

Test("direct API absence and diagnostics", async () =>
{
    using var http = new HttpClient(new Stub((_, _) => Task.FromResult(Json(Batch(Result(status: "not_found", generation: long.MaxValue))))));
    var client = Client(http);
    Assert(!await client.WealthClients.ExistsAsync(42));
    var outcome = await client.WealthClients.ExistsDetailedAsync(42);
    Assert(outcome.Generation == long.MaxValue && !outcome.Value && outcome.Status == LookupStatus.NotFound);
});

Test("response validation rejects malformed or misleading results", async () =>
{
    var invalid = new[] {
        "{", "null", "{}", "{\"results\":null}", Batch(), Batch("null"),
        Batch(Result(2)), Batch(Result(generation: 0)), Batch(Result(), Result()),
        Batch(Result(status: "unknown")), Batch(Result(error: "\"unexpected\"")),
        Batch(Result(status: "invalid_key")),
        Batch("{\"dataset_id\":1,\"generation\":1,\"status\":\"found\",\"value\":null}"),
        Batch("{\"dataset_id\":1,\"generation\":1,\"status\":0,\"value\":null,\"error\":null}")
    };
    foreach (var body in invalid)
    {
        using var http = new HttpClient(new Stub((_, _) => Task.FromResult(Json(body))));
        var batch = Client(http).CreateBatch();
        var handle = batch.WealthClients.Exists(1);
        await ThrowsAsync<DcsProtocolException>(() => batch.SubmitAsync());
        Assert(handle.IsCompleted && handle.Failure is DcsProtocolException);
        Throws<DcsProtocolException>(() => _ = handle.Value);
    }
});

Test("fetch requires a complete value record", async () =>
{
    foreach (var value in new[] { "null", "{}", "{\"profile\":1}" })
    {
        using var http = new HttpClient(new Stub((_, _) => Task.FromResult(Json(Batch(Result(3, value: value))))));
        await ThrowsAsync<DcsProtocolException>(() => Client(http).PaymentFrequency.FetchAsync(1));
    }
});

Test("transport status is never converted to absence", async () =>
{
    using var http = new HttpClient(new Stub((_, _) => Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable))));
    var batch = Client(http).CreateBatch();
    var handle = batch.WealthClients.Exists(1);
    await ThrowsAsync<DcsTransportException>(() => batch.SubmitAsync());
    Assert(handle.IsCompleted && handle.Failure is DcsTransportException { StatusCode: HttpStatusCode.ServiceUnavailable });
    Throws<DcsTransportException>(() => _ = handle.Value);
});

Test("caller cancellation completes pending handles", async () =>
{
    using var http = new HttpClient(new Stub(async (_, ct) => { await Task.Delay(Timeout.Infinite, ct); return Json("{}"); }));
    using var cts = new CancellationTokenSource();
    var batch = Client(http).CreateBatch();
    var handle = batch.WealthClients.Exists(1);
    var pending = batch.SubmitAsync(cts.Token);
    cts.Cancel();
    await ThrowsAsync<OperationCanceledException>(() => pending);
    Assert(handle.IsCompleted && handle.Failure is OperationCanceledException);
});

Test("deadline produces typed timeout", async () =>
{
    using var http = new HttpClient(new Stub(async (_, ct) => { await Task.Delay(Timeout.Infinite, ct); return Json("{}"); }));
    await ThrowsAsync<DcsTransportException>(() => Client(http, TimeSpan.FromMilliseconds(30)).WealthClients.ExistsAsync(1));
});

Test("bounded batch and response body", async () =>
{
    using var http = new HttpClient(new Stub((_, _) => Task.FromResult(Json(new string('x', DcsCacheClient.MaxResponseBytes + 1)))));
    var client = Client(http);
    Throws<InvalidOperationException>(() => client.CreateBatch().SubmitAsync());
    var batch = client.CreateBatch();
    for (var i = 0; i < DcsCacheClient.MaxBatchOperations; i++) batch.WealthClients.Exists(i);
    Throws<InvalidOperationException>(() => batch.WealthClients.Exists(1001));
    await ThrowsAsync<DcsProtocolException>(() => client.WealthClients.ExistsAsync(1));
});

Test("nonfinite keys do not issue a network request", async () =>
{
    using var http = new HttpClient(new Stub((_, _) => throw new Exception("Request must not be sent")));
    await ThrowsAsync<DcsLookupException>(() => Client(http).GeoLocations.IsCloseToAsync(double.NaN, 0, 1));
});

Test("stress histogram quantiles, merge and bounded approximation", () =>
{
    var a = new Histogram(); var b = new Histogram();
    Assert(a.Percentile(.99) is null);
    for (var i = 1; i <= 100; i++) (i <= 50 ? a : b).Record(i);
    a.Merge(b);
    Assert(a.Count == 100 && a.SumMs == 5050 && a.MinMs == 1 && a.MaxMs == 100);
    Assert(a.Percentile(.50) is >= 50 and <= 50.5);
    Assert(a.Percentile(.99) is >= 99 and <= 99.99);
    Throws<ArgumentOutOfRangeException>(() => a.Record(double.NaN));
    Throws<ArgumentOutOfRangeException>(() => a.Percentile(-.1));
    return Task.CompletedTask;
});

Test("stress CLI rejects invalid measurement parameters", () =>
{
    foreach (var arguments in new[] {
        new[] {"stress", "--concurrency", "0"}, new[] {"stress", "--batch-size", "1001"},
        new[] {"stress", "--duration", "NaN"}, new[] {"stress", "--hit-ratio", "2"},
        new[] {"stress", "--rate", "-1"}, new[] {"stress", "--unknown", "1"},
        new[] {"stress", "--duration"}, new[] {"stress", "--duration", "1", "--duration", "2"}
    }) Throws<ArgumentException>(() => Options.Parse(arguments));
    Assert(Options.Parse(["stress", "--concurrency", "1,8", "--rate", "500"]).Rate == 500);
    return Task.CompletedTask;
});

Test("stress generator streams matching oracle records without overwriting", () =>
{
    var directory = Path.Combine(Path.GetTempPath(), "dcs-generator-" + Guid.NewGuid().ToString("N"));
    try
    {
        FixtureModel.Generate(directory, 100, 20, 30);
        var model = FixtureModel.Load(Path.Combine(directory, "workload.json"));
        using var wealth = JsonDocument.Parse(File.ReadAllText(Path.Combine(directory, "wealth_clients.json")));
        Assert(wealth.RootElement.GetArrayLength() == 100 && wealth.RootElement[99].GetInt64() == model.AccountAt(99));
        Assert(model.AccountStride == 2 && model.MissingAccountAt(50) == model.AccountAt(50) + 1);
        using var payment = JsonDocument.Parse(File.ReadAllText(Path.Combine(directory, "payment_frequency.json")));
        Assert(payment.RootElement[19].GetProperty("value").Deserialize<PaymentFrequencyValue>() == model.PaymentAt(19));
        using var geo = JsonDocument.Parse(File.ReadAllText(Path.Combine(directory, "geo_locations.json")));
        Assert(geo.RootElement[29].Deserialize<GeoLocationKey>() == model.GeoAt(29));
        Throws<IOException>(() => FixtureModel.Generate(directory, 1, 1, 1));
    }
    finally { if (Directory.Exists(directory)) Directory.Delete(directory, true); }
    return Task.CompletedTask;
});

Test("stress closed-loop accounting detects incorrect results", async () =>
{
    using var http = new HttpClient(new Stub(async (request, ct) =>
    {
        using var json = JsonDocument.Parse(await request.Content!.ReadAsStringAsync(ct));
        var count = json.RootElement.GetProperty("operations").GetArrayLength();
        return Json(Batch(Enumerable.Repeat(Result(status: "not_found"), count).ToArray()));
    }));
    var options = Options.Parse(["stress", "--workload", "wealth", "--hit-ratio", "1", "--batch-size", "3"]);
    var phase = await StressRunner.RunPhaseAsync(options, FixtureModel.Bundled, Client(http), 2, .1, default);
    Assert(phase.Requests > 0 && phase.Mismatches == phase.Requests * 3 && phase.ValidatedOperations == phase.Mismatches);
    Assert(!phase.Passed && phase.OperationsPerSecond == 0 && phase.DroppedRequests == 0);
});

Test("stress open-loop records capacity drops and drains requests", async () =>
{
    using var http = new HttpClient(new Stub(async (_, ct) => { await Task.Delay(100, ct); return Json(Batch(Result())); }));
    var options = Options.Parse(["stress", "--workload", "wealth", "--hit-ratio", "1", "--batch-size", "1", "--rate", "100"]);
    var phase = await StressRunner.RunPhaseAsync(options, FixtureModel.Bundled, Client(http), 1, .25, default);
    Assert(phase.OfferedRequests == 25 && phase.DroppedRequests > 0 && phase.Requests + phase.DroppedRequests == 25);
    Assert(phase.Mismatches == 0 && phase.ValidatedOperations == phase.Requests && !phase.Passed);
    Assert(phase.ScheduledP99Ms >= phase.P99Ms);
});

Test("stress cancellation interrupts open-loop scheduling and active requests", async () =>
{
    var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    using var http = new HttpClient(new Stub(async (_, ct) => { entered.TrySetResult(); await Task.Delay(Timeout.Infinite, ct); return Json("{}"); }));
    using var cts = new CancellationTokenSource();
    var options = Options.Parse(["stress", "--workload", "wealth", "--batch-size", "1", "--rate", "1"]);
    var pending = StressRunner.RunPhaseAsync(options, FixtureModel.Bundled, Client(http), 1, 5, cts.Token);
    await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
    cts.Cancel();
    var phase = await pending.WaitAsync(TimeSpan.FromSeconds(2));
    Assert(phase.CanceledRequests == 1 && !phase.Passed && phase.Requests == 1);
});

Test("stress fixed-rate denominator includes the whole scheduling window", async () =>
{
    using var http = new HttpClient(new Stub((_, _) => Task.FromResult(Json(Batch(Result())))));
    var options = Options.Parse(["stress", "--workload", "wealth", "--hit-ratio", "1", "--batch-size", "1", "--rate", "1"]);
    var phase = await StressRunner.RunPhaseAsync(options, FixtureModel.Bundled, Client(http), 1, .15, default);
    Assert(phase.Requests == 1 && phase.ElapsedIncludingDrainSeconds >= .15 && phase.RequestsPerSecond <= 1 / .15 && phase.Passed);
});

var serviceIndex = Array.IndexOf(args, "--service");
Test("negative cache is bounded and catalogue failure disables cached misses",async()=>{
    var metadataOk=true;var lookups=0;
    using var http=new HttpClient(new Stub((request,_)=>{
        if(request.RequestUri!.AbsolutePath.EndsWith("catalogue"))return Task.FromResult(metadataOk?Json("{\"cluster_id\":\"test-cluster\",\"verified\":true,\"verification_age_ms\":0,\"datasets\":[{\"dataset_id\":1,\"schema_version\":1,\"generation\":1}]}"):new HttpResponseMessage(HttpStatusCode.ServiceUnavailable));
        Interlocked.Increment(ref lookups);return Task.FromResult(Json(Batch(Result(status:"not_found").TrimEnd().TrimEnd('}')+",\"freshness_unknown\":false}")));
    }));
    using var client=new DcsCacheClient(http,new Uri("http://localhost/"),options:new(){EnableNegativeCache=true,NegativeCacheCapacityPerDataset=2,GlobalNegativeCacheCapacity=6,CataloguePollInterval=TimeSpan.FromMilliseconds(30)});
    await Until(()=>client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
    Assert(!await client.WealthClients.ExistsAsync(1));var before=lookups;Assert(!await client.WealthClients.ExistsAsync(1)&&lookups==before);
    await client.WealthClients.ExistsAsync(2);await client.WealthClients.ExistsAsync(3);
    Assert(client.GetDiagnostics().Datasets[0].NegativeEntries<=2&&client.GetDiagnostics().NegativeEvictions>0);
    metadataOk=false;await Until(()=>!client.GetDiagnostics().Datasets[0].NegativeCachingEligible);
    before=lookups;await client.WealthClients.ExistsAsync(3);Assert(lookups==before+1);
});
Test("DI exposes one shared SDK through generated dataset interfaces",()=>{
    var services=new ServiceCollection();services.AddDcsMemLib(o=>o.Endpoint=new Uri("http://localhost/"));
    using var provider=services.BuildServiceProvider();var client=provider.GetRequiredService<DcsCacheClient>();
    Assert(ReferenceEquals(client.WealthClients,provider.GetRequiredService<IWealthClients>()));
    Assert(ReferenceEquals(client,provider.GetRequiredService<ILookupBatchFactory>()));return Task.CompletedTask;
});
Test("safe reads retry a broken connection once within the original deadline",async()=>{
    var calls=0;using var http=new HttpClient(new Stub((_,_)=>Interlocked.Increment(ref calls)==1?throw new HttpRequestException("broken connection"):Task.FromResult(Json(Batch(Result())))));
    using var client=Client(http);Assert(await client.WealthClients.ExistsAsync(1)&&calls==2);
});
if (serviceIndex >= 0)
{
    var service = new Uri(args[serviceIndex + 1]);
    Test("live binary REST preserves values and freshness timestamps",async()=>{
        using var http=new HttpClient();using var client=new DcsCacheClient(http,service,options:new(){UseBinaryProtocol=true});
        Assert(await client.WealthClients.ExistsAsync(long.MaxValue));
        var value=await client.PaymentFrequency.FetchDetailedAsync(10000000001);
        Assert(value.Value?.SessionGuid==Guid.Parse("00112233-4455-6677-8899-aabbccddeeff")&&value.SourceReadUtc is not null);
    });
    var snapshotIndex=Array.IndexOf(args,"--snapshots");
    if(snapshotIndex>=0)Test("live opt-in mmap telemetry measures sync and batch access and releases gauges",async()=>{
        long mapped=0;var transports=new List<string>();
        using var listener=new System.Diagnostics.Metrics.MeterListener();
        listener.InstrumentPublished=(instrument,l)=>{if(instrument.Meter.Name=="Dcs.MemLib")l.EnableMeasurementEvents(instrument);};
        listener.SetMeasurementEventCallback<long>((instrument,value,_,_)=>{if(instrument.Name=="dcs.client.mapped.active_bytes")mapped=value;});
        listener.SetMeasurementEventCallback<double>((instrument,_,tags,_)=>{if(instrument.Name=="dcs.client.lookup.duration")foreach(var tag in tags)transports.Add((string)tag.Value!);});
        listener.Start();using var http=new HttpClient(new Stub((_,_)=>throw new Exception("mmap must not use HTTP")));
        using(var client=new DcsCacheClient(http,service,options:new(){EnableTelemetry=true,Mode=CacheAccessMode.LocalOnly,LocalSnapshotRoot=args[snapshotIndex+1]})){
            Assert(client.WealthClients.Exists(long.MaxValue));
            Assert(client.PaymentFrequency.Fetch(10000000001) is not null);
            var batch=client.CreateBatch();batch.WealthClients.Exists(long.MaxValue);await batch.SubmitAsync();
            listener.RecordObservableInstruments();Assert(mapped>0);
        }
        listener.RecordObservableInstruments();Assert(mapped==0);
        Assert(transports.Count==3&&transports.All(t=>t=="mmap"));
    });
    if(snapshotIndex>=0)Test("live mmap matches REST and primitive lookups allocate no managed memory",async()=>{
        using var http=new HttpClient(new Stub((_,_)=>throw new Exception("mmap must not use HTTP")));
        using var client=new DcsCacheClient(http,service,options:new(){Mode=CacheAccessMode.LocalOnly,LocalSnapshotRoot=args[snapshotIndex+1]});
        Assert(client.WealthClients.Exists(long.MaxValue)&&!client.WealthClients.Exists(-1));
        Assert(await client.GeoLocations.IsCloseToAsync(-26.2041,28.0473,0));
        Assert(client.PaymentFrequency.Fetch(10000000001)?.Profile==1);
        for(var i=0;i<10000;i++)client.WealthClients.Exists(long.MaxValue);
        var before=GC.GetAllocatedBytesForCurrentThread();for(var i=0;i<100000;i++)client.WealthClients.Exists(long.MaxValue);
        Assert(GC.GetAllocatedBytesForCurrentThread()==before);Assert(client.RemoteRequestCount==0&&client.LocalMappedBytes>0);
        Throws<DcsProtocolException>(()=>new DcsCacheClient(http,service,options:new(){Mode=CacheAccessMode.LocalOnly,LocalSnapshotRoot=args[snapshotIndex+1],ExpectedClusterId="wrong-cluster"}));
    });
    if(snapshotIndex>=0)Test("corrupt new mmap falls back without lowering generation knowledge",async()=>{
        var root=Path.Combine(Path.GetTempPath(),"dcs-fallback-"+Guid.NewGuid().ToString("N"));Directory.CreateDirectory(root);
        try{
            foreach(var path in Directory.GetFiles(args[snapshotIndex+1]))if(path.EndsWith(".snapshot")||path.EndsWith(".json"))File.Copy(path,Path.Combine(root,Path.GetFileName(path)));
            var active=Path.Combine(root,"active.json");var original=await File.ReadAllTextAsync(active);await File.WriteAllTextAsync(Path.Combine(root,"previous.json"),original);
            var manifest=System.Text.Json.Nodes.JsonNode.Parse(original)!;var entry=manifest["snapshots"]!.AsArray().Single(m=>(int)m!["dataset_id"]! ==1)!;
            entry["generation"]=2;entry["file"]="missing-new.snapshot";await File.WriteAllTextAsync(active,manifest.ToJsonString());
            using var http=new HttpClient();using var client=new DcsCacheClient(http,service,options:new(){Mode=CacheAccessMode.LocalOnly,LocalSnapshotRoot=root});
            var found=await client.WealthClients.ExistsDetailedAsync(long.MaxValue);Assert(found.Value&&found.Generation==1&&found.IsStale&&client.LatestKnownGeneration(1)==2&&client.LocalSnapshotError is not null);
            Assert(await client.PaymentFrequency.ExistsAsync(10000000001));
        }finally{Directory.Delete(root,true);}
    });
    if(snapshotIndex>=0)Test("partial mmap manifest keeps healthy results and missing datasets are technical failures",async()=>{
        var root=Path.Combine(Path.GetTempPath(),"dcs-subset-"+Guid.NewGuid().ToString("N"));Directory.CreateDirectory(root);
        try{
            var manifest=System.Text.Json.Nodes.JsonNode.Parse(await File.ReadAllTextAsync(Path.Combine(args[snapshotIndex+1],"active.json")))!;
            var snapshots=manifest["snapshots"]!.AsArray();var missing=snapshots.Single(m=>(int)m!["dataset_id"]! ==1);snapshots.Remove(missing);
            foreach(var entry in snapshots)File.Copy(Path.Combine(args[snapshotIndex+1],(string)entry!["file"]!),Path.Combine(root,(string)entry["file"]!));
            await File.WriteAllTextAsync(Path.Combine(root,"active.json"),manifest.ToJsonString());
            using var http=new HttpClient(new Stub((_,_)=>throw new Exception("LocalOnly must not use HTTP")));
            using var client=new DcsCacheClient(http,service,options:new(){Mode=CacheAccessMode.LocalOnly,LocalSnapshotRoot=root});
            Throws<DcsDatasetUnavailableException>(()=>client.WealthClients.Exists(-1));
            await ThrowsAsync<DcsDatasetUnavailableException>(()=>client.WealthClients.ExistsAsync(long.MaxValue));
            var batch=client.CreateBatch();var unavailable=batch.WealthClients.Exists(-1);var healthy=batch.PaymentFrequency.Fetch(10000000001);
            await batch.SubmitAsync();Throws<DcsDatasetUnavailableException>(()=>_ =unavailable.Value);Assert(unavailable.Result.Status==LookupStatus.DatasetUnavailable);
            Assert(healthy.Value?.Profile==1&&client.RemoteRequestCount==0&&client.LocalMappedBytes>0);
        }finally{Directory.Delete(root,true);}
    });
    if(snapshotIndex>=0)Test("partial activation retains renamed in-process mapping while another dataset advances and releases handles",async()=>{
        var root=Path.Combine(Path.GetTempPath(),"dcs-retained-"+Guid.NewGuid().ToString("N"));Directory.CreateDirectory(root);
        try{
            var manifest=System.Text.Json.Nodes.JsonNode.Parse(await File.ReadAllTextAsync(Path.Combine(args[snapshotIndex+1],"active.json")))!;
            var snapshots=manifest["snapshots"]!.AsArray();
            foreach(var entry in snapshots)File.Copy(Path.Combine(args[snapshotIndex+1],(string)entry!["file"]!),Path.Combine(root,(string)entry["file"]!));
            var active=Path.Combine(root,"active.json");await File.WriteAllTextAsync(active,manifest.ToJsonString());
            using var http=new HttpClient(new Stub((_,_)=>throw new Exception("mmap must not use HTTP")));
            using var client=new DcsCacheClient(http,service,options:new(){Mode=CacheAccessMode.LocalOnly,LocalSnapshotRoot=root,ManifestPollInterval=TimeSpan.FromMilliseconds(10)});
            Assert(client.WealthClients.Exists(long.MaxValue)&&client.PaymentFrequency.Fetch(10000000001)?.Profile==1);
            var wealth=snapshots.Single(m=>(int)m!["dataset_id"]! ==1)!;var wealthPath=Path.Combine(root,(string)wealth["file"]!);var retainedPath=wealthPath+".retained";
            File.Move(wealthPath,retainedPath);snapshots.Remove(wealth);
            var payment=snapshots.Single(m=>(int)m!["dataset_id"]! ==3)!;var oldPayment=Path.Combine(root,(string)payment["file"]!);var bytes=await File.ReadAllBytesAsync(oldPayment);
            System.Buffers.Binary.BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(24),2);
            var valueOffset=checked((int)System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(bytes.AsSpan(72)));
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(valueOffset),77);
            bytes.AsSpan(88,32).Clear();var hash=System.Security.Cryptography.SHA256.HashData(bytes);hash.CopyTo(bytes.AsSpan(88,32));
            var next=Path.Combine(root,"payment-refresh.snapshot");await File.WriteAllBytesAsync(next,bytes);
            payment["generation"]=2;payment["file"]=Path.GetFileName(next);payment["sha256"]=Convert.ToHexString(hash).ToLowerInvariant();
            await File.WriteAllTextAsync(active,manifest.ToJsonString());
            await Until(()=>client.PaymentFrequency.Fetch(10000000001)?.Profile==77);
            var stale=await client.WealthClients.ExistsDetailedAsync(long.MaxValue);Assert(stale.Value&&stale.IsStale&&!stale.MetadataVerified);
            Assert(client.LatestKnownGeneration(3)==2&&client.RemoteRequestCount==0);
            using(var oldReleased=File.Open(oldPayment,FileMode.Open,FileAccess.ReadWrite,FileShare.None)){}
            client.Dispose();
            await Until(()=>{try{using var first=File.Open(retainedPath,FileMode.Open,FileAccess.ReadWrite,FileShare.None);using var second=File.Open(next,FileMode.Open,FileAccess.ReadWrite,FileShare.None);return true;}catch(IOException){return false;}});
        }finally{Directory.Delete(root,true);}
    });
    if(snapshotIndex>=0)Test("pinned mmap reader survives partial activation and owner disposal until its own release",async()=>{
        var root=Path.Combine(Path.GetTempPath(),"dcs-pinned-"+Guid.NewGuid().ToString("N"));Directory.CreateDirectory(root);
        using var entered=new ManualResetEventSlim();using var release=new ManualResetEventSlim();Task? reader=null;
        try{
            var manifest=System.Text.Json.Nodes.JsonNode.Parse(await File.ReadAllTextAsync(Path.Combine(args[snapshotIndex+1],"active.json")))!;var entries=manifest["snapshots"]!.AsArray();
            foreach(var entry in entries)File.Copy(Path.Combine(args[snapshotIndex+1],(string)entry!["file"]!),Path.Combine(root,(string)entry["file"]!));
            var active=Path.Combine(root,"active.json");await File.WriteAllTextAsync(active,manifest.ToJsonString());
            using var local=new LocalSnapshots(root,TimeSpan.FromMilliseconds(10));
            reader=Task.Run(()=>{using var lease=local.Acquire();entered.Set();if(!release.Wait(TimeSpan.FromSeconds(5)))throw new Exception("Pinned reader gate timed out.");Assert(lease.Snapshot(1).Find(long.MaxValue)>=0);Assert(((PaymentFrequencyValue)lease.Snapshot(3).Fetch(10000000001)!).Profile==1);});
            Assert(entered.Wait(TimeSpan.FromSeconds(5)),"Reader did not acquire its generation.");
            var payment=entries.Single(m=>(int)m!["dataset_id"]! ==3)!;var oldPayment=Path.Combine(root,(string)payment["file"]!);var bytes=await File.ReadAllBytesAsync(oldPayment);
            System.Buffers.Binary.BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(24),2);var offset=checked((int)System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(bytes.AsSpan(72)));System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(offset),77);
            bytes.AsSpan(88,32).Clear();var hash=System.Security.Cryptography.SHA256.HashData(bytes);hash.CopyTo(bytes.AsSpan(88,32));var next=Path.Combine(root,"payment-pinned.snapshot");await File.WriteAllBytesAsync(next,bytes);
            payment["generation"]=2;payment["file"]=Path.GetFileName(next);payment["sha256"]=Convert.ToHexString(hash).ToLowerInvariant();entries.Remove(entries.Single(m=>(int)m!["dataset_id"]! ==1));
            await File.WriteAllTextAsync(active,manifest.ToJsonString());
            await Until(()=>{using var lease=local.Acquire();return lease.Snapshot(3).Metadata.Generation==2;});
            local.Dispose();release.Set();await reader.WaitAsync(TimeSpan.FromSeconds(5));
            await Until(()=>{try{using var probe=File.Open(oldPayment,FileMode.Open,FileAccess.ReadWrite,FileShare.None);using var second=File.Open(next,FileMode.Open,FileAccess.ReadWrite,FileShare.None);return true;}catch(IOException){return false;}});
        }finally{release.Set();if(reader is not null)await reader.WaitAsync(TimeSpan.FromSeconds(5));Directory.Delete(root,true);}
    });
    if(snapshotIndex>=0)Test("empty available manifest never creates an empty set answer",async()=>{
        var root=Path.Combine(Path.GetTempPath(),"dcs-empty-"+Guid.NewGuid().ToString("N"));Directory.CreateDirectory(root);
        try{
            var manifest=System.Text.Json.Nodes.JsonNode.Parse(await File.ReadAllTextAsync(Path.Combine(args[snapshotIndex+1],"active.json")))!;manifest["snapshots"]!.AsArray().Clear();
            await File.WriteAllTextAsync(Path.Combine(root,"active.json"),manifest.ToJsonString());
            using var http=new HttpClient(new Stub((_,_)=>throw new Exception("LocalOnly must not use HTTP")));using var client=new DcsCacheClient(http,service,options:new(){Mode=CacheAccessMode.LocalOnly,LocalSnapshotRoot=root});
            Throws<DcsDatasetUnavailableException>(()=>client.WealthClients.Exists(-1));
            await ThrowsAsync<DcsDatasetUnavailableException>(()=>client.PaymentFrequency.FetchAsync(-1));
            Assert(client.LocalMappedBytes==0&&client.RemoteRequestCount==0);
        }finally{Directory.Delete(root,true);}
    });
    if(snapshotIndex>=0)Test("Auto batch preserves local success when remote fallback fails",async()=>{
        var root=Path.Combine(Path.GetTempPath(),"dcs-partial-"+Guid.NewGuid().ToString("N"));Directory.CreateDirectory(root);
        try{
            var original=await File.ReadAllTextAsync(Path.Combine(args[snapshotIndex+1],"active.json"));var manifest=System.Text.Json.Nodes.JsonNode.Parse(original)!;
            foreach(var entry in manifest["snapshots"]!.AsArray()){var name=(string)entry!["file"]!;if((int)entry["dataset_id"]! !=3)File.Copy(Path.Combine(args[snapshotIndex+1],name),Path.Combine(root,name));}
            await File.WriteAllTextAsync(Path.Combine(root,"active.json"),original);
            using var http=new HttpClient(new Stub((_,_)=>Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable))));
            using var client=new DcsCacheClient(http,service,options:new(){Mode=CacheAccessMode.Auto,LocalSnapshotRoot=root});
            var batch=client.CreateBatch();var local=batch.WealthClients.Exists(long.MaxValue);var remote=batch.PaymentFrequency.Fetch(10000000001);
            await ThrowsAsync<DcsTransportException>(()=>batch.SubmitAsync());Assert(local.Value);Throws<DcsTransportException>(()=>_ =remote.Value);
        }finally{Directory.Delete(root,true);}
    });
    Test("live Rust service direct and mixed batch parity", async () =>
    {
        using var counter = new CountingHandler();
        using var http = new HttpClient(counter);
        var client = new DcsCacheClient(http, service);
        Assert(await client.WealthClients.ExistsAsync(long.MaxValue));
        Assert(!await client.WealthClients.ExistsAsync(-1));
        var record = await client.PaymentFrequency.FetchAsync(10000000001);
        Assert(record?.SessionGuid == Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"));
        Assert(await client.PaymentFrequency.ExistsAsync(10000000001));
        Assert(await client.PaymentFrequency.FetchAsync(-1) is null);
        Assert(await client.GeoLocations.ExistsAsync(-26.2041, 28.0473, true));
        Assert(await client.GeoLocations.IsCloseToAsync(-26.2041, 28.0473, 0));
        var batch = client.CreateBatch();
        var a = batch.WealthClients.Exists(10000000001);
        var b = batch.PaymentFrequency.Fetch(10000000001);
        var c = batch.GeoLocations.IsCloseTo(-26.2041, 28.0473, 500);
        var invalid = batch.GeoLocations.Exists(91, 0, true);
        var before = counter.Count;
        await batch.SubmitAsync();
        Assert(counter.Count == before + 1 && a.Value && b.Value == record && c.Value);
        Assert(invalid.Result.Status == LookupStatus.InvalidKey);
        Throws<DcsLookupException>(() => _ = invalid.Value);
        await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => client.WealthClients.ExistsAsync(10000000001)));
    });
}

NegativeCacheTests.Register(Test);
TelemetryTests.Register(Test);
var failures = 0;
foreach (var (name, run) in tests)
{
    try { await run(); Console.WriteLine($"PASS {name}"); }
    catch (Exception ex) { failures++; Console.Error.WriteLine($"FAIL {name}: {ex}"); }
}
Console.WriteLine($"{tests.Count - failures}/{tests.Count} tests passed.");
return failures == 0 ? 0 : 1;

sealed class Stub(Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> send) : HttpMessageHandler
{
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) => send(request, cancellationToken);
}
sealed class CountingHandler : DelegatingHandler
{
    private int _count;
    public int Count => _count;
    public CountingHandler() : base(new HttpClientHandler()) { }
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    { Interlocked.Increment(ref _count); return base.SendAsync(request, cancellationToken); }
}
